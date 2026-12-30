//! `poller-ldbws`: samples live departure-board data for every station any
//! line's inference logic depends on, and publishes the parsed
//! `StationSample`s to `ds:ingest:station-samples` (`sink.rs`), which the
//! ingest-writer applies.
//!
//! See `docs/superpowers/specs/2026-07-06-ldbws-sampler-poller-design.md`
//! for the full design and `docs/superpowers/plans/2026-07-06-ldbws-sampler-poller.md`
//! for the RDM facts this is built against (a documentation-discovery pass
//! against a fetched Swagger spec for RDM's Live Departure Board REST
//! product, `GetDepBoardWithDetails`). The exact RDM product-slug segment
//! of the base URL is a documented gap carried into `config.rs`, where it
//! is env-configurable rather than guessed.
//!
//! Request volume (LEG-18): the current cadence and station set were
//! accepted by the repo owner under the Rail Data Marketplace terms on
//! 2026-09-27, so the defaults are unchanged. `config.rs` has three
//! operator knobs, all off by default, for cutting the volume without a
//! code change: an hourly request budget (`budget.rs`), a pinned-lines-only
//! filter and a station cap (both applied to the station list,
//! `sample_source.rs`).
//!
//! Unlike the other three pollers, this one first computes which CRS codes
//! to sample (the line catalogue and Postgres, `sample_source.rs`), then
//! makes one LDBWS call *per station* each cycle — there is no
//! bulk/multi-station LDBWS operation.
//!
//! A second, optional lane (`tracked_stops.rs`, DS-127) polls the boards of
//! tracked trains' own stops, narrowed to each train's booked time, with
//! its own per-cycle request cap, inside the hourly request budget; its
//! boards ride the same snapshot.

mod budget;
mod config;
mod gaps;
mod platform_history;
mod rotation;
mod sample_source;
mod schema;
mod sink;
mod tracked_stops;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use budget::{BudgetLimit, RequestBudget};
use chrono::Utc;
use clap::Parser;
use common::ingest::{self, RDM_AUTH_HEADER_NAME};
use common::{
    StationArrival, StationDeparture, StationSample, StationSampleFailure, TrackedStopArrivalBoard,
    TrackedStopBoard,
};
use config::Config;
use ds_store::reads::tracked_stop_targets::TrackedStopTarget;
use platform_history::PlatformHistory;
use reqwest::{Client, StatusCode};
use rotation::Rotation;
use sink::{SampleSink, TrackedBoards};
use tracked_stops::Cadence;

/// Per-request timeout — see the other three pollers' identical rationale.
/// 30s is comfortably short relative to the 60s default poll interval.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The client for the credentialed upstream calls. It never follows a
/// redirect: it sends the RDM key in a custom header, which reqwest would carry
/// to another host (poller-http's module docs).
fn build_client() -> reqwest::Result<Client> {
    Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .redirect(poller_http::no_redirects())
        .build()
}

/// The most of one board's body read (decoded). A board with details is
/// tens of KB to about 1 MB of JSON at the largest `numRows`; 8 MiB is a
/// wide margin, and a larger answer fails that station's request.
const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;

/// Number of `numRows` values `fetch_departures` will try for a single
/// station before giving up on it for the cycle: the operator-configured
/// value plus up to three halved fallbacks (10 -> 5 -> 2 -> 1 for the
/// default `num_rows`). This is a cap on top of `numrows_step_down`'s own
/// natural floor at 1, not a replacement for it — it bounds how long one
/// troublesome station can hold up the rest of the per-station loop even
/// for an operator-configured `num_rows` much larger than 10, where the
/// halving sequence alone would otherwise take many more attempts to reach
/// 1.
const MAX_NUMROWS_ATTEMPTS: u32 = 4;

/// Delay between successive numRows-fallback attempts for the *same*
/// station. Deliberately much shorter than `poller-tfl`'s 2s/4s backoff
/// (`crates/poller-tfl/src/main.rs`'s `retry_delay`): that poller retries
/// once per cycle against a single call, whereas this poller calls
/// `GetDepBoardWithDetails` once *per station* — up to ~280 of them, see
/// `lines/*.toml`'s `sample_stations` — inside the same cycle, so a heavy
/// per-attempt delay compounds badly if several busy stations need it in
/// the same cycle. Still non-zero: RDM is a real, rate-limited external API
/// and a run of fallback attempts must not hammer it back-to-back.
const NUMROWS_RETRY_DELAY: Duration = Duration::from_millis(500);

/// Upper bound on how long the whole per-station sampling loop in
/// `poll_once` may run in a single cycle, regardless of how many stations
/// there are or how slow individual upstream responses are.
///
/// Signal Box Audit, poll-area Low finding -- "per-station pollers have no
/// per-cycle time budget": before this, the loop over every sample station
/// (`lines/*.toml`'s deduplicated `sample_stations`, easily 100+ entries)
/// had no cap of its own -- `fetch_departures`'s per-request
/// `REQUEST_TIMEOUT` (30s) plus up to `MAX_NUMROWS_ATTEMPTS` retries with
/// `NUMROWS_RETRY_DELAY` waits bounds *one* station, but nothing bounded
/// the sum across all of them, so enough individually-slow (not even
/// hanging) stations in one cycle could still let that cycle run for many
/// multiples of `poll_interval_secs`, degrading every subsequent cycle
/// gracelessly rather than boundedly. 45s is comfortably under this
/// crate's own 60s conservative `poll_interval_secs` default (see
/// `config.rs`) so a budget-exceeded cycle still yields back well before
/// the next tick would otherwise be starved entirely -- deliberately NOT
/// derived from `poll_interval_secs` itself, an operator-configured value
/// with no guaranteed relationship to how long sampling every station
/// should take.
const CYCLE_TIME_BUDGET: Duration = Duration::from_secs(45);

/// What `--print-config-defaults` prints (`ds_runtime::service_args`).
fn config_defaults() -> ds_runtime::service_args::ConfigDefaults {
    poller_lifecycle::config_defaults(
        ds_runtime::service_args::ConfigDefaults::for_config::<Config>("poller-ldbws")
            .postgres_pool(sample_source::DEFAULT_MAX_CONNECTIONS)
            .db_role(ds_store::schema::DbRole::LdbwsRo.key()),
    )
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    ds_runtime::service_args::exit_if_print_config_defaults(config_defaults);
    ds_runtime::logging::exit_code(run().await)
}

async fn run() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    ds_runtime::logging::init("poller-ldbws");

    let mut config = Config::parse();
    config.reads.validate()?;
    let (lifecycle, progress) = poller_lifecycle::Lifecycle::spawn(&config.health)?;
    let once = common::poller_loop::RunOnce::from_env()?.is_some();
    // Ingest plan 4.5: the catalogue, Postgres and the schema gate before
    // the first cycle.
    config.reads.connect(&progress).await?;
    let client = build_client()?;
    poller_http::register_metrics(&["ldbws"], &["ldbws"]);
    let poll_interval = Duration::from_secs(config.poll_interval_secs);
    // `Rc<RefCell<_>>`, mirroring `poller-tfl`'s own `dlr_state` exactly
    // (see that crate's `main.rs` for the full reasoning) -- `run_poll_loop`'s
    // `cycle: FnMut() -> Fut` can't let a per-call `Fut` borrow the
    // closure's captured environment past that one call, so each cycle
    // clones the `Rc` into its own `async move` block instead of capturing
    // `platform_history` by reference.
    let platform_history = Rc::new(RefCell::new(PlatformHistory::new()));
    // Same shape, for the station rotation (SVC-04).
    let rotation = Rc::new(RefCell::new(Rotation::new(std::time::Instant::now())));
    // And for the optional hourly request budget (LEG-18), whose rolling
    // window has to outlive a single cycle.
    let budget = Rc::new(RefCell::new(RequestBudget::new(
        config.hourly_request_budget,
        config.poll_interval_secs,
    )));
    // Registered at 0 so the counter exists (and `rate()` works) before
    // the first skip; stays 0 forever with no budget set.
    for limit in [BudgetLimit::Cycle, BudgetLimit::Hour] {
        metrics::counter!(
            ds_runtime::metrics::metric_name("ldbws_budget_skipped_polls_total"),
            "limit" => limit.as_str()
        )
        .increment(0);
    }
    if let Some(per_cycle) = budget.borrow().per_cycle_limit() {
        tracing::info!(
            hourly_request_budget = config.hourly_request_budget,
            per_cycle,
            "LDBWS hourly request budget enabled"
        );
    }

    // The last station list, so a cycle keeps sampling LDBWS while
    // Postgres cannot serve a fresh one.
    let held = Rc::new(RefCell::new(HeldState::default()));
    // The tracked-stop lane's re-poll pacing (DS-127), and its arrivals
    // sub-lane's (DS-152).
    let cadence = Rc::new(RefCell::new(Cadence::default()));
    let arrivals_cadence = Rc::new(RefCell::new(Cadence::default()));
    check_tracked_stop_lanes(&config)?;
    register_tracked_stop_metrics();

    // Plan 3a.7: the samples go to `ds:ingest:station-samples` (`sink.rs`),
    // which is also the startup cursor. The producer's latest-only buffer
    // holds an undelivered snapshot.
    let sink = SampleSink::from_config(&config)?;
    tracing::info!("producing station samples to ds:ingest:station-samples");
    // Postgres and the schema gate (the station list) passed above. The
    // stream producer connects lazily, but `SampleSink::deliver` waits for
    // each snapshot's write receipt (up to `post_retry_budget`), so a Redis
    // outage shows as failed cycles (`sink.rs`'s
    // `redis_down_fails_the_cycle_transiently_and_holds_the_snapshot`).
    lifecycle.sink_connected();

    let policy = retry_policy(poll_interval);
    let poll_loop = common::poller_loop::run_poll_loop_with_policy_and_cursor(
        &policy,
        "ldbws",
        || async { Ok(sink.last_fetched().await?.map(Into::into)) },
        poll_interval,
        config.metrics.metrics_enabled,
        config.metrics_port,
        &progress,
        || {
            let platform_history = Rc::clone(&platform_history);
            let rotation = Rc::clone(&rotation);
            let budget = Rc::clone(&budget);
            let held = Rc::clone(&held);
            let cadence = Rc::clone(&cadence);
            let arrivals_cadence = Rc::clone(&arrivals_cadence);
            let progress = &progress;
            let sink = &sink;
            let client = &client;
            let config = &config;
            lifecycle.track(async move {
                let mut history = std::mem::take(&mut *platform_history.borrow_mut());
                let mut rotation_state = rotation.replace(Rotation::new(std::time::Instant::now()));
                // The placeholder carries the same limits, so even a cycle
                // that never put its state back could not lift the budget.
                let mut budget_state = budget.replace(RequestBudget::new(
                    config.hourly_request_budget,
                    config.poll_interval_secs,
                ));
                let mut held_state = std::mem::take(&mut *held.borrow_mut());
                let mut cadence_state = std::mem::take(&mut *cadence.borrow_mut());
                let mut arrivals_cadence_state =
                    std::mem::take(&mut *arrivals_cadence.borrow_mut());
                let result = poll_once(
                    client,
                    config,
                    &mut CycleState {
                        platform_history: &mut history,
                        rotation: &mut rotation_state,
                        request_budget: &mut budget_state,
                        held: &mut held_state,
                        cadence: &mut cadence_state,
                        arrivals_cadence: &mut arrivals_cadence_state,
                    },
                    &ingest::API_STARTUP_WAIT,
                    Some(progress),
                    sink,
                )
                .await;
                *platform_history.borrow_mut() = history;
                *rotation.borrow_mut() = rotation_state;
                *budget.borrow_mut() = budget_state;
                *held.borrow_mut() = held_state;
                *cadence.borrow_mut() = cadence_state;
                *arrivals_cadence.borrow_mut() = arrivals_cadence_state;
                result
            })
        },
    );
    // At SIGTERM a cycle in flight finishes (it waits for its own XADD),
    // so the next pod's cursor is a whole snapshot.
    let result = lifecycle.run(Box::pin(poll_loop), once).await;
    sink.shutdown(poller_lifecycle::FLUSH_GRACE).await;
    result
}

/// Logs which tracked-stop lanes are on, and refuses to start the arrivals
/// sub-lane (DS-152) without its Secret's URL and consumer key: every
/// request would fail.
fn check_tracked_stop_lanes(config: &Config) -> anyhow::Result<()> {
    if config.tracked_stop_poll_enabled {
        tracing::info!(
            max_requests_per_cycle = config.tracked_stop_max_requests_per_cycle,
            "tracked-stop board lane enabled"
        );
    }
    if config.tracked_stop_arrivals_enabled {
        anyhow::ensure!(
            config
                .ldbws_arrivals_url
                .as_deref()
                .is_some_and(|url| !url.trim().is_empty())
                && config
                    .ldbws_arrivals_consumer_key
                    .as_ref()
                    .is_some_and(|key| !key.is_empty()),
            "TRACKED_STOP_ARRIVALS_ENABLED needs LDBWS_ARRIVALS_URL and \
             LDBWS_ARRIVALS_CONSUMER_KEY (the arrivals product's Secret)"
        );
        tracing::info!(
            max_requests_per_cycle = config.tracked_stop_arrivals_max_requests_per_cycle,
            "tracked-stop arrival board lane enabled"
        );
    }
    Ok(())
}

/// How `common::poller_loop` retries around this poller (2026-10-08).
///
/// - `api_wait` gives up after one attempt (`max_wait` zero): the loop does
///   not wait for the startup cursor (the stream) before a cycle, at
///   startup or after a failed cycle; the producer holds what it could not
///   deliver. The one wait still needed, for a fresh process's first
///   station list, is in [`station_list`].
/// - `failed_cycle` retries a failed cycle at the next interval, never
///   sooner: a cycle whose delivery failed has already spent its LDBWS requests,
///   so an early retry would raise the request rate (LEG-18). Its ceiling is
///   twice the interval because `Backoff` jitters down to half, and
///   `poller_loop` caps the delay at the interval.
fn retry_policy(poll_interval: Duration) -> common::poller_loop::RetryPolicy {
    common::poller_loop::RetryPolicy {
        api_wait: ingest::ApiWait {
            backoff: ingest::API_STARTUP_WAIT.backoff,
            max_wait: Duration::ZERO,
        },
        failed_cycle: ds_runtime::backoff::Backoff::new(poll_interval * 2, poll_interval * 2),
    }
}

/// State that outlives a cycle, apart from the platform history, the
/// rotation and the request budget.
#[derive(Debug, Default)]
struct HeldState {
    /// The last station list fetched, used while a fresh one cannot be.
    stations: Option<Vec<String>>,
}

/// Everything a cycle reads and updates, borrowed for the cycle.
struct CycleState<'a> {
    platform_history: &'a mut PlatformHistory,
    rotation: &'a mut Rotation,
    request_budget: &'a mut RequestBudget,
    held: &'a mut HeldState,
    /// The tracked-stop lane's pacing (`tracked_stops.rs`).
    cadence: &'a mut Cadence,
    /// Its arrivals sub-lane's pacing (DS-152).
    arrivals_cadence: &'a mut Cadence,
}

/// One cycle: sample as many stations as the budgets allow, then publish
/// them to the stream as one snapshot (plan 3a.7).
///
/// The rotation advances past this cycle's stations only once that XADD
/// succeeds. While it fails, the producer keeps the latest undelivered
/// snapshot, the next cycle samples the same stations again (and its
/// snapshot supersedes the held one), and the cycle reports failure. So a
/// Redis outage costs no station its turn.
///
/// A cycle in which every LDBWS request failed also reports failure (after
/// the rotation moves on as usual), so an upstream outage is not a run of
/// successful empty cycles.
async fn poll_once(
    client: &Client,
    config: &Config,
    state: &mut CycleState<'_>,
    first_list_wait: &ingest::ApiWait,
    progress: Option<&ds_runtime::progress::Progress>,
    sink: &SampleSink,
) -> anyhow::Result<()> {
    let stations =
        station_list(config, &mut state.held.stations, first_list_wait, progress).await?;
    let rotation = &mut *state.rotation;

    // SVC-04: start where the previous cycle stopped, so the budget no
    // longer always truncates the same (late-alphabet) tail. Same number of
    // requests per cycle -- see `rotation`'s module docs.
    let unix_secs = u64::try_from(Utc::now().timestamp()).unwrap_or_default();
    let ordered = rotation.order(&stations, unix_secs, config.poll_interval_secs);
    for crs in rotation.prune_invalid(&ordered) {
        tracing::info!(crs = %crs, "station LDBWS rejected as an invalid CRS is no longer in the sample list");
        set_invalid_crs_gauge(&crs, false);
    }
    // Stations LDBWS rejected as invalid are left out until their hourly
    // re-probe is due -- see `rotation`'s module docs.
    let polled = rotation.pollable(&ordered, std::time::Instant::now());
    state.platform_history.prune(std::time::Instant::now());
    state.request_budget.start_cycle();
    let CycleSampling {
        samples,
        completed,
        skipped_for_budget,
        invalid_crs,
        failures,
        cut_short: _,
    } = sample_stations_within_budget(
        client,
        config,
        state.platform_history,
        state.request_budget,
        &polled,
        CYCLE_TIME_BUDGET,
    )
    .await;
    if let Some((skipped, limit)) = skipped_for_budget {
        record_budget_skip(config, polled.len(), skipped, limit);
    }
    let now = std::time::Instant::now();
    for (crs, body) in &invalid_crs {
        record_invalid_crs(rotation, crs, body, now);
    }
    let sampled = samples.len();
    if sampled == 0 {
        tracing::warn!("no station samples collected this cycle");
    }
    // The tracked-stop lane, after the rotation, within its own cap and the
    // hourly request budget (DS-127, LEG-18). Its boards ride the same
    // snapshot.
    let departures = if config.tracked_stop_poll_enabled {
        sample_tracked_stops(
            client,
            config,
            state.cadence,
            state.platform_history,
            state.request_budget,
        )
        .await
    } else {
        LanePass::default()
    };
    // Its arrivals sub-lane (DS-152), within its own budget.
    let arrivals = if config.tracked_stop_arrivals_enabled {
        sample_tracked_arrivals(client, config, state.arrivals_cadence).await
    } else {
        LanePass::default()
    };
    // Invalid CRS codes are a catalogue problem, flagged on their own
    // (`record_invalid_crs`), not an outage.
    let attempted =
        completed.saturating_sub(invalid_crs.len()) + departures.attempted + arrivals.attempted;
    let tracked = TrackedBoards {
        departures: departures.boards,
        arrivals: arrivals.boards,
    };
    let all_failed = every_request_failed(attempted, sampled, &tracked);
    let result = deliver_cycle(config, sink, samples, &tracked, now).await;
    // The failure markers go after the samples, only once they were
    // delivered, and never fail the cycle (`deliver_failures`).
    if result.is_ok() {
        deliver_failures(sink, &failures).await;
    }
    let progressed = match &result {
        Ok(delivered) => {
            rotation.advance(&polled, completed);
            for (crs, sampled_at) in delivered {
                if rotation.note_sampled(crs, *sampled_at) {
                    tracing::info!(crs = %crs, "station LDBWS had rejected as an invalid CRS sampled successfully again");
                    set_invalid_crs_gauge(crs, false);
                }
            }
            completed
        }
        // The snapshot could not be encoded: sampling the same stations
        // again would not change that, so the rotation moves on.
        Err(err) if ingest::classify_failure(err) == ingest::FailureClass::Rejected => {
            rotation.advance(&polled, completed);
            completed
        }
        Err(_) => {
            rotation.hold(&ordered);
            0
        }
    };
    let stalest = rotation.stalest_age(&ordered, now);
    record_cycle_metrics(ordered.len(), completed, sampled, stalest);
    record_stalest_station(rotation, &ordered, now);
    record_rotation_progress(rotation, polled.len(), progressed, stalest, now);
    result?;
    // Nothing fetched although requests were made: an upstream outage (or
    // a bad key) must fail the cycle, not report success. A cycle with
    // nothing to fetch (an empty list, or a budget that allowed nothing)
    // is still a success.
    anyhow::ensure!(
        !all_failed,
        "every LDBWS request this cycle failed ({attempted} attempted); see the errors above"
    );
    Ok(())
}

/// Whether a cycle made LDBWS requests and every one of them failed: no
/// station sample and no tracked-stop board from `attempted` requests.
fn every_request_failed(attempted: usize, sampled: usize, tracked: &TrackedBoards) -> bool {
    attempted > 0 && sampled == 0 && tracked.is_empty()
}

/// Delivers one cycle's `samples` through `sink` and returns what was
/// delivered (each station with when it was sampled). A failed XADD fails
/// the cycle transiently, `Rotation::hold` keeps the next cycle on the same
/// stations, and the producer's latest-only buffer holds the undelivered
/// snapshot, which the next cycle's supersedes; an empty cycle sends
/// nothing.
async fn deliver_cycle(
    config: &Config,
    sink: &SampleSink,
    samples: Vec<StationSample>,
    tracked: &TrackedBoards,
    now: std::time::Instant,
) -> anyhow::Result<Vec<(String, std::time::Instant)>> {
    if samples.is_empty() && tracked.is_empty() {
        return Ok(Vec::new());
    }
    let delivered: Vec<(String, std::time::Instant)> = samples
        .iter()
        .map(|sample| (sample.crs.clone(), now))
        .collect();
    sink.deliver(
        &samples,
        tracked,
        common::poller_loop::post_retry_budget(Duration::from_secs(config.poll_interval_secs)),
    )
    .await
    .map(|()| delivered)
}

/// How long a cycle waits for the failure markers' XADD. Short: they are
/// advisory, and a cycle must not wait on Redis for them.
const FAILURES_DELIVERY_BUDGET: Duration = Duration::from_secs(5);

/// Sends this cycle's station fetch failures as their own snapshot, after
/// the samples were delivered (so they can neither supersede a held samples
/// snapshot nor reorder ahead of it). A failure to send is logged and
/// dropped: the station is simply unlabelled this cycle and, still failing,
/// labelled by a later one.
async fn deliver_failures(sink: &SampleSink, failures: &[StationSampleFailure]) {
    if failures.is_empty() {
        return;
    }
    match sink
        .deliver_failures(failures, FAILURES_DELIVERY_BUDGET)
        .await
    {
        Ok(()) => gaps::record_emitted(failures.iter().map(|failure| failure.reason)),
        Err(err) => tracing::warn!(
            error = ?err,
            failed_stations = failures.len(),
            "could not send the station fetch failure markers; dropping them"
        ),
    }
}

/// The stations to sample this cycle: the current list or, while Postgres
/// cannot serve one, the last list fetched. A fresh process has no last
/// list, so it waits for one (retrying with `wait`, beating `progress`)
/// before it can sample anything.
async fn station_list(
    config: &Config,
    cached: &mut Option<Vec<String>>,
    wait: &ingest::ApiWait,
    progress: Option<&ds_runtime::progress::Progress>,
) -> anyhow::Result<Vec<String>> {
    let started = tokio::time::Instant::now();
    let mut failures: u32 = 0;
    loop {
        let err = match fetch_sample_stations(config).await {
            Ok(stations) => {
                let stations = well_formed_stations(stations);
                tracing::info!(count = stations.len(), "fetched station list to sample");
                *cached = Some(stations.clone());
                return Ok(stations);
            }
            Err(err) => err,
        };
        if let Some(stations) = cached {
            tracing::warn!(
                error = ?err,
                count = stations.len(),
                "could not fetch the station list; sampling the last one fetched"
            );
            return Ok(stations.clone());
        }
        let delay = wait.backoff.delay(failures);
        if started.elapsed() + delay > wait.max_wait {
            return Err(err.context("no station list to sample: none fetched yet"));
        }
        tracing::warn!(
            error = ?err,
            attempt = failures + 1,
            retry_in_secs = delay.as_secs(),
            "no station list fetched yet; waiting for one"
        );
        if let Some(progress) = progress {
            progress.beat();
        }
        tokio::time::sleep(delay).await;
        failures = failures.saturating_add(1);
    }
}

/// SVC-04's per-cycle gauges: how many stations there are, how many the
/// cycle got through (attempted to completion) and sampled successfully,
/// and how long ago the least recently sampled station was sampled -- the
/// number to alert on if the rotation ever stops reaching part of the list.
#[expect(
    clippy::cast_precision_loss,
    reason = "metric gauges take f64, and these counts and timestamps stay far below 2^52"
)]
fn record_cycle_metrics(total: usize, completed: usize, sampled: usize, stalest: Duration) {
    metrics::gauge!(ds_runtime::metrics::metric_name("ldbws_stations_total")).set(total as f64);
    metrics::gauge!(ds_runtime::metrics::metric_name(
        "ldbws_stations_attempted_per_cycle"
    ))
    .set(completed as f64);
    metrics::gauge!(ds_runtime::metrics::metric_name(
        "ldbws_stations_sampled_per_cycle"
    ))
    .set(sampled as f64);
    metrics::gauge!(ds_runtime::metrics::metric_name(
        "ldbws_stalest_station_age_seconds"
    ))
    .set(stalest.as_secs_f64());
}

/// A station is only named in `ldbws_stalest_station_info` once unsampled
/// this long: a healthy rotation keeps every age within a few minutes, and
/// naming whichever station is momentarily oldest would leave a 0 series
/// behind for most of the list.
const STALEST_INFO_MIN_AGE: Duration = Duration::from_secs(300);

/// `ldbws_stalest_station_info{crs}`: 1 for the station behind
/// `ldbws_stalest_station_age_seconds` while it has gone unsampled for
/// [`STALEST_INFO_MIN_AGE`], so an alert on the age can say which station.
/// At most one series is 1; the one it moved off (or the station
/// recovering) is set to 0, so only stations that were ever the stalest
/// get a series, a handful rather than the ~560 sampled. The `crs` label is
/// an exception to this crate's no-per-station-labels rule for that reason
/// (see also `set_invalid_crs_gauge`).
fn record_stalest_station(rotation: &mut Rotation, stations: &[String], now: std::time::Instant) {
    let stalest = rotation
        .stalest_station(stations, now)
        .filter(|(_, age)| *age >= STALEST_INFO_MIN_AGE)
        .map(|(crs, _)| crs);
    if let Some(previous) = rotation.flag_stalest(stalest) {
        set_stalest_info_gauge(&previous, false);
    }
    if let Some(crs) = stalest {
        set_stalest_info_gauge(crs, true);
    }
}

fn set_stalest_info_gauge(crs: &str, stalest: bool) {
    metrics::gauge!(
        ds_runtime::metrics::metric_name("ldbws_stalest_station_info"),
        "crs" => crs.to_string()
    )
    .set(if stalest { 1.0 } else { 0.0 });
}

/// The aggregator's [`common::STATION_SAMPLE_MAX_AGE_MINUTES`], the age at
/// which it stops using a station's sample.
const AGGREGATOR_MAX_SAMPLE_AGE: Duration =
    Duration::from_secs(60 * common::STATION_SAMPLE_MAX_AGE_MINUTES as u64);

/// Logs and exports the rotation's progress. A cycle cut short by the time
/// budget is normal (the next cycle carries on from there; see `rotation`),
/// so it is only logged at debug. Instead there is one info line per full
/// pass over the list, plus `ldbws_full_rotation_seconds` and
/// `ldbws_full_rotation_cycles`. Warnings are kept for the case that
/// matters: a pass slower than the aggregator's sample-age limit, or a
/// station not sampled for longer than that limit, so the aggregator is
/// dropping it.
fn record_rotation_progress(
    rotation: &mut Rotation,
    total: usize,
    completed: usize,
    stalest: Duration,
    now: std::time::Instant,
) {
    if let Some(full) = rotation.record_progress(total, completed, now) {
        metrics::gauge!(ds_runtime::metrics::metric_name(
            "ldbws_full_rotation_seconds"
        ))
        .set(full.duration.as_secs_f64());
        metrics::gauge!(ds_runtime::metrics::metric_name(
            "ldbws_full_rotation_cycles"
        ))
        .set(f64::from(full.cycles));
        if full.duration > AGGREGATOR_MAX_SAMPLE_AGE {
            tracing::warn!(
                stations_total = total,
                cycles = full.cycles,
                rotation_secs = full.duration.as_secs(),
                max_sample_age_secs = AGGREGATOR_MAX_SAMPLE_AGE.as_secs(),
                "a full LDBWS station rotation took longer than the aggregator's sample-age \
                 limit, so stations go stale between samples; see \
                 ldbws_stations_attempted_per_cycle"
            );
        } else {
            tracing::info!(
                stations_total = total,
                cycles = full.cycles,
                rotation_secs = full.duration.as_secs(),
                "completed a full LDBWS station rotation"
            );
        }
    }
    match rotation.note_stale(stalest > AGGREGATOR_MAX_SAMPLE_AGE) {
        Some(true) => tracing::warn!(
            stalest_age_secs = stalest.as_secs(),
            max_sample_age_secs = AGGREGATOR_MAX_SAMPLE_AGE.as_secs(),
            "an LDBWS station has gone unsampled for longer than the aggregator's sample-age \
             limit; the aggregator now ignores it (ldbws_stalest_station_age_seconds)"
        ),
        Some(false) => tracing::info!(
            stalest_age_secs = stalest.as_secs(),
            "every LDBWS station is within the aggregator's sample-age limit again"
        ),
        None => {}
    }
}

/// `ldbws_invalid_crs_station{crs}`: 1 while LDBWS rejects `crs` as an
/// invalid CRS code, 0 once it recovers or leaves the list. The `crs` label
/// is the one exception to this crate's no-per-station-labels rule (see
/// `fetch_departures`): only codes LDBWS has actually rejected ever get a
/// series, i.e. catalogue typos, a handful at most, not the ~560 sampled
/// stations.
fn set_invalid_crs_gauge(crs: &str, invalid: bool) {
    metrics::gauge!(
        ds_runtime::metrics::metric_name("ldbws_invalid_crs_station"),
        "crs" => crs.to_string()
    )
    .set(if invalid { 1.0 } else { 0.0 });
}

/// Records a station LDBWS rejected as an invalid CRS: logged (at error)
/// and flagged in `ldbws_invalid_crs_station` the first time only, so a
/// permanent catalogue typo is one log line, not one per cycle. The
/// rotation then leaves it out of the stalest-age gauge and out of the
/// cycle until its hourly re-probe.
fn record_invalid_crs(rotation: &mut Rotation, crs: &str, body: &str, now: std::time::Instant) {
    if rotation.mark_invalid(crs, now) {
        tracing::error!(
            crs = %crs,
            response = %body,
            reprobe_secs = rotation::INVALID_CRS_REPROBE.as_secs(),
            "LDBWS rejects this station as an invalid CRS code; excluding it from sampling and \
             from ldbws_stalest_station_age_seconds (re-probed hourly). Fix the lines/*.toml \
             file that lists it (cargo run -p line-catalogue-validator)"
        );
        set_invalid_crs_gauge(crs, true);
    } else {
        tracing::debug!(crs = %crs, "re-probed station is still an invalid CRS code");
    }
}

/// LEG-18: counts the station polls the hourly request budget skipped this
/// cycle (`ldbws_budget_skipped_polls_total`, labelled by which limit) and
/// logs one warning. Never called with no budget set.
fn record_budget_skip(config: &Config, total: usize, skipped: usize, limit: BudgetLimit) {
    metrics::counter!(
        ds_runtime::metrics::metric_name("ldbws_budget_skipped_polls_total"),
        "limit" => limit.as_str()
    )
    .increment(skipped as u64);
    tracing::warn!(
        stations_total = total,
        stations_skipped = skipped,
        limit = limit.as_str(),
        hourly_request_budget = config.hourly_request_budget,
        "LDBWS hourly request budget reached; skipping the rest of this cycle's \
         stations (the next cycle starts with them)"
    );
}

/// What one budgeted sampling pass produced.
#[derive(Debug)]
struct CycleSampling {
    samples: Vec<StationSample>,
    /// Stations attempted to completion, successfully or not, before the
    /// budget ran out -- the first `completed` of the list passed in.
    completed: usize,
    /// Stations not polled this cycle because the hourly request budget
    /// (LEG-18, off by default) refused them, and which limit did. Always
    /// `None` with no budget set.
    skipped_for_budget: Option<(usize, BudgetLimit)>,
    /// Stations LDBWS answered "Invalid crs code supplied" for, with the
    /// response body -- a permanent error, handled apart from the
    /// transient failures that are just logged and retried next time.
    invalid_crs: Vec<(String, String)>,
    /// Stations whose fetch failed this cycle (other than as an invalid
    /// CRS), each with the reason word, to send as failure markers instead
    /// of skipping them silently.
    failures: Vec<StationSampleFailure>,
    /// The time budget ran out before every station was attempted. The
    /// normal case in production: the next cycle carries on from here.
    cut_short: bool,
}

/// Samples every station in `stations`, but never for longer than
/// `budget` in total: if the per-station loop (see `sample_all_stations`)
/// hasn't finished within `budget`, it's aborted in place and whatever
/// samples were already collected are returned as-is, with `cut_short`
/// set. This is [`sample_stations_until`] with a `budget`-long sleep as its
/// cut-off.
///
/// `request_budget` is the separate, optional hourly request budget: when
/// it refuses a station, the rest of the list is skipped for this cycle
/// and reported in `skipped_for_budget` (see `record_budget_skip`).
async fn sample_stations_within_budget(
    client: &Client,
    config: &Config,
    platform_history: &mut PlatformHistory,
    request_budget: &mut RequestBudget,
    stations: &[String],
    budget: Duration,
) -> CycleSampling {
    sample_stations_until(
        client,
        config,
        platform_history,
        request_budget,
        stations,
        tokio::time::sleep(budget),
    )
    .await
}

/// Samples `stations` in order until every one has been attempted or
/// `cutoff` resolves, whichever comes first. Production passes a
/// `CYCLE_TIME_BUDGET` sleep (through [`sample_stations_within_budget`]).
/// Tests pass a cut-off they fire themselves, so how many stations a cut
/// cycle completed does not depend on wall-clock timing or machine load.
///
/// `cutoff` is polled first (`biased`): once it is ready the loop stops
/// there, even if a station's response arrived at the same moment.
async fn sample_stations_until(
    client: &Client,
    config: &Config,
    platform_history: &mut PlatformHistory,
    request_budget: &mut RequestBudget,
    stations: &[String],
    cutoff: impl Future<Output = ()>,
) -> CycleSampling {
    let mut sampling = CycleSampling {
        samples: Vec::with_capacity(stations.len()),
        completed: 0,
        skipped_for_budget: None,
        invalid_crs: Vec::new(),
        failures: Vec::new(),
        cut_short: false,
    };
    sampling.cut_short = {
        let work = sample_all_stations(
            client,
            config,
            platform_history,
            request_budget,
            stations,
            &mut sampling,
        );
        tokio::select! {
            biased;
            () = cutoff => true,
            () = work => false,
        }
    };

    if sampling.cut_short {
        // Debug, not warn: this is every production cycle (~255 of 560
        // stations fit the budget) and the rotation is designed around it.
        // `record_rotation_progress` reports per full pass instead.
        tracing::debug!(
            stations_total = stations.len(),
            stations_completed = sampling.completed,
            stations_sampled = sampling.samples.len(),
            "per-cycle station-sampling time budget reached; the next cycle starts where \
             this one stopped"
        );
    }

    sampling
}

/// The per-station loop itself, extracted so `sample_stations_until` can
/// race it against its cut-off -- when the cut-off fires, this
/// future (and its local state) is dropped mid-iteration, but every sample
/// already pushed into the caller-owned `samples` accumulator before that
/// point survives, since it's a `&mut` borrow of state the caller owns,
/// not state local to this future. The same goes for `skipped_for_budget`,
/// set just before the loop stops early for the request budget, and for
/// `invalid_crs`.
async fn sample_all_stations(
    client: &Client,
    config: &Config,
    platform_history: &mut PlatformHistory,
    request_budget: &mut RequestBudget,
    stations: &[String],
    out: &mut CycleSampling,
) {
    for (index, crs) in stations.iter().enumerate() {
        if let Err(limit) = request_budget.check(std::time::Instant::now()) {
            out.skipped_for_budget = Some((stations.len() - index, limit));
            return;
        }
        match fetch_departures(client, config, request_budget, crs).await {
            Ok(FetchedBoard {
                mut departures,
                truncated_to,
            }) => {
                platform_history.apply(crs, &mut departures, std::time::Instant::now());
                out.samples.push(StationSample {
                    crs: crs.clone(),
                    polled_at: Utc::now(),
                    departures,
                    truncated_to,
                });
            }
            Err(err) => match err.downcast::<InvalidCrs>() {
                // Logged once per station by `record_invalid_crs`, not
                // here every cycle.
                Ok(invalid) => out.invalid_crs.push((crs.clone(), invalid.body)),
                Err(err) => {
                    let reason = gaps::classify(&err);
                    tracing::error!(
                        crs = %crs,
                        error = ?err,
                        reason = reason.as_str(),
                        "failed to sample station; sending a failure marker"
                    );
                    out.failures.push(StationSampleFailure {
                        crs: crs.clone(),
                        failed_at: Utc::now(),
                        reason,
                    });
                }
            },
        }
        out.completed += 1;
    }
}

/// `ldbws_tracked_stop_polls_total{outcome}`: tracked-stop board requests,
/// `ok` or `error`.
const TRACKED_STOP_POLLS_METRIC: &str = "ldbws_tracked_stop_polls_total";
/// `ldbws_tracked_stop_skipped_total{current}`: stops due a poll that the
/// lane's per-cycle cap or time budget, or the hourly request budget, left for
/// a later cycle. `current` is `true` for the stops of current journeys and
/// `false` for those only an earlier version of a journey has (DS-1406).
const TRACKED_STOP_SKIPPED_METRIC: &str = "ldbws_tracked_stop_skipped_total";
/// `ldbws_tracked_stop_targets{current}`: tracked stops within the lane's
/// horizon at the last cycle.
const TRACKED_STOP_TARGETS_METRIC: &str = "ldbws_tracked_stop_targets";

/// Adds the stops a lane left for a later cycle to `metric`, by `current`.
fn count_skipped_stops(metric: &str, skipped: &[&TrackedStopTarget]) {
    for (current, stops) in tracked_stops::count_by_current(skipped.iter().copied()) {
        metrics::counter!(ds_runtime::metrics::metric_name(metric), "current" => current)
            .increment(u64::from(stops));
    }
}

/// Sets `metric` to the number of `targets`, by `current`.
fn set_target_stops(metric: &str, targets: &[TrackedStopTarget]) {
    for (current, stops) in tracked_stops::count_by_current(targets) {
        metrics::gauge!(ds_runtime::metrics::metric_name(metric), "current" => current)
            .set(f64::from(stops));
    }
}

/// Every tracked-stop series at 0, so `rate()` works before the first poll.
fn register_tracked_stop_metrics() {
    gaps::register_metrics();
    for outcome in ["ok", "error"] {
        metrics::counter!(
            ds_runtime::metrics::metric_name(TRACKED_STOP_POLLS_METRIC),
            "outcome" => outcome
        )
        .increment(0);
    }
    count_skipped_stops(TRACKED_STOP_SKIPPED_METRIC, &[]);
    set_target_stops(TRACKED_STOP_TARGETS_METRIC, &[]);
    for outcome in ["ok", "error"] {
        metrics::counter!(
            ds_runtime::metrics::metric_name(TRACKED_STOP_ARRIVAL_POLLS_METRIC),
            "outcome" => outcome
        )
        .increment(0);
    }
    count_skipped_stops(TRACKED_STOP_ARRIVAL_SKIPPED_METRIC, &[]);
    set_target_stops(TRACKED_STOP_ARRIVAL_TARGETS_METRIC, &[]);
}

/// The tracked-stop lane (`tracked_stops.rs`): reads the stops in the
/// horizon, then polls the ones due, current journeys first and then soonest
/// first, up to the per-cycle cap and [`tracked_stops::LANE_TIME_BUDGET`],
/// each request charged to the hourly request budget (LEG-18,
/// [`RequestBudget::try_acquire_hourly`]). A failed read or request is
/// logged and skipped; the lane alone never fails the cycle (`poll_once` fails one in which every request failed).
async fn sample_tracked_stops(
    client: &Client,
    config: &Config,
    cadence: &mut Cadence,
    platform_history: &mut PlatformHistory,
    request_budget: &mut RequestBudget,
) -> LanePass<TrackedStopBoard> {
    let Some(direct) = &config.reads.direct else {
        return LanePass::default();
    };
    let now = Utc::now();
    let targets = match ds_store::reads::tracked_stop_targets::tracked_stop_targets(
        &direct.pool,
        now,
        tracked_stops::BEHIND,
        tracked_stops::HORIZON,
    )
    .await
    {
        Ok(targets) => targets,
        Err(err) => {
            tracing::warn!(error = ?err, "could not read the tracked stops; skipping the lane");
            return LanePass::default();
        }
    };
    set_target_stops(TRACKED_STOP_TARGETS_METRIC, &targets);
    cadence.prune(now);
    let due = cadence.due(&targets, now);
    let pass = poll_tracked_stops(
        client,
        config,
        &due,
        cadence,
        platform_history,
        request_budget,
    )
    .await;
    count_skipped_stops(
        TRACKED_STOP_SKIPPED_METRIC,
        due.get(pass.attempted..).unwrap_or_default(),
    );
    pass
}

/// What one pass of a tracked-stop lane produced.
#[derive(Debug)]
struct LanePass<T> {
    boards: Vec<T>,
    /// Requests made, successful or not.
    attempted: usize,
}

impl<T> Default for LanePass<T> {
    fn default() -> Self {
        Self {
            boards: Vec::new(),
            attempted: 0,
        }
    }
}

/// Polls the `due` tracked stops in order, up to the lane's per-cycle cap
/// and time budget, and while the hourly request budget allows: once it
/// refuses, the rest wait for a later cycle (logged once).
async fn poll_tracked_stops(
    client: &Client,
    config: &Config,
    due: &[&TrackedStopTarget],
    cadence: &mut Cadence,
    platform_history: &mut PlatformHistory,
    request_budget: &mut RequestBudget,
) -> LanePass<TrackedStopBoard> {
    let cap = usize::try_from(config.tracked_stop_max_requests_per_cycle).unwrap_or(usize::MAX);
    let mut boards = Vec::new();
    let mut attempted = 0usize;
    let mut refused = None;
    {
        let work = async {
            for target in due.iter().take(cap) {
                if let Err(limit) = request_budget.try_acquire_hourly(std::time::Instant::now()) {
                    refused = Some(limit);
                    break;
                }
                attempted += 1;
                let (offset, window) = tracked_stops::window(target.departs_at, Utc::now());
                match fetch_board_window(client, config, &target.crs, offset, window).await {
                    Ok(mut departures) => {
                        platform_history.apply(
                            &target.crs,
                            &mut departures,
                            std::time::Instant::now(),
                        );
                        let polled_at = Utc::now();
                        cadence.polled(target, polled_at);
                        boards.push(TrackedStopBoard {
                            train_uid: target.train_uid.clone(),
                            service_date: target.service_date,
                            crs: target.crs.clone(),
                            polled_at,
                            departures,
                        });
                        metrics::counter!(
                            ds_runtime::metrics::metric_name(TRACKED_STOP_POLLS_METRIC),
                            "outcome" => "ok"
                        )
                        .increment(1);
                    }
                    Err(err) => {
                        // Paced like a success, so one bad stop cannot take
                        // the whole cap every cycle.
                        cadence.polled(target, Utc::now());
                        tracing::warn!(crs = %target.crs, error = ?err, "tracked-stop board poll failed");
                        metrics::counter!(
                            ds_runtime::metrics::metric_name(TRACKED_STOP_POLLS_METRIC),
                            "outcome" => "error"
                        )
                        .increment(1);
                    }
                }
            }
        };
        tokio::select! {
            biased;
            () = tokio::time::sleep(tracked_stops::departures_time_budget(config.tracked_stop_arrivals_enabled)) => {
                tracing::debug!("tracked-stop lane time budget reached");
            }
            () = work => {}
        }
    }
    if let Some(limit) = refused {
        tracing::warn!(
            stops_due = due.len(),
            stops_polled = attempted,
            limit = limit.as_str(),
            hourly_request_budget = config.hourly_request_budget,
            "LDBWS hourly request budget reached; the remaining tracked stops wait for a \
             later cycle"
        );
    }
    LanePass { boards, attempted }
}

/// `ldbws_tracked_stop_arrival_polls_total{outcome}`: arrival board
/// requests of the arrivals sub-lane (DS-152), `ok` or `error`.
const TRACKED_STOP_ARRIVAL_POLLS_METRIC: &str = "ldbws_tracked_stop_arrival_polls_total";
/// `ldbws_tracked_stop_arrival_skipped_total{current}`: alighting stops
/// due a poll that the sub-lane's cap or time budget left for the next cycle.
const TRACKED_STOP_ARRIVAL_SKIPPED_METRIC: &str = "ldbws_tracked_stop_arrival_skipped_total";
/// `ldbws_tracked_stop_arrival_targets{current}`: alighting stops within the
/// horizon at the last cycle.
const TRACKED_STOP_ARRIVAL_TARGETS_METRIC: &str = "ldbws_tracked_stop_arrival_targets";

/// The arrivals sub-lane (`tracked_stops.rs`, DS-152): reads the alighting
/// stops in the horizon, then polls the arrivals product for the ones due,
/// current journeys first and then soonest arrival first, up to its own cap and
/// [`tracked_stops::ARRIVALS_TIME_BUDGET`]. A failed read or request is
/// logged and skipped; the sub-lane alone never fails the cycle. Not charged
/// to the hourly request budget: that caps `GetDepBoardWithDetails`, and
/// the arrivals product is a separate RDM subscription with its own key.
async fn sample_tracked_arrivals(
    client: &Client,
    config: &Config,
    cadence: &mut Cadence,
) -> LanePass<TrackedStopArrivalBoard> {
    let (Some(direct), Some(url), Some(key)) = (
        &config.reads.direct,
        config.ldbws_arrivals_url.as_deref(),
        config.ldbws_arrivals_consumer_key.as_ref(),
    ) else {
        return LanePass::default();
    };
    let now = Utc::now();
    let targets = match ds_store::reads::tracked_stop_arrival_targets::tracked_stop_arrival_targets(
        &direct.pool,
        now,
        tracked_stops::BEHIND,
        tracked_stops::HORIZON,
    )
    .await
    {
        Ok(targets) => targets,
        Err(err) => {
            tracing::warn!(error = ?err, "could not read the tracked alighting stops; skipping the arrivals lane");
            return LanePass::default();
        }
    };
    let targets: Vec<_> = targets
        .iter()
        .map(tracked_stops::arrival_as_target)
        .collect();
    set_target_stops(TRACKED_STOP_ARRIVAL_TARGETS_METRIC, &targets);
    cadence.prune(now);
    let due = cadence.due(&targets, now);
    let cap =
        usize::try_from(config.tracked_stop_arrivals_max_requests_per_cycle).unwrap_or(usize::MAX);
    let mut boards = Vec::new();
    let mut attempted = 0usize;
    {
        let work = async {
            for target in due.iter().take(cap) {
                attempted += 1;
                let (offset, window) = tracked_stops::window(target.departs_at, Utc::now());
                let request = ArrivalsRequest {
                    url,
                    key: key.expose(),
                    num_rows: config.num_rows,
                };
                match fetch_arrivals_window(client, &request, &target.crs, offset, window).await {
                    Ok(arrivals) => {
                        let polled_at = Utc::now();
                        cadence.polled(target, polled_at);
                        boards.push(TrackedStopArrivalBoard {
                            train_uid: target.train_uid.clone(),
                            service_date: target.service_date,
                            crs: target.crs.clone(),
                            polled_at,
                            arrivals,
                        });
                        metrics::counter!(
                            ds_runtime::metrics::metric_name(TRACKED_STOP_ARRIVAL_POLLS_METRIC),
                            "outcome" => "ok"
                        )
                        .increment(1);
                    }
                    Err(err) => {
                        // Paced like a success, so one bad stop cannot take
                        // the whole cap every cycle.
                        cadence.polled(target, Utc::now());
                        tracing::warn!(crs = %target.crs, error = ?err, "tracked-stop arrival board poll failed");
                        metrics::counter!(
                            ds_runtime::metrics::metric_name(TRACKED_STOP_ARRIVAL_POLLS_METRIC),
                            "outcome" => "error"
                        )
                        .increment(1);
                    }
                }
            }
        };
        tokio::select! {
            biased;
            () = tokio::time::sleep(tracked_stops::ARRIVALS_TIME_BUDGET) => {
                tracing::debug!("tracked-stop arrivals lane time budget reached");
            }
            () = work => {}
        }
    }
    count_skipped_stops(
        TRACKED_STOP_ARRIVAL_SKIPPED_METRIC,
        due.get(attempted..).unwrap_or_default(),
    );
    LanePass { boards, attempted }
}

/// Where and how to ask the arrivals product (DS-152): the Secret's `url`
/// and consumer key, and the departure boards' `numRows`.
struct ArrivalsRequest<'a> {
    url: &'a str,
    key: &'a str,
    num_rows: u32,
}

/// One `GetArrBoardWithDetails` call for a window of `crs`'s arrival board
/// (`timeOffset`/`timeWindow` in minutes from now), authenticated with the
/// arrivals product's consumer key as `x-apikey`. One attempt: a failed
/// stop is polled again next time.
async fn fetch_arrivals_window(
    client: &Client,
    request: &ArrivalsRequest<'_>,
    crs: &str,
    time_offset: i64,
    time_window: i64,
) -> anyhow::Result<Vec<StationArrival>> {
    let url = tracked_stops::arrivals_url(request.url, crs);
    let separator = if url.contains('?') { '&' } else { '?' };
    let url = format!(
        "{url}{separator}numRows={}&timeOffset={time_offset}&timeWindow={time_window}",
        request.num_rows
    );
    let response = client
        .get(&url)
        .header(RDM_AUTH_HEADER_NAME, request.key)
        .send()
        .await?;
    let status = response.status();
    if !status.is_success() {
        let body = poller_http::error_body(response).await;
        anyhow::bail!("LDBWS arrival board for {crs} failed: {status} {body}");
    }
    schema::parse_arrivals(&poller_http::read_capped_text(response, MAX_BODY_BYTES, "ldbws").await?)
}

/// One `GetDepBoardWithDetails` call for a window of `crs`'s board:
/// `timeOffset` and `timeWindow` in minutes from now (the tracked-stop
/// lane). One attempt, no `numRows` fallback: the window is narrow, and a
/// failed stop is simply polled again next time.
async fn fetch_board_window(
    client: &Client,
    config: &Config,
    crs: &str,
    time_offset: i64,
    time_window: i64,
) -> anyhow::Result<Vec<StationDeparture>> {
    let url = format!(
        "{}/GetDepBoardWithDetails/{crs}?numRows={}&timeOffset={time_offset}&timeWindow={time_window}",
        config.ldbws_base_url, config.num_rows
    );
    let response = client
        .get(&url)
        .header(RDM_AUTH_HEADER_NAME, config.rdm_api_key.expose())
        .send()
        .await?;
    let status = response.status();
    if !status.is_success() {
        let body = poller_http::error_body(response).await;
        anyhow::bail!("LDBWS window board for {crs} failed: {status} {body}");
    }
    schema::parse_departures(
        &poller_http::read_capped_text(response, MAX_BODY_BYTES, "ldbws").await?,
    )
}

/// The deduplicated CRS list to sample, computed from the line catalogue
/// and Postgres (`sample_source`, plan 4.5), with the LEG-18 knobs.
async fn fetch_sample_stations(config: &Config) -> anyhow::Result<Vec<String>> {
    let Some(direct) = &config.reads.direct else {
        anyhow::bail!("the sample-station source is not connected");
    };
    direct
        .select(sample_source::selection(
            config.sample_pinned_lines_only,
            config.sample_max_stations,
        ))
        .await
}

/// Keeps only stations that are exactly three ASCII letters (uppercased,
/// first occurrence kept), warning about and skipping anything else.
///
/// Defence in depth for M3 (2026-09-26 review): each station is spliced
/// into a `GetDepBoardWithDetails/{crs}` URL path sent with the org's RDM
/// key. `api` validates custom-line stations at write time, but this
/// poller should not depend on that: a row
/// written before the validation existed, or any future bug upstream,
/// must not be able to put `/`, `?` or other URL-structuring characters
/// into that path.
fn well_formed_stations(stations: Vec<String>) -> Vec<String> {
    let mut seen = std::collections::HashSet::with_capacity(stations.len());
    stations
        .into_iter()
        .filter_map(|crs| {
            if crs.len() == 3 && crs.bytes().all(|b| b.is_ascii_alphabetic()) {
                Some(crs.to_ascii_uppercase())
            } else {
                tracing::warn!(crs = ?crs, "skipping sample station that is not a 3-letter CRS code");
                None
            }
        })
        .filter(|crs| seen.insert(crs.clone()))
        .collect()
}

/// The two ways a single `GetDepBoardWithDetails` attempt can fail:
/// `Status` (a non-2xx response, with its body already drained) is the one
/// `fetch_departures`'s retry loop inspects and can act on; `Other` covers
/// everything else (connection errors, timeouts, body-read failures) and is
/// always propagated immediately -- a smaller `numRows` has no bearing on
/// either.
enum FetchError {
    Status(StatusCode, String),
    Other(anyhow::Error),
}

impl From<reqwest::Error> for FetchError {
    fn from(err: reqwest::Error) -> Self {
        FetchError::Other(err.into())
    }
}

impl From<poller_http::ReadError> for FetchError {
    fn from(err: poller_http::ReadError) -> Self {
        FetchError::Other(err.into())
    }
}

/// LDBWS's answer for a CRS code it does not know, e.g. a catalogue typo.
/// Seen in production (2026-09-28, "ANV") as
/// `400 Bad Request {"Message":"Invalid crs code supplied"}`, returned on
/// every request, so it is a permanent per-station error rather than a
/// failure worth retrying.
#[derive(Debug)]
struct InvalidCrs {
    crs: String,
    body: String,
}

impl std::fmt::Display for InvalidCrs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "LDBWS rejected {} as an invalid CRS code: {}",
            self.crs, self.body
        )
    }
}

impl std::error::Error for InvalidCrs {}

/// Whether a failed response is LDBWS's invalid-CRS answer. Matches the
/// status and the message text (case-insensitively, anywhere in the body,
/// so a change of JSON wrapping does not break it); any other 400 stays an
/// ordinary failure.
fn is_invalid_crs_response(status: StatusCode, body: &str) -> bool {
    status == StatusCode::BAD_REQUEST && body.to_ascii_lowercase().contains("invalid crs code")
}

/// Steps a `numRows` value down for a retry after a 500 from RDM, per the
/// repo owner's own empirical finding that a smaller `numRows` succeeds
/// where the default fails for a busy terminus (see this module's docs).
/// Halves down to (and stops at) 1 rather than jumping straight to some
/// fixed small number, since exactly how much headroom a given station
/// needs under load is the unknown this is probing for -- and per
/// docs/superpowers/specs/2026-08-31-sample-data-availability-design.md's
/// Correction 1, the aggregator only needs `min_sample_size` (default 3)
/// *relevant* departures pooled across a line's whole `sample_stations`
/// list to report anything at all, so even a heavily-reduced `numRows` at
/// one busy station is far from useless. Returns `None` once `current` is
/// already at the floor (1) -- nothing smaller left to try.
fn numrows_step_down(current: u32) -> Option<u32> {
    if current <= 1 {
        None
    } else {
        Some((current / 2).max(1))
    }
}

/// Worth retrying with a smaller `numRows`: a 5xx is exactly the failure
/// mode reported (`GetDepBoardWithDetails` failing at `numRows=10` for a
/// busy terminus like PAD but succeeding at a smaller value) -- consistent
/// with some internal RDM limit (response size or generation time) that
/// scales with `numRows` x station busyness. A 4xx is a different class of
/// problem entirely (bad API key, bad CRS, an RDM auth change) that a
/// smaller `numRows` will never fix -- retrying it would just mask a real
/// misconfiguration behind repeated, pointless requests. 429 is
/// deliberately excluded too: it's a quota/rate problem, not a
/// payload-size-or-generation-time one, and there is no evidence from the
/// reported symptom that a smaller `numRows` buys anything against it.
fn should_retry_with_smaller_rows(status: StatusCode) -> bool {
    status.is_server_error()
}

/// One `GetDepBoardWithDetails` call for a single station at a specific
/// `num_rows`, with no retry logic of its own -- `fetch_departures` owns
/// the retry loop so it can vary `num_rows` between attempts.
async fn fetch_departures_once(
    client: &Client,
    config: &Config,
    crs: &str,
    num_rows: u32,
) -> Result<String, FetchError> {
    let url = format!(
        "{}/GetDepBoardWithDetails/{crs}?numRows={num_rows}",
        config.ldbws_base_url
    );

    let response = client
        .get(&url)
        .header(RDM_AUTH_HEADER_NAME, config.rdm_api_key.expose())
        .send()
        .await?;

    let status = response.status();
    if !status.is_success() {
        let body = poller_http::error_body(response).await;
        return Err(FetchError::Status(status, body));
    }

    Ok(poller_http::read_capped_text(response, MAX_BODY_BYTES, "ldbws").await?)
}

/// One station's board as fetched: its departures, and the `numRows` it was
/// cut at when it reached that cap (`gaps::truncated_to`).
#[derive(Debug)]
struct FetchedBoard {
    departures: Vec<StationDeparture>,
    truncated_to: Option<u16>,
}

/// Samples a single station, retrying a 500 with progressively smaller
/// `numRows` values (see `numrows_step_down`) before giving up for this
/// cycle -- the evidence-backed fix for the reported "failed to sample
/// station; skipping crs=PAD" symptom at busy termini during rush hour. A
/// non-5xx failure (bad key, bad CRS, a network error) is never retried,
/// so a genuinely different failure class can't be masked or hammered by
/// this loop. See `docs/superpowers/specs/2026-07-06-ldbws-sampler-poller-design.md`.
///
/// Every attempt, fallback retries included, uses up one request from
/// `request_budget`; a retry the budget refuses ends the station's attempts
/// for this cycle with an error instead.
async fn fetch_departures(
    client: &Client,
    config: &Config,
    request_budget: &mut RequestBudget,
    crs: &str,
) -> anyhow::Result<FetchedBoard> {
    let mut num_rows = config.num_rows;
    let mut attempt = 1;
    let mut fell_back = false;

    loop {
        if let Err(limit) = request_budget.try_acquire(std::time::Instant::now()) {
            anyhow::bail!(
                "LDBWS fetch for {crs} stopped before attempt {attempt} (numRows={num_rows}): \
                 the hourly request budget's {} limit was reached",
                limit.as_str()
            );
        }
        match fetch_departures_once(client, config, crs, num_rows).await {
            Ok(body) => {
                if fell_back {
                    tracing::warn!(
                        crs = %crs,
                        num_rows,
                        attempt,
                        "sampled station after falling back to a smaller numRows"
                    );
                    // No `crs` label here -- deliberately, per
                    // docs/superpowers/specs/2026-08-29-metrics-design.md's
                    // own "Per-line / per-station cardinality metrics" non-
                    // goal, which names "ldbws sample results by station" as
                    // explicitly deferred: this poller samples one station
                    // per line across a catalogue of 50-100+ lines, and
                    // labeling a metric by CRS is exactly the unbounded-
                    // cardinality trap that doc already rejected for v1.
                    // `crs` still appears on the structured log line above
                    // -- logs don't carry the same per-series cardinality
                    // cost a Prometheus label does.
                    metrics::counter!(
                        ds_runtime::metrics::metric_name("ldbws_numrows_fallback_total"),
                        "outcome" => "recovered"
                    )
                    .increment(1);
                }
                let board = schema::parse_board(&body)?;
                return Ok(FetchedBoard {
                    truncated_to: gaps::truncated_to(
                        config.num_rows,
                        num_rows,
                        board.service_count,
                    ),
                    departures: board.departures,
                });
            }
            Err(FetchError::Other(err)) => return Err(err),
            Err(FetchError::Status(status, body)) if is_invalid_crs_response(status, &body) => {
                return Err(InvalidCrs {
                    crs: crs.to_string(),
                    body,
                }
                .into());
            }
            Err(FetchError::Status(status, body)) => {
                let next_num_rows =
                    if attempt < MAX_NUMROWS_ATTEMPTS && should_retry_with_smaller_rows(status) {
                        numrows_step_down(num_rows)
                    } else {
                        None
                    };

                let Some(next_num_rows) = next_num_rows else {
                    if fell_back {
                        metrics::counter!(
                            ds_runtime::metrics::metric_name("ldbws_numrows_fallback_total"),
                            "outcome" => "exhausted"
                        )
                        .increment(1);
                    }
                    return Err(gaps::FetchFailure {
                        reason: gaps::classify_status(status),
                        message: format!(
                            "LDBWS fetch failed for {crs} after {attempt} attempt(s), last numRows={num_rows}: {status} {body}"
                        ),
                    }
                    .into());
                };

                tracing::warn!(
                    crs = %crs,
                    %status,
                    from_num_rows = num_rows,
                    to_num_rows = next_num_rows,
                    "GetDepBoardWithDetails failed; retrying with a smaller numRows"
                );
                fell_back = true;
                num_rows = next_num_rows;
                attempt += 1;
                tokio::time::sleep(NUMROWS_RETRY_DELAY).await;
            }
        }
    }
}

#[cfg(test)]
mod well_formed_station_tests {
    use super::well_formed_stations;

    #[test]
    fn keeps_three_letter_codes_and_skips_everything_else() {
        let input = [
            "WOK", "wok", " CLJ", "WA/", "WA", "WATX", "W?T", "\u{c4}BC", "", "clj", "PAD",
        ]
        .map(String::from)
        .to_vec();
        assert_eq!(well_formed_stations(input), vec!["WOK", "CLJ", "PAD"]);
    }
}

#[cfg(test)]
mod tests {
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    #[test]
    fn numrows_halves_down_to_and_stops_at_one() {
        assert_eq!(numrows_step_down(10), Some(5));
        assert_eq!(numrows_step_down(5), Some(2));
        assert_eq!(numrows_step_down(2), Some(1));
        assert_eq!(numrows_step_down(1), None);
        // Odd, non-default configured values still land on the floor.
        assert_eq!(numrows_step_down(3), Some(1));
    }

    #[test]
    fn only_server_errors_trigger_a_numrows_retry() {
        assert!(should_retry_with_smaller_rows(
            StatusCode::INTERNAL_SERVER_ERROR
        ));
        assert!(should_retry_with_smaller_rows(StatusCode::BAD_GATEWAY));
        assert!(should_retry_with_smaller_rows(
            StatusCode::SERVICE_UNAVAILABLE
        ));
    }

    #[test]
    fn a_different_class_of_failure_is_never_retried() {
        // A bad API key, a bad CRS, or upstream rate-limiting are not going
        // to be fixed by asking for fewer rows -- retrying them would just
        // mask a real problem (or, for 429, burn quota for nothing).
        assert!(!should_retry_with_smaller_rows(StatusCode::UNAUTHORIZED));
        assert!(!should_retry_with_smaller_rows(StatusCode::FORBIDDEN));
        assert!(!should_retry_with_smaller_rows(StatusCode::NOT_FOUND));
        assert!(!should_retry_with_smaller_rows(
            StatusCode::TOO_MANY_REQUESTS
        ));
    }

    /// Fills every `Config` field `fetch_departures` doesn't touch with
    /// inert placeholders -- only `ldbws_base_url`, `rdm_api_key`, and
    /// `num_rows` matter to the code under test here.
    fn test_config(base_url: String, num_rows: u32) -> Config {
        Config {
            ldbws_base_url: base_url,
            rdm_api_key: "test-api-key".into(),
            num_rows,
            ingest: config::IngestArgs {
                redis_url: Some("redis://127.0.0.1:1".to_owned()),
                ..config::IngestArgs::default()
            },
            poll_interval_secs: 60,
            hourly_request_budget: 0,
            sample_pinned_lines_only: false,
            sample_max_stations: 0,
            tracked_stop_poll_enabled: false,
            tracked_stop_max_requests_per_cycle: 20,
            tracked_stop_arrivals_enabled: false,
            tracked_stop_arrivals_max_requests_per_cycle: 10,
            ldbws_arrivals_url: None,
            ldbws_arrivals_consumer_key: None,
            ldbws_arrivals_consumer_secret: None,
            metrics_port: 9091,
            metrics: ds_runtime::service_args::MetricsArgs {
                metrics_enabled: false,
            },
            health: ds_runtime::service_args::HealthArgs {
                health_bind_url: "127.0.0.1:0".to_string(),
                progress_stall_secs: 1800,
            },
            reads: sample_source::SampleStationsArgs::default(),
        }
    }

    /// A redirect is not followed, so the host it names gets nothing, and
    /// the key header goes nowhere but the configured host.
    #[tokio::test]
    async fn a_redirect_is_not_followed_and_the_target_gets_nothing() {
        let target = MockServer::start().await;
        let origin = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(307)
                    .insert_header("location", format!("{}/stolen", target.uri())),
            )
            .expect(1)
            .mount(&origin)
            .await;
        let config = test_config(origin.uri(), 10);
        let err = fetch_departures_once(&build_client().unwrap(), &config, "PAD", 10)
            .await
            .unwrap_err();
        assert!(matches!(err, FetchError::Status(status, _) if status == 307));
        assert!(target.received_requests().await.unwrap().is_empty());
    }

    /// A body past the cap fails the request instead of being buffered.
    #[tokio::test]
    async fn an_oversized_board_body_is_refused() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b' '; MAX_BODY_BYTES + 1]))
            .expect(1)
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        let err = fetch_departures_once(&Client::new(), &config, "PAD", 10)
            .await
            .unwrap_err();
        let FetchError::Other(err) = err else {
            panic!("expected a non-status error");
        };
        assert!(err.to_string().contains("exceeded"), "{err}");
    }

    const ONE_SERVICE_BODY: &str = r#"{"trainServices":[{"serviceID":"svc-1","operatorCode":"GW","destination":[{"crs":"RDG"}],"std":"10:00","etd":"10:05","isCancelled":false}]}"#;

    #[tokio::test]
    async fn a_200_on_the_first_try_is_not_retried_or_delayed() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .and(query_param("numRows", "10"))
            .respond_with(ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY))
            .expect(1)
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        let client = Client::new();

        let start = std::time::Instant::now();
        let departures = fetch_departures(&client, &config, &mut RequestBudget::unlimited(), "PAD")
            .await
            .expect("a 200 on the first try must succeed");
        let elapsed = start.elapsed();

        assert_eq!(departures.departures.len(), 1);
        assert_eq!(departures.departures[0].service_id, "svc-1");
        // No retry means no `NUMROWS_RETRY_DELAY` sleep was ever hit.
        assert!(
            elapsed < NUMROWS_RETRY_DELAY,
            "an unretried fetch took {elapsed:?}, as long as a real retry delay"
        );
        // wiremock's `.expect(1)` (asserted on Drop) is the real assertion
        // that only one request was made.
    }

    /// The tracked-stop lane's request (DS-127): the stop's board, narrowed
    /// with `timeOffset`/`timeWindow`.
    #[tokio::test]
    async fn a_window_board_asks_for_the_offset_and_window() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/YRK"))
            .and(query_param("numRows", "10"))
            .and(query_param("timeOffset", "55"))
            .and(query_param("timeWindow", "15"))
            .respond_with(ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY))
            .expect(1)
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        let departures = fetch_board_window(&Client::new(), &config, "YRK", 55, 15)
            .await
            .expect("a window board");
        assert_eq!(departures.len(), 1);
    }

    /// A failed window board is an error for that stop, never retried.
    #[tokio::test]
    async fn a_failed_window_board_is_not_retried() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/YRK"))
            .respond_with(ResponseTemplate::new(500))
            .expect(1)
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        assert!(
            fetch_board_window(&Client::new(), &config, "YRK", 5, 15)
                .await
                .is_err()
        );
    }

    /// The arrivals sub-lane's request (DS-152): the arrivals product's
    /// URL, narrowed with `timeOffset`/`timeWindow`, with its own key.
    #[tokio::test]
    async fn an_arrival_board_asks_the_arrivals_product_with_its_own_key() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/LDBWS/api/20220120/GetArrBoardWithDetails/LDS"))
            .and(query_param("numRows", "10"))
            .and(query_param("timeOffset", "40"))
            .and(query_param("timeWindow", "15"))
            .and(wiremock::matchers::header(
                RDM_AUTH_HEADER_NAME,
                "fake-arrivals-key",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{"trainServices":[{"serviceID":"svc-a","operatorCode":"NT","sta":"10:30","eta":"On time","platform":"4","isCancelled":false,"rsid":"NT123400"}]}"#,
            ))
            .expect(1)
            .mount(&server)
            .await;
        let base = format!("{}/LDBWS/api/20220120", server.uri());
        let request = ArrivalsRequest {
            url: &base,
            key: "fake-arrivals-key",
            num_rows: 10,
        };
        let arrivals = fetch_arrivals_window(&Client::new(), &request, "LDS", 40, 15)
            .await
            .expect("an arrival board");
        assert_eq!(arrivals.len(), 1);
        assert_eq!(arrivals[0].platform.as_deref(), Some("4"));
    }

    /// Without a database (or the arrivals Secret) the sub-lane polls
    /// nothing.
    #[tokio::test]
    async fn the_arrivals_lane_without_a_database_polls_nothing() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .expect(0)
            .mount(&server)
            .await;
        let mut config = test_config(server.uri(), 10);
        config.tracked_stop_arrivals_enabled = true;
        config.ldbws_arrivals_url = Some(server.uri());
        config.ldbws_arrivals_consumer_key = Some("fake-arrivals-key".into());
        let pass = sample_tracked_arrivals(&Client::new(), &config, &mut Cadence::default()).await;
        assert!(pass.boards.is_empty());
        assert_eq!(pass.attempted, 0);
    }

    /// Without a database the lane has nothing to read and polls nothing.
    #[tokio::test]
    async fn the_tracked_stop_lane_without_a_database_polls_nothing() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY))
            .expect(0)
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        let pass = sample_tracked_stops(
            &Client::new(),
            &config,
            &mut Cadence::default(),
            &mut PlatformHistory::new(),
            &mut RequestBudget::unlimited(),
        )
        .await;
        assert!(pass.boards.is_empty());
        assert_eq!(pass.attempted, 0);
    }

    fn tracked_target(uid: &str, crs: &str, departs_in_minutes: i64) -> TrackedStopTarget {
        TrackedStopTarget {
            train_uid: uid.to_string(),
            service_date: Utc::now().date_naive(),
            crs: crs.to_string(),
            departs_at: Utc::now() + chrono::Duration::minutes(departs_in_minutes),
            current_journey: true,
        }
    }

    /// LEG-18: the tracked-stop lane's requests are charged to the hourly
    /// request budget, and the lane stops when it is spent; the rest wait.
    #[tokio::test]
    async fn the_tracked_stop_lane_stops_at_the_hourly_request_budget() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY))
            .expect(2)
            .mount(&server)
            .await;
        let mut config = test_config(server.uri(), 10);
        config.hourly_request_budget = 3;
        // The rotation already spent one request of the hour this cycle.
        let mut budget = RequestBudget::new(config.hourly_request_budget, 60);
        budget.start_cycle();
        assert_eq!(budget.try_acquire(std::time::Instant::now()), Ok(()));
        let targets = [
            tracked_target("A", "YRK", 10),
            tracked_target("B", "LDS", 20),
            tracked_target("C", "DON", 30),
        ];
        let due: Vec<_> = targets.iter().collect();

        let pass = poll_tracked_stops(
            &Client::new(),
            &config,
            &due,
            &mut Cadence::default(),
            &mut PlatformHistory::new(),
            &mut budget,
        )
        .await;

        assert_eq!(pass.attempted, 2);
        let polled: Vec<&str> = pass.boards.iter().map(|b| b.crs.as_str()).collect();
        assert_eq!(
            polled,
            ["YRK", "LDS"],
            "soonest first, until the hour is spent"
        );
        assert_eq!(
            budget.check(std::time::Instant::now()),
            Err(BudgetLimit::Hour)
        );
    }

    /// With no budget set (the default), the lane polls up to its own cap.
    #[tokio::test]
    async fn the_tracked_stop_lane_without_a_budget_polls_up_to_its_cap() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY))
            .expect(2)
            .mount(&server)
            .await;
        let mut config = test_config(server.uri(), 10);
        config.tracked_stop_max_requests_per_cycle = 2;
        let targets = [
            tracked_target("A", "YRK", 10),
            tracked_target("B", "LDS", 20),
            tracked_target("C", "DON", 30),
        ];
        let due: Vec<_> = targets.iter().collect();
        let pass = poll_tracked_stops(
            &Client::new(),
            &config,
            &due,
            &mut Cadence::default(),
            &mut PlatformHistory::new(),
            &mut RequestBudget::unlimited(),
        )
        .await;
        assert_eq!(pass.attempted, 2);
        assert_eq!(pass.boards.len(), 2);
    }

    #[tokio::test]
    async fn a_500_at_the_default_numrows_falls_back_to_a_smaller_value_and_succeeds() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .and(query_param("numRows", "10"))
            .respond_with(ResponseTemplate::new(500).set_body_string("Internal Server Error"))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .and(query_param("numRows", "5"))
            .respond_with(ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY))
            .expect(1)
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        let client = Client::new();

        let departures = fetch_departures(&client, &config, &mut RequestBudget::unlimited(), "PAD")
            .await
            .expect("falling back to numRows=5 must recover");

        assert_eq!(departures.departures.len(), 1);
        assert_eq!(departures.departures[0].service_id, "svc-1");
        // The two `.expect`/`.up_to_n_times` mock assertions above (checked
        // on `Drop`) confirm exactly one request was made at numRows=10 and
        // exactly one at numRows=5 -- the fallback, not a coincidence of a
        // looser matcher.
    }

    #[tokio::test]
    async fn giving_up_after_the_smallest_numrows_still_500s_returns_an_error_not_a_hang() {
        let server = MockServer::start().await;
        // num_rows=3 steps down to 1 (numrows_step_down(3) == Some(1)) and
        // then stops -- exactly two attempts total, both failing, so this
        // confirms the loop terminates cleanly instead of retrying forever.
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .and(query_param("numRows", "3"))
            .respond_with(ResponseTemplate::new(500).set_body_string("Internal Server Error"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .and(query_param("numRows", "1"))
            .respond_with(ResponseTemplate::new(500).set_body_string("Internal Server Error"))
            .expect(1)
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 3);
        let client = Client::new();

        let result =
            fetch_departures(&client, &config, &mut RequestBudget::unlimited(), "PAD").await;

        assert!(
            result.is_err(),
            "every numRows value 500ing must surface as an error, not silently succeed"
        );
        let message = result.unwrap_err().to_string();
        assert!(message.contains("PAD"));
        assert!(message.contains("500"));
        // The two `.expect(1)` mocks above (checked on `Drop`) confirm the
        // loop stopped at exactly two attempts (numRows=3 then 1) rather
        // than looping indefinitely or re-trying numRows=1 again.
    }

    #[tokio::test]
    async fn a_401_is_never_retried_with_a_smaller_numrows() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .and(query_param("numRows", "10"))
            .respond_with(ResponseTemplate::new(401).set_body_string("bad api key"))
            .expect(1)
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        let client = Client::new();

        let result =
            fetch_departures(&client, &config, &mut RequestBudget::unlimited(), "PAD").await;

        assert!(result.is_err());
        let requests = server
            .received_requests()
            .await
            .expect("request recording is on by default");
        assert_eq!(
            requests.len(),
            1,
            "a 401 must not trigger any numRows fallback retry"
        );
    }

    #[tokio::test]
    async fn a_cycle_time_budget_bounds_total_sampling_time_across_slow_stations() {
        // Three stations, each individually well within a single request's
        // own timeout, but slow enough that all three together would take
        // far longer than the tiny budget this test gives the whole loop.
        // Without the budget, this would take >= 3 * 150ms; with it, the
        // loop must give up once the 200ms budget elapses.
        let server = MockServer::start().await;
        for crs in ["AAA", "BBB", "CCC"] {
            Mock::given(method("GET"))
                .and(path(format!("/GetDepBoardWithDetails/{crs}")))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_string(ONE_SERVICE_BODY)
                        .set_delay(Duration::from_millis(150)),
                )
                .mount(&server)
                .await;
        }
        let config = test_config(server.uri(), 10);
        let client = Client::new();
        let stations = vec!["AAA".to_string(), "BBB".to_string(), "CCC".to_string()];
        let mut history = PlatformHistory::new();

        let start = std::time::Instant::now();
        let CycleSampling { samples, .. } = sample_stations_within_budget(
            &client,
            &config,
            &mut history,
            &mut RequestBudget::unlimited(),
            &stations,
            Duration::from_millis(200),
        )
        .await;
        let elapsed = start.elapsed();

        assert!(
            elapsed < Duration::from_millis(150 * 3),
            "the budget should have cut the loop short well before all three \
             150ms-delayed stations finished, took {elapsed:?}"
        );
        assert!(
            samples.len() < stations.len(),
            "a budget-cut cycle must not have sampled every station: {samples:?}"
        );
    }

    /// A board of `count` train services.
    fn board_of(count: usize) -> String {
        let services: Vec<String> = (0..count)
            .map(|i| {
                format!(
                    r#"{{"serviceID":"svc-{i}","operatorCode":"GW","destination":[{{"crs":"RDG"}}],"std":"10:00","etd":"10:05","isCancelled":false}}"#
                )
            })
            .collect();
        format!(r#"{{"trainServices":[{}]}}"#, services.join(","))
    }

    #[tokio::test]
    async fn a_normal_size_board_is_never_labelled_even_at_the_cap() {
        let server = MockServer::start().await;
        for (crs, count) in [("UND", 2), ("AT_", 3), ("OVR", 4)] {
            Mock::given(method("GET"))
                .and(path(format!("/GetDepBoardWithDetails/{crs}")))
                .respond_with(ResponseTemplate::new(200).set_body_string(board_of(count)))
                .mount(&server)
                .await;
        }
        let config = test_config(server.uri(), 3);
        let client = Client::new();
        let mut budget = RequestBudget::unlimited();
        let mut cap = Vec::new();
        for crs in ["UND", "AT_", "OVR"] {
            let board = fetch_departures(&client, &config, &mut budget, crs)
                .await
                .expect("fetches");
            cap.push(board.truncated_to);
        }
        assert_eq!(cap, [None, None, None]);
    }

    #[tokio::test]
    async fn a_fallback_board_is_judged_against_the_numrows_it_was_fetched_with() {
        assert_eq!(fallback_cap(5).await, Some(5));
        assert_eq!(fallback_cap(4).await, None);
    }

    /// Fetches PAD with `num_rows` 10, a 503, then a 5-row board of `count`.
    async fn fallback_cap(count: usize) -> Option<u16> {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .and(query_param("numRows", "10"))
            .respond_with(ResponseTemplate::new(503))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .and(query_param("numRows", "5"))
            .respond_with(ResponseTemplate::new(200).set_body_string(board_of(count)))
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        let board = fetch_departures(
            &Client::new(),
            &config,
            &mut RequestBudget::unlimited(),
            "PAD",
        )
        .await
        .expect("falls back");
        board.truncated_to
    }

    #[tokio::test]
    async fn a_failed_station_sends_a_marker_and_does_not_suppress_the_others() {
        let server = MockServer::start().await;
        for crs in ["AAA", "CCC"] {
            Mock::given(method("GET"))
                .and(path(format!("/GetDepBoardWithDetails/{crs}")))
                .respond_with(ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY))
                .mount(&server)
                .await;
        }
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/BBB"))
            .respond_with(ResponseTemplate::new(429).set_body_string("slow down"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/DDD"))
            .respond_with(ResponseTemplate::new(401).set_body_string("bad key"))
            .mount(&server)
            .await;
        // A 5xx at the last numRows.
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/EEE"))
            .respond_with(ResponseTemplate::new(502))
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 1);
        let stations: Vec<String> = ["AAA", "BBB", "CCC", "DDD", "EEE"]
            .map(String::from)
            .to_vec();
        let CycleSampling {
            samples,
            failures,
            completed,
            ..
        } = sample_stations_within_budget(
            &Client::new(),
            &config,
            &mut PlatformHistory::new(),
            &mut RequestBudget::unlimited(),
            &stations,
            Duration::from_secs(30),
        )
        .await;
        assert_eq!(completed, 5);
        let sampled: Vec<&str> = samples.iter().map(|s| s.crs.as_str()).collect();
        assert_eq!(sampled, ["AAA", "CCC"]);
        let failed: Vec<(&str, &str)> = failures
            .iter()
            .map(|f| (f.crs.as_str(), f.reason.as_str()))
            .collect();
        assert_eq!(
            failed,
            [
                ("BBB", "rate_limited"),
                ("DDD", "other"),
                ("EEE", "upstream_error")
            ]
        );
    }

    #[tokio::test]
    async fn a_timeout_is_a_timeout_and_an_unreachable_host_is_network() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/SLO"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(2)))
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 1);
        let quick = Client::builder()
            .timeout(Duration::from_millis(100))
            .build()
            .expect("client");
        let err = fetch_departures(&quick, &config, &mut RequestBudget::unlimited(), "SLO")
            .await
            .expect_err("times out");
        assert_eq!(gaps::classify(&err), common::StationFetchFailure::Timeout);

        let config = test_config("http://127.0.0.1:1".to_owned(), 1);
        let err = fetch_departures(
            &Client::new(),
            &config,
            &mut RequestBudget::unlimited(),
            "SLO",
        )
        .await
        .expect_err("refused");
        assert_eq!(gaps::classify(&err), common::StationFetchFailure::Network);
    }

    #[tokio::test]
    async fn a_generous_budget_does_not_truncate_a_normal_cycle() {
        let server = MockServer::start().await;
        for crs in ["AAA", "BBB"] {
            Mock::given(method("GET"))
                .and(path(format!("/GetDepBoardWithDetails/{crs}")))
                .respond_with(ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY))
                .mount(&server)
                .await;
        }
        let config = test_config(server.uri(), 10);
        let client = Client::new();
        let stations = vec!["AAA".to_string(), "BBB".to_string()];
        let mut history = PlatformHistory::new();

        let CycleSampling { samples, .. } = sample_stations_within_budget(
            &client,
            &config,
            &mut history,
            &mut RequestBudget::unlimited(),
            &stations,
            CYCLE_TIME_BUDGET,
        )
        .await;

        assert_eq!(
            samples.len(),
            2,
            "a fast cycle well within budget must sample every station"
        );
    }

    /// Answers every board request, and fires `cutoff` when a cycle's
    /// `per_cycle + 1`th request arrives: the budget "runs out" while that
    /// station is in flight, exactly `per_cycle` stations into every cycle.
    struct CutAfter {
        per_cycle: usize,
        received: std::sync::atomic::AtomicUsize,
        cutoff: std::sync::Arc<tokio::sync::Notify>,
    }

    impl wiremock::Respond for CutAfter {
        fn respond(&self, _request: &wiremock::Request) -> ResponseTemplate {
            let index = self
                .received
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if index % (self.per_cycle + 1) == self.per_cycle {
                // Stored as a permit before this response is even sent, so
                // the loop's biased select sees the cut-off first.
                self.cutoff.notify_one();
            }
            ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY)
        }
    }

    /// SVC-04 end to end through the real budgeted loop: a budget that fits
    /// two of five stations per cycle still reaches all five within
    /// ceil(5 / 2) = 3 cycles, each cycle attempting the same number of
    /// stations it did before rotation.
    ///
    /// The budget is a cut-off the mock server fires on each cycle's third
    /// request, not a wall-clock timeout: the old 500 ms budget over 200 ms
    /// responses completed only one station in a cycle on a loaded machine.
    #[tokio::test]
    async fn rotation_reaches_every_station_across_budget_cut_cycles() {
        let server = MockServer::start().await;
        let cutoff = std::sync::Arc::new(tokio::sync::Notify::new());
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex(
                "^/GetDepBoardWithDetails/[A-Z]{3}$",
            ))
            .respond_with(CutAfter {
                per_cycle: 2,
                received: std::sync::atomic::AtomicUsize::new(0),
                cutoff: std::sync::Arc::clone(&cutoff),
            })
            .mount(&server)
            .await;
        let names = ["AAA", "BBB", "CCC", "DDD", "EEE"];
        let config = test_config(server.uri(), 10);
        let client = Client::new();
        let stations: Vec<String> = names.iter().map(ToString::to_string).collect();
        let mut history = PlatformHistory::new();
        let mut rotation = Rotation::new(std::time::Instant::now());

        let mut seen = std::collections::HashSet::new();
        let mut per_cycle = Vec::new();
        for cycle in 0..3u64 {
            let ordered = rotation.order(&stations, cycle * 60, 60);
            let CycleSampling {
                samples,
                completed,
                cut_short,
                ..
            } = sample_stations_until(
                &client,
                &config,
                &mut history,
                &mut RequestBudget::unlimited(),
                &ordered,
                cutoff.notified(),
            )
            .await;
            assert!(cut_short, "cycle {cycle} ran out of budget");
            rotation.finish_cycle(
                &ordered,
                completed,
                samples.iter().map(|s| s.crs.as_str()),
                std::time::Instant::now(),
            );
            per_cycle.push(completed);
            seen.extend(samples.into_iter().map(|s| s.crs));
        }

        assert_eq!(per_cycle, vec![2, 2, 2], "same per-cycle count every cycle");
        assert_eq!(
            seen.len(),
            5,
            "every station sampled within 3 cycles: {seen:?}"
        );
    }

    async fn server_answering(names: &[&str]) -> MockServer {
        let server = MockServer::start().await;
        for crs in names {
            Mock::given(method("GET"))
                .and(path(format!("/GetDepBoardWithDetails/{crs}")))
                .respond_with(ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY))
                .mount(&server)
                .await;
        }
        server
    }

    /// LEG-18: with the knob at its default (0), the budget built from the
    /// config never skips anything, however long the list.
    #[tokio::test]
    async fn the_default_request_budget_skips_nothing() {
        let names: Vec<String> = (0..200).map(|i| format!("S{i:02}")).collect();
        let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let server = server_answering(&name_refs).await;
        let config = test_config(server.uri(), 10);
        let mut budget =
            RequestBudget::new(config.hourly_request_budget, config.poll_interval_secs);
        budget.start_cycle();

        let sampling = sample_stations_within_budget(
            &Client::new(),
            &config,
            &mut PlatformHistory::new(),
            &mut budget,
            &names,
            CYCLE_TIME_BUDGET,
        )
        .await;

        assert_eq!(sampling.samples.len(), names.len());
        assert_eq!(sampling.completed, names.len());
        assert_eq!(sampling.skipped_for_budget, None);
        assert_eq!(
            server.received_requests().await.expect("recording").len(),
            names.len()
        );
    }

    /// A budget of 180 an hour at 60 s cycles allows 3 requests a cycle:
    /// the rest of a 5-station list is skipped (not failed), no request is
    /// made for them, and the rotation starts the next cycle with them.
    #[tokio::test]
    async fn a_request_budget_skips_the_rest_of_the_cycle_and_the_rotation_resumes_there() {
        let names = ["AAA", "BBB", "CCC", "DDD", "EEE"];
        let server = server_answering(&names).await;
        let mut config = test_config(server.uri(), 10);
        config.hourly_request_budget = 180;
        let client = Client::new();
        let stations: Vec<String> = names.iter().map(ToString::to_string).collect();
        let mut history = PlatformHistory::new();
        let mut rotation = Rotation::new(std::time::Instant::now());
        let mut budget =
            RequestBudget::new(config.hourly_request_budget, config.poll_interval_secs);

        budget.start_cycle();
        let ordered = rotation.order(&stations, 0, 60);
        assert_eq!(ordered[0], "AAA", "clock offset 0 starts at the top");
        let first = sample_stations_within_budget(
            &client,
            &config,
            &mut history,
            &mut budget,
            &ordered,
            CYCLE_TIME_BUDGET,
        )
        .await;
        assert_eq!(first.completed, 3);
        assert_eq!(first.samples.len(), 3);
        assert_eq!(first.skipped_for_budget, Some((2, BudgetLimit::Cycle)));
        assert_eq!(
            server.received_requests().await.expect("recording").len(),
            3
        );
        rotation.finish_cycle(
            &ordered,
            first.completed,
            first.samples.iter().map(|s| s.crs.as_str()),
            std::time::Instant::now(),
        );

        budget.start_cycle();
        let ordered = rotation.order(&stations, 60, 60);
        assert_eq!(&ordered[..2], ["DDD", "EEE"], "skipped stations go first");
        let second = sample_stations_within_budget(
            &client,
            &config,
            &mut history,
            &mut budget,
            &ordered,
            CYCLE_TIME_BUDGET,
        )
        .await;
        assert_eq!(second.completed, 3);
        assert_eq!(second.skipped_for_budget, Some((2, BudgetLimit::Cycle)));
    }

    /// A numRows fallback retry is a request too: with one request left,
    /// a 500 is not retried and the station fails for the cycle.
    #[tokio::test]
    async fn a_request_budget_also_bounds_numrows_fallback_retries() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/PAD"))
            .respond_with(ResponseTemplate::new(500).set_body_string("Internal Server Error"))
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        let mut budget = RequestBudget::new(60, 60); // 1 per cycle
        budget.start_cycle();

        let result = fetch_departures(&Client::new(), &config, &mut budget, "PAD").await;

        let message = result
            .expect_err("the only allowed attempt 500s")
            .to_string();
        assert!(message.contains("budget"), "{message}");
        assert_eq!(
            server.received_requests().await.expect("recording").len(),
            1
        );
    }

    /// LDBWS's real answer for an unknown code (prod logs, 2026-09-28).
    const INVALID_CRS_BODY: &str = r#"{"Message":"Invalid crs code supplied"}"#;

    #[test]
    fn only_a_400_saying_invalid_crs_is_an_invalid_crs() {
        assert!(is_invalid_crs_response(
            StatusCode::BAD_REQUEST,
            INVALID_CRS_BODY
        ));
        assert!(is_invalid_crs_response(
            StatusCode::BAD_REQUEST,
            "invalid CRS code supplied"
        ));
        assert!(!is_invalid_crs_response(
            StatusCode::BAD_REQUEST,
            r#"{"Message":"numRows out of range"}"#
        ));
        // A 5xx is transient whatever its body says (LBG's intermittent
        // 500s stay on the numRows-fallback / staleness path).
        assert!(!is_invalid_crs_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            INVALID_CRS_BODY
        ));
    }

    #[tokio::test]
    async fn an_invalid_crs_400_is_a_typed_error_and_is_not_retried() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/ANV"))
            .respond_with(ResponseTemplate::new(400).set_body_string(INVALID_CRS_BODY))
            .expect(1)
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);

        let err = fetch_departures(
            &Client::new(),
            &config,
            &mut RequestBudget::unlimited(),
            "ANV",
        )
        .await
        .expect_err("a 400 is a failure");

        let invalid = err
            .downcast_ref::<InvalidCrs>()
            .expect("an invalid-CRS 400 must surface as InvalidCrs");
        assert_eq!(invalid.crs, "ANV");
        assert_eq!(invalid.body, INVALID_CRS_BODY);
    }

    #[tokio::test]
    async fn a_transient_500_is_not_an_invalid_crs() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/LBG"))
            .respond_with(ResponseTemplate::new(500).set_body_string("Internal Server Error"))
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 2);

        let sampling = sample_stations_within_budget(
            &Client::new(),
            &config,
            &mut PlatformHistory::new(),
            &mut RequestBudget::unlimited(),
            &["LBG".to_string()],
            CYCLE_TIME_BUDGET,
        )
        .await;

        assert!(sampling.samples.is_empty());
        assert_eq!(sampling.invalid_crs, []);
        assert_eq!(sampling.completed, 1);
    }

    /// The prod incident end to end through the real sampling loop: a
    /// station LDBWS always rejects is requested once (not every cycle),
    /// flagged once in `ldbws_invalid_crs_station{crs}`, and left out of
    /// the stalest age, which therefore tracks the valid stations only --
    /// no longer the process's uptime.
    #[tokio::test]
    async fn a_permanently_invalid_station_is_flagged_once_and_not_stale() {
        let server = server_answering(&["AAA", "BBB"]).await;
        Mock::given(method("GET"))
            .and(path("/GetDepBoardWithDetails/ANV"))
            .respond_with(ResponseTemplate::new(400).set_body_string(INVALID_CRS_BODY))
            .mount(&server)
            .await;
        let config = test_config(server.uri(), 10);
        let client = Client::new();
        let stations: Vec<String> = ["AAA", "ANV", "BBB"].map(String::from).to_vec();
        let mut history = PlatformHistory::new();
        let started = std::time::Instant::now();
        let mut rotation = Rotation::new(started);
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();

        let mut last_now = started;
        for cycle in 0..3u64 {
            let ordered = rotation.order(&stations, cycle * 60, 60);
            // Pretend each cycle is a poll interval later than the last.
            let now = started + Duration::from_secs(60 * (cycle + 1));
            let polled = rotation.pollable(&ordered, now);
            let sampling = sample_stations_within_budget(
                &client,
                &config,
                &mut history,
                &mut RequestBudget::unlimited(),
                &polled,
                CYCLE_TIME_BUDGET,
            )
            .await;
            rotation.finish_cycle(
                &polled,
                sampling.completed,
                sampling.samples.iter().map(|s| s.crs.as_str()),
                now,
            );
            metrics::with_local_recorder(&recorder, || {
                for (crs, body) in &sampling.invalid_crs {
                    record_invalid_crs(&mut rotation, crs, body, now);
                }
            });
            last_now = now;
        }

        let anv_requests = server
            .received_requests()
            .await
            .expect("recording")
            .iter()
            .filter(|r| r.url.path().ends_with("/ANV"))
            .count();
        assert_eq!(anv_requests, 1, "not re-requested within the re-probe hour");
        assert_eq!(
            rotation.stalest_age(&stations, last_now),
            Duration::ZERO,
            "AAA and BBB were sampled this cycle; ANV no longer counts"
        );
        let rendered = handle.render();
        assert!(
            rendered.contains(r#"distant_signal_ldbws_invalid_crs_station{crs="ANV"} 1"#),
            "{rendered}"
        );
        assert!(!rendered.contains(r#"crs="AAA""#), "{rendered}");

        // Fixing the catalogue drops ANV from the list; its gauge goes to 0.
        let fixed: Vec<String> = ["AAA", "BBB"].map(String::from).to_vec();
        metrics::with_local_recorder(&recorder, || {
            for crs in rotation.prune_invalid(&fixed) {
                set_invalid_crs_gauge(&crs, false);
            }
        });
        assert!(
            handle
                .render()
                .contains(r#"distant_signal_ldbws_invalid_crs_station{crs="ANV"} 0"#)
        );
    }

    /// `ldbws_stalest_station_info` is 1 for exactly the stalest station,
    /// moves with it (the old series goes to 0), and is not set while every
    /// station is fresh.
    #[test]
    fn the_stalest_station_info_gauge_follows_the_stalest_station() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let started = std::time::Instant::now();
        let mut rotation = Rotation::new(started);
        let all: Vec<String> = ["AAA", "BBB", "CCC"].map(String::from).to_vec();
        let info = |crs: &str, value: u8| {
            format!(r#"distant_signal_ldbws_stalest_station_info{{crs="{crs}"}} {value}"#)
        };
        let ones = |rendered: &str| {
            rendered
                .lines()
                .filter(|l| {
                    l.starts_with("distant_signal_ldbws_stalest_station_info") && l.ends_with(" 1")
                })
                .count()
        };

        metrics::with_local_recorder(&recorder, || {
            // Fresh: nothing is named.
            let now = started + Duration::from_secs(60);
            record_stalest_station(&mut rotation, &all, now);
        });
        assert!(!handle.render().contains("stalest_station_info"));

        // PUL-style outage: AAA and CCC keep sampling, BBB never does.
        let late = started + Duration::from_secs(1000);
        rotation.finish_cycle(&all, 2, ["AAA", "CCC"], late);
        metrics::with_local_recorder(&recorder, || {
            record_stalest_station(&mut rotation, &all, late);
        });
        let rendered = handle.render();
        assert!(rendered.contains(&info("BBB", 1)), "{rendered}");
        assert_eq!(ones(&rendered), 1, "{rendered}");

        // BBB recovers; CCC is now the oldest past the floor.
        let later = late + Duration::from_secs(400);
        rotation.finish_cycle(&all, 2, ["AAA", "BBB"], later);
        metrics::with_local_recorder(&recorder, || {
            record_stalest_station(&mut rotation, &all, later);
        });
        let rendered = handle.render();
        assert!(rendered.contains(&info("BBB", 0)), "{rendered}");
        assert!(rendered.contains(&info("CCC", 1)), "{rendered}");
        assert_eq!(ones(&rendered), 1, "{rendered}");

        // Everything recovers: the last series is cleared, none is 1.
        let end = later + Duration::from_secs(60);
        rotation.finish_cycle(&all, 3, ["AAA", "BBB", "CCC"], end);
        metrics::with_local_recorder(&recorder, || {
            record_stalest_station(&mut rotation, &all, end);
        });
        let rendered = handle.render();
        assert!(rendered.contains(&info("CCC", 0)), "{rendered}");
        assert_eq!(ones(&rendered), 0, "{rendered}");
    }

    /// A full pass is exported once it completes; cycles in between leave
    /// the gauges at the previous pass.
    #[test]
    fn a_full_rotation_is_exported_when_it_completes() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let started = std::time::Instant::now();
        let mut rotation = Rotation::new(started);
        metrics::with_local_recorder(&recorder, || {
            for cycle in 1..=2u64 {
                let now = started + Duration::from_secs(60 * cycle);
                record_rotation_progress(&mut rotation, 560, 255, Duration::ZERO, now);
            }
        });
        assert!(!handle.render().contains("full_rotation"));
        metrics::with_local_recorder(&recorder, || {
            let now = started + Duration::from_secs(180);
            record_rotation_progress(&mut rotation, 560, 255, Duration::ZERO, now);
        });
        let rendered = handle.render();
        assert!(
            rendered.contains("distant_signal_ldbws_full_rotation_seconds 180"),
            "{rendered}"
        );
        assert!(
            rendered.contains("distant_signal_ldbws_full_rotation_cycles 3"),
            "{rendered}"
        );
    }

    /// LDBWS answering every station except those in `failing` (a 500).
    struct FakeLdbws {
        failing: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl wiremock::Respond for FakeLdbws {
        fn respond(&self, request: &wiremock::Request) -> ResponseTemplate {
            let crs = request.url.path().rsplit('/').next().unwrap_or_default();
            if self.failing.lock().unwrap().iter().any(|f| f == crs) {
                ResponseTemplate::new(500).set_body_string("Internal Server Error")
            } else {
                ResponseTemplate::new(200).set_body_string(ONE_SERVICE_BODY)
            }
        }
    }

    /// The LDBWS fake plus the poller's cross-cycle state, wired up the way
    /// `run` wires them, with the stream sink on an unreachable Redis.
    struct Outage {
        ldbws: MockServer,
        /// The stations the fake LDBWS answers with a 500.
        failing: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        config: Config,
        history: PlatformHistory,
        rotation: Rotation,
        budget: RequestBudget,
        held: HeldState,
        sink: SampleSink,
    }

    /// Never waits long for a first station list.
    const TEST_LIST_WAIT: ingest::ApiWait = ingest::ApiWait {
        backoff: ds_runtime::backoff::Backoff::new(
            Duration::from_millis(10),
            Duration::from_millis(20),
        ),
        max_wait: Duration::from_millis(100),
    };

    impl Outage {
        /// `names` is the last station list fetched (`None`: a fresh
        /// process). The sample-station source is never connected here, so
        /// every fetch fails and the cycle falls back on that list.
        async fn start(names: Option<&[&str]>) -> Self {
            let ldbws = MockServer::start().await;
            let failing = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            Mock::given(method("GET"))
                .respond_with(FakeLdbws {
                    failing: std::sync::Arc::clone(&failing),
                })
                .mount(&ldbws)
                .await;
            // numRows 1: a failing station is not retried with fewer rows.
            let mut config = test_config(ldbws.uri(), 1);
            // A 0.5 s delivery budget.
            config.poll_interval_secs = 2;
            let sink = SampleSink::from_config(&config).expect("stream sink");
            Self {
                ldbws,
                failing,
                config,
                history: PlatformHistory::new(),
                rotation: Rotation::new(std::time::Instant::now()),
                // Two stations a cycle (120 an hour at 60 s cycles).
                budget: RequestBudget::new(120, 60),
                held: HeldState {
                    stations: names.map(|names| names.iter().map(ToString::to_string).collect()),
                },
                sink,
            }
        }

        async fn cycle(&mut self) -> anyhow::Result<()> {
            poll_once(
                &Client::new(),
                &self.config,
                &mut CycleState {
                    platform_history: &mut self.history,
                    rotation: &mut self.rotation,
                    request_budget: &mut self.budget,
                    held: &mut self.held,
                    cadence: &mut Cadence::default(),
                    arrivals_cadence: &mut Cadence::default(),
                },
                &TEST_LIST_WAIT,
                None,
                &self.sink,
            )
            .await
        }

        /// LDBWS requests (CRS codes, in order) since the last call.
        async fn take_boards(&self, seen: &mut usize) -> Vec<String> {
            let ldbws = self.ldbws.received_requests().await.expect("recording");
            let boards: Vec<String> = ldbws[*seen..]
                .iter()
                .map(|r| r.url.path().rsplit('/').next().unwrap().to_string())
                .collect();
            *seen = ldbws.len();
            boards
        }
    }

    /// Redis down (plan 3a.7): the cycle fails transiently and the
    /// rotation holds, so the next cycle samples the same stations and its
    /// snapshot supersedes the held one. The station list falls back on the
    /// last one fetched.
    #[tokio::test]
    async fn redis_down_holds_the_rotation() {
        let mut outage = Outage::start(Some(&["AAA", "BBB", "CCC"])).await;
        let mut seen = 0;
        let mut boards = Vec::new();
        for _ in 0..2 {
            let err = outage
                .cycle()
                .await
                .expect_err("the XADD cannot be written");
            assert_eq!(
                ingest::classify_failure(&err),
                ingest::FailureClass::Transient,
                "{err:?}"
            );
            boards.push(outage.take_boards(&mut seen).await);
        }
        assert_eq!(boards[0].len(), 2, "{boards:?}");
        assert_eq!(boards[0], boards[1], "the rotation held");
    }

    /// Every LDBWS request failing fails the cycle (it is not a successful
    /// empty cycle), and the rotation still moves on to the next stations.
    #[tokio::test]
    async fn a_cycle_in_which_every_request_failed_reports_failure() {
        let mut outage = Outage::start(Some(&["AAA", "BBB", "CCC", "DDD"])).await;
        *outage.failing.lock().unwrap() = ["AAA", "BBB", "CCC", "DDD"].map(String::from).to_vec();
        let mut seen = 0;

        let err = outage.cycle().await.expect_err("nothing was fetched");
        assert!(
            format!("{err:#}").contains("every LDBWS request this cycle failed (2 attempted)"),
            "{err:#}"
        );
        let first = outage.take_boards(&mut seen).await;
        assert_eq!(first.len(), 2, "{first:?}");

        outage.cycle().await.expect_err("still nothing fetched");
        // A fresh rotation starts at a clock-derived offset, so compare
        // sets: the second cycle polls the other two stations.
        let mut both = outage.take_boards(&mut seen).await;
        assert_eq!(both.len(), 2, "{both:?}");
        assert!(
            both.iter().all(|crs| !first.contains(crs)),
            "the rotation moved on: {first:?} then {both:?}"
        );
        both.extend(first);
        both.sort();
        assert_eq!(both, ["AAA", "BBB", "CCC", "DDD"]);
    }

    #[test]
    fn only_a_cycle_whose_requests_all_failed_counts_as_failed() {
        let none = TrackedBoards::default();
        assert!(every_request_failed(3, 0, &none));
        // Nothing to fetch (or a budget that allowed nothing) is not a
        // failure.
        assert!(!every_request_failed(0, 0, &none));
        // One success is enough.
        assert!(!every_request_failed(3, 1, &none));
        let one_board = TrackedBoards {
            departures: vec![TrackedStopBoard {
                train_uid: "A".to_string(),
                service_date: Utc::now().date_naive(),
                crs: "YRK".to_string(),
                polled_at: Utc::now(),
                departures: Vec::new(),
            }],
            arrivals: Vec::new(),
        };
        assert!(!every_request_failed(3, 0, &one_board));
    }

    /// A fresh process has no station list to fall back on: while none can
    /// be fetched it waits (briefly here), then fails without calling
    /// LDBWS.
    #[tokio::test]
    async fn a_fresh_process_waits_for_the_station_list() {
        let mut outage = Outage::start(None).await;

        let err = outage.cycle().await.expect_err("no station list yet");

        assert!(format!("{err:#}").contains("no station list"), "{err:#}");
        assert!(
            outage
                .ldbws
                .received_requests()
                .await
                .expect("recording")
                .is_empty()
        );
    }

    /// The loop never waits for the cursor before a cycle, and never
    /// retries a failed cycle before the next interval (no extra LDBWS
    /// requests).
    #[test]
    fn the_retry_policy_never_waits_for_the_cursor_or_retries_early() {
        let interval = Duration::from_secs(60);
        let policy = retry_policy(interval);
        assert_eq!(policy.api_wait.max_wait, Duration::ZERO);
        for attempt in 0..10 {
            assert!(policy.failed_cycle.delay(attempt) >= interval);
        }
    }
}
