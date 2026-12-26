//! `poller-transit-schedule`: one transit network's producer (transit
//! networks spec §6; Manchester Metrolink first). It reads the network's
//! public timetable and disruption feeds and XADDs them to its own stream,
//! `ds:ingest:transit-<network>`, as its own Redis ACL user; the
//! ingest-writer applies the stream. It has no database or api credentials.
//!
//! Two loops, each with its own latest-snapshot producer on the stream
//! (spec C3: under `LatestSnapshot` one producer's newer item replaces an
//! unsent older one, so a situations snapshot must not supersede an unsent
//! timetable):
//!
//! - **timetable** (daily): the source adapter (GTFS, or `TransXChange`
//!   for NET), `NaPTAN` names and the
//!   rail links, as `transit-timetable/1` parts plus one
//!   `transit-timetable-commit/1`, one item (plan tasks 2.2, 2.3);
//! - **situations** (every 5 minutes): SIRI-SX as `transit-situations/1`
//!   (plan task 2.4; the writer applies it from batch 4).
//!
//! Off by default: the chart deploys it only for an enabled network
//! (`pollerTransitSchedule.networks.<network>.enabled`).

mod adapter;
mod config;
mod feed_guard;
mod item;
mod model;
mod naptan;
mod network;
mod rail_links;
mod refresh;
mod situations;
mod timetable;

use std::time::Duration;

use clap::Parser;
use config::Config;
use ingest_stream::snapshot::SnapshotProducer;
use network::NetworkConfig;

/// The envelope's `producer` component.
const COMPONENT: &str = "poller-transit-schedule";

/// How long shutdown waits for an unsent snapshot.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
/// Once mode: how long a run waits for its timetable (61 parts for `TfL`)
/// to reach the stream before failing (exit 1, so the Job retries).
const ONCE_FLUSH_GRACE: Duration = Duration::from_secs(120);

/// One whole download (the North West GTFS was 159 MB on 2026-10-14), over
/// HTTPS or (TNDS) FTP.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15 * 60);

/// The `User-Agent` of every request: honest and identifying (LEG-21).
const USER_AGENT: &str = ds_runtime::user_agent!();

/// What every cycle needs.
pub(crate) struct Context {
    pub config: Config,
    pub network: NetworkConfig,
    pub client: reqwest::Client,
    /// `ds:ingest:transit-<network>`.
    pub stream: String,
    /// The network's Redis user, for reading its stream back (`XREVRANGE`).
    pub redis: redis::Client,
    /// The timetable's producer (one item: every part, then the commit).
    pub timetable: SnapshotProducer,
    /// The last timetable this process sent: the feed guard's baseline
    /// when the stream cannot be read.
    pub last_sent: std::sync::Mutex<Option<timetable::Baseline>>,
    /// A refresh request (`TRANSIT_TIMETABLE_REFRESH`) not yet answered on
    /// the stream ([`refresh`]): the next timetable cycle runs at once and
    /// publishes even an unchanged feed. Cleared once it is queued.
    pub refresh_pending: std::sync::atomic::AtomicBool,
    /// The situations' producer, separate so a situations snapshot never
    /// supersedes an unsent timetable (spec C3).
    pub situations: SnapshotProducer,
    /// The SIRI-SX archive's last `ETag` (`If-None-Match`).
    pub situations_etag: std::sync::Mutex<Option<String>>,
}

/// How often readiness re-checks the producers.
const READINESS_INTERVAL: Duration = Duration::from_secs(5);

/// What `--print-config-defaults` prints (`ds_runtime::service_args`).
fn config_defaults() -> ds_runtime::service_args::ConfigDefaults {
    ds_runtime::service_args::ConfigDefaults::for_config::<Config>("poller-transit-schedule")
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    ds_runtime::service_args::exit_if_print_config_defaults(config_defaults);
    ds_runtime::logging::exit_code(run().await)
}

async fn run() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    ds_runtime::logging::init(COMPONENT);
    // See `timetable_cycle`.
    ds_runtime::heap::pin_mmap_threshold();

    let config = Config::parse();
    let network = NetworkConfig::load(&config.network)?;
    config.check_against(&network)?;
    let once = common::poller_loop::RunOnce::from_env()?.is_some();
    config.check_once_mode(once)?;
    let stream = ingest_stream::streams::transit(&network.id);
    tracing::info!(network = %network.network_id(), %stream, ?config, "starting");
    let redis = config
        .redis
        .client("the transit stream")
        .map_err(anyhow::Error::msg)?;
    // `/healthz` (readiness) answers 503 "stream_unavailable" while either
    // producer's last XADD failed (spec §6.1); `/livez` is loop progress.
    let (ready, progress) = health_http::spawn_with_progress(
        config.health.health_bind_url.clone(),
        "ok",
        "stream_unavailable",
        config.health.stall_after(),
    );
    ready.store(true, std::sync::atomic::Ordering::Relaxed);
    let timetable = SnapshotProducer::new(redis.clone(), &stream, COMPONENT);
    timetable.start();
    let situations = SnapshotProducer::new(redis.clone(), &stream, COMPONENT);
    situations.start();
    if config.metrics_enabled {
        ds_runtime::metrics::install(config.metrics_port)?;
    }
    let client = reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .user_agent(USER_AGENT)
        // No credential is sent over HTTP (the TNDS login is FTP), and the
        // SIRI-SX archive answers 302 to a signed object-store URL, so a
        // few https-only redirects are allowed.
        .redirect(poller_http::https_redirects())
        .build()?;
    poller_http::register_metrics(&["transit-schedule", "naptan", "transit-situations"], &[]);
    let ctx = Context {
        config,
        network,
        client,
        stream,
        redis,
        timetable,
        last_sent: std::sync::Mutex::new(None),
        refresh_pending: std::sync::atomic::AtomicBool::new(false),
        situations,
        situations_etag: std::sync::Mutex::new(None),
    };
    refresh::check_at_start(&ctx).await;
    let readiness = report_readiness(&ctx, &ready);

    // Each loop beats its own progress, so one loop's idle beats cannot
    // hide the other hanging from `/livez` (poller_lifecycle::LoopProgress).
    let loop_progress = poller_lifecycle::LoopProgress::spawn(&progress);
    let timetable_loop = async {
        if !ctx.config.loops.timetable() {
            tracing::info!("the timetable loop is off (TRANSIT_LOOPS)");
            return std::future::pending().await;
        }
        common::poller_loop::run_poll_loop_with_cursor(
            "transit-timetable",
            || async { Ok(timetable::cursor(&ctx).await?.map(Into::into)) },
            ctx.config.timetable_interval(),
            false,
            ctx.config.metrics_port,
            &loop_progress.add(),
            || timetable_cycle(&ctx),
        )
        .await
    };
    let situations_loop = async {
        if !ctx.config.loops.situations() {
            tracing::info!("the situations loop is off (TRANSIT_LOOPS)");
            return std::future::pending().await;
        }
        if !ctx.config.situations_enabled {
            tracing::info!("the situations loop is off (TRANSIT_SITUATIONS_ENABLED)");
            return std::future::pending().await;
        }
        common::poller_loop::run_poll_loop_with_cursor(
            "transit-situations",
            // Poll at once at startup: the archive changes every minute.
            || async { Ok(None) },
            ctx.config.situations_interval(),
            false,
            ctx.config.metrics_port,
            &loop_progress.add(),
            || situations::poll_once(&ctx),
        )
        .await
    };
    let result = tokio::select! {
        result = timetable_loop => result,
        result = situations_loop => result,
        () = readiness => Ok(()),
        () = shutdown_signal() => {
            tracing::info!("shutting down");
            Ok(())
        }
    };
    finish(&ctx, result, once).await
}

/// Keeps readiness to whether the producers of the loops this process runs
/// can write.
async fn report_readiness(ctx: &Context, ready: &std::sync::atomic::AtomicBool) {
    let mut tick = tokio::time::interval(READINESS_INTERVAL);
    loop {
        tick.tick().await;
        let loops = ctx.config.loops;
        ready.store(
            (!loops.timetable() || ctx.timetable.is_available())
                && (!loops.situations() || ctx.situations.is_available()),
            std::sync::atomic::Ordering::Relaxed,
        );
    }
}

/// Flushes both producers. In once mode (a scheduled Job) the run fails
/// (exit 1, retried) if its timetable did not reach the stream; a long-running
/// process only warns, as the next start sends a fresh one.
async fn finish(ctx: &Context, result: anyhow::Result<()>, once: bool) -> anyhow::Result<()> {
    let _ = ctx.situations.shutdown(SHUTDOWN_GRACE).await;
    if once {
        return common::poller_loop::finish_once(result, ctx.timetable.shutdown(ONCE_FLUSH_GRACE))
            .await;
    }
    if !ctx.timetable.shutdown(SHUTDOWN_GRACE).await {
        tracing::warn!(
            "an unsent timetable was dropped at shutdown; the next start sends a fresh one"
        );
    }
    result
}

/// One timetable cycle, then its freed heap back to the kernel. The parse
/// peaks at hundreds of MiB (332 MiB on `TfL`'s export) and is freed a moment
/// later, but glibc kept it resident for the rest of the day (313 MiB an
/// hour after a run, 2026-10-31). With the mmap threshold pinned at startup
/// the big buffers are their own mappings, and the trim returns the rest
/// (`ds_runtime::heap`).
async fn timetable_cycle(ctx: &Context) -> anyhow::Result<()> {
    let result = timetable::poll_once(ctx).await;
    // The cycle's model, parts and baseline are dropped by now.
    ds_runtime::heap::release_freed_memory();
    tracing::debug!(
        rss_bytes = ds_runtime::heap::resident_set_bytes(),
        "released the timetable cycle's freed heap"
    );
    result
}

/// SIGTERM (Kubernetes) or Ctrl-C.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(term) => term,
                Err(err) => {
                    tracing::warn!(error = %err, "no SIGTERM handler; Ctrl-C only");
                    let _ = tokio::signal::ctrl_c().await;
                    return;
                }
            };
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
