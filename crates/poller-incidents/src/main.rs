//! `poller-incidents`: polls the RDM Knowledgebase Incidents feed on an
//! interval and writes the parsed `IncidentMessage`s to Postgres itself
//! (`sink::DbSink`, ingest architecture plan 2c.2).
//!
//! Built against RSPS5050 P-03-00 Rev A, §10. That spec publishes no
//! endpoint path, so `RDM_INCIDENTS_BASE_URL` is the full feed URL from the
//! operator's RDM subscription; requests authenticate with the `x-apikey`
//! header. Production runs this poller against the live feed.

mod config;
#[cfg(test)]
mod pinned_validity_tests;
mod schema;
mod sink;

use std::time::Duration;

use clap::Parser;
use common::ingest::RDM_AUTH_HEADER_NAME;
use config::Config;
use reqwest::Client;

/// Per-request timeout for the RDM fetch.
/// Without this, a peer that accepts the TCP connection but never responds
/// (unlike the connection-refused case) would hang `poll_once` forever —
/// the process wouldn't panic, but it would also never poll again, which
/// defeats the "log and keep the loop alive" resilience goal. 30s is
/// comfortably short relative to the 300s recommended poll interval.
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

/// What `--print-config-defaults` prints (`ds_runtime::service_args`).
fn config_defaults() -> ds_runtime::service_args::ConfigDefaults {
    poller_lifecycle::config_defaults(
        ds_runtime::service_args::ConfigDefaults::for_config::<Config>("poller-incidents")
            .postgres_pool(DEFAULT_MAX_CONNECTIONS)
            .db_role(ds_store::schema::DbRole::Incidents.key()),
    )
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    ds_runtime::service_args::exit_if_print_config_defaults(config_defaults);
    ds_runtime::logging::exit_code(run().await)
}

/// `pg_stat_activity.application_name` of the DB sink's pool.
const APPLICATION_NAME: &str = "distant-signal-poller-incidents";
/// The DB sink's pool: one snapshot at a time, so one connection writes and
/// a second covers the publish-order reads; spec §6.6 gives the role 3.
const DEFAULT_MAX_CONNECTIONS: u32 = 2;

async fn run() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    ds_runtime::logging::init("poller-incidents");

    let config = Config::parse();
    config.validate()?;
    let (lifecycle, progress) = poller_lifecycle::Lifecycle::spawn(&config.health)?;
    let once = common::poller_loop::RunOnce::from_env()?.is_some();
    let client = build_client()?;
    let poll_interval = Duration::from_secs(config.poll_interval_secs);
    let budget = common::poller_loop::post_retry_budget(poll_interval);

    if config.metrics.metrics_enabled {
        ds_runtime::metrics::install(config.metrics_port)?;
    }
    poller_http::register_metrics(&["incidents"], &["incidents"]);
    let sink = db_sink(&config, &progress, budget).await?;
    lifecycle.sink_connected();
    tracing::info!(
        row_heartbeat = config.incidents_row_heartbeat,
        "writing incident snapshots to Postgres"
    );
    // Plan 4.6: the startup cursor is the freshness row. At SIGTERM a
    // snapshot being written finishes (its text-changed XADD and removal
    // inference included) before the pod exits.
    let poll_loop = common::poller_loop::run_poll_loop_with_source(
        "incidents",
        common::ingest::CursorSource::db(|| ds_store::freshness::last_incidents_fetch(&sink.pool)),
        poll_interval,
        // Installed above.
        false,
        config.metrics_port,
        &progress,
        || lifecycle.track(poll_once(&client, &config, &sink)),
    );
    let result = lifecycle.run(Box::pin(poll_loop), once).await;
    sink.pool.close().await;
    result
}

/// The DB sink's dependencies, in startup order: Postgres (waited for, as
/// every DB service does), the schema gate as the `incidents` role, the line
/// catalogue for the matcher, and the Redis client (lazy: it connects per
/// publish, so a Redis outage never blocks startup or ingest).
async fn db_sink(
    config: &Config,
    progress: &ds_runtime::progress::Progress,
    budget: Duration,
) -> anyhow::Result<sink::DbSink<sink::RedisPublisher>> {
    let database_url = config
        .database_url
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("poller-incidents needs DATABASE_URL"))?;
    let redis_url = config
        .redis_url
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("poller-incidents needs REDIS_URL"))?;

    // Before any DB work: a broken catalogue is a configuration error.
    let lines = ds_lines::parse_lines(&config.lines_dir)?;
    anyhow::ensure!(
        !lines.is_empty(),
        "no line definitions in {}: refusing to write incidents with an empty catalogue \
         (every affected_lines would be cleared)",
        config.lines_dir
    );
    let matcher = common::matcher::LineMatcher::new(&lines);

    // The db_pool_* series at 0 (the recorder is installed above).
    ds_store::pool::register_metrics();
    let pool = ds_store::pool::PoolSettings::from_env(APPLICATION_NAME, DEFAULT_MAX_CONNECTIONS)?
        .connect_until_ready(database_url.expose(), Some(progress))
        .await?;
    ds_store::schema::wait_for_schema(&pool, ds_store::schema::DbRole::Incidents, Some(progress))
        .await?;
    // The inference's metrics (`api_`-prefixed: the api registered them
    // first, and the chart's alert sums them across pods).
    ds_store::incidents::removal::register_metrics();

    let redis_url = ds_runtime::redis_auth::redis_url_with_credentials(
        redis_url.expose(),
        config.redis_username.as_deref(),
        config.redis_password.as_ref(),
    )?;
    let redis = redis::Client::open(redis_url.expose())?;

    Ok(sink::DbSink {
        pool,
        matcher,
        heartbeat: ds_store::incidents::RowHeartbeat::from_flag(config.incidents_row_heartbeat),
        publisher: sink::RedisPublisher(redis),
        budget,
    })
}

async fn poll_once(
    client: &Client,
    config: &Config,
    sink: &sink::DbSink<sink::RedisPublisher>,
) -> anyhow::Result<()> {
    let body = fetch_incidents_xml(client, config).await?;
    let parsed = schema::parse_incidents(&body)?;

    tracing::info!(
        count = parsed.incidents.len(),
        skipped = parsed.skipped,
        document_closed = parsed.document_closed,
        complete = parsed.complete(),
        "parsed incidents from RDM feed"
    );
    metrics::counter!(ds_runtime::metrics::metric_name(
        "poller_incidents_skipped_elements_total"
    ))
    .increment(parsed.skipped);

    // The whole feed, with whether it IS the whole feed: "no longer
    // listed" is inferred only from complete snapshots (see
    // `common::IncidentSnapshot`).
    let snapshot = parsed.into_snapshot();
    sink.publish(&snapshot)
        .await
        .map_err(sink::SinkError::into_anyhow)
}

/// The most of the incidents body read (decoded). The feed is a few
/// hundred KB to a few MB of XML in a bad disruption; 32 MiB is a wide
/// margin.
const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

async fn fetch_incidents_xml(client: &Client, config: &Config) -> anyhow::Result<String> {
    fetch_capped(
        client,
        &config.rdm_incidents_base_url,
        config.rdm_api_key.expose(),
        MAX_BODY_BYTES,
    )
    .await
}

async fn fetch_capped(
    client: &Client,
    url: &str,
    api_key: &str,
    cap: usize,
) -> anyhow::Result<String> {
    // Header per RSPS5050 P-03-00 Rev A §10 — corroborated for the RDM
    // platform generally via a different product's confirmed example, not
    // proven specifically for this product.
    let response = client
        .get(url)
        .header(RDM_AUTH_HEADER_NAME, api_key)
        .send()
        .await?;
    let response = poller_http::ensure_success(response, "incidents")?;

    Ok(poller_http::read_capped_text(response, cap, "incidents").await?)
}

#[cfg(test)]
mod tests {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    #[tokio::test]
    async fn an_oversized_body_fails_the_cycle() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![b'x'; 4096]))
            .mount(&server)
            .await;
        let client = Client::new();
        let ok = fetch_capped(&client, &server.uri(), "k", 4096).await;
        assert_eq!(ok.unwrap().len(), 4096);
        let err = fetch_capped(&client, &server.uri(), "k", 4095)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("exceeded"), "{err}");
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
        let client = build_client().unwrap();
        let err = fetch_capped(&client, &origin.uri(), "k", 4096)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("redirect"), "{err}");
        assert!(target.received_requests().await.unwrap().is_empty());
    }
}
