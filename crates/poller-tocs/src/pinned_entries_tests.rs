//! What a cycle writes to its stream, field by field and in order, for fetch
//! times around midnight and the clock changes. `ingest-writer` is released
//! separately, so a change to these bytes needs a new schema version.
//!
//! Not covered: the start-up cursor, which reads the newest entry's
//! `produced_at` back through `last_produced_at()`. Cover it when
//! `ingest-stream` moves off chrono.

use std::time::Duration;

use clap::Parser;
use ingest_stream::snapshot::SnapshotStream;
use redis::Value;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::config::Config;

const FEED: &str = include_str!("../tests/fixtures/tocs.xml");
/// `[{"fetched_at": "...", "fields": [["v", "1"], ...]}]`, with the pod's name
/// as `POD`.
const ENTRIES: &str = include_str!("../tests/fixtures/entries.json");

/// Deletes the test's stream when dropped, so also when the test panics.
struct Stream {
    client: redis::Client,
    key: String,
}

impl Drop for Stream {
    fn drop(&mut self) {
        // Blocking, as `drop` cannot await. A failure must not panic again.
        let deleted = self
            .client
            .get_connection()
            .and_then(|mut conn| redis::cmd("DEL").arg(&self.key).exec(&mut conn));
        if let Err(error) = deleted {
            eprintln!("could not delete {}: {error}", self.key);
        }
    }
}

fn text(value: &Value) -> String {
    redis::from_redis_value_ref(value).unwrap()
}

/// The newest entry's fields, in the order they were written.
async fn newest_fields(client: &redis::Client, stream: &str) -> Vec<[String; 2]> {
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let reply: Value = redis::cmd("XREVRANGE")
        .arg(&[stream, "+", "-", "COUNT", "1"])
        .query_async(&mut conn)
        .await
        .unwrap();
    let Value::Array(entries) = &reply else {
        panic!("not a list of entries: {reply:?}");
    };
    let [Value::Array(entry)] = entries.as_slice() else {
        panic!("not one entry: {reply:?}");
    };
    let [_, Value::Array(fields)] = entry.as_slice() else {
        panic!("not an id and its fields: {entry:?}");
    };
    let (pairs, rest) = fields.as_chunks::<2>();
    assert_eq!(rest, [], "a field with no value");
    pairs
        .iter()
        .map(|[name, value]| [text(name), text(value)])
        .collect()
}

#[tokio::test]
#[ignore = "requires Redis; run with --ignored (REDIS_URL, default redis://127.0.0.1:6379)"]
async fn a_cycle_writes_the_pinned_entry() {
    let redis_url =
        std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    let redis = redis::Client::open(redis_url.as_str()).unwrap();
    let stream_key = Stream {
        client: redis.clone(),
        key: format!("test-{}:ds:ingest:reference", std::process::id()),
    };
    let key = &stream_key.key;
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string(FEED))
        .mount(&server)
        .await;
    let config = Config::parse_from([
        "poller-tocs",
        "--rdm-tocs-base-url",
        &server.uri(),
        "--rdm-api-key",
        "key",
    ]);
    let client = crate::build_client().unwrap();

    let expected: Vec<serde_json::Value> = serde_json::from_str(ENTRIES).unwrap();
    assert_ne!(expected, [] as [serde_json::Value; 0]);
    let mut wrong = Vec::new();
    for entry in &expected {
        let fetched_at = entry["fetched_at"].as_str().unwrap();
        let stream = SnapshotStream::spawn(
            redis.clone(),
            key,
            ingest_stream::SchemaId::new("tocs", 1).unwrap(),
            "poller-tocs",
            usize::MAX,
        );
        crate::poll_at(&client, &config, &stream, fetched_at.parse().unwrap())
            .await
            .unwrap();
        assert!(stream.shutdown(Duration::from_secs(10)).await, "not sent");

        let pod = ingest_stream::snapshot::producer_id("poller-tocs");
        let mut fields = newest_fields(&redis, key).await;
        for [name, value] in &mut fields {
            if name == "producer" && *value == pod {
                "poller-tocs/POD".clone_into(value);
            }
        }
        if serde_json::json!(fields) != entry["fields"] {
            wrong.push(format!("{fetched_at}: {fields:?}"));
        }
    }

    let mut conn = redis.get_multiplexed_async_connection().await.unwrap();
    let written: usize = redis::cmd("XLEN")
        .arg(key)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert_eq!(written, expected.len());
}
