# ds-pollers

Part of [Distant Signal](https://github.com/Distant-Signal/distant-signal).
The upstream pollers: the eight `poller-*` feed pollers and `poller-transit-schedule`. Six of them talk to the rest of Distant Signal only through the `ingest-stream` envelope (ds-core); `poller-stations`, `poller-incidents` and `poller-ldbws` also use `ds-store`.

## Images

Every push to `main` builds and publishes (`.github/workflows/containers.yml`):

- `ghcr.io/distant-signal/images/poller-incidents`
- `ghcr.io/distant-signal/images/poller-irish-rail-gtfs`
- `ghcr.io/distant-signal/images/poller-irish-rail-live`
- `ghcr.io/distant-signal/images/poller-ldbws`
- `ghcr.io/distant-signal/images/poller-nir-stations`
- `ghcr.io/distant-signal/images/poller-stations`
- `ghcr.io/distant-signal/images/poller-tfl`
- `ghcr.io/distant-signal/images/poller-tocs`
- `ghcr.io/distant-signal/images/poller-transit-schedule`

The deployed versions are pinned by digest in
[ds-deploy](https://github.com/Distant-Signal/ds-deploy). Renovate is
installed there but not running yet, so until it is, a ds-deploy pull
request bumps a pin by hand.

## Bus and ferry services (poller-ldbws)

`poller-ldbws` carries each board's `busServices` and `ferryServices` as
departures with a `mode` label (`bus` or `ferry`), after the board's trains;
train rows have no `mode`. Rare or untracked services are shown and labelled,
not dropped. A bus or ferry item that does not fit the service shape (no
`serviceID`, `std`, `etd` or destination) is logged and skipped without
failing the board. The platform history ignores them, and the consumers
(ingest-writer, the aggregator, the api) must be live before this image is
deployed: an older writer drops `mode` and the rows would look like trains.

## Labelled board gaps (poller-ldbws)

`poller-ldbws` no longer hides two gaps (DS-638; ds-core's
docs/station-board-gaps.md). A board fetched with a smaller `numRows` after a 5xx fallback retry (10, 5, 2,
then 1) that reached that reduced cap carries `truncated_to` (the cap used) on
its `StationSample`: LDBWS gives no sign that more services existed, so a
fallback board of exactly the cap is flagged too (a false positive costs a
note). A board fetched at the normal configured `num_rows` is never labelled,
even when it holds exactly that many services. The ingest-writer upsert writes
`truncated_to` on every sample, so a later full-size board clears the label
by itself (about one poll rotation, roughly 2 minutes at the live cadence,
after a fixed image runs); no data cleanup is needed. A station whose fetch failed after the poller's
retries is sent as a `StationSampleFailure` (schema
`station-sample-failures/1`, on the same station-samples stream) instead of
being skipped silently, with a reason: `timeout`, `network` (connect or
transport), `rate_limited` (HTTP 429), `upstream_error` (5xx) or `other`.
Markers go in their own snapshot after the samples were delivered, never fail
or hold the cycle, and are dropped with a warning if Redis will not take them
within 5 s. An invalid CRS gets no marker (it is flagged by
`ldbws_invalid_crs_station`). Counter `ldbws_station_failures_emitted_total{reason}`.
Gauge `ldbws_stalest_station_info{crs}` is 1 for the station behind
`ldbws_stalest_station_age_seconds` once it has gone unsampled for 5 minutes
(so the stale alert can name it), and 0 for stations that were once flagged and
recovered; never more than one series is 1.
ingest-writer and the api must be on ds-core 0.22.0 first.

## ds-core

The shared crates (`common`, `ds-runtime`, `health-http`, `ingest-stream`, `ds-store`, `ds-lines`) come from
[ds-core](https://github.com/Distant-Signal/ds-core) as git dependencies,
all on one tag (`Cargo.toml`, `[workspace.dependencies]`). Once Renovate
runs here it opens one `renovate/ds-core` PR per ds-core release; until
then, bump every crate's tag together by hand.

To build against a local ds-core checkout beside this one, without
committing anything, pass a patch for each crate, e.g.:

```sh
cargo --config 'patch."https://github.com/Distant-Signal/ds-core".common.path="../ds-core/crates/common"' test
```

## Development

```sh
cargo test --workspace                         # the tests that need no database
uv run scripts/db-tests.py list-passes         # the DB test passes (DATABASE_URL, REDIS_URL)
python3 ../ci/scripts/gen-rust-dockerfiles.py  # regenerate docker/*.Dockerfile
```

The schema, grants and Redis ACL belong to ds-core: a change that needs a
migration or a grant starts there.

## Issues

File them in
[Distant-Signal/distant-signal](https://github.com/Distant-Signal/distant-signal/issues),
with the `area:pollers` label: this repository has Issues turned off. The
contributing guide for every repository is the organisation's
[CONTRIBUTING.md](https://github.com/Distant-Signal/.github/blob/main/CONTRIBUTING.md);
[CLAUDE.md](CLAUDE.md) lists this repository's commands and conventions.

## Licence

AGPL-3.0-or-later (`LICENSE`).
