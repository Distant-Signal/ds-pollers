//! Labelled board gaps (DS-638): a board fetched with a smaller `numRows`
//! after a fallback retry, and cut at that cap, carries
//! `StationSample.truncated_to` (a normal-size board never does), and a station whose fetch failed sends a
//! `StationSampleFailure` (`station-sample-failures/1`) instead of being
//! skipped silently. Both ride the station-samples stream (`sink.rs`).

use common::StationFetchFailure;
use reqwest::StatusCode;

/// `ldbws_station_failures_emitted_total{reason}`: failure markers written to
/// the stream, by reason word.
pub(crate) const FAILURES_EMITTED_METRIC: &str = "ldbws_station_failures_emitted_total";

/// Every reason series at 0, so `rate()` works before the first failure.
pub(crate) fn register_metrics() {
    for reason in ALL_REASONS {
        metrics::counter!(
            ds_runtime::metrics::metric_name(FAILURES_EMITTED_METRIC),
            "reason" => reason.as_str()
        )
        .increment(0);
    }
}

const ALL_REASONS: [StationFetchFailure; 5] = [
    StationFetchFailure::Network,
    StationFetchFailure::Timeout,
    StationFetchFailure::RateLimited,
    StationFetchFailure::UpstreamError,
    StationFetchFailure::Other,
];

/// Counts markers written, per reason.
pub(crate) fn record_emitted(reasons: impl IntoIterator<Item = StationFetchFailure>) {
    for reason in reasons {
        metrics::counter!(
            ds_runtime::metrics::metric_name(FAILURES_EMITTED_METRIC),
            "reason" => reason.as_str()
        )
        .increment(1);
    }
}

/// The `truncated_to` of a board fetched with `num_rows` that carried
/// `service_count` services, when `configured_rows` is the poller's normal
/// `numRows`.
///
/// Only a fallback board is ever labelled: after a 5xx the poller retried with
/// a smaller `num_rows` (10 -> 5 -> 2 -> 1), and if that board reached the
/// reduced cap, services past it may have been dropped, so it is
/// `Some(num_rows)`. A board fetched at the normal size is never labelled, even
/// when it holds exactly `configured_rows` services: that is a full board, the
/// size the product shows. LDBWS says nothing about whether more existed, so a
/// fallback board of exactly the cap is flagged too (a false positive costs a
/// note). Buses and ferries count toward the cap too.
pub(crate) fn truncated_to(
    configured_rows: u32,
    num_rows: u32,
    service_count: usize,
) -> Option<u16> {
    if num_rows == 0
        || num_rows >= configured_rows
        || service_count < usize::try_from(num_rows).unwrap_or(usize::MAX)
    {
        return None;
    }
    Some(u16::try_from(num_rows).unwrap_or(u16::MAX))
}

/// A board fetch that failed after the poller's own retries, carrying the
/// reason word for the marker.
#[derive(Debug)]
pub(crate) struct FetchFailure {
    pub reason: StationFetchFailure,
    pub message: String,
}

impl std::fmt::Display for FetchFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for FetchFailure {}

/// The reason word for an upstream status that ended a station's attempts.
pub(crate) fn classify_status(status: StatusCode) -> StationFetchFailure {
    if status == StatusCode::TOO_MANY_REQUESTS {
        StationFetchFailure::RateLimited
    } else if status.is_server_error() {
        StationFetchFailure::UpstreamError
    } else {
        StationFetchFailure::Other
    }
}

fn classify_transport(err: &reqwest::Error) -> StationFetchFailure {
    if err.is_timeout() {
        StationFetchFailure::Timeout
    } else if err.is_connect() || err.is_body() || err.is_request() {
        StationFetchFailure::Network
    } else {
        StationFetchFailure::Other
    }
}

/// The reason word for a failed station fetch: a [`FetchFailure`]'s own, a
/// transport error found anywhere in the chain (timeout, then network), else
/// `other` (a body that would not parse, a refused budget, a body past its
/// cap).
pub(crate) fn classify(err: &anyhow::Error) -> StationFetchFailure {
    if let Some(failure) = err.downcast_ref::<FetchFailure>() {
        return failure.reason;
    }
    for cause in err.chain() {
        if let Some(err) = cause.downcast_ref::<reqwest::Error>() {
            return classify_transport(err);
        }
    }
    StationFetchFailure::Other
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_normal_size_board_is_never_labelled() {
        assert_eq!(truncated_to(10, 10, 0), None);
        assert_eq!(truncated_to(10, 10, 9), None);
        assert_eq!(truncated_to(10, 10, 10), None);
        assert_eq!(truncated_to(10, 10, 11), None);
    }

    #[test]
    fn a_fallback_board_at_or_over_its_cap_is_labelled() {
        assert_eq!(truncated_to(10, 5, 5), Some(5));
        assert_eq!(truncated_to(10, 5, 7), Some(5));
        assert_eq!(truncated_to(10, 2, 2), Some(2));
        assert_eq!(truncated_to(10, 1, 1), Some(1));
    }

    #[test]
    fn a_fallback_board_under_its_cap_is_complete() {
        assert_eq!(truncated_to(10, 5, 4), None);
        assert_eq!(truncated_to(10, 5, 0), None);
        assert_eq!(truncated_to(10, 2, 1), None);
        assert_eq!(truncated_to(10, 1, 0), None);
    }

    #[test]
    fn a_status_maps_to_its_reason() {
        assert_eq!(
            classify_status(StatusCode::TOO_MANY_REQUESTS),
            StationFetchFailure::RateLimited
        );
        assert_eq!(
            classify_status(StatusCode::INTERNAL_SERVER_ERROR),
            StationFetchFailure::UpstreamError
        );
        assert_eq!(
            classify_status(StatusCode::SERVICE_UNAVAILABLE),
            StationFetchFailure::UpstreamError
        );
        assert_eq!(
            classify_status(StatusCode::UNAUTHORIZED),
            StationFetchFailure::Other
        );
        assert_eq!(
            classify_status(StatusCode::BAD_REQUEST),
            StationFetchFailure::Other
        );
    }

    #[test]
    fn a_typed_failure_keeps_its_reason_through_anyhow_context() {
        let err = anyhow::Error::new(FetchFailure {
            reason: StationFetchFailure::RateLimited,
            message: "429".to_owned(),
        });
        assert_eq!(classify(&err), StationFetchFailure::RateLimited);
        assert_eq!(
            classify(&anyhow::anyhow!("a body that would not parse")),
            StationFetchFailure::Other
        );
    }
}
