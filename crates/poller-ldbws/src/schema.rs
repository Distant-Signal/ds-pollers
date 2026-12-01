//! RDM Live Departure Board (`GetDepBoardWithDetails`) JSON schema and its
//! mapping to `common::StationDeparture`.
//!
//! Field names below are transcribed verbatim from a Swagger 2.0 spec
//! fetched and parsed directly during planning (see the implementation
//! plan's "Current relevant code" section for the source and exact
//! `definitions` block). High confidence on field names/types; the base
//! URL's exact product-slug segment is the genuinely unconfirmed fact,
//! handled in `config.rs` (as are the request-volume knobs), not here.

use anyhow::Result;
use common::{ServiceMode, StationDeparture};
use serde::{Deserialize, Deserializer};

/// Reads JSON `null` as the type's default, as a missing key already is
/// with `#[serde(default)]`. LDBWS writes absent lists and flags as explicit
/// `null`s (an empty overnight board's `"trainServices": null`, for one),
/// and a plain `#[serde(default)] Vec` rejects `null`, failing the whole
/// station's board.
fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Deserialize)]
struct RdmStationBoard {
    #[serde(
        default,
        rename = "trainServices",
        deserialize_with = "null_as_default"
    )]
    trains: Vec<RdmServiceItem>,
    /// Replacement bus services. Kept as raw JSON so that a `null`, a value
    /// of the wrong shape or one odd item can never fail the whole board:
    /// [`other_mode_items`] decodes it item by item.
    #[serde(default, rename = "busServices")]
    buses: serde_json::Value,
    #[serde(default, rename = "ferryServices")]
    ferries: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct RdmServiceItem {
    /// RDM/LDBWS's `serviceID`: a board-relative token for chaining into
    /// `GetServiceDetails`. Darwin documents no stability guarantee for it,
    /// but in practice it embeds the Darwin RID serial and this station's
    /// own TIPLOC (see `common::service_id_tiploc`, used only as a hint).
    /// The public `GetDepBoardWithDetails` item this schema mirrors carries
    /// no Darwin `rid`, no CIF `uid` and no service-start date (`sdd`) --
    /// those appear only on the staff (`LDBSVWS`) API or the Darwin Push
    /// Port, neither of which this app consumes. `rsid` (below) is the one
    /// identifier it shares with the CIF timetable.
    #[serde(rename = "serviceID")]
    service_id: String,
    /// Missing or `null`: the service is kept with an empty operator
    /// (as `parse_arrivals` already does), never dropped and never a reason
    /// to fail the whole board.
    #[serde(default, rename = "operatorCode")]
    operator_code: Option<String>,
    /// Missing or `null`: no destination, so `parse_departures` skips the
    /// service (logged) rather than failing the board.
    #[serde(default, deserialize_with = "null_as_default")]
    destination: Vec<RdmServiceLocation>,
    std: String,
    etd: String,
    /// Missing or `null` reads as not cancelled.
    #[serde(default, rename = "isCancelled", deserialize_with = "null_as_default")]
    is_cancelled: bool,
    #[serde(default, rename = "cancelReason")]
    cancel_reason: Option<String>,
    #[serde(default, rename = "delayReason")]
    delay_reason: Option<String>,
    #[serde(
        default,
        rename = "subsequentCallingPoints",
        deserialize_with = "null_as_default"
    )]
    subsequent_calling_points: Vec<RdmCallingPointList>,
    /// The CURRENT (not "planned") platform this station's own departure
    /// board reports for this service -- Darwin/RDM merges any late
    /// alteration into this single field and does not separately expose
    /// what was originally published. `None` both when the key is absent
    /// AND when it's present as JSON `null` (an unallocated platform) --
    /// this API gives no way to tell those two "unknown" cases apart, so
    /// neither is fabricated as a distinct state. `parse_departures` copies
    /// this straight into `StationDeparture.platform`; a genuine
    /// planned-vs-actual distinction is reconstructed downstream, across
    /// polls, by `platform_history::PlatformHistory` -- this feed has no
    /// such distinction of its own to parse.
    #[serde(default)]
    platform: Option<String>,
    /// The Retail Service ID (e.g. `"GW123400"`), the same value the CIF
    /// `BX` record carries (`schedule_destination_departures.rsid`). Not
    /// unique per day on its own; `api::data::train_resolve` and
    /// `api::data::stop_board` pair it with station and time. `None` when
    /// absent or `null`.
    #[serde(default)]
    rsid: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RdmCallingPointList {
    #[serde(default, rename = "callingPoint", deserialize_with = "null_as_default")]
    calling_point: Vec<RdmCallingPoint>,
}

#[derive(Debug, Deserialize)]
struct RdmCallingPoint {
    crs: String,
    #[serde(default, rename = "locationName")]
    location_name: Option<String>,
    #[serde(default)]
    st: Option<String>,
    #[serde(default)]
    et: Option<String>,
    #[serde(default)]
    at: Option<String>,
    #[serde(default, rename = "isCancelled", deserialize_with = "null_as_default")]
    is_cancelled: bool,
}

#[derive(Debug, Deserialize)]
struct RdmServiceLocation {
    crs: String,
}

fn parse_hhmm(s: &str) -> Option<chrono::NaiveTime> {
    chrono::NaiveTime::parse_from_str(s, "%H:%M").ok()
}

/// Computes minutes of delay between a scheduled ("std") and estimated
/// ("etd") departure time-of-day string. LDBWS's `etd` field is not always
/// a time — it may be a status word like `"On time"`, `"Delayed"`, or
/// `"Cancelled"` — so this returns `0` whenever `etd` isn't itself a valid
/// "HH:MM" time (including `"On time"`: no delay to report, and any other
/// status word: `is_cancelled`/`delay_reason` already carry the more
/// precise signal, and there's no time to diff against).
///
/// Handles the midnight wraparound case (e.g. std="23:55", etd="00:05" is
/// a 10-minute delay, not -1430).
///
/// A small negative `diff` is NOT a wraparound, though -- Darwin routinely
/// publishes an `etd` a minute or two BEFORE `std` for a re-timed or
/// early-running service. Applying the +1440 correction uniformly to every
/// negative diff (the previous behaviour here) turned that ordinary "1
/// minute early" case into a reported ~1439-minute delay, which then
/// skewed the aggregator's averaged per-line delay stats into a false
/// "delays" severity tier from a single bad sample. A genuine midnight
/// wraparound instead produces a diff close to -1440 (std shortly before
/// midnight, etd shortly after) -- so only a diff more negative than
/// `WRAPAROUND_THRESHOLD_MINUTES` is treated as a wraparound; anything
/// less negative than that is just an early/on-time service and clamps to
/// 0 delay.
const WRAPAROUND_THRESHOLD_MINUTES: i64 = -720;

#[expect(
    clippy::cast_possible_truncation,
    reason = "a difference of two times of day, within +-1440 minutes"
)]
pub(crate) fn compute_delay_minutes(std: &str, etd: &str) -> i32 {
    let (Some(scheduled), Some(estimated)) = (parse_hhmm(std), parse_hhmm(etd)) else {
        return 0;
    };

    let diff = (estimated - scheduled).num_minutes();
    if diff < WRAPAROUND_THRESHOLD_MINUTES {
        (diff + 1440) as i32
    } else if diff < 0 {
        0
    } else {
        diff as i32
    }
}

/// Flattens every calling point Darwin marks `isCancelled: true` across all
/// of a service's `subsequentCallingPoints` entries (a service can report
/// more than one when it splits/joins) into a single CRS list. A calling
/// point that was never scheduled for this service doesn't appear in
/// `subsequentCallingPoints` at all, so nothing here can mistake a normal
/// fast-service stopping pattern for a genuine skip.
fn extract_skipped_stations(service: &RdmServiceItem) -> Vec<String> {
    service
        .subsequent_calling_points
        .iter()
        .flat_map(|list| list.calling_point.iter())
        .filter(|cp| cp.is_cancelled)
        .map(|cp| cp.crs.clone())
        .collect()
}

/// Flattens a service's `subsequentCallingPoints` lists (one per portion
/// of a split/joining service) into one compact list in board order. A
/// stop reported by more than one list (the shared part of a split) is
/// kept once, keyed on `(crs, st)`. Blank strings are stored as absent.
fn extract_calling_points(service: &RdmServiceItem) -> Vec<common::BoardCallingPoint> {
    #[expect(
        clippy::ref_option,
        reason = "callers hold the Option by reference in a struct field"
    )]
    fn non_blank(value: &Option<String>) -> Option<String> {
        value
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    }
    let mut out: Vec<common::BoardCallingPoint> = Vec::new();
    for cp in service
        .subsequent_calling_points
        .iter()
        .flat_map(|list| list.calling_point.iter())
    {
        let st = non_blank(&cp.st);
        if out
            .iter()
            .any(|seen| seen.crs.eq_ignore_ascii_case(&cp.crs) && seen.st == st)
        {
            continue;
        }
        out.push(common::BoardCallingPoint {
            crs: cp.crs.trim().to_uppercase(),
            location_name: non_blank(&cp.location_name),
            st,
            et: non_blank(&cp.et),
            at: non_blank(&cp.at),
            is_cancelled: cp.is_cancelled,
        });
    }
    out
}

/// Decodes a `busServices` or `ferryServices` value into service items,
/// one at a time. `null`, an absent key or a value that is not an array is
/// an empty list; an item that does not fit the service shape (no
/// `serviceID`, `std` or `etd`, or a field of the wrong type) is logged and
/// left out, so the rest of the board is kept. Unknown fields are ignored.
fn other_mode_items(value: &serde_json::Value, kind: &str) -> Vec<RdmServiceItem> {
    let serde_json::Value::Array(items) = value else {
        if !value.is_null() {
            tracing::warn!(kind, "service list is not an array, ignoring it");
        }
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| match serde_json::from_value::<RdmServiceItem>(item.clone()) {
            Ok(service) => Some(service),
            Err(error) => {
                tracing::warn!(kind, %error, "service does not fit the board item shape, skipping");
                None
            }
        })
        .collect()
}

/// Maps one service item to a departure, `None` (logged) when it has no
/// destination. `mode` is `None` for a train and carried through for a bus
/// or ferry. The same field mapping serves all three.
fn to_departure(service: &RdmServiceItem, mode: Option<ServiceMode>) -> Option<StationDeparture> {
    let Some(destination) = service.destination.first() else {
        tracing::warn!(service_id = %service.service_id, "service has no destination, skipping");
        return None;
    };

    Some(StationDeparture {
        service_id: service.service_id.clone(),
        operator: service.operator_code.clone().unwrap_or_default(),
        destination_crs: destination.crs.clone(),
        scheduled: service.std.clone(),
        estimated: service.etd.clone(),
        is_cancelled: service.is_cancelled,
        delay_minutes: compute_delay_minutes(&service.std, &service.etd),
        cancel_reason: service.cancel_reason.clone(),
        delay_reason: service.delay_reason.clone(),
        headcode: None,
        skipped_stations: extract_skipped_stations(service),
        platform: service.platform.clone(),
        // See `StationDeparture.planned_platform`'s own doc
        // comment -- this single-poll parse has no history to draw
        // a "planned" value from; `platform_history::PlatformHistory`
        // fills this in afterwards, once per polled station, from
        // this process's own memory of earlier polls.
        planned_platform: None,
        rsid: service
            .rsid
            .as_deref()
            .map(str::trim)
            .filter(|r| !r.is_empty())
            .map(str::to_string),
        calling_points: extract_calling_points(service),
        mode,
    })
}

/// Maps one RDM `GetDepBoardWithDetails` JSON response body into the
/// `StationDeparture`s for that station: the `trainServices` first, in board
/// order and with no `mode`, then the `busServices` (`mode: bus`) and the
/// `ferryServices` (`mode: ferry`), each in board order. A service missing a
/// destination is skipped (logged, not fabricated) rather than guessing a
/// CRS. `headcode` is always `None`: confirmed absent from this API's
/// schema entirely.
pub(crate) fn parse_departures(json: &str) -> Result<Vec<StationDeparture>> {
    parse_board(json).map(|board| board.departures)
}

/// A parsed departure board: its departures, and how many services the
/// response carried (every train, bus and ferry item as sent, including any
/// `departures` dropped for having no destination), which is what a
/// `numRows` cap is compared with.
#[derive(Debug)]
pub(crate) struct ParsedBoard {
    pub departures: Vec<StationDeparture>,
    pub service_count: usize,
}

/// [`parse_departures`], keeping the response's service count.
pub(crate) fn parse_board(json: &str) -> Result<ParsedBoard> {
    let board: RdmStationBoard = serde_json::from_str(json)?;
    let buses = other_mode_items(&board.buses, "bus");
    let ferries = other_mode_items(&board.ferries, "ferry");
    let service_count = board.trains.len() + buses.len() + ferries.len();

    let departures = board
        .trains
        .iter()
        .filter_map(|service| to_departure(service, None))
        .chain(
            buses
                .iter()
                .filter_map(|service| to_departure(service, Some(ServiceMode::Bus))),
        )
        .chain(
            ferries
                .iter()
                .filter_map(|service| to_departure(service, Some(ServiceMode::Ferry))),
        )
        .collect();
    Ok(ParsedBoard {
        departures,
        service_count,
    })
}

/// One `trainServices` item of an RDM arrival board
/// (`GetArrBoardWithDetails`, DS-152): the departure board's service item
/// with `sta`/`eta` instead of `std`/`etd`, and `previousCallingPoints`
/// instead of `subsequentCallingPoints` (not kept: the api matches a row by
/// RSID and time, `api::data::stop_board`).
#[derive(Debug, Deserialize)]
struct RdmArrivalItem {
    #[serde(rename = "serviceID")]
    service_id: String,
    #[serde(default, rename = "operatorCode")]
    operator_code: Option<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    origin: Vec<RdmServiceLocation>,
    #[serde(default)]
    sta: Option<String>,
    #[serde(default)]
    eta: Option<String>,
    #[serde(default, rename = "isCancelled", deserialize_with = "null_as_default")]
    is_cancelled: bool,
    #[serde(default)]
    platform: Option<String>,
    #[serde(default)]
    rsid: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RdmArrivalBoard {
    #[serde(
        default,
        rename = "trainServices",
        deserialize_with = "null_as_default"
    )]
    train_services: Vec<RdmArrivalItem>,
}

/// Maps one RDM `GetArrBoardWithDetails` JSON body into
/// `common::StationArrival`s (DS-152). A row with no `sta` (a service that
/// only departs from here) is left out: it is not an arrival. Blank strings
/// are stored as absent.
pub(crate) fn parse_arrivals(json: &str) -> Result<Vec<common::StationArrival>> {
    fn non_blank(value: Option<&str>) -> Option<String> {
        value
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    }
    let board: RdmArrivalBoard = serde_json::from_str(json)?;
    Ok(board
        .train_services
        .into_iter()
        .filter_map(|service| {
            let scheduled = non_blank(service.sta.as_deref())?;
            Some(common::StationArrival {
                service_id: service.service_id,
                operator: service.operator_code.unwrap_or_default(),
                origin_crs: service
                    .origin
                    .first()
                    .and_then(|o| non_blank(Some(&o.crs)))
                    .map(|crs| crs.to_ascii_uppercase()),
                scheduled,
                estimated: non_blank(service.eta.as_deref()).unwrap_or_default(),
                is_cancelled: service.is_cancelled,
                platform: non_blank(service.platform.as_deref()),
                rsid: non_blank(service.rsid.as_deref()),
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn on_time_etd_has_zero_delay() {
        assert_eq!(compute_delay_minutes("10:00", "On time"), 0);
    }

    #[test]
    fn normal_delay_is_computed() {
        assert_eq!(compute_delay_minutes("10:00", "10:05"), 5);
    }

    #[test]
    fn midnight_wraparound_is_handled() {
        assert_eq!(compute_delay_minutes("23:55", "00:05"), 10);
    }

    #[test]
    fn a_slightly_early_estimate_clamps_to_zero_not_1439_minutes() {
        // The real bug: a re-timed/early-running service with etd a minute
        // or two before std used to get the same +1440 wraparound
        // correction as a genuine midnight rollover, reporting ~1439
        // minutes of "delay" for a train that's actually early or on time.
        assert_eq!(compute_delay_minutes("10:05", "10:03"), 0);
        assert_eq!(compute_delay_minutes("10:05", "10:04"), 0);
        assert_eq!(compute_delay_minutes("00:10", "00:05"), 0);
    }

    #[test]
    fn a_genuine_midnight_wraparound_still_gets_the_1440_correction() {
        // Regression guard for the fix above: only a large negative diff
        // (std shortly before midnight, etd shortly after) should still be
        // treated as a wraparound, not just clamped to 0.
        assert_eq!(compute_delay_minutes("23:58", "00:02"), 4);
        assert_eq!(compute_delay_minutes("23:00", "00:30"), 90);
    }

    #[test]
    fn a_diff_right_at_the_wraparound_threshold_is_still_early_not_wrapped() {
        // -720 minutes (12 hours) is a plausible same-day "early" diff for
        // a std/etd pair on opposite sides of noon, not a real wraparound
        // -- it must clamp to 0, not add 1440 and report a 720-minute
        // delay.
        assert_eq!(compute_delay_minutes("12:00", "00:00"), 0);
    }

    #[test]
    fn non_time_status_word_has_zero_delay() {
        assert_eq!(compute_delay_minutes("10:00", "Cancelled"), 0);
        assert_eq!(compute_delay_minutes("10:00", "Delayed"), 0);
    }

    #[test]
    fn identical_times_have_zero_delay() {
        assert_eq!(compute_delay_minutes("10:00", "10:00"), 0);
    }

    const SAMPLE_JSON: &str = r#"
        {
            "generatedAt": "2026-07-06T10:00:00Z",
            "locationName": "London Paddington",
            "crs": "PAD",
            "trainServices": [
                {
                    "serviceID": "yjnJDu6rXAM6MhtwfOUZZg==",
                    "operator": "Great Western Railway",
                    "operatorCode": "GW",
                    "destination": [{"locationName": "Reading", "crs": "RDG"}],
                    "origin": [{"locationName": "London Paddington", "crs": "PAD"}],
                    "std": "10:00",
                    "etd": "10:05",
                    "platform": "6",
                    "isCancelled": false,
                    "cancelReason": null,
                    "delayReason": "This train has been delayed by a signalling problem",
                    "rsid": "GW123400",
                    "serviceType": "train"
                },
                {
                    "serviceID": "abc123==",
                    "operator": "Great Western Railway",
                    "operatorCode": "GW",
                    "destination": [{"locationName": "Oxford", "crs": "OXF"}],
                    "origin": [{"locationName": "London Paddington", "crs": "PAD"}],
                    "std": "10:15",
                    "etd": "On time",
                    "platform": "9",
                    "isCancelled": false,
                    "cancelReason": null,
                    "delayReason": null,
                    "rsid": "GW123500",
                    "serviceType": "train",
                    "subsequentCallingPoints": [
                        {
                            "callingPoint": [
                                {"locationName": "Didcot Parkway", "crs": "DID", "st": "10:22", "isCancelled": true},
                                {"locationName": "Oxford", "crs": "OXF", "st": "10:40", "isCancelled": false}
                            ]
                        }
                    ]
                },
                {
                    "serviceID": "def456==",
                    "operator": "Great Western Railway",
                    "operatorCode": "GW",
                    "destination": [{"locationName": "Bristol Temple Meads", "crs": "BRI"}],
                    "origin": [{"locationName": "London Paddington", "crs": "PAD"}],
                    "std": "10:30",
                    "etd": "Cancelled",
                    "platform": null,
                    "isCancelled": true,
                    "cancelReason": "This train has been cancelled because of a fault on this train",
                    "delayReason": null,
                    "rsid": "GW123600",
                    "serviceType": "train"
                }
            ]
        }
    "#;

    #[test]
    fn parses_sample_board_and_maps_every_field() {
        let departures = parse_departures(SAMPLE_JSON).expect("sample JSON should parse");
        assert_eq!(departures.len(), 3);

        let first = &departures[0];
        assert_eq!(first.service_id, "yjnJDu6rXAM6MhtwfOUZZg==");
        assert_eq!(first.operator, "GW");
        assert_eq!(first.destination_crs, "RDG");
        assert_eq!(first.scheduled, "10:00");
        assert_eq!(first.estimated, "10:05");
        assert!(!first.is_cancelled);
        assert_eq!(first.delay_minutes, 5);
        assert_eq!(first.cancel_reason, None);
        assert_eq!(
            first.delay_reason,
            Some("This train has been delayed by a signalling problem".to_string())
        );
        assert_eq!(first.headcode, None);
        assert_eq!(first.skipped_stations, Vec::<String>::new());
        assert_eq!(first.platform, Some("6".to_string()));
        // `planned_platform` is filled in later by `PlatformHistory` (see
        // `platform_history.rs`), never by this parsing step -- a single
        // JSON body carries no cross-poll history of its own.
        assert_eq!(first.planned_platform, None);
        assert_eq!(first.rsid.as_deref(), Some("GW123400"));
        assert_eq!(first.calling_points, []);

        let second = &departures[1];
        assert_eq!(second.estimated, "On time");
        assert_eq!(second.delay_minutes, 0);
        assert!(!second.is_cancelled);
        assert_eq!(second.skipped_stations, vec!["DID".to_string()]);
        assert_eq!(second.platform, Some("9".to_string()));
        assert_eq!(second.rsid.as_deref(), Some("GW123500"));
        assert_eq!(
            second.calling_points,
            vec![
                common::BoardCallingPoint {
                    crs: "DID".to_string(),
                    location_name: Some("Didcot Parkway".to_string()),
                    st: Some("10:22".to_string()),
                    et: None,
                    at: None,
                    is_cancelled: true,
                },
                common::BoardCallingPoint {
                    crs: "OXF".to_string(),
                    location_name: Some("Oxford".to_string()),
                    st: Some("10:40".to_string()),
                    et: None,
                    at: None,
                    is_cancelled: false,
                },
            ]
        );

        let third = &departures[2];
        assert!(third.is_cancelled);
        assert_eq!(third.delay_minutes, 0);
        assert_eq!(
            third.cancel_reason,
            Some("This train has been cancelled because of a fault on this train".to_string())
        );
        assert_eq!(third.skipped_stations, Vec::<String>::new());
        // The sample fixture's third service has `"platform": null` -- an
        // unallocated platform, distinct from the field being absent
        // entirely (also `None` on the wire, but a genuinely different
        // real-world fact -- see `RdmServiceItem::platform`'s own doc
        // comment).
        assert_eq!(third.platform, None);
    }

    #[test]
    fn skipped_stations_flattens_multiple_calling_point_lists() {
        // A split/joined service reports more than one callingPointList
        // (one per association) — both must be flattened into one result.
        let service = RdmServiceItem {
            service_id: "svc".to_string(),
            operator_code: Some("GW".to_string()),
            destination: vec![RdmServiceLocation {
                crs: "BRI".to_string(),
            }],
            std: "10:00".to_string(),
            etd: "On time".to_string(),
            is_cancelled: false,
            cancel_reason: None,
            delay_reason: None,
            subsequent_calling_points: vec![
                RdmCallingPointList {
                    calling_point: vec![
                        RdmCallingPoint {
                            crs: "DID".to_string(),
                            location_name: None,
                            st: None,
                            et: None,
                            at: None,
                            is_cancelled: true,
                        },
                        RdmCallingPoint {
                            crs: "SWI".to_string(),
                            location_name: None,
                            st: None,
                            et: None,
                            at: None,
                            is_cancelled: false,
                        },
                    ],
                },
                RdmCallingPointList {
                    calling_point: vec![RdmCallingPoint {
                        crs: "BRI".to_string(),
                        location_name: None,
                        st: None,
                        et: None,
                        at: None,
                        is_cancelled: true,
                    }],
                },
            ],
            platform: None,
            rsid: None,
        };
        let mut skipped = extract_skipped_stations(&service);
        skipped.sort();
        assert_eq!(skipped, vec!["BRI".to_string(), "DID".to_string()]);
    }

    #[test]
    fn skipped_stations_empty_when_no_calling_points_reported() {
        let service = RdmServiceItem {
            service_id: "svc".to_string(),
            operator_code: Some("GW".to_string()),
            destination: vec![RdmServiceLocation {
                crs: "BRI".to_string(),
            }],
            std: "10:00".to_string(),
            etd: "On time".to_string(),
            is_cancelled: false,
            cancel_reason: None,
            delay_reason: None,
            subsequent_calling_points: vec![],
            platform: None,
            rsid: None,
        };
        assert_eq!(extract_skipped_stations(&service), Vec::<String>::new());
    }

    #[test]
    fn service_with_no_destination_is_skipped() {
        let json = r#"
            {
                "trainServices": [
                    {
                        "serviceID": "x==",
                        "operator": "Test",
                        "operatorCode": "TT",
                        "destination": [],
                        "std": "10:00",
                        "etd": "On time",
                        "isCancelled": false
                    }
                ]
            }
        "#;
        let departures = parse_departures(json).expect("should parse despite empty destination");
        assert_eq!(departures.len(), 0);
    }

    #[test]
    fn a_missing_null_or_blank_rsid_decodes_as_none() {
        let json = r#"
            {
                "trainServices": [
                    {"serviceID": "a", "operatorCode": "SW", "destination": [{"crs": "WAT"}],
                     "std": "10:00", "etd": "On time", "isCancelled": false},
                    {"serviceID": "b", "operatorCode": "SW", "destination": [{"crs": "WAT"}],
                     "std": "10:05", "etd": "On time", "isCancelled": false, "rsid": null},
                    {"serviceID": "c", "operatorCode": "SW", "destination": [{"crs": "WAT"}],
                     "std": "10:10", "etd": "On time", "isCancelled": false, "rsid": " "}
                ]
            }
        "#;
        let departures = parse_departures(json).expect("should parse");
        assert_eq!(departures.len(), 3);
        assert!(departures.iter().all(|d| d.rsid.is_none()));
    }

    #[test]
    #[allow(
        clippy::similar_names,
        reason = "only rustc 1.88's clippy flags these names, so #[expect] can't be used"
    )]
    fn calling_points_keep_et_and_at_and_collapse_a_split_services_shared_stops() {
        let json = r#"
            {
                "trainServices": [
                    {"serviceID": "a", "operatorCode": "SN", "destination": [{"crs": "LIT"}, {"crs": "BOG"}],
                     "std": "10:00", "etd": "10:04", "isCancelled": false, "rsid": "SN123400",
                     "subsequentCallingPoints": [
                        {"callingPoint": [
                            {"locationName": "Clapham Junction", "crs": "CLJ", "st": "10:07", "et": "10:11"},
                            {"locationName": "Horsham", "crs": "HRH", "st": "10:50", "et": "Delayed"},
                            {"locationName": "Littlehampton", "crs": "LIT", "st": "11:40", "et": "Cancelled", "isCancelled": true}
                        ]},
                        {"callingPoint": [
                            {"locationName": "Clapham Junction", "crs": "CLJ", "st": "10:07", "et": "10:11"},
                            {"locationName": "Horsham", "crs": "HRH", "st": "10:50", "et": "Delayed"},
                            {"locationName": "Bognor Regis", "crs": "BOG", "st": "11:45", "at": "", "et": "On time"}
                        ]}
                     ]}
                ]
            }
        "#;
        let departures = parse_departures(json).expect("should parse");
        let cps = &departures[0].calling_points;
        let crs: Vec<&str> = cps.iter().map(|cp| cp.crs.as_str()).collect();
        assert_eq!(crs, vec!["CLJ", "HRH", "LIT", "BOG"]);
        assert_eq!(cps[1].et.as_deref(), Some("Delayed"));
        assert!(cps[2].is_cancelled);
        // A blank `at` is stored as absent, not as an empty string.
        assert_eq!(cps[3].at, None);
        assert_eq!(departures[0].skipped_stations, vec!["LIT".to_string()]);
    }

    #[test]
    fn stored_calling_points_are_compact_and_round_trip() {
        let departures = parse_departures(SAMPLE_JSON).expect("sample JSON should parse");
        let stored = serde_json::to_value(&departures[1]).unwrap();
        assert_eq!(
            stored["calling_points"],
            serde_json::json!([
                {"crs": "DID", "n": "Didcot Parkway", "st": "10:22", "x": true},
                {"crs": "OXF", "n": "Oxford", "st": "10:40"},
            ])
        );
        assert_eq!(stored["rsid"], "GW123500");
        let back: StationDeparture = serde_json::from_value(stored).unwrap();
        assert_eq!(back.calling_points, departures[1].calling_points);
    }

    /// An arrival board in the shape of the RDM `GetArrBoardWithDetails`
    /// schema (made-up services).
    const ARRIVALS_JSON: &str = r#"
        {
            "generatedAt": "2026-10-26T10:00:00Z",
            "locationName": "Leeds",
            "crs": "LDS",
            "trainServices": [
                {
                    "serviceID": "1234567LEEDS___",
                    "operator": "Northern",
                    "operatorCode": "NT",
                    "origin": [{"locationName": "York", "crs": "YRK"}],
                    "destination": [{"locationName": "Leeds", "crs": "LDS"}],
                    "sta": "10:30",
                    "eta": "10:34",
                    "platform": "12",
                    "isCancelled": false,
                    "rsid": "NT123400",
                    "previousCallingPoints": [
                        {"callingPoint": [{"locationName": "York", "crs": "YRK", "st": "10:00", "at": "On time"}]}
                    ]
                },
                {
                    "serviceID": "7654321LEEDS___",
                    "operatorCode": "TP",
                    "origin": [{"locationName": "Hull", "crs": "HUL"}],
                    "sta": "10:41",
                    "eta": "Cancelled",
                    "platform": null,
                    "isCancelled": true
                },
                {
                    "serviceID": "1111111LEEDS___",
                    "operatorCode": "NT",
                    "std": "10:45",
                    "etd": "On time"
                }
            ]
        }
    "#;

    #[test]
    fn parses_an_arrival_board() {
        let arrivals = parse_arrivals(ARRIVALS_JSON).expect("arrivals parse");
        assert_eq!(
            arrivals,
            vec![
                common::StationArrival {
                    service_id: "1234567LEEDS___".to_string(),
                    operator: "NT".to_string(),
                    origin_crs: Some("YRK".to_string()),
                    scheduled: "10:30".to_string(),
                    estimated: "10:34".to_string(),
                    is_cancelled: false,
                    platform: Some("12".to_string()),
                    rsid: Some("NT123400".to_string()),
                },
                common::StationArrival {
                    service_id: "7654321LEEDS___".to_string(),
                    operator: "TP".to_string(),
                    origin_crs: Some("HUL".to_string()),
                    scheduled: "10:41".to_string(),
                    estimated: "Cancelled".to_string(),
                    is_cancelled: true,
                    platform: None,
                    rsid: None,
                },
            ],
            "a row with no sta is a departure, not an arrival"
        );
    }

    #[test]
    fn an_empty_arrival_board_parses_to_nothing() {
        assert_eq!(parse_arrivals(r#"{"crs": "LDS"}"#).expect("parse"), []);
        assert!(parse_arrivals("not json").is_err());
    }

    /// An overnight board with no trains: LDBWS sends the lists as
    /// explicit `null`s, which must read as an empty board, not an error.
    const EMPTY_OVERNIGHT_BOARD: &str = r#"
        {
            "generatedAt": "2026-07-06T02:30:00Z",
            "locationName": "London Paddington",
            "crs": "PAD",
            "nrccMessages": null,
            "trainServices": null,
            "busServices": null,
            "ferryServices": null
        }
    "#;

    #[test]
    fn a_null_train_services_list_is_an_empty_board() {
        assert!(
            parse_departures(EMPTY_OVERNIGHT_BOARD)
                .expect("departures")
                .is_empty()
        );
        assert_eq!(parse_arrivals(EMPTY_OVERNIGHT_BOARD).expect("arrivals"), []);
    }

    #[test]
    fn a_service_without_an_operator_code_is_kept_and_does_not_fail_the_board() {
        let json = r#"
            {
                "trainServices": [
                    {"serviceID": "a", "operatorCode": "GW", "destination": [{"crs": "RDG"}],
                     "std": "10:00", "etd": "On time"},
                    {"serviceID": "b", "destination": [{"crs": "OXF"}],
                     "std": "10:05", "etd": "On time"},
                    {"serviceID": "c", "operatorCode": null, "destination": [{"crs": "DID"}],
                     "std": "10:10", "etd": "10:12"}
                ]
            }
        "#;
        let departures = parse_departures(json).expect("the board must still parse");
        assert_eq!(departures.len(), 3);
        assert_eq!(departures[0].operator, "GW");
        assert_eq!(departures[1].service_id, "b");
        assert_eq!(departures[1].operator, "");
        assert_eq!(departures[2].operator, "");
        assert_eq!(departures[2].delay_minutes, 2);
    }

    #[test]
    fn null_lists_and_flags_inside_a_service_read_as_their_defaults() {
        let json = r#"
            {
                "trainServices": [
                    {"serviceID": "a", "operatorCode": "GW", "destination": [{"crs": "RDG"}],
                     "std": "10:00", "etd": "On time", "isCancelled": null,
                     "subsequentCallingPoints": null},
                    {"serviceID": "b", "operatorCode": "GW", "destination": [{"crs": "OXF"}],
                     "std": "10:05", "etd": "On time",
                     "subsequentCallingPoints": [
                        {"callingPoint": null},
                        {"callingPoint": [{"crs": "DID", "st": "10:20", "isCancelled": null}]}
                     ]},
                    {"serviceID": "c", "operatorCode": "GW", "destination": null,
                     "std": "10:10", "etd": "On time", "isCancelled": false}
                ]
            }
        "#;
        let departures = parse_departures(json).expect("should parse");
        // `c` has no destination, so it is skipped, not fatal.
        assert_eq!(departures.len(), 2);
        assert!(!departures[0].is_cancelled);
        assert_eq!(departures[0].calling_points, []);
        assert_eq!(departures[1].calling_points.len(), 1);
        assert!(!departures[1].calling_points[0].is_cancelled);
        assert_eq!(departures[1].skipped_stations, Vec::<String>::new());

        let arrivals = parse_arrivals(
            r#"{"trainServices": [{"serviceID": "a", "sta": "10:30", "origin": null, "isCancelled": null}]}"#,
        )
        .expect("arrivals");
        assert_eq!(arrivals.len(), 1);
        assert_eq!(arrivals[0].origin_crs, None);
        assert!(!arrivals[0].is_cancelled);
    }

    const MIXED_BOARD: &str = r#"
        {
            "trainServices": [
                {"serviceID": "t1", "operatorCode": "GW", "destination": [{"crs": "RDG"}],
                 "std": "10:00", "etd": "10:05", "platform": "6", "rsid": "GW123400"}
            ],
            "busServices": [
                {"serviceID": "b1", "operatorCode": "RB", "destination": [{"crs": "OXF"}],
                 "std": "09:50", "etd": "Delayed", "platform": "A", "rsid": " RB000100 ",
                 "delayReason": "Roads are busy", "isCancelled": false, "serviceType": "bus",
                 "subsequentCallingPoints": [
                    {"callingPoint": [{"crs": "DID", "st": "10:10", "isCancelled": true}]}
                 ]},
                {"serviceID": "b2", "operatorCode": "RB", "destination": [{"crs": "SWI"}],
                 "std": "10:20", "etd": "Cancelled", "isCancelled": true,
                 "cancelReason": "No bus available"}
            ],
            "ferryServices": [
                {"serviceID": "f1", "destination": [{"crs": "RYD"}],
                 "std": "10:30", "etd": "10:40"}
            ]
        }
    "#;

    fn json_of(departure: &StationDeparture) -> serde_json::Value {
        serde_json::to_value(departure).expect("serialises")
    }

    #[test]
    fn a_mixed_board_keeps_trains_first_then_buses_then_ferries_with_their_mode() {
        let departures = parse_departures(MIXED_BOARD).expect("parses");
        let ids: Vec<&str> = departures.iter().map(|d| d.service_id.as_str()).collect();
        assert_eq!(ids, ["t1", "b1", "b2", "f1"]);

        // A train serialises with no `mode` key at all.
        assert_eq!(departures[0].mode, None);
        assert!(json_of(&departures[0]).get("mode").is_none());

        assert_eq!(json_of(&departures[1])["mode"], "bus");
        assert_eq!(json_of(&departures[2])["mode"], "bus");
        assert_eq!(json_of(&departures[3])["mode"], "ferry");

        let bus = &departures[1];
        assert_eq!(bus.operator, "RB");
        assert_eq!(bus.destination_crs, "OXF");
        assert_eq!(bus.scheduled, "09:50");
        assert_eq!(bus.estimated, "Delayed");
        assert_eq!(bus.delay_minutes, 0);
        assert_eq!(bus.platform.as_deref(), Some("A"));
        assert_eq!(bus.planned_platform, None);
        assert_eq!(bus.rsid.as_deref(), Some("RB000100"));
        assert_eq!(bus.delay_reason.as_deref(), Some("Roads are busy"));
        assert_eq!(bus.skipped_stations, ["DID"]);
        assert_eq!(bus.calling_points.len(), 1);
        assert_eq!(bus.headcode, None);

        assert!(departures[2].is_cancelled);
        assert_eq!(
            departures[2].cancel_reason.as_deref(),
            Some("No bus available")
        );
        // No operator code: kept with an empty operator, as for a train.
        assert_eq!(departures[3].operator, "");
        assert_eq!(departures[3].delay_minutes, 10);
    }

    #[test]
    fn a_bus_without_optional_fields_is_kept() {
        let json = r#"{"busServices": [
            {"serviceID": "b", "destination": [{"crs": "OXF"}], "std": "10:00", "etd": "On time"}
        ]}"#;
        let departures = parse_departures(json).expect("parses");
        assert_eq!(departures.len(), 1);
        let bus = &departures[0];
        assert_eq!(bus.mode, Some(ServiceMode::Bus));
        assert_eq!(bus.operator, "");
        assert_eq!(bus.platform, None);
        assert_eq!(bus.rsid, None);
        assert_eq!(bus.cancel_reason, None);
        assert_eq!(bus.calling_points, []);
    }

    #[test]
    fn an_empty_or_null_or_absent_bus_and_ferry_list_is_nothing() {
        for json in [
            r#"{"trainServices": [], "busServices": [], "ferryServices": []}"#,
            r#"{"trainServices": [], "busServices": null, "ferryServices": null}"#,
            r#"{"trainServices": null}"#,
            r#"{"busServices": "none", "ferryServices": {"a": 1}}"#,
        ] {
            assert!(parse_departures(json).expect("parses").is_empty(), "{json}");
        }
    }

    #[test]
    fn unknown_fields_and_one_odd_bus_do_not_fail_the_board() {
        let json = r#"{
            "newTopLevel": 1,
            "trainServices": [
                {"serviceID": "t", "destination": [{"crs": "RDG"}], "std": "10:00", "etd": "On time"}
            ],
            "busServices": [
                {"serviceID": "ok", "destination": [{"crs": "OXF"}], "std": "10:00",
                 "etd": "On time", "somethingNew": {"x": [1, 2]}},
                {"serviceID": "no-times", "destination": [{"crs": "OXF"}]},
                {"serviceID": "bad-type", "destination": 7, "std": "10:00", "etd": "10:00"},
                {"serviceID": "no-destination", "destination": null, "std": "10:00", "etd": "10:00"},
                "not an object",
                null
            ]
        }"#;
        let departures = parse_departures(json).expect("the board must still parse");
        let ids: Vec<&str> = departures.iter().map(|d| d.service_id.as_str()).collect();
        assert_eq!(ids, ["t", "ok"]);
    }

    #[test]
    fn bus_and_ferry_rows_do_not_touch_the_arrival_board() {
        let arrivals = parse_arrivals(
            r#"{"trainServices": [], "busServices": [{"serviceID": "b", "sta": "10:00"}]}"#,
        )
        .expect("arrivals");
        assert_eq!(arrivals, []);
    }
}
