//! Maps a parsed `gtfs_structures::Gtfs` feed onto
//! `common::island_of_ireland::{IslandOfIrelandStation, IslandOfIrelandLineDefinition}`.
//!
//! Field provenance, confirmed against docs.rs/gtfs-structures/latest
//! (v0.50.0) directly in this crate's planning pass:
//! - `Gtfs.stops: HashMap<String, Arc<Stop>>`, `Gtfs.routes: HashMap<String, Route>`,
//!   `Gtfs.trips: HashMap<String, Trip>`.
//! - `Stop.id: String`, `Stop.name: Option<String>`, `Stop.latitude`/`longitude: Option<f64>`,
//!   `Stop.parent_station: Option<String>`.
//! - `Route.id: String`, `Route.long_name`/`short_name: Option<String>` (both optional).
//! - `Trip.id: String`, `Trip.route_id: String`, `Trip.stop_times: Vec<StopTime>`.
//! - `StopTime.stop: Arc<Stop>`, `StopTime.stop_sequence: u32`.
//!
//! Every Iarnród Éireann row is tagged `RepublicOfIreland` unconditionally
//! -- no border-station filtering. Design spec §4 already decided this
//! (Iarnród Éireann is the sole source for the Belfast-area stations/the
//! Enterprise line), and the friction doc (§4) confirms GTFS's own
//! `stops.txt` already contains no NIR-side signalling junctions (those
//! only appear in the live API's `getAllStationsXML`) -- so there is
//! nothing to filter out even if this crate wanted to.
//!
//! Lines keep the route's colours (`route_color`/`route_text_color` as
//! `#RRGGBB`), short name and agency name, and a corridor the feed splits
//! into directional routes (`DUB-BFT-I` inbound, `DUB-BFT-O` outbound) is
//! published as one line (`DUB-BFT`) by [`merge_directions`].
//!
//! The per-item sanity checks (GitHub issue #1's evaluation, done in-poller
//! instead of adding gtfs-analyzer) live here too: see [`FeedIssue`] for
//! what is repaired or dropped, and `feed_guard` for the whole-feed
//! sharp-drop check.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::RangeInclusive;

use common::island_of_ireland::{
    IslandOfIrelandLineDefinition, IslandOfIrelandNetwork, IslandOfIrelandStation,
};
use gtfs_structures::{Gtfs, GtfsReader, Stop};

/// Parses a downloaded GTFS zip the way this poller needs it.
///
/// - `read_shapes(false)`: [`map_feed`] never reads `shapes.txt`, which is
///   most of the real feed (24.8 of 27.2 MB inflated, 2026-09-27), so
///   parsing it only costs memory in a 768Mi pod.
/// - `unkown_enum_as_default(true)` (the crate's spelling): a code the
///   crate does not know (a new `location_type` or `wheelchair_boarding`,
///   say) already parses as an `Unknown` variant, and this maps it to the
///   spec's default afterwards, so nothing downstream ever sees one.
///   [`map_feed`] reads none of these enums today; this keeps a future
///   reader from tripping over one.
pub(crate) fn parse_feed<R: std::io::Read + std::io::Seek>(
    reader: R,
) -> Result<Gtfs, gtfs_structures::Error> {
    GtfsReader::default()
        .read_shapes(false)
        .unkown_enum_as_default(true)
        .raw()
        .read_from_reader(reader)
        .and_then(Gtfs::try_from)
}

/// A data-quality problem found while mapping one feed. Each is counted in
/// `distant_signal_gtfs_feed_issues_total{kind}` and summarised in one log
/// line per feed (see [`FeedIssues::record`]), never one line per item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum FeedIssue {
    /// A route with no trips at all: dropped (it would be a line with no
    /// stations).
    RouteWithoutTrips,
    /// A route none of whose trips has a stop time left once dropped stops
    /// are removed: dropped for the same reason.
    RouteWithoutStops,
    /// A stop with a missing or blank name that took its parent station's
    /// name instead. Kept; counted so a feed-wide regression is visible.
    StopNameFromParent,
    /// A stop with a missing or blank name and no named parent station:
    /// dropped (a nameless station is useless in every UI that lists it).
    StopWithoutName,
    /// A stop with missing, partial or implausible coordinates: kept with
    /// both coordinates omitted.
    StopInvalidCoordinates,
    /// A line's reference to a dropped stop (counted once per route and
    /// stop), removed from that line's station list so no line points at a
    /// station that was not published.
    LineStopDropped,
}

impl FeedIssue {
    /// The metric's `kind` label value.
    pub(crate) fn kind(self) -> &'static str {
        match self {
            Self::RouteWithoutTrips => "route_without_trips",
            Self::RouteWithoutStops => "route_without_stops",
            Self::StopNameFromParent => "stop_name_from_parent",
            Self::StopWithoutName => "stop_without_name",
            Self::StopInvalidCoordinates => "stop_invalid_coordinates",
            Self::LineStopDropped => "line_stop_dropped",
        }
    }
}

/// Per-feed tally of [`FeedIssue`]s.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct FeedIssues(BTreeMap<FeedIssue, u64>);

impl FeedIssues {
    fn add(&mut self, issue: FeedIssue) {
        *self.0.entry(issue).or_default() += 1;
    }

    /// How many times `issue` was seen in this feed.
    #[cfg(test)]
    pub(crate) fn count(&self, issue: FeedIssue) -> u64 {
        self.0.get(&issue).copied().unwrap_or_default()
    }

    /// Adds this feed's counts to `distant_signal_gtfs_feed_issues_total`
    /// and logs one summary line (only when there is anything to report).
    pub(crate) fn record(&self) {
        for (issue, count) in &self.0 {
            metrics::counter!(
                ds_runtime::metrics::metric_name("gtfs_feed_issues_total"),
                "kind" => issue.kind()
            )
            .increment(*count);
        }
        if !self.0.is_empty() {
            let summary: Vec<String> = self
                .0
                .iter()
                .map(|(issue, count)| format!("{}={count}", issue.kind()))
                .collect();
            tracing::warn!(
                issues = %summary.join(" "),
                "GTFS feed had data-quality issues; the affected items were repaired or dropped"
            );
        }
    }
}

/// One feed mapped onto the catalogue types, after the per-item checks.
#[derive(Debug)]
pub(crate) struct MappedFeed {
    pub stations: Vec<IslandOfIrelandStation>,
    pub lines: Vec<IslandOfIrelandLineDefinition>,
    pub issues: FeedIssues,
}

/// Maps `gtfs` and applies the per-item checks: [`map_stations`], then
/// [`map_lines`] restricted to the stations that survived.
pub(crate) fn map_feed(gtfs: &Gtfs) -> MappedFeed {
    let mut issues = FeedIssues::default();
    let stations = map_stations(gtfs, &mut issues);
    let kept: HashSet<&str> = stations.iter().map(|s| s.id.as_str()).collect();
    let lines = merge_directions(map_lines(gtfs, &kept, &mut issues));
    MappedFeed {
        stations,
        lines,
        issues,
    }
}

/// `name` if it has any non-whitespace content.
fn non_blank(name: Option<&String>) -> Option<&String> {
    name.filter(|n| !n.trim().is_empty())
}

/// Loose bounding box around the island of Ireland (the real network spans
/// roughly 51.8..55.2 N, 10.0..5.9 W). Generous on purpose: it catches a
/// zeroed, swapped or out-of-range pair, not stations near the edge.
const LATITUDE_RANGE: RangeInclusive<f64> = 51.0..=56.0;
const LONGITUDE_RANGE: RangeInclusive<f64> = -11.0..=-5.0;

/// Both coordinates, if the stop has a plausible pair; `None` otherwise.
fn plausible_coordinates(stop: &Stop) -> Option<(f64, f64)> {
    let (lat, lon) = (stop.latitude?, stop.longitude?);
    (LATITUDE_RANGE.contains(&lat) && LONGITUDE_RANGE.contains(&lon)).then_some((lat, lon))
}

/// Maps every stop to a station, with these policies (the output's
/// `latitude`/`longitude` are optional, its `name` is not):
/// - **Name** missing or blank: use the parent station's name when the stop
///   has a parent with one (GTFS platforms and boarding areas often leave
///   their own name to the parent). Otherwise drop the stop: a station with
///   no name cannot be shown or searched for, and an empty string would
///   overwrite a good name already in the catalogue.
/// - **Coordinates** missing, only half present, or outside
///   [`LATITUDE_RANGE`]/[`LONGITUDE_RANGE`]: keep the stop but omit both
///   coordinates. Its id and name are still good, a station with no
///   position is better than a missing one (lines that call there stay
///   whole), and much better than one pinned in the wrong place.
pub(crate) fn map_stations(gtfs: &Gtfs, issues: &mut FeedIssues) -> Vec<IslandOfIrelandStation> {
    gtfs.stops
        .values()
        .filter_map(|stop| {
            let name = if let Some(name) = non_blank(stop.name.as_ref()) {
                name.clone()
            } else if let Some(parent_name) = stop
                .parent_station
                .as_ref()
                .and_then(|parent| gtfs.stops.get(parent))
                .and_then(|parent| non_blank(parent.name.as_ref()))
            {
                issues.add(FeedIssue::StopNameFromParent);
                parent_name.clone()
            } else {
                issues.add(FeedIssue::StopWithoutName);
                return None;
            };

            let coordinates = plausible_coordinates(stop);
            if coordinates.is_none() {
                issues.add(FeedIssue::StopInvalidCoordinates);
            }

            Some(IslandOfIrelandStation {
                id: stop.id.clone(),
                name,
                network: IslandOfIrelandNetwork::RepublicOfIreland,
                latitude: coordinates.map(|(lat, _)| lat),
                longitude: coordinates.map(|(_, lon)| lon),
                raw_name: None,
            })
        })
        .collect()
}

/// One distinct stopping pattern of a route: its kept stations in
/// `stop_sequence` order (repeats dropped, first call kept) and its GTFS
/// `direction_id` (`0` or `1`) when the trip has one.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Pattern {
    stations: Vec<String>,
    direction: Option<u8>,
}

impl Pattern {
    /// A pattern over `stations` in call order, each station once (a loop's
    /// closing call at its first station, or a repeated stop, is dropped).
    fn new(stations: impl IntoIterator<Item = String>, direction: Option<u8>) -> Self {
        let mut unique: Vec<String> = Vec::new();
        for station in stations {
            if !unique.contains(&station) {
                unique.push(station);
            }
        }
        Self {
            stations: unique,
            direction,
        }
    }
}

/// Whether `other` runs against `spine`. Two `direction_id`s settle it. When
/// either is missing, the order of the stations they share does: reversed
/// when more adjacent shared pairs descend than ascend in the spine's order.
/// Fewer than two shared stations, or a tie, is the same direction (a
/// short-working that shares one stop is merged, not set aside).
fn runs_against(spine: &Pattern, other: &Pattern) -> bool {
    if let (Some(a), Some(b)) = (spine.direction, other.direction) {
        return a != b;
    }
    let positions: Vec<usize> = other
        .stations
        .iter()
        .filter_map(|s| spine.stations.iter().position(|x| x == s))
        .collect();
    let descending = positions.windows(2).filter(|w| w[1] < w[0]).count();
    let ascending = positions.windows(2).filter(|w| w[1] > w[0]).count();
    descending > ascending
}

/// Inserts each station of `seq` missing from `order` right after the
/// station before it in `seq` (which is already in `order`, being earlier in
/// the same walk). A missing first station goes right before the first later
/// station of `seq` that `order` has; a `seq` sharing nothing with `order`
/// is appended. Stations already in `order` never move.
fn insert_missing(order: &mut Vec<String>, seq: &[String]) {
    let anchor_before = seq.iter().position(|s| order.contains(s));
    for (i, station) in seq.iter().enumerate() {
        if order.contains(station) {
            continue;
        }
        let at = match (i.checked_sub(1), anchor_before) {
            (Some(prev), _) => order.iter().position(|s| *s == seq[prev]).map(|p| p + 1),
            (None, Some(next)) => order.iter().position(|s| *s == seq[next]),
            (None, None) => None,
        }
        .unwrap_or(order.len());
        order.insert(at, station.clone());
    }
}

/// One ordered station list for a route from its distinct patterns.
///
/// The spine is the longest pattern (ties: the smaller station list, so the
/// result never depends on feed order). Every other pattern running the
/// spine's way then adds the stations the order lacks, each right after the
/// station before it on that pattern ([`insert_missing`]), longest first.
/// Spine stations never reorder, and a station appears once. When every
/// pattern is a subsequence of the spine the result is the spine.
///
/// Patterns running against the spine (see [`runs_against`]) never
/// contribute order, since the opposite direction's order would contradict
/// the spine's. A station only they call at is not hidden: their stations are
/// merged last, walked in reverse so they follow their neighbours in the
/// spine's direction.
///
/// Limitation of an ordered list: a real branch (two diverging endings after
/// a common stop) cannot be drawn as a list. Both endings are included, the
/// shorter pattern's stations right after the common stop and before the
/// rest of the spine, so a branch stop can sit between the common stop and
/// stations it does not precede. That order is deterministic, not
/// geographical.
fn merge_patterns(mut patterns: Vec<Pattern>) -> Vec<String> {
    patterns.sort_by(|a, b| {
        b.stations
            .len()
            .cmp(&a.stations.len())
            .then_with(|| a.cmp(b))
    });
    patterns.dedup();
    let Some((spine, rest)) = patterns.split_first() else {
        return Vec::new();
    };
    let mut order = spine.stations.clone();
    let (against, along): (Vec<&Pattern>, Vec<&Pattern>) =
        rest.iter().partition(|p| runs_against(spine, p));
    for pattern in along {
        insert_missing(&mut order, &pattern.stations);
    }
    for pattern in against {
        let reversed: Vec<String> = pattern.stations.iter().rev().cloned().collect();
        insert_missing(&mut order, &reversed);
    }
    order
}

/// For each route, builds the line's ordered `stations` from every trip's
/// stopping pattern, not only the longest: a short-working that calls at a
/// stop the longest trip skips, or a variant ending, still has its stop on
/// the line (rare data is not hidden). GTFS has no canonical stop sequence
/// per route, only per-trip ones, so [`merge_patterns`] starts from the
/// longest pattern and inserts the other same-direction patterns' extra
/// stations next to their neighbours, keeping `stations` the ordered list of
/// station ids it always was. Branches stay a limitation of that shape (see
/// [`merge_patterns`]).
///
/// Stops missing from `kept_stations` (dropped by [`map_stations`]) are
/// removed from the patterns (counted once per route and stop), and a route
/// left with no stations (no trips, no stop times, or only dropped stops) is
/// dropped rather than emitted as a line with an empty station list.
pub(crate) fn map_lines(
    gtfs: &Gtfs,
    kept_stations: &HashSet<&str>,
    issues: &mut FeedIssues,
) -> Vec<IslandOfIrelandLineDefinition> {
    let mut trips_by_route: HashMap<&str, Vec<&gtfs_structures::Trip>> = HashMap::new();
    for trip in gtfs.trips.values() {
        trips_by_route
            .entry(trip.route_id.as_str())
            .or_default()
            .push(trip);
    }

    let agencies = AgencyNames::new(gtfs);
    gtfs.routes
        .values()
        .filter_map(|route| {
            let Some(trips) = trips_by_route.get(route.id.as_str()) else {
                issues.add(FeedIssue::RouteWithoutTrips);
                return None;
            };

            let mut dropped: BTreeSet<&str> = BTreeSet::new();
            let mut patterns = Vec::with_capacity(trips.len());
            for trip in trips {
                let mut stop_times: Vec<&gtfs_structures::StopTime> =
                    trip.stop_times.iter().collect();
                stop_times.sort_by_key(|st| st.stop_sequence);
                let mut kept = Vec::with_capacity(stop_times.len());
                for st in stop_times {
                    if kept_stations.contains(st.stop.id.as_str()) {
                        kept.push(st.stop.id.clone());
                    } else {
                        dropped.insert(st.stop.id.as_str());
                    }
                }
                let direction = trip.direction_id.map(|d| match d {
                    gtfs_structures::DirectionType::Outbound => 0,
                    gtfs_structures::DirectionType::Inbound => 1,
                });
                let pattern = Pattern::new(kept, direction);
                if !pattern.stations.is_empty() {
                    patterns.push(pattern);
                }
            }
            for _ in &dropped {
                issues.add(FeedIssue::LineStopDropped);
            }
            let stations = merge_patterns(patterns);
            if stations.is_empty() {
                issues.add(FeedIssue::RouteWithoutStops);
                return None;
            }

            let short_name = non_blank(route.short_name.as_ref()).map(|n| n.trim().to_owned());
            let name = non_blank(route.long_name.as_ref())
                .map(|n| n.trim().to_owned())
                .or_else(|| short_name.clone())
                .unwrap_or_else(|| route.id.clone());

            Some(IslandOfIrelandLineDefinition {
                id: route.id.clone(),
                name,
                network: IslandOfIrelandNetwork::RepublicOfIreland,
                stations,
                short_name,
                agency: agencies.name(route.agency_id.as_deref()),
                color: route.color.map(|c| hex(c.r, c.g, c.b)),
                text_color: route.text_color.map(|c| hex(c.r, c.g, c.b)),
                replaces: Vec::new(),
            })
        })
        .collect()
}

/// `agency.txt`'s names, by `agency_id`. A route without an `agency_id`
/// belongs to the feed's only agency (GTFS allows omitting it then).
struct AgencyNames<'a> {
    by_id: HashMap<&'a str, &'a str>,
    only: Option<&'a str>,
}

impl<'a> AgencyNames<'a> {
    fn new(gtfs: &'a Gtfs) -> Self {
        let named = || gtfs.agencies.iter().filter(|a| !a.name.trim().is_empty());
        Self {
            by_id: named()
                .filter_map(|a| Some((a.id.as_deref()?, a.name.trim())))
                .collect(),
            only: match gtfs.agencies.as_slice() {
                [only] if !only.name.trim().is_empty() => Some(only.name.trim()),
                _ => None,
            },
        }
    }

    fn name(&self, agency_id: Option<&str>) -> Option<String> {
        agency_id
            .and_then(|id| self.by_id.get(id).copied())
            .or(self.only)
            .map(str::to_owned)
    }
}

/// A GTFS colour as `#RRGGBB`.
fn hex(r: u8, g: u8, b: u8) -> String {
    format!("#{r:02X}{g:02X}{b:02X}")
}

/// The direction a route id's suffix names: `-I` inbound, `-O` outbound.
fn direction(id: &str) -> Option<(&str, Direction)> {
    let (base, suffix) = id.rsplit_once('-')?;
    let direction = match suffix {
        "I" => Direction::Inbound,
        "O" => Direction::Outbound,
        _ => return None,
    };
    (!base.is_empty()).then_some((base, direction))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Direction {
    Outbound,
    Inbound,
}

/// Publishes each corridor the feed splits into directional routes
/// (`DUB-BFT-I`, `DUB-BFT-O`) as one line under the base id (`DUB-BFT`),
/// one row per corridor being what a line list shows. The outbound route
/// (`-O`, away from Dublin: "Dublin - Belfast") is the representative: its
/// name, stopping pattern and colours become the line's, with the inbound
/// route's colours and agency as a fallback; with only one direction in
/// the feed, that one is used. The merged line `replaces` both directional
/// ids, so the writer deletes their earlier rows. A base id that is also a
/// route of its own is left alone (no merge, nothing guessed). The output
/// is sorted by id, so one feed always maps to the same snapshot.
pub(crate) fn merge_directions(
    lines: Vec<IslandOfIrelandLineDefinition>,
) -> Vec<IslandOfIrelandLineDefinition> {
    let plain: HashSet<String> = lines
        .iter()
        .filter(|l| direction(&l.id).is_none())
        .map(|l| l.id.clone())
        .collect();
    let mut merged: BTreeMap<String, Vec<(Direction, IslandOfIrelandLineDefinition)>> =
        BTreeMap::new();
    let mut out = Vec::with_capacity(lines.len());
    for line in lines {
        match direction(&line.id) {
            Some((base, dir)) if !plain.contains(base) => {
                merged.entry(base.to_owned()).or_default().push((dir, line));
            }
            _ => out.push(line),
        }
    }
    for (base, mut directions) in merged {
        directions.sort_by_key(|(dir, _)| *dir);
        let replaces: Vec<String> = directions.iter().map(|(_, l)| l.id.clone()).collect();
        let mut lines = directions.into_iter().map(|(_, l)| l);
        let Some(mut line) = lines.next() else {
            continue;
        };
        for other in lines {
            line.color = line.color.or(other.color);
            line.text_color = line.text_color.or(other.text_color);
            line.agency = line.agency.or(other.agency);
            line.short_name = line.short_name.or(other.short_name);
        }
        line.id = base;
        line.replaces = replaces;
        out.push(line);
    }
    out.sort_by(|a, b| a.id.cmp(&b.id));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const AGENCY: &str = "agency_id,agency_name,agency_url,agency_timezone\nIR,Iarnrod Eireann,https://example.invalid,Europe/Dublin\n";
    const CALENDAR: &str = "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\nWEEKDAY,1,1,1,1,1,0,0,20260101,20271231\n";
    const STOPS_HEADER: &str = "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n";
    const ROUTES_HEADER: &str = "route_id,agency_id,route_short_name,route_long_name,route_type\n";
    const TRIPS_HEADER: &str = "route_id,service_id,trip_id\n";
    const STOP_TIMES_HEADER: &str = "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n";

    /// Builds a GTFS feed in-memory from the given CSV rows (headers above)
    /// and round-trips it through a real zip, so these tests exercise the
    /// same [`parse_feed`] code path `main.rs` uses, not a hand-built
    /// `Gtfs` struct literal (whose exact field set could drift from what
    /// the crate actually requires).
    fn feed(stops: &str, routes: &str, trips: &str, stop_times: &str) -> Gtfs {
        feed_with(
            AGENCY,
            &format!("{ROUTES_HEADER}{routes}"),
            stops,
            trips,
            stop_times,
        )
    }

    /// [`feed`] with the caller's `agency.txt` and whole `routes.txt`
    /// (header included), for the colour and agency columns.
    fn feed_with(agency: &str, routes: &str, stops: &str, trips: &str, stop_times: &str) -> Gtfs {
        let files: [(&str, String); 6] = [
            ("agency.txt", agency.to_owned()),
            ("stops.txt", format!("{STOPS_HEADER}{stops}")),
            ("routes.txt", routes.to_owned()),
            ("trips.txt", format!("{TRIPS_HEADER}{trips}")),
            ("stop_times.txt", format!("{STOP_TIMES_HEADER}{stop_times}")),
            ("calendar.txt", CALENDAR.to_owned()),
        ];

        parse_feed(std::io::Cursor::new(zip_bytes(&files))).expect("parse test feed")
    }

    /// Zips the given `(name, contents)` files in memory.
    fn zip_bytes(files: &[(&str, String)]) -> Vec<u8> {
        use std::io::Write;

        let mut buf = Vec::new();
        {
            let mut zip = zip::ZipWriter::new(std::io::Cursor::new(&mut buf));
            let options = zip::write::SimpleFileOptions::default();
            for (name, contents) in files {
                zip.start_file(*name, options).unwrap();
                zip.write_all(contents.as_bytes()).unwrap();
            }
            zip.finish().unwrap();
        }
        buf
    }

    /// Codes the crate does not know (a new `location_type`,
    /// `wheelchair_boarding` and `route_type`) still parse and map, and a
    /// `shapes.txt` is not parsed at all: this one is malformed, so reading
    /// it would fail the whole feed.
    #[test]
    fn parse_feed_tolerates_unknown_enums_and_skips_shapes() {
        let files: [(&str, String); 7] = [
            ("agency.txt", AGENCY.to_owned()),
            (
                "stops.txt",
                "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,wheelchair_boarding\n\
                 STOP_A,Zesttown,53.0,-6.0,9,,7\nSTOP_B,Zorough,53.1,-6.1,,,\n"
                    .to_owned(),
            ),
            (
                "routes.txt",
                format!("{ROUTES_HEADER}ROUTE_1,IR,,Zesttown - Zorough,1999\n"),
            ),
            ("trips.txt", format!("{TRIPS_HEADER}ROUTE_1,WEEKDAY,TRIP_1\n")),
            (
                "stop_times.txt",
                format!(
                    "{STOP_TIMES_HEADER}TRIP_1,08:00:00,08:00:00,STOP_A,1\nTRIP_1,08:10:00,08:10:00,STOP_B,2\n"
                ),
            ),
            ("calendar.txt", CALENDAR.to_owned()),
            (
                "shapes.txt",
                "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\nS1,not-a-number,x,y\n"
                    .to_owned(),
            ),
        ];
        let gtfs = parse_feed(std::io::Cursor::new(zip_bytes(&files))).expect("parse feed");
        assert!(gtfs.shapes.is_empty());
        let mapped = map_feed(&gtfs);
        assert_eq!(mapped.stations.len(), 2);
        assert_eq!(mapped.lines.len(), 1);
        assert_eq!(mapped.lines[0].stations, ["STOP_A", "STOP_B"]);
    }

    /// Two good stops on one route with one trip.
    fn test_feed() -> Gtfs {
        feed(
            "STOP_A,Zesttown,53.0,-6.0,,\nSTOP_B,Zorough,53.1,-6.1,,\n",
            "ROUTE_1,IR,,Zesttown - Zorough,2\n",
            "ROUTE_1,WEEKDAY,TRIP_1\n",
            "TRIP_1,08:00:00,08:00:00,STOP_A,1\nTRIP_1,08:10:00,08:10:00,STOP_B,2\n",
        )
    }

    fn station<'a>(mapped: &'a MappedFeed, id: &str) -> Option<&'a IslandOfIrelandStation> {
        mapped.stations.iter().find(|s| s.id == id)
    }

    #[test]
    fn map_stations_maps_id_name_coordinates_and_tags_republic_of_ireland() {
        let mapped = map_feed(&test_feed());
        assert_eq!(mapped.stations.len(), 2);
        let a = station(&mapped, "STOP_A").expect("STOP_A present");
        assert_eq!(a.name, "Zesttown");
        assert_eq!(a.network, IslandOfIrelandNetwork::RepublicOfIreland);
        assert_eq!(a.latitude, Some(53.0));
        assert_eq!(a.longitude, Some(-6.0));
        assert_eq!(mapped.issues, FeedIssues::default());
    }

    #[test]
    fn map_lines_uses_long_name_and_orders_stations_by_stop_sequence() {
        let mapped = map_feed(&test_feed());
        assert_eq!(mapped.lines.len(), 1);
        let route = &mapped.lines[0];
        assert_eq!(route.id, "ROUTE_1");
        assert_eq!(route.name, "Zesttown - Zorough");
        assert_eq!(route.network, IslandOfIrelandNetwork::RepublicOfIreland);
        assert_eq!(
            route.stations,
            vec!["STOP_A".to_string(), "STOP_B".to_string()]
        );
    }

    /// The shape of the real feed's corridor split (friction research §1:
    /// `DUB-BFT-I` "Belfast - Dublin", `DUB-BFT-O` "Dublin - Belfast"),
    /// with colours, beside an ordinary single-row route.
    fn corridor_feed() -> Gtfs {
        feed_with(
            "agency_id,agency_name,agency_url,agency_timezone\n\
             7778020,Iarnród Éireann / Irish Rail,https://example.invalid,Europe/Dublin\n",
            "route_id,agency_id,route_short_name,route_long_name,route_type,route_color,route_text_color\n\
             DUB-BFT-I,7778020,,Belfast - Dublin,2,00A651,FFFFFF\n\
             DUB-BFT-O,7778020,,Dublin - Belfast,2,00a651,ffffff\n\
             DUB-SLG,7778020,,Dublin - Sligo,2,,\n",
            "DUB,Dublin Connolly,53.35,-6.25,,\nDDK,Dundalk,54.0,-6.41,,\nBFT,Belfast,54.59,-5.94,,\nSLG,Sligo,54.27,-8.48,,\n",
            "DUB-BFT-I,WEEKDAY,IN_1\nDUB-BFT-O,WEEKDAY,OUT_1\nDUB-BFT-O,WEEKDAY,OUT_EXPRESS\nDUB-SLG,WEEKDAY,SLG_1\n",
            "IN_1,08:00:00,08:00:00,BFT,1\nIN_1,09:00:00,09:00:00,DDK,2\nIN_1,10:00:00,10:00:00,DUB,3\n\
             OUT_1,08:00:00,08:00:00,DUB,1\nOUT_1,09:00:00,09:00:00,DDK,2\nOUT_1,10:00:00,10:00:00,BFT,3\n\
             OUT_EXPRESS,08:00:00,08:00:00,DUB,1\nOUT_EXPRESS,10:00:00,10:00:00,BFT,2\n\
             SLG_1,08:00:00,08:00:00,DUB,1\nSLG_1,11:00:00,11:00:00,SLG,2\n",
        )
    }

    #[test]
    fn directional_routes_merge_into_one_corridor_with_its_colours() {
        let mapped = map_feed(&corridor_feed());
        let ids: Vec<&str> = mapped.lines.iter().map(|l| l.id.as_str()).collect();
        assert_eq!(ids, ["DUB-BFT", "DUB-SLG"]);

        let enterprise = &mapped.lines[0];
        assert_eq!(enterprise.name, "Dublin - Belfast");
        assert_eq!(enterprise.stations, ["DUB", "DDK", "BFT"]);
        assert_eq!(enterprise.replaces, ["DUB-BFT-O", "DUB-BFT-I"]);
        assert_eq!(enterprise.color.as_deref(), Some("#00A651"));
        assert_eq!(enterprise.text_color.as_deref(), Some("#FFFFFF"));
        assert_eq!(
            enterprise.agency.as_deref(),
            Some("Iarnród Éireann / Irish Rail")
        );
        assert_eq!(enterprise.short_name, None);

        let sligo = &mapped.lines[1];
        assert_eq!(
            (sligo.color.as_deref(), sligo.text_color.as_deref()),
            (None, None)
        );
        assert_eq!(sligo.replaces, Vec::<String>::new());
        assert_eq!(
            sligo.agency.as_deref(),
            Some("Iarnród Éireann / Irish Rail")
        );
    }

    fn line(id: &str, color: Option<&str>) -> IslandOfIrelandLineDefinition {
        IslandOfIrelandLineDefinition {
            id: id.into(),
            name: id.into(),
            network: IslandOfIrelandNetwork::RepublicOfIreland,
            stations: vec![id.into()],
            short_name: None,
            agency: None,
            color: color.map(Into::into),
            text_color: None,
            replaces: Vec::new(),
        }
    }

    #[test]
    fn a_lone_direction_is_renamed_to_its_corridor() {
        let merged = merge_directions(vec![line("GAL-I", Some("#123456"))]);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].id, "GAL");
        assert_eq!(merged[0].stations, ["GAL-I"]);
        assert_eq!(merged[0].replaces, ["GAL-I"]);
    }

    #[test]
    fn the_outbound_route_takes_the_inbound_colour_when_it_has_none() {
        let merged = merge_directions(vec![line("X-I", Some("#111111")), line("X-O", None)]);
        assert_eq!(merged[0].stations, ["X-O"]);
        assert_eq!(merged[0].color.as_deref(), Some("#111111"));
    }

    #[test]
    fn a_base_id_that_is_its_own_route_is_not_merged() {
        let merged = merge_directions(vec![line("X", None), line("X-I", None), line("Y-IO", None)]);
        let ids: Vec<&str> = merged.iter().map(|l| l.id.as_str()).collect();
        assert_eq!(ids, ["X", "X-I", "Y-IO"]);
        assert!(merged.iter().all(|l| l.replaces.is_empty()));
    }

    #[test]
    fn a_route_with_no_trips_is_dropped_and_counted() {
        let mapped = map_feed(&feed(
            "STOP_A,Zesttown,53.0,-6.0,,\nSTOP_B,Zorough,53.1,-6.1,,\n",
            "ROUTE_1,IR,,Zesttown - Zorough,2\nROUTE_EMPTY,IR,,Nowhere Express,2\n",
            "ROUTE_1,WEEKDAY,TRIP_1\n",
            "TRIP_1,08:00:00,08:00:00,STOP_A,1\nTRIP_1,08:10:00,08:10:00,STOP_B,2\n",
        ));
        let ids: Vec<&str> = mapped.lines.iter().map(|l| l.id.as_str()).collect();
        assert_eq!(ids, ["ROUTE_1"]);
        assert_eq!(mapped.issues.count(FeedIssue::RouteWithoutTrips), 1);
    }

    #[test]
    fn a_route_whose_trips_have_no_stops_is_dropped_and_counted() {
        let mapped = map_feed(&feed(
            "STOP_A,Zesttown,53.0,-6.0,,\n",
            "ROUTE_1,IR,,Zesttown - Zorough,2\n",
            "ROUTE_1,WEEKDAY,TRIP_1\n",
            "",
        ));
        assert!(mapped.lines.is_empty());
        assert_eq!(mapped.issues.count(FeedIssue::RouteWithoutStops), 1);
    }

    #[test]
    fn a_nameless_stop_with_a_named_parent_takes_the_parents_name() {
        let mapped = map_feed(&feed(
            "PARENT,Zesttown,53.0,-6.0,1,\nPLATFORM_1,,53.0,-6.0,0,PARENT\nPLATFORM_2,   ,53.0,-6.0,0,PARENT\n",
            "ROUTE_1,IR,,Zesttown Shuttle,2\n",
            "ROUTE_1,WEEKDAY,TRIP_1\n",
            "TRIP_1,08:00:00,08:00:00,PLATFORM_1,1\nTRIP_1,08:10:00,08:10:00,PLATFORM_2,2\n",
        ));
        assert_eq!(mapped.stations.len(), 3);
        for id in ["PLATFORM_1", "PLATFORM_2"] {
            assert_eq!(station(&mapped, id).expect(id).name, "Zesttown");
        }
        assert_eq!(mapped.issues.count(FeedIssue::StopNameFromParent), 2);
        assert_eq!(mapped.issues.count(FeedIssue::StopWithoutName), 0);
        assert_eq!(mapped.lines[0].stations, ["PLATFORM_1", "PLATFORM_2"]);
    }

    #[test]
    fn a_nameless_stop_without_a_named_parent_is_dropped_and_pruned_from_lines() {
        let mapped = map_feed(&feed(
            "STOP_A,Zesttown,53.0,-6.0,,\nORPHAN,,53.1,-6.1,,\nNAMELESS_PARENT,,53.2,-6.2,1,\nCHILD,,53.2,-6.2,0,NAMELESS_PARENT\n",
            "ROUTE_1,IR,,Zesttown - Orphan,2\nROUTE_2,IR,,Orphan only,2\n",
            "ROUTE_1,WEEKDAY,TRIP_1\nROUTE_2,WEEKDAY,TRIP_2\n",
            "TRIP_1,08:00:00,08:00:00,STOP_A,1\nTRIP_1,08:10:00,08:10:00,ORPHAN,2\nTRIP_2,09:00:00,09:00:00,ORPHAN,1\n",
        ));
        let ids: Vec<&str> = mapped.stations.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(ids, ["STOP_A"]);
        assert_eq!(mapped.issues.count(FeedIssue::StopWithoutName), 3);
        // ROUTE_1 keeps its named stop; ROUTE_2 called only at the dropped one.
        assert_eq!(mapped.lines.len(), 1);
        assert_eq!(mapped.lines[0].stations, ["STOP_A"]);
        assert_eq!(mapped.issues.count(FeedIssue::LineStopDropped), 2);
        assert_eq!(mapped.issues.count(FeedIssue::RouteWithoutStops), 1);
    }

    #[test]
    fn a_stop_with_bad_coordinates_is_kept_without_them() {
        let mapped = map_feed(&feed(
            // Missing, half-present, (0, 0), swapped, and out of range.
            "MISSING,Missing,,,,\nHALF,Half,53.0,,,\nZERO,Zero,0,0,,\nSWAPPED,Swapped,-6.0,53.0,,\nFAR,Far,95.0,-6.0,,\nGOOD,Good,53.0,-6.0,,\n",
            "ROUTE_1,IR,,Line,2\n",
            "ROUTE_1,WEEKDAY,TRIP_1\n",
            "TRIP_1,08:00:00,08:00:00,GOOD,1\nTRIP_1,08:10:00,08:10:00,ZERO,2\n",
        ));
        assert_eq!(mapped.stations.len(), 6);
        for id in ["MISSING", "HALF", "ZERO", "SWAPPED", "FAR"] {
            let s = station(&mapped, id).expect(id);
            assert_eq!((s.latitude, s.longitude), (None, None), "{id}");
        }
        let good = station(&mapped, "GOOD").expect("GOOD");
        assert_eq!((good.latitude, good.longitude), (Some(53.0), Some(-6.0)));
        assert_eq!(mapped.issues.count(FeedIssue::StopInvalidCoordinates), 5);
        // A kept stop stays on its line.
        assert_eq!(mapped.lines[0].stations, ["GOOD", "ZERO"]);
    }

    fn pattern(stations: &[&str], direction: Option<u8>) -> Pattern {
        Pattern::new(stations.iter().map(|s| (*s).to_owned()), direction)
    }

    fn merged(patterns: Vec<Pattern>) -> Vec<String> {
        merge_patterns(patterns)
    }

    #[test]
    fn subsets_of_the_longest_pattern_leave_it_unchanged() {
        let order = merged(vec![
            pattern(&["A", "C"], None),
            pattern(&["A", "B", "C", "D"], None),
            pattern(&["B", "D"], None),
        ]);
        assert_eq!(order, ["A", "B", "C", "D"]);
    }

    #[test]
    fn a_short_working_with_an_extra_stop_adds_it_after_its_predecessor() {
        let order = merged(vec![
            pattern(&["A", "B", "C", "D"], None),
            pattern(&["B", "X", "C"], None),
        ]);
        assert_eq!(order, ["A", "B", "X", "C", "D"]);
    }

    #[test]
    fn an_extra_first_stop_goes_before_its_first_known_successor() {
        let order = merged(vec![
            pattern(&["A", "B", "C"], None),
            pattern(&["X", "B", "C"], None),
        ]);
        assert_eq!(order, ["A", "X", "B", "C"]);
    }

    #[test]
    fn a_branch_includes_both_endings_after_the_common_stop() {
        let order = merged(vec![
            pattern(&["A", "B", "E", "F"], None),
            pattern(&["A", "B", "C", "D"], None),
        ]);
        // Same length: the smaller list is the spine, so the result is the
        // same whichever order the trips came in.
        assert_eq!(order, ["A", "B", "E", "F", "C", "D"].map(String::from));
        let flipped = merged(vec![
            pattern(&["A", "B", "C", "D"], None),
            pattern(&["A", "B", "E", "F"], None),
        ]);
        assert_eq!(order, flipped);
    }

    #[test]
    fn a_loop_lists_each_station_once() {
        let order = merged(vec![
            pattern(&["A", "B", "C", "A"], None),
            pattern(&["A", "B", "X", "C", "A"], None),
        ]);
        assert_eq!(order, ["A", "B", "X", "C"]);
    }

    #[test]
    fn reverse_trips_set_no_order_but_their_own_stops_are_kept() {
        let order = merged(vec![
            pattern(&["A", "B", "C", "D", "E"], None),
            // Inferred reverse: D, C, B with Y between C and B.
            pattern(&["D", "C", "Y", "B"], None),
        ]);
        assert_eq!(order, ["A", "B", "Y", "C", "D", "E"]);
    }

    #[test]
    fn direction_ids_decide_the_direction_when_both_are_present() {
        // One shared stop (no order to infer from), opposite direction_ids:
        // set aside, then merged in reverse (Y follows Z's reverse).
        let order = merged(vec![
            pattern(&["A", "B", "C"], Some(0)),
            pattern(&["Z", "Y", "C"], Some(1)),
        ]);
        assert_eq!(order, ["A", "B", "C", "Y", "Z"].map(String::from));
        // The same trips with the same direction_id merge forwards.
        let same = merged(vec![
            pattern(&["A", "B", "C"], Some(0)),
            pattern(&["Z", "Y", "C"], Some(0)),
        ]);
        assert_eq!(same, ["A", "B", "Z", "Y", "C"].map(String::from));
    }

    #[test]
    fn a_pattern_sharing_nothing_is_appended() {
        let order = merged(vec![pattern(&["A", "B"], None), pattern(&["X"], None)]);
        assert_eq!(order, ["A", "B", "X"]);
    }

    #[test]
    fn feed_order_of_trips_does_not_change_the_line() {
        let stop_times = "LONG,08:00:00,08:00:00,A,1\nLONG,08:10:00,08:10:00,B,2\nLONG,08:20:00,08:20:00,C,3\n\
                          SHORT,09:00:00,09:00:00,B,1\nSHORT,09:05:00,09:05:00,X,2\nSHORT,09:10:00,09:10:00,C,3\n";
        let mapped = map_feed(&feed(
            "A,Aa,53.0,-6.0,,\nB,Bb,53.1,-6.1,,\nC,Cc,53.2,-6.2,,\nX,Xx,53.3,-6.3,,\n",
            "R,IR,,Aa - Cc,2\n",
            "R,WEEKDAY,SHORT\nR,WEEKDAY,LONG\n",
            stop_times,
        ));
        assert_eq!(mapped.lines[0].stations, ["A", "B", "X", "C"]);
    }

    #[test]
    fn a_dropped_stop_on_a_short_trip_is_counted_once_per_route() {
        let mapped = map_feed(&feed(
            "A,Aa,53.0,-6.0,,\nB,Bb,53.1,-6.1,,\nORPHAN,,53.2,-6.2,,\n",
            "R,IR,,Aa - Bb,2\n",
            "R,WEEKDAY,T1\nR,WEEKDAY,T2\n",
            "T1,08:00:00,08:00:00,A,1\nT1,08:10:00,08:10:00,ORPHAN,2\nT1,08:20:00,08:20:00,B,3\n\
             T2,09:00:00,09:00:00,A,1\nT2,09:10:00,09:10:00,ORPHAN,2\n",
        ));
        assert_eq!(mapped.lines[0].stations, ["A", "B"]);
        assert_eq!(mapped.issues.count(FeedIssue::LineStopDropped), 1);
    }

    #[test]
    fn trip_direction_ids_from_the_feed_are_read() {
        let files: [(&str, String); 6] = [
            ("agency.txt", AGENCY.to_owned()),
            (
                "stops.txt",
                format!(
                    "{STOPS_HEADER}A,Aa,53.0,-6.0,,\nB,Bb,53.1,-6.1,,\nC,Cc,53.2,-6.2,,\nY,Yy,53.3,-6.3,,\nZ,Zz,53.4,-6.4,,\n"
                ),
            ),
            ("routes.txt", format!("{ROUTES_HEADER}R,IR,,Aa - Cc,2\n")),
            (
                "trips.txt",
                "route_id,service_id,trip_id,direction_id\nR,WEEKDAY,OUT,0\nR,WEEKDAY,BACK,1\n"
                    .to_owned(),
            ),
            (
                "stop_times.txt",
                format!(
                    "{STOP_TIMES_HEADER}OUT,08:00:00,08:00:00,A,1\nOUT,08:10:00,08:10:00,B,2\nOUT,08:20:00,08:20:00,C,3\n\
                     BACK,09:00:00,09:00:00,Z,1\nBACK,09:10:00,09:10:00,Y,2\nBACK,09:20:00,09:20:00,C,3\n"
                ),
            ),
            ("calendar.txt", CALENDAR.to_owned()),
        ];
        let gtfs = parse_feed(std::io::Cursor::new(zip_bytes(&files))).expect("parse feed");
        let mapped = map_feed(&gtfs);
        assert_eq!(mapped.lines[0].stations, ["A", "B", "C", "Y", "Z"]);
    }
}
