//! Parses `OpenDataNI`'s two Translink CSVs ("Northern Ireland Railways
//! Stations" and "...Halts") into
//! `common::island_of_ireland::{IslandOfIrelandStation, IslandOfIrelandLineDefinition}`,
//! all tagged `NorthernIreland`. Tier A of
//! docs/superpowers/specs/2026-09-05-nir-tier-a-implementation-design.md;
//! see docs/superpowers/plans/2026-09-05-nir-tier-a-implementation-plan.md
//! Task 2.
//!
//! Both real CSVs share one column schema, confirmed directly this
//! session (both files fetched fresh via `curl -sL -A <User-Agent>` from
//! the exact URLs `config.rs` defaults to):
//! `OID_,NAME,TYPE,EASTING,NORTHING,Comment,Lat,Long` -- this crate only
//! needs `NAME`, `Comment`, `Lat`, `Long` (see design spec §2.1: `Lat`/
//! `Long` are already WGS84 decimal degrees, no Irish Grid conversion
//! needed; `OID_` is explicitly NOT used as a station id, see Global
//! Constraints; `TYPE`/`EASTING`/`NORTHING` are unused).
//!
//! **Real finding, not a guess**: both CSVs begin with a UTF-8 BOM
//! (confirmed this session: `od -An -tx1` on the first bytes of both
//! fetched files shows `ef bb bf` immediately before `4f 49 44 5f`, i.e.
//! `OID_`). The `csv` crate does not strip a BOM automatically, so a
//! header-based deserialize target that referenced a field literally named
//! `OID_` would fail to match (the real header cell is `"\u{FEFF}OID_"`).
//! This does not affect `RawRow` below, since it has no `OID_` field at
//! all -- flagged here so a future change that adds one doesn't get bitten
//! silently.

use std::collections::HashSet;

use common::island_of_ireland::{
    IslandOfIrelandLineDefinition, IslandOfIrelandNetwork, IslandOfIrelandStation,
};

#[derive(Debug, serde::Deserialize)]
struct RawRow {
    #[serde(rename = "NAME")]
    name: String,
    #[serde(rename = "Comment")]
    comment: Option<String>,
    #[serde(rename = "Lat")]
    lat: f64,
    #[serde(rename = "Long")]
    long: f64,
}

/// Signal Box Audit, poll-area Low finding -- "one bad CSV row fails a
/// whole reference-catalogue reload": this used to
/// `.collect::<Result<Vec<_>, _>>()` the whole deserialized row iterator,
/// so a single malformed row anywhere in either `OpenDataNI` CSV (a
/// mis-typed `Lat`/`Long`, a stray encoding hiccup, a genuinely corrupt
/// line) failed the ENTIRE reload -- every other, perfectly good row in
/// that file silently failing to update too, unlike the per-item batch
/// isolation the other 4 poller schemas already got in the High/Medium
/// pass (see e.g. `poller-stations::schema::parse_stations`'s own doc
/// comment for the JSON-side version of this same fix). Each row is now
/// deserialized independently and a malformed one is skipped (and logged)
/// rather than taking the whole reload down with it. A genuinely
/// unreadable CSV (missing/renamed header columns) degrades to "every row
/// fails and gets logged", not a silent empty result -- `map_stations`'
/// caller already treats an empty catalogue as noteworthy via its own
/// `stations.len()` logging in `main.rs`.
#[expect(
    clippy::unnecessary_wraps,
    reason = "keeps the fallible parser signature its siblings share"
)]
fn parse_rows(csv_bytes: &[u8]) -> anyhow::Result<Vec<RawRow>> {
    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_reader(csv_bytes);
    Ok(reader
        .deserialize::<RawRow>()
        .filter_map(|result| match result {
            Ok(row) => Some(row),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "skipping malformed OpenDataNI CSV row rather than failing the whole reload"
                );
                None
            }
        })
        .collect())
}

#[expect(
    clippy::ref_option,
    reason = "callers hold the Option by reference in a struct field"
)]
fn is_disused(comment: &Option<String>) -> bool {
    comment
        .as_deref()
        .is_some_and(|c| c.to_ascii_lowercase().contains("disused"))
}

/// Border/Enterprise-corridor stations already sourced from Iarnród
/// Éireann's GTFS feed (`RepublicOfIreland`), per the combined spec's §4
/// single-authoritative-source policy. `LISBURN`/`LURGAN`/`PORTADOWN`/
/// `NEWRY` are unambiguous; `BELFAST - EUROPA/GVS` is this plan's own
/// Decision 1 (see the plan's own header section for the full citation --
/// GTFS's single real `Belfast` stop, `7020IR2162` @ `(54.594684,
/// -5.939831)`, sits ~240m from this row vs. 830m-2,220m from NIR's other
/// three Belfast rows).
const EXCLUDED_STATION_NAMES: &[&str] = &[
    "LISBURN RAIL STATION",
    "LURGAN RAIL STATION",
    "PORTADOWN RAIL STATION",
    "NEWRY RAIL STATION",
    "BELFAST - EUROPA/GVS",
];

/// Strips a trailing `RAIL STATION`/`RAIL HALT` type-suffix (case-sensitive
/// on the real CSVs' own consistent ALL-CAPS formatting) and trims
/// whitespace -- used both for the dedup comparison below and for slug
/// generation, so `POYNTZPASS RAIL HALT` (Stations dataset, real quirk:
/// its own NAME still says "RAIL HALT" despite living in the Stations
/// file -- design spec §2.1) and `POYNTZPASS RAIL HALT` (Halts dataset)
/// compare equal.
fn bare_name(name: &str) -> &str {
    name.strip_suffix("RAIL STATION")
        .or_else(|| name.strip_suffix("RAIL HALT"))
        .unwrap_or(name)
        .trim()
}

/// `nir-` + lowercased, non-alphanumeric-run-collapsed `bare_name`.
/// Verified against the design spec's own two worked examples (§3.3 point
/// 4): `slugify("LURGAN RAIL STATION") == "nir-lurgan"`,
/// `slugify("BELFAST - EUROPA/GVS") == "nir-belfast-europa-gvs"` (both
/// asserted in this module's own tests below).
fn slugify(name: &str) -> String {
    let mut slug = String::from("nir-");
    let mut last_was_dash = true; // suppresses a leading dash
    for ch in bare_name(name).chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            last_was_dash = false;
        } else if !last_was_dash {
            slug.push('-');
            last_was_dash = true;
        }
    }
    if slug.ends_with('-') {
        slug.pop();
    }
    slug
}

/// A station the `OpenDataNI` CSVs lack, added by hand (rows shaped like
/// the CSVs' own: `name` is a CSV-style `NAME`, so the id and display name
/// come out of the same `slugify` and `display_name` as every other row).
struct SupplementaryStation {
    name: &'static str,
    lat: f64,
    long: f64,
}

/// Stations on the NIR map that neither 2023-vintage `OpenDataNI` CSV lists
/// (added 2026-11-29; owner rule: a rare or missing station is stored, not
/// hidden). Plain "Coleraine" (the mainline interchange; only its
/// "Coleraine University" halt is in the Halts CSV) looks like an omission
/// from Translink's own survey. "Cullybackey" reopened in December 2024,
/// after the CSVs were captured. Coordinates are WGS84 decimal degrees from
/// Wikipedia's station articles ("Coleraine railway station", "Cullybackey
/// railway station", read 2026-11-29), cross-checked against
/// `OpenStreetMap`'s station nodes (Coleraine 55.13396, -6.66267;
/// Cullybackey 54.88813, -6.34453), which agree to within about 40m, and
/// against the neighbouring CSV rows (Ballymena, Ballymoney, Coleraine
/// University). A row here is skipped when a CSV row already supplies the
/// same bare name, so the upstream data wins once it catches up.
const SUPPLEMENTARY_STATIONS: &[SupplementaryStation] = &[
    SupplementaryStation {
        name: "COLERAINE RAIL STATION",
        lat: 55.133_856,
        long: -6.662_937,
    },
    SupplementaryStation {
        name: "CULLYBACKEY RAIL STATION",
        lat: 54.888_056,
        long: -6.344_722,
    },
];

/// Parses both real `OpenDataNI` CSVs (raw bytes, as fetched over HTTP) into
/// the filtered, deduped, `NorthernIreland`-tagged station catalogue.
/// Order of operations matters: Stations rows are processed (and their
/// bare names recorded) BEFORE Halts rows, so the Poyntzpass dedup always
/// keeps the Stations-dataset row, per the design spec's own §3.3 point 2
/// rule.
pub(crate) fn map_stations(
    stations_csv: &[u8],
    halts_csv: &[u8],
) -> anyhow::Result<Vec<IslandOfIrelandStation>> {
    let station_rows = parse_rows(stations_csv)?;
    let halt_rows = parse_rows(halts_csv)?;

    let mut seen_bare_names: HashSet<String> = HashSet::new();
    let mut seen_ids: HashSet<String> = HashSet::new();
    let mut stations = Vec::new();

    for row in station_rows {
        if is_disused(&row.comment) || EXCLUDED_STATION_NAMES.contains(&row.name.as_str()) {
            continue;
        }
        seen_bare_names.insert(bare_name(&row.name).to_string());
        push_station_if_id_is_new(&mut stations, &mut seen_ids, row);
    }

    for row in halt_rows {
        if is_disused(&row.comment) || EXCLUDED_STATION_NAMES.contains(&row.name.as_str()) {
            continue;
        }
        let bare = bare_name(&row.name).to_string();
        if seen_bare_names.contains(&bare) {
            continue;
        }
        seen_bare_names.insert(bare);
        push_station_if_id_is_new(&mut stations, &mut seen_ids, row);
    }

    for extra in SUPPLEMENTARY_STATIONS {
        if !seen_bare_names.insert(bare_name(extra.name).to_string()) {
            continue;
        }
        push_station_if_id_is_new(
            &mut stations,
            &mut seen_ids,
            RawRow {
                name: extra.name.to_owned(),
                comment: None,
                lat: extra.lat,
                long: extra.long,
            },
        );
    }

    Ok(stations)
}

/// Display names that the generic tidy-up in [`display_name`] would get
/// wrong, keyed by the raw CSV `NAME`: a misspelling in the source
/// ("HOLLYWOOD" is Holywood, County Down), renamed stations, and
/// abbreviations.
const NAME_OVERRIDES: &[(&str, &str)] = &[
    ("HOLLYWOOD RAIL HALT", "Holywood"),
    // The CSV's own Comment says "Remnamed": Belfast Central has been
    // Lanyon Place since 2018.
    ("BELFAST - CENTRAL RAIL STATION", "Lanyon Place"),
    ("L'DERRY RAIL STATION", "Derry~Londonderry"),
    ("PORTRUSH DHU VARREN RAIL HALT", "Dhu Varren"),
    ("COLERAINE UNIVERSITY RAIL HALT", "University"),
];

/// The name shown for a raw `OpenDataNI` `NAME`: an override from
/// [`NAME_OVERRIDES`], or the name without its `RAIL HALT`/`RAIL
/// STATION`/`STATION`/`HALT` type suffix and the `BELFAST - ` prefix the
/// city's stations carry ("BELFAST - BOTANIC RAIL STATION" is Botanic, as
/// Translink names it), in title case ("HELEN'S BAY RAIL HALT" is
/// "Helen's Bay").
pub(crate) fn display_name(raw: &str) -> String {
    let raw = raw.trim();
    if let Some((_, name)) = NAME_OVERRIDES.iter().find(|(from, _)| *from == raw) {
        return (*name).to_owned();
    }
    let mut bare = raw;
    for suffix in ["RAIL HALT", "RAIL STATION", "STATION", "HALT"] {
        if let Some(stripped) = bare.strip_suffix(suffix)
            && !stripped.trim().is_empty()
        {
            bare = stripped.trim_end();
            break;
        }
    }
    if let Some(rest) = bare.strip_prefix("BELFAST - ")
        && !rest.trim().is_empty()
    {
        bare = rest.trim_start();
    }
    title_case(bare)
}

/// Title case for an all-caps name: each word's first letter upper case,
/// the rest lower case, where a word starts after a space, hyphen or slash
/// (not an apostrophe: "HELEN'S" is "Helen's"); "and" and "of" stay lower
/// case inside a name.
fn title_case(name: &str) -> String {
    let words: Vec<String> = name
        .split_whitespace()
        .enumerate()
        .map(|(index, word)| {
            let lower = word.to_lowercase();
            if index > 0 && matches!(lower.as_str(), "and" | "of") {
                return lower;
            }
            let mut out = String::with_capacity(lower.len());
            let mut start = true;
            for ch in lower.chars() {
                if start {
                    out.extend(ch.to_uppercase());
                } else {
                    out.push(ch);
                }
                start = matches!(ch, '-' | '/');
            }
            out
        })
        .collect();
    words.join(" ")
}

/// Pushes `row` onto `stations` as an `IslandOfIrelandStation`, unless its
/// `slugify`'d id has already been claimed by an earlier row in this same
/// reload.
///
/// Signal Box Audit, poll-area Low finding -- "slug collisions also
/// overwrite silently on upsert" (the second half of the same finding as
/// `parse_rows`'s per-row-resilience fix above): `api`'s
/// `/private/island-of-ireland-stations` ingestion upserts by this exact
/// `id`, so two DIFFERENT rows that happen to `slugify` to the same id
/// (e.g. a future `OpenDataNI` CSV update introducing a name whose
/// punctuation collapses onto an already-used slug) would silently
/// overwrite one station's coordinates with the other's on every single
/// reload, with no error or log anywhere -- the `seen_bare_names` dedup
/// above doesn't catch this case at all, since it only compares bare
/// names for the deliberate cross-dataset Poyntzpass-style dedup, not the
/// ids actually sent downstream. The first row to claim a given id wins;
/// every later collider is skipped with a warning instead of silently
/// relying on the upsert to sort it out.
fn push_station_if_id_is_new(
    stations: &mut Vec<IslandOfIrelandStation>,
    seen_ids: &mut HashSet<String>,
    row: RawRow,
) {
    let id = slugify(&row.name);
    if !seen_ids.insert(id.clone()) {
        tracing::warn!(
            id,
            name = %row.name,
            "station id collides with an already-added row's id; skipping this row to avoid \
             a silent overwrite on upsert"
        );
        return;
    }
    // The id stays the raw name's slug ("HOLLYWOOD RAIL HALT" is still
    // `nir-hollywood`): ids are stored keys, and the upsert never deletes.
    let name = display_name(&row.name);
    let raw_name = (name != row.name).then_some(row.name);
    stations.push(IslandOfIrelandStation {
        id,
        name,
        network: IslandOfIrelandNetwork::NorthernIreland,
        latitude: Some(row.lat),
        longitude: Some(row.long),
        raw_name,
    });
}

/// Hand-curated, NOT CSV-parsed -- `OpenDataNI` publishes no per-line
/// stopping-pattern dataset for NIR at all (design spec §2.3: the only
/// "lines" data is track-engineering geometry with no rider-line tag).
/// Same posture this app already takes for GB's `lines/*.toml` catalogue
/// (hand-curated because no feed publishes this shape of data either).
///
/// Station id lists below are built from Translink's own current official
/// network map, fetched fresh this session:
/// <https://www.translink.co.uk/getmedia/bd00b3e0-0309-429c-ae33-59ebb14d0b60/NIR-schematic-map-portrait-Grand-Central-(6).pdf>
/// (its own KEY lists six lines: Dublin Line, Derry/Londonderry Line,
/// Portadown/Newry Line, Bangor Line, Portrush Line, Larne Line -- Dublin
/// Line is deliberately NOT reproduced here, it's Iarnród Éireann's own
/// GTFS-sourced line, see the combined spec's §4), cross-referenced
/// against the real, fetched `OpenDataNI` CSV `NAME` values so every id here
/// is `slugify`'d from a name that genuinely exists in `map_stations`'
/// own output.
///
/// Cullybackey and plain Coleraine are missing from both `OpenDataNI` CSVs;
/// `map_stations` adds them from `SUPPLEMENTARY_STATIONS`, so they are on
/// the Derry~Londonderry Line below.
/// The fields every NIR line shares: the operator, and no colours (the
/// map's colours are not published as data, so none are invented).
fn nir_line() -> IslandOfIrelandLineDefinition {
    IslandOfIrelandLineDefinition {
        id: String::new(),
        name: String::new(),
        network: IslandOfIrelandNetwork::NorthernIreland,
        stations: Vec::new(),
        short_name: None,
        agency: Some(NIR_AGENCY.to_owned()),
        color: None,
        text_color: None,
        replaces: Vec::new(),
    }
}

/// The operator of every NIR line.
const NIR_AGENCY: &str = "NI Railways";

pub(crate) fn map_lines() -> Vec<IslandOfIrelandLineDefinition> {
    vec![
        IslandOfIrelandLineDefinition {
            id: "nir-bangor-line".to_string(),
            name: "Bangor Line".to_string(),
            stations: [
                "BELFAST - CENTRAL RAIL STATION",
                "BELFAST - BRIDGE END RAIL HALT",
                "BELFAST - SYDENHAM RAIL HALT",
                "HOLLYWOOD RAIL HALT",
                "MARINO RAIL HALT",
                "CULTRA RAIL HALT",
                "SEAHILL RAIL HALT",
                "HELEN'S BAY RAIL HALT",
                "CARNALEA RAIL HALT",
                "BANGOR WEST RAIL HALT",
                "BANGOR RAIL STATION",
            ]
            .iter()
            .map(|n| slugify(n))
            .collect(),
            ..nir_line()
        },
        IslandOfIrelandLineDefinition {
            id: "nir-larne-line".to_string(),
            name: "Larne Line".to_string(),
            stations: [
                "BELFAST - YORKGATE RAIL STATION",
                "WHITEABBEY RAIL HALT",
                "JORDANSTOWN RAIL STATION",
                "GREENISLAND RAIL STATION",
                "TROOPERSLANE RAIL HALT",
                "CLIPPERSTOWN RAIL HALT",
                "CARRICKFERGUS RAIL STATION",
                "DOWNSHIRE RAIL HALT",
                "WHITEHEAD RAIL HALT",
                "BALLYCARRY RAIL HALT",
                "MAGHERAMORNE RAIL HALT",
                "GLYNN RAIL HALT",
                "LARNE RAIL STATION",
                "LARNE HARBOUR RAIL STATION",
            ]
            .iter()
            .map(|n| slugify(n))
            .collect(),
            ..nir_line()
        },
        // Shares its first four stops (Yorkgate through Greenisland) with
        // the Larne Line above -- a real, shared trunk, not a data error
        // (design spec §2.3's own ELR grouping: both lines' segments
        // originate from the same Belfast-side junction cluster).
        IslandOfIrelandLineDefinition {
            id: "nir-londonderry-line".to_string(),
            name: "Derry~Londonderry Line".to_string(),
            stations: [
                "BELFAST - YORKGATE RAIL STATION",
                "WHITEABBEY RAIL HALT",
                "JORDANSTOWN RAIL STATION",
                "GREENISLAND RAIL STATION",
                "MOSSLEY WEST RAIL HALT",
                "ANTRIM RAIL STATION",
                "BALLYMENA RAIL STATION",
                "CULLYBACKEY RAIL STATION",
                "BALLYMONEY RAIL STATION",
                // Portrush branch, flattened into this same ordered list --
                // same "one flat representative stopping pattern per line"
                // simplification poller-irish-rail-gtfs::mapping::map_lines
                // already makes for GTFS routes with multiple real
                // variants (crates/poller-irish-rail-gtfs/src/mapping.rs:45-55),
                // not a new posture. Branches off the real network at
                // Coleraine.
                "COLERAINE RAIL STATION",
                "COLERAINE UNIVERSITY RAIL HALT",
                "PORTRUSH DHU VARREN RAIL HALT",
                "PORTRUSH RAIL STATION",
                // Back onto the Derry-bound continuation.
                "CASTLEROCK RAIL HALT",
                "BELLARENA RAIL HALT",
                "L'DERRY RAIL STATION",
            ]
            .iter()
            .map(|n| slugify(n))
            .collect(),
            ..nir_line()
        },
        // Decision 2 (see this plan's own header section): a genuinely
        // distinct NIR-only local/stopping line, confirmed via Translink's
        // own current official route map, NOT the same line as Iarnród
        // Éireann's GTFS-sourced Dublin Line/Enterprise -- despite sharing
        // the same physical BCJ corridor for most of its length. Endpoint
        // stations Lisburn/Lurgan/Portadown/Newry are excluded (GTFS-sourced
        // instead, per the border-overlap policy); the local halts between
        // them are real NIR-only stops with no GTFS counterpart and stay.
        IslandOfIrelandLineDefinition {
            id: "nir-portadown-newry-line".to_string(),
            name: "Portadown/Newry Line".to_string(),
            stations: [
                "BELFAST - CENTRAL RAIL STATION",
                "BELFAST - BOTANIC RAIL STATION",
                "BELFAST - CITY HOSPITAL RAIL HALT",
                "BELFAST - ADELAIDE RAIL HALT",
                "BELFAST - BALMORAL RAIL HALT",
                "FINAGHY RAIL HALT",
                "DUNMURRY RAIL HALT",
                "DERRIAGHY RAIL HALT",
                "LAMBEG RAIL HALT",
                "HILDEN RAIL HALT",
                // Lisburn excluded -- GTFS-sourced.
                "MOIRA RAIL HALT",
                // Lurgan, Portadown excluded -- GTFS-sourced.
                "SCARVA RAIL HALT",
                "POYNTZPASS RAIL HALT",
                // Newry excluded -- GTFS-sourced.
            ]
            .iter()
            .map(|n| slugify(n))
            .collect(),
            ..nir_line()
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATIONS_CSV_HEADER: &str = "OID_,NAME,TYPE,EASTING,NORTHING,Comment,Lat,Long\n";

    /// A small, real-shaped fixture -- every row's `NAME`/`Comment`/`Lat`/
    /// `Long` values are copied verbatim from this session's own fetch of
    /// the real CSVs (not invented), covering every filtering rule this
    /// module implements: a border exclusion (Lisburn), the Decision-1
    /// Belfast exclusion (Europa/GVS) alongside a kept Belfast row
    /// (Central), and an ordinary kept row (Bangor).
    fn stations_fixture() -> Vec<u8> {
        format!(
            "\u{FEFF}{STATIONS_CSV_HEADER}\
             1,BELFAST - EUROPA/GVS,RAIL STATION,333444,373777,,54.594613570000000,-5.936183220000000\n\
             3,BELFAST - CENTRAL RAIL STATION,RAIL STATION,334663,373896,Remnamed,54.595358900000001,-5.917282820000000\n\
             10,LISBURN RAIL STATION,RAIL STATION,326581,364591,,54.513905760000000,-6.046240710000000\n\
             13,POYNTZPASS RAIL HALT,RAIL STATION,306049,339455,,54.292897179999997,-6.372081310000000\n\
             20,BANGOR RAIL STATION,RAIL STATION,350361,381476,,54.658980000000000,-5.669660000000000\n"
        )
        .into_bytes()
    }

    /// Covers: a disused halt (Knockmore), the cross-dataset Poyntzpass
    /// duplicate (must be skipped in favour of the Stations row above),
    /// and an ordinary kept halt (Moira).
    fn halts_fixture() -> Vec<u8> {
        format!(
            "\u{FEFF}{STATIONS_CSV_HEADER}\
             26,KNOCKMORE RAIL HALT,HALT,325198,364265,Disused,54.511321969999997,-6.067719940000000\n\
             27,MOIRA RAIL HALT,HALT,315819,361885,,54.492179270000001,-6.213381050000000\n\
             37,POYNTZPASS RAIL HALT,HALT,306049,339455,,54.292897000000004,-6.372081000000000\n"
        )
        .into_bytes()
    }

    #[test]
    fn slugify_matches_the_design_specs_own_worked_examples() {
        assert_eq!(slugify("LURGAN RAIL STATION"), "nir-lurgan");
        assert_eq!(slugify("BELFAST - EUROPA/GVS"), "nir-belfast-europa-gvs");
    }

    #[test]
    fn map_stations_excludes_border_and_decision_1_belfast_rows() {
        let stations = map_stations(&stations_fixture(), &halts_fixture()).unwrap();
        assert!(!stations.iter().any(|s| s.id == "nir-belfast-europa-gvs"));
        assert!(!stations.iter().any(|s| s.name == "Lisburn"));
        assert!(stations.iter().any(|s| s.id == "nir-belfast-central"));
        assert!(stations.iter().any(|s| s.id == "nir-bangor"));
    }

    #[test]
    fn map_stations_adds_the_supplementary_stations_and_lines_reference_them() {
        let stations = map_stations(&stations_fixture(), &halts_fixture()).unwrap();
        for (id, name) in [
            ("nir-coleraine", "Coleraine"),
            ("nir-cullybackey", "Cullybackey"),
        ] {
            let station = stations.iter().find(|s| s.id == id).expect(id);
            assert_eq!(station.name, name);
            assert!(station.latitude.is_some() && station.longitude.is_some());
            let line = map_lines()
                .into_iter()
                .find(|l| l.id == "nir-londonderry-line")
                .unwrap();
            assert!(line.stations.iter().any(|s| s == id), "{id} on the line");
        }
    }

    #[test]
    fn a_csv_row_for_a_supplementary_station_wins() {
        let stations_csv = format!(
            "\u{FEFF}{STATIONS_CSV_HEADER}\
             40,COLERAINE RAIL STATION,RAIL STATION,0,0,,55.1,-6.6\n"
        )
        .into_bytes();
        let stations = map_stations(&stations_csv, &halts_fixture()).unwrap();
        let coleraine: Vec<_> = stations
            .iter()
            .filter(|s| s.id == "nir-coleraine")
            .collect();
        assert_eq!(coleraine.len(), 1);
        assert_eq!(coleraine[0].latitude, Some(55.1));
    }

    #[test]
    fn map_stations_filters_disused_halts() {
        let stations = map_stations(&stations_fixture(), &halts_fixture()).unwrap();
        assert!(!stations.iter().any(|s| s.name.contains("Knockmore")));
        assert!(stations.iter().any(|s| s.id == "nir-moira"));
    }

    #[test]
    fn map_stations_dedups_poyntzpass_preferring_the_stations_dataset_row() {
        let stations = map_stations(&stations_fixture(), &halts_fixture()).unwrap();
        let poyntzpass: Vec<_> = stations
            .iter()
            .filter(|s| s.id == "nir-poyntzpass")
            .collect();
        assert_eq!(poyntzpass.len(), 1, "must appear exactly once");
        // The Stations-dataset row's own Lat carries an extra trailing
        // digit vs. the Halts row (54.292897179999997 vs.
        // 54.292897000000004) -- asserting on the exact value confirms
        // which row won, not just that dedup happened at all.
        assert_eq!(poyntzpass[0].latitude, Some(54.292_897_18));
    }

    #[test]
    fn map_stations_tags_every_row_northern_ireland() {
        let stations = map_stations(&stations_fixture(), &halts_fixture()).unwrap();
        assert!(!stations.is_empty());
        assert!(
            stations
                .iter()
                .all(|s| s.network == IslandOfIrelandNetwork::NorthernIreland)
        );
    }

    #[test]
    fn a_malformed_row_is_skipped_not_fatal_to_the_whole_reload() {
        // The third row's Lat column is unparsable as an f64 -- must be
        // skipped (and logged), not fail the entire reload and lose the
        // two perfectly good rows around it.
        let stations_csv = format!(
            "\u{FEFF}{STATIONS_CSV_HEADER}\
             3,BELFAST - CENTRAL RAIL STATION,RAIL STATION,334663,373896,,54.595358900000001,-5.917282820000000\n\
             99,BROKEN ROW,RAIL STATION,0,0,,NOT_A_NUMBER,-5.0\n\
             20,BANGOR RAIL STATION,RAIL STATION,350361,381476,,54.658980000000000,-5.669660000000000\n"
        )
        .into_bytes();

        let stations = map_stations(&stations_csv, &halts_fixture())
            .expect("one malformed row must not fail the whole reload");
        assert!(stations.iter().any(|s| s.id == "nir-belfast-central"));
        assert!(stations.iter().any(|s| s.id == "nir-bangor"));
        assert!(
            !stations.iter().any(|s| s.name == "Broken Row"),
            "the malformed row itself must not appear"
        );
    }

    #[test]
    fn a_slug_collision_keeps_the_first_row_and_skips_the_second() {
        // Two rows with genuinely different names that happen to
        // `slugify` to the same id -- simulates a future CSV update
        // introducing a name whose punctuation collapses onto an
        // already-used slug. Without collision detection, both would be
        // pushed and the downstream `api` upsert (keyed by `id`) would
        // silently let the second overwrite the first on every reload.
        // "MOIRA RAIL STATION" and "MOIRA RAIL HALT" are different literal
        // names, but `bare_name` strips either suffix down to the same
        // "MOIRA", so both slugify to "nir-moira" -- a real collision
        // this function's own id-check must catch, not just two rows
        // sharing one literal name.
        let stations_csv = format!(
            "\u{FEFF}{STATIONS_CSV_HEADER}\
             1,MOIRA RAIL STATION,RAIL STATION,0,0,,54.1,-6.1\n\
             2,MOIRA RAIL HALT,RAIL STATION,0,0,,54.2,-6.2\n"
        )
        .into_bytes();
        let empty_halts = format!("\u{FEFF}{STATIONS_CSV_HEADER}").into_bytes();

        let stations = map_stations(&stations_csv, &empty_halts).unwrap();
        let moira: Vec<_> = stations.iter().filter(|s| s.id == "nir-moira").collect();
        assert_eq!(
            moira.len(),
            1,
            "a slug collision must not produce two stations sharing one id: {moira:?}"
        );
        // The first row to claim the id wins.
        assert_eq!(moira[0].latitude, Some(54.1));
    }

    #[test]
    fn display_names_are_tidied_and_overridden() {
        for (raw, shown) in [
            ("HOLLYWOOD RAIL HALT", "Holywood"),
            ("BANGOR RAIL STATION", "Bangor"),
            ("BANGOR WEST RAIL HALT", "Bangor West"),
            ("HELEN'S BAY RAIL HALT", "Helen's Bay"),
            ("BELFAST - BOTANIC RAIL STATION", "Botanic"),
            ("BELFAST - CITY HOSPITAL RAIL HALT", "City Hospital"),
            ("BELFAST - CENTRAL RAIL STATION", "Lanyon Place"),
            ("LARNE HARBOUR RAIL STATION", "Larne Harbour"),
            ("L'DERRY RAIL STATION", "Derry~Londonderry"),
            ("PORTRUSH DHU VARREN RAIL HALT", "Dhu Varren"),
            ("BELFAST - SYDENHAM RAIL HALT", "Sydenham"),
            ("BALLYCARRY HALT", "Ballycarry"),
            // Nothing left to strip down to: kept whole.
            ("STATION", "Station"),
        ] {
            assert_eq!(display_name(raw), shown, "{raw}");
        }
    }

    #[test]
    fn stations_carry_their_display_name_and_raw_name() {
        let stations_csv = format!(
            "\u{FEFF}{STATIONS_CSV_HEADER}\
             30,HOLLYWOOD RAIL HALT,HALT,0,0,,54.64,-5.84\n"
        )
        .into_bytes();
        let stations = map_stations(&stations_csv, &halts_fixture()).unwrap();
        let holywood = stations
            .iter()
            .find(|s| s.id == "nir-hollywood")
            .expect("id kept");
        assert_eq!(holywood.name, "Holywood");
        assert_eq!(holywood.raw_name.as_deref(), Some("HOLLYWOOD RAIL HALT"));
        let moira = stations.iter().find(|s| s.id == "nir-moira").unwrap();
        assert_eq!(moira.name, "Moira");
        assert_eq!(moira.raw_name.as_deref(), Some("MOIRA RAIL HALT"));
    }

    #[test]
    fn map_lines_returns_four_lines_with_non_empty_station_lists() {
        let lines = map_lines();
        assert_eq!(lines.len(), 4);
        for line in &lines {
            assert!(
                !line.stations.is_empty(),
                "{} must have a non-empty station list",
                line.id
            );
            assert!(
                line.stations.iter().all(|id| id.starts_with("nir-")),
                "{} must only reference nir- station ids",
                line.id
            );
            assert_eq!(line.network, IslandOfIrelandNetwork::NorthernIreland);
            assert_eq!(line.agency.as_deref(), Some(NIR_AGENCY));
            assert!(!line.id.is_empty() && !line.name.is_empty());
        }
    }

    #[test]
    fn map_lines_portadown_newry_line_excludes_gtfs_sourced_endpoints() {
        let lines = map_lines();
        let line = lines
            .iter()
            .find(|l| l.id == "nir-portadown-newry-line")
            .unwrap();
        for excluded in ["nir-lisburn", "nir-lurgan", "nir-portadown", "nir-newry"] {
            assert!(
                !line.stations.iter().any(|id| id == excluded),
                "{excluded} must not appear -- it's GTFS-sourced"
            );
        }
        assert_eq!(line.stations.len(), 13);
    }
}
