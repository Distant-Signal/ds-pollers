//! RDM Knowledgebase Incidents XML schema (`Incidents` -> `PtIncident[]`),
//! per RSPS5050 P-03-00 Rev A, §10, and its mapping to
//! `common::IncidentMessage`.
//!
//! Field names below are transcribed verbatim from that spec section, not
//! invented. Two spec facts drive
//! the shape here:
//! - `ValidityPeriod` is mandatory *and* repeatable (can occur more than
//!   once), so it's a `Vec`, not a single from/to pair.
//! - There is no structured CRS/station code field anywhere in this schema
//!   — `Affects.RoutesAffected` is free text only, and is deliberately left
//!   unparsed here (a separate, already-flagged DESIGN.md gap). That is why
//!   `affected_stations` below is `vec![]` and must stay that way rather
//!   than being guessed at: line attribution is done downstream, by
//!   `common::matcher` at ingest (`api`'s `upsert_incidents`), over the
//!   prose and the structured operator list — the same matcher the
//!   aggregator runs for live status.
//! - `IncidentPriority` has no documented value table, so it is carried as
//!   a raw integer with zero reinterpretation.

use anyhow::Result;
use chrono::{DateTime, Utc};
use common::{IncidentMessage, ValidityPeriod};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct PtIncident {
    pub incident_number: String,
    pub summary: String,
    pub description: String,
    pub planned: bool,
    #[serde(default)]
    pub cleared_incident: bool,
    #[serde(default, rename = "ValidityPeriod")]
    pub validity_period: Vec<ValidityPeriodXml>,
    #[serde(default)]
    pub affects: Option<Affects>,
    pub incident_priority: i32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct ValidityPeriodXml {
    pub start_time: DateTime<Utc>,
    #[serde(default)]
    pub end_time: Option<DateTime<Utc>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Affects {
    #[serde(default)]
    pub operators: Option<Operators>,
    #[serde(default)]
    pub routes_affected: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct Operators {
    #[serde(default, rename = "AffectedOperator")]
    pub affected_operator: Vec<AffectedOperator>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct AffectedOperator {
    pub operator_ref: String,
    #[serde(default)]
    pub operator_name: Option<String>,
}

/// 9999-01-01T00:00:00Z. A time from then on stands for one that never comes,
/// as in `poller-tfl`: .NET's last moment, 9999-12-31T23:59:59.9999999, is past
/// the end of ds-time's `Instant`, where refusing it would skip its incident.
/// Such an end is no end, and such a start is always this one.
const NEVER: DateTime<Utc> = match DateTime::from_timestamp(253_370_764_800, 0) {
    Some(at) => at,
    None => DateTime::<Utc>::MAX_UTC,
};

impl From<&PtIncident> for IncidentMessage {
    fn from(incident: &PtIncident) -> Self {
        let operators = incident
            .affects
            .as_ref()
            .and_then(|affects| affects.operators.as_ref())
            .map(|operators| {
                operators
                    .affected_operator
                    .iter()
                    .map(|op| op.operator_ref.clone())
                    .collect()
            })
            .unwrap_or_default();

        let validity = incident
            .validity_period
            .iter()
            .map(|vp| {
                let to_date = vp.end_time.filter(|end| *end < NEVER);
                ValidityPeriod {
                    from_date: vp.start_time.min(NEVER),
                    to_date,
                    is_now: to_date.is_none(),
                }
            })
            .collect();

        IncidentMessage {
            incident_id: incident.incident_number.clone(),
            summary: incident.summary.clone(),
            description: incident.description.clone(),
            operators,
            affected_stations: vec![],
            priority: incident.incident_priority,
            validity,
            is_planned: incident.planned,
            is_cleared: incident.cleared_incident,
        }
    }
}

/// Parse a full RDM `Incidents` XML document body into `IncidentMessage`s.
///
/// Deliberately does NOT deserialize the whole `<Incidents>` document as one
/// strongly-typed `Incidents { pt_incident: Vec<PtIncident> }` in a single
/// `quick_xml::de::from_str` call: one malformed `<PtIncident>` anywhere in
/// the batch (a missing required field, an unparseable `<StartTime>`, ...)
/// would fail that whole call, silently stopping every OTHER incident in the
/// response from updating too. Instead `parse_repeated_elements` isolates
/// each `<PtIncident>` element and deserializes it independently, skipping
/// (and logging) just the malformed ones -- mirroring the per-station
/// isolation `poller-ldbws` already does for its own batch of stations.
/// The skips are counted, so the snapshot can say it is incomplete.
pub(crate) fn parse_incidents(xml: &str) -> Result<ParsedIncidents> {
    let parsed: RepeatedElements<PtIncident> =
        parse_repeated_elements(xml, "PtIncident", "Incidents")?;
    Ok(ParsedIncidents {
        incidents: parsed.items.iter().map(IncidentMessage::from).collect(),
        skipped: parsed.skipped,
        document_closed: parsed.document_closed,
    })
}

/// One parsed feed document: the incidents, and whether that is ALL of the
/// feed. See [`common::IncidentSnapshot`] for why the api needs to know.
#[derive(Debug)]
pub(crate) struct ParsedIncidents {
    pub incidents: Vec<IncidentMessage>,
    /// `<PtIncident>` elements skipped as malformed.
    pub skipped: u64,
    /// The document's root element closed before EOF. A body cut off
    /// between two complete `<PtIncident>`s is otherwise indistinguishable
    /// from a shorter feed: every element in it parses.
    pub document_closed: bool,
}

impl ParsedIncidents {
    /// Every incident in the document is here: nothing was skipped and the
    /// document was not cut short. Only such a snapshot lets the api infer
    /// that an incident it no longer lists has left the feed.
    pub(crate) fn complete(&self) -> bool {
        self.skipped == 0 && self.document_closed
    }

    pub(crate) fn into_snapshot(self) -> common::IncidentSnapshot {
        let complete = self.complete();
        common::IncidentSnapshot {
            incidents: self.incidents,
            complete,
            skipped: self.skipped,
        }
    }
}

/// What [`parse_repeated_elements`] found.
struct RepeatedElements<T> {
    items: Vec<T>,
    /// Elements that were well-formed XML but did not deserialize as `T`.
    skipped: u64,
    /// The expected root element (`root_name`) was opened and closed again
    /// before EOF, with no other root element beside it. Any other root
    /// (an HTML or XML error document, a gateway page) never counts.
    document_closed: bool,
}

/// Isolates every top-level `<{tag_name}>...</{tag_name}>` element in `xml`
/// and deserializes each one independently into `T`, skipping (and logging
/// a warning for) any element that fails to deserialize on its own, rather
/// than letting one malformed element fail deserialization of the entire
/// document via a single `quick_xml::de::from_str::<Vec<T>>` call.
///
/// Works by driving `quick_xml::Reader` directly: for each `Start`/`Empty`
/// event whose local name matches `tag_name`, it captures the exact raw
/// byte span from that tag's opening `<` through its closing `>` (using
/// `Reader::buffer_position()` before the tag and after `read_to_end`
/// consumes its matching end tag -- `quick_xml`'s own doctest for
/// `buffer_position` confirms this positions land exactly on those
/// boundaries) and re-parses that standalone fragment with
/// `quick_xml::de::from_str::<T>`. This only fails the WHOLE parse if the
/// document isn't well-formed XML at all (a genuinely unrecoverable input,
/// same as before); a single element that's well-formed XML but doesn't
/// match `T`'s shape is skipped on its own, and counted.
///
/// Also tracks element depth outside the isolated elements, to report
/// whether the wrapping root element (`<Incidents>`) was closed: a body
/// truncated just after a complete element would otherwise read as a
/// valid, merely shorter, document. A document with no wrapper at all
/// never counts as closed (conservative: it is not the feed's shape), and
/// neither does one whose root is not `root_name` (compared by full name,
/// as `tag_name` is; a default `xmlns` attribute is fine, a prefix is not),
/// or with more than one top-level element: a well-formed error document from a
/// proxy or gateway with a 2xx status would otherwise read as a whole,
/// empty feed. Such a document with no `{tag_name}` element at all is an
/// error, not an empty snapshot.
#[expect(
    clippy::cast_possible_truncation,
    reason = "byte offsets into an in-memory document fit in usize"
)]
fn parse_repeated_elements<T: serde::de::DeserializeOwned>(
    xml: &str,
    tag_name: &str,
    root_name: &str,
) -> Result<RepeatedElements<T>> {
    use quick_xml::events::Event;
    use quick_xml::reader::Reader;

    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let tag_bytes = tag_name.as_bytes();
    let mut parsed = RepeatedElements {
        items: Vec::new(),
        skipped: 0,
        document_closed: false,
    };
    let mut depth: u32 = 0;
    // Top-level (depth 0) elements other than `tag_name`: whether one was
    // the expected root, and whether any was something else.
    let mut root_seen = false;
    let mut second_root = false;
    let mut foreign_root: Option<String> = None;
    // Full name, like `tag_name`: a prefixed root (`<ns:Incidents>`) is not
    // the feed, as its `PtIncident` children would not match either.
    let mut note_top_level = |name: quick_xml::name::QName<'_>| {
        if name.as_ref() == root_name.as_bytes() {
            second_root = root_seen;
            root_seen = true;
        } else if foreign_root.is_none() {
            foreign_root = Some(String::from_utf8_lossy(name.as_ref()).into_owned());
        }
    };

    loop {
        let start_pos = reader.buffer_position() as usize;
        let event = reader.read_event().map_err(|err| {
            anyhow::anyhow!("malformed XML while scanning for <{tag_name}> elements: {err}")
        })?;
        match event {
            Event::Eof => break,
            Event::Empty(e) if e.name().as_ref() == tag_bytes => {
                let end_pos = reader.buffer_position() as usize;
                deserialize_fragment_or_warn(&mut parsed, &xml[start_pos..end_pos], tag_name);
            }
            Event::Start(e) if e.name().as_ref() == tag_bytes => {
                let end_tag = e.to_end().into_owned();
                if let Err(err) = reader.read_to_end(end_tag.name()) {
                    // A genuinely unbalanced `<{tag_name}>` (no matching
                    // close tag anywhere in the rest of the document) means
                    // the document itself is not well-formed XML -- there
                    // is no reliable fragment boundary to isolate, so this
                    // (unlike a single malformed element) does fail the
                    // whole parse.
                    return Err(anyhow::anyhow!(
                        "malformed XML: unterminated <{tag_name}> element: {err}"
                    ));
                }
                let end_pos = reader.buffer_position() as usize;
                deserialize_fragment_or_warn(&mut parsed, &xml[start_pos..end_pos], tag_name);
            }
            Event::Start(e) => {
                if depth == 0 {
                    note_top_level(e.name());
                }
                depth += 1;
            }
            Event::End(_) => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    parsed.document_closed = true;
                }
            }
            // A self-closing root (`<Incidents/>`): an empty, but whole, feed.
            Event::Empty(e) if depth == 0 => {
                note_top_level(e.name());
                parsed.document_closed = true;
            }
            _ => {}
        }
    }

    if depth > 0 || foreign_root.is_some() || second_root || !root_seen {
        parsed.document_closed = false;
    }
    if let Some(found) = foreign_root
        && !root_seen
        && parsed.items.is_empty()
        && parsed.skipped == 0
    {
        return Err(anyhow::anyhow!(
            "unexpected document: root element <{found}>, expected <{root_name}>"
        ));
    }
    Ok(parsed)
}

fn deserialize_fragment_or_warn<T: serde::de::DeserializeOwned>(
    parsed: &mut RepeatedElements<T>,
    fragment: &str,
    tag_name: &str,
) {
    match quick_xml::de::from_str::<T>(fragment) {
        Ok(item) => parsed.items.push(item),
        Err(err) => {
            parsed.skipped += 1;
            tracing::warn!(
                tag = tag_name,
                error = %err,
                "skipping malformed <{tag_name}> element rather than failing the whole batch"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Hand-written sample using the spec's own example
    /// `IncidentNumber` value, and the documented field names/nesting for
    /// `ValidityPeriod` (repeated) and `Affects.Operators.AffectedOperator[]`.
    const SAMPLE_XML: &str = r"
        <Incidents>
            <PtIncident>
                <IncidentNumber>8B68D83E08C1415A906022178722BDCB</IncidentNumber>
                <Summary>Signal failure at Reading</Summary>
                <Description>Disruption caused by a signal failure near Reading station.</Description>
                <Planned>false</Planned>
                <ClearedIncident>false</ClearedIncident>
                <ValidityPeriod>
                    <StartTime>2026-07-01T08:00:00Z</StartTime>
                    <EndTime>2026-07-01T12:00:00Z</EndTime>
                </ValidityPeriod>
                <ValidityPeriod>
                    <StartTime>2026-07-02T08:00:00Z</StartTime>
                </ValidityPeriod>
                <Affects>
                    <Operators>
                        <AffectedOperator>
                            <OperatorRef>GW</OperatorRef>
                            <OperatorName>Great Western Railway</OperatorName>
                        </AffectedOperator>
                        <AffectedOperator>
                            <OperatorRef>SW</OperatorRef>
                        </AffectedOperator>
                    </Operators>
                    <RoutesAffected>Reading to Oxford</RoutesAffected>
                </Affects>
                <IncidentPriority>2</IncidentPriority>
            </PtIncident>
        </Incidents>
    ";

    #[test]
    fn parses_sample_incident_and_maps_every_field() {
        let parsed = parse_incidents(SAMPLE_XML).expect("sample XML should parse");
        assert!(
            parsed.complete(),
            "a whole, clean document is a complete snapshot"
        );
        let messages = parsed.incidents;
        assert_eq!(messages.len(), 1);
        let message = &messages[0];

        assert_eq!(message.incident_id, "8B68D83E08C1415A906022178722BDCB");
        assert_eq!(message.summary, "Signal failure at Reading");
        assert_eq!(
            message.description,
            "Disruption caused by a signal failure near Reading station."
        );
        assert_eq!(message.operators, vec!["GW".to_string(), "SW".to_string()]);
        assert_eq!(message.affected_stations, Vec::<String>::new());
        assert_eq!(message.priority, 2);
        assert!(!message.is_planned);
        assert!(!message.is_cleared);

        assert_eq!(message.validity.len(), 2);

        let first = &message.validity[0];
        assert_eq!(
            first.from_date,
            DateTime::parse_from_rfc3339("2026-07-01T08:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
        );
        assert_eq!(
            first.to_date,
            Some(
                DateTime::parse_from_rfc3339("2026-07-01T12:00:00Z")
                    .unwrap()
                    .with_timezone(&Utc)
            )
        );
        assert!(!first.is_now);

        let second = &message.validity[1];
        assert_eq!(
            second.from_date,
            DateTime::parse_from_rfc3339("2026-07-02T08:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
        );
        assert_eq!(second.to_date, None);
        assert!(second.is_now);
    }

    #[test]
    fn cleared_incident_absent_defaults_to_false() {
        let xml = r"
            <Incidents>
                <PtIncident>
                    <IncidentNumber>ABC123</IncidentNumber>
                    <Summary>Summary</Summary>
                    <Description>Description</Description>
                    <Planned>true</Planned>
                    <ValidityPeriod>
                        <StartTime>2026-07-01T08:00:00Z</StartTime>
                    </ValidityPeriod>
                    <IncidentPriority>5</IncidentPriority>
                </PtIncident>
            </Incidents>
        ";

        let messages = parse_incidents(xml)
            .expect("sample XML should parse")
            .incidents;
        assert_eq!(messages.len(), 1);
        assert!(!messages[0].is_cleared);
        assert!(messages[0].is_planned);
        assert_eq!(messages[0].operators, Vec::<String>::new());
    }

    #[test]
    fn one_malformed_incident_is_skipped_not_the_whole_batch() {
        // The real bug: deserializing the whole `<Incidents>` document as
        // one `Vec<PtIncident>` in a single call meant one malformed
        // `<PtIncident>` (here, a required `<IncidentPriority>` that isn't
        // an integer) failed the ENTIRE batch, silently stopping every
        // OTHER incident in the response from updating too.
        let xml = r"
            <Incidents>
                <PtIncident>
                    <IncidentNumber>GOOD-1</IncidentNumber>
                    <Summary>Signal failure at Reading</Summary>
                    <Description>Disruption caused by a signal failure.</Description>
                    <Planned>false</Planned>
                    <ValidityPeriod>
                        <StartTime>2026-07-01T08:00:00Z</StartTime>
                    </ValidityPeriod>
                    <IncidentPriority>2</IncidentPriority>
                </PtIncident>
                <PtIncident>
                    <IncidentNumber>BAD-1</IncidentNumber>
                    <Summary>Malformed incident</Summary>
                    <Description>This one has a non-integer priority.</Description>
                    <Planned>false</Planned>
                    <ValidityPeriod>
                        <StartTime>2026-07-01T08:00:00Z</StartTime>
                    </ValidityPeriod>
                    <IncidentPriority>not-a-number</IncidentPriority>
                </PtIncident>
                <PtIncident>
                    <IncidentNumber>GOOD-2</IncidentNumber>
                    <Summary>Points failure at Oxford</Summary>
                    <Description>Disruption caused by a points failure.</Description>
                    <Planned>false</Planned>
                    <ValidityPeriod>
                        <StartTime>2026-07-01T08:00:00Z</StartTime>
                    </ValidityPeriod>
                    <IncidentPriority>3</IncidentPriority>
                </PtIncident>
            </Incidents>
        ";

        let parsed = parse_incidents(xml)
            .expect("one malformed incident must not fail the whole batch parse");
        let messages = &parsed.incidents;
        assert_eq!(
            messages.len(),
            2,
            "both well-formed incidents must survive; only the malformed one is skipped"
        );
        let ids: Vec<&str> = messages.iter().map(|m| m.incident_id.as_str()).collect();
        assert_eq!(ids, vec!["GOOD-1", "GOOD-2"]);
        // ...but the snapshot must say it is not the whole feed: BAD-1 is
        // still listed upstream, and the api must not infer it has gone.
        assert_eq!(parsed.skipped, 1);
        assert!(!parsed.complete());
        let snapshot = parsed.into_snapshot();
        assert!(!snapshot.complete);
        assert_eq!(snapshot.skipped, 1);
        assert_eq!(snapshot.incidents.len(), 2);
    }

    const ONE_GOOD_INCIDENT: &str = r"
                <PtIncident>
                    <IncidentNumber>GOOD-1</IncidentNumber>
                    <Summary>Signal failure at Reading</Summary>
                    <Description>Disruption caused by a signal failure.</Description>
                    <Planned>false</Planned>
                    <ValidityPeriod>
                        <StartTime>2026-07-01T08:00:00Z</StartTime>
                    </ValidityPeriod>
                    <IncidentPriority>2</IncidentPriority>
                </PtIncident>";

    #[test]
    fn a_clean_document_is_a_complete_snapshot() {
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><Incidents>{ONE_GOOD_INCIDENT}</Incidents>"
        );
        let snapshot = parse_incidents(&xml).expect("parses").into_snapshot();
        assert!(snapshot.complete);
        assert_eq!(snapshot.skipped, 0);
        assert_eq!(snapshot.incidents.len(), 1);
    }

    #[test]
    fn a_body_cut_off_between_elements_is_not_complete() {
        // Every element that arrived parses, so only the missing
        // `</Incidents>` tells this apart from a genuinely shorter feed.
        let xml = format!("<Incidents>{ONE_GOOD_INCIDENT}");
        let parsed = parse_incidents(&xml).expect("the elements that arrived still parse");
        assert_eq!(parsed.incidents.len(), 1);
        assert_eq!(parsed.skipped, 0);
        assert!(!parsed.document_closed);
        assert!(!parsed.complete());
    }

    #[test]
    fn an_empty_feed_is_complete_but_empty() {
        // Complete as a document; the api's own guard refuses to infer
        // removals from an empty snapshot regardless.
        for xml in ["<Incidents></Incidents>", "<Incidents/>"] {
            let parsed = parse_incidents(xml).expect("parses");
            assert!(parsed.incidents.is_empty(), "{xml}");
            assert!(parsed.complete(), "{xml}");
        }
    }

    #[test]
    fn a_well_formed_document_with_another_root_is_never_a_snapshot() {
        // A 2xx gateway or error page that happens to be XML: neither a
        // complete empty feed nor an incomplete one, an error.
        for xml in [
            "<Error>upstream unavailable</Error>",
            "<Error/>",
            "<?xml version=\"1.0\"?><html><body>502</body></html>",
            "<Error><Incidents/></Error>",
        ] {
            let err = parse_incidents(xml).expect_err(xml);
            assert!(
                err.to_string().contains("expected <Incidents>"),
                "{xml}: {err}"
            );
        }
    }

    #[test]
    fn a_second_root_beside_the_feed_makes_it_incomplete() {
        let parsed = parse_incidents("<Incidents/><Error/>").expect("parses");
        assert!(parsed.incidents.is_empty());
        assert!(!parsed.complete());
    }

    #[test]
    fn a_default_namespace_or_attributed_root_is_the_feed() {
        for xml in [
            "<Incidents xmlns=\"http://example.invalid/ns\"/>",
            "<Incidents xmlns=\"http://example.invalid/ns\" version=\"1\"></Incidents>",
        ] {
            let parsed = parse_incidents(xml).expect(xml);
            assert!(parsed.complete(), "{xml}");
        }
    }

    #[test]
    fn a_prefixed_root_is_not_the_feed() {
        // Its prefixed `PtIncident`s would not be picked up either, so this
        // must not read as a complete empty snapshot.
        for xml in [
            "<ns:Incidents xmlns:ns=\"http://example.invalid/ns\"></ns:Incidents>",
            "<ns:Incidents xmlns:ns=\"u\"><ns:PtIncident><IncidentNumber>1</IncidentNumber></ns:PtIncident></ns:Incidents>",
        ] {
            let err = parse_incidents(xml).expect_err(xml);
            assert!(
                err.to_string().contains("expected <Incidents>"),
                "{xml}: {err}"
            );
        }
    }

    #[test]
    fn a_repeated_root_is_incomplete() {
        let parsed = parse_incidents("<Incidents/><Incidents/>").expect("parses");
        assert!(parsed.incidents.is_empty());
        assert!(!parsed.complete());
    }

    #[test]
    fn a_truncated_empty_feed_is_incomplete() {
        let parsed = parse_incidents("<Incidents>").expect("parses");
        assert!(parsed.incidents.is_empty());
        assert!(!parsed.complete());
    }

    #[test]
    fn a_document_with_no_wrapper_is_not_complete() {
        let parsed = parse_incidents(ONE_GOOD_INCIDENT).expect("parses");
        assert_eq!(parsed.incidents.len(), 1);
        assert!(
            !parsed.complete(),
            "not the feed's shape: never trusted as whole"
        );
    }

    #[test]
    fn a_snapshot_serializes_with_its_completeness() {
        let xml = format!("<Incidents>{ONE_GOOD_INCIDENT}</Incidents>");
        let snapshot = parse_incidents(&xml).expect("parses").into_snapshot();
        let json = serde_json::to_value(&snapshot).expect("serializes");
        assert_eq!(json["complete"], true);
        assert_eq!(json["skipped"], 0);
        assert_eq!(json["incidents"][0]["incident_id"], "GOOD-1");
    }

    #[test]
    fn genuinely_malformed_xml_still_fails_the_whole_parse() {
        // Not every failure is recoverable -- if the document itself isn't
        // well-formed XML (here, an unterminated `<PtIncident>` with no
        // matching close tag anywhere), there's no reliable fragment
        // boundary to isolate, so this must still surface as an error
        // rather than silently returning a partial/wrong result.
        let xml = r"
            <Incidents>
                <PtIncident>
                    <IncidentNumber>UNCLOSED</IncidentNumber>
            </Incidents>
        ";
        assert!(parse_incidents(xml).is_err());
    }
}
