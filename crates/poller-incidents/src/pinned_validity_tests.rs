//! What a feed's periods are stored as (`incidents.validity_periods`), byte
//! for byte, for each form of time that is read: `Z`, an offset, no colon,
//! ` UTC`, no leading zeros, spaces around it, parts of a second, a leap
//! second, the hour that comes twice and the year 9999, which never comes. A
//! changed byte writes a row of `incident_history` for every incident it
//! touches.

use crate::schema::parse_incidents;

fn feed(start: &str, end: Option<&str>) -> String {
    let end = end.map_or_else(String::new, |end| format!("<EndTime>{end}</EndTime>"));
    format!(
        "<Incidents><PtIncident><IncidentNumber>1</IncidentNumber><Summary>s</Summary>\
         <Description>d</Description><Planned>true</Planned><ValidityPeriod>\
         <StartTime>{start}</StartTime>{end}</ValidityPeriod>\
         <IncidentPriority>1</IncidentPriority></PtIncident></Incidents>"
    )
}

/// The incident's periods as stored, or `None` if it was skipped.
fn stored(start: &str, end: Option<&str>) -> Option<String> {
    let parsed = parse_incidents(&feed(start, end)).unwrap();
    let incident = parsed.incidents.first()?;
    Some(serde_json::to_string(&incident.validity).unwrap())
}

#[test]
fn a_period_is_stored_as_pinned() {
    let cases = [
        (
            "2026-07-01T08:00:00Z",
            None,
            r#"[{"from_date":"2026-07-01T08:00:00Z","to_date":null,"is_now":true}]"#,
        ),
        (
            "2026-07-01T08:00:00+01:00",
            Some("2026-07-01T12:00:00.000+01:00"),
            r#"[{"from_date":"2026-07-01T07:00:00Z","to_date":"2026-07-01T11:00:00Z","is_now":false}]"#,
        ),
        (
            "2026-07-01T08:00:00.12Z",
            Some("2026-07-01T12:00:00.1234567+01:00"),
            r#"[{"from_date":"2026-07-01T08:00:00.120Z","to_date":"2026-07-01T11:00:00.123456700Z","is_now":false}]"#,
        ),
        (
            "2026-07-01T08:00:00+0100",
            Some("2026-07-01 12:00:00 UTC"),
            r#"[{"from_date":"2026-07-01T07:00:00Z","to_date":"2026-07-01T12:00:00Z","is_now":false}]"#,
        ),
        (
            "2026-7-1T8:5:0Z",
            None,
            r#"[{"from_date":"2026-07-01T08:05:00Z","to_date":null,"is_now":true}]"#,
        ),
        (
            " 2026-07-01T08:00:00Z ",
            Some("\n  2026-07-01T12:00:00Z\n"),
            r#"[{"from_date":"2026-07-01T08:00:00Z","to_date":"2026-07-01T12:00:00Z","is_now":false}]"#,
        ),
        (
            "2016-12-31T23:59:60Z",
            Some("2016-12-31T23:59:60.5Z"),
            r#"[{"from_date":"2016-12-31T23:59:60Z","to_date":"2016-12-31T23:59:60.500Z","is_now":false}]"#,
        ),
        (
            "2026-10-25T01:30:00+01:00",
            Some("2026-10-25T01:30:00+00:00"),
            r#"[{"from_date":"2026-10-25T00:30:00Z","to_date":"2026-10-25T01:30:00Z","is_now":false}]"#,
        ),
        (
            "2026-07-01T08:00:00Z",
            Some("9999-12-31T23:59:59.9999999Z"),
            r#"[{"from_date":"2026-07-01T08:00:00Z","to_date":null,"is_now":true}]"#,
        ),
        (
            "2026-07-01T08:00:00Z",
            Some("9998-12-31T23:59:59Z"),
            r#"[{"from_date":"2026-07-01T08:00:00Z","to_date":"9998-12-31T23:59:59Z","is_now":false}]"#,
        ),
        (
            "9999-12-31T23:59:59Z",
            None,
            r#"[{"from_date":"9999-01-01T00:00:00Z","to_date":null,"is_now":true}]"#,
        ),
    ];
    for (start, end, expected) in cases {
        assert_eq!(
            stored(start, end).as_deref(),
            Some(expected),
            "{start} {end:?}"
        );
    }
}

#[test]
fn an_incident_with_an_unreadable_time_is_skipped() {
    let good = "2026-07-01T08:00:00Z";
    for bad in [
        "2026-07-01T08:00:00",
        "2026-07-01",
        "2026-02-29T08:00:00Z",
        "01/07/2026 08:00",
        "garbage",
        // `<EndTime></EndTime>`, too: it is not read as no end.
        "",
    ] {
        assert_eq!(stored(bad, None), None, "{bad}");
        assert_eq!(stored(good, Some(bad)), None, "{bad}");
    }
}
