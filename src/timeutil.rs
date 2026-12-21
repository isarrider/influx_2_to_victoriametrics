//! Time parsing/formatting and the split of the migration window into chunks.
//!
//! All times are UTC. Chunk boundaries are calendar boundaries (first of the month, Monday,
//! midnight), so the export files have stable names like `2024-01.lp.gz` and a re-run with a
//! different START still produces the same files for the full months.

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveDateTime, TimeZone, Timelike, Utc};

use crate::cli::Chunk;

pub type Time = DateTime<Utc>;

/// Current time, truncated to whole seconds (nicer in logs and state.json).
pub fn now() -> Time {
    let n = Utc::now();
    n.with_nanosecond(0).unwrap_or(n)
}

/// Parse a user-supplied time.
///
/// Accepts `now`, RFC3339 with any offset (`2024-01-01T00:00:00Z`, `...+01:00`, fractions),
/// and - for convenience - a naive `2024-01-01T00:00:00` or a plain date `2024-01-01`, both
/// taken as UTC.
pub fn parse_time(s: &str) -> Result<Time> {
    let s = s.trim();
    if s.eq_ignore_ascii_case("now") {
        return Ok(now());
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(n) = NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(Utc.from_utc_datetime(&n));
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Ok(Utc.from_utc_datetime(&d.and_hms_opt(0, 0, 0).unwrap()));
    }
    bail!("cannot parse time '{s}' (expected RFC3339 like 2024-01-01T00:00:00Z, or 'now')")
}

/// `2024-01-01T00:00:00Z` - whole seconds.
pub fn rfc3339(t: Time) -> String {
    t.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

/// RFC3339 with nanoseconds, minus `minus_ns`.
///
/// `influxd inspect export-lp --end` is inclusive, so chunk `[a, b)` is exported with
/// `--end <b minus 1 ns>`: a point exactly on `b` then belongs to the next chunk only.
pub fn rfc3339_nano(t: Time, minus_ns: i64) -> String {
    let ns = t.timestamp() as i128 * 1_000_000_000 + t.timestamp_subsec_nanos() as i128
        - minus_ns as i128;
    let sec = ns.div_euclid(1_000_000_000) as i64;
    let frac = ns.rem_euclid(1_000_000_000);
    let base = Utc.timestamp_opt(sec, 0).single().expect("valid timestamp");
    format!("{}.{:09}Z", base.format("%Y-%m-%dT%H:%M:%S"), frac)
}

/// Nanoseconds since the epoch (InfluxDB's resolution). Saturates outside 1677..2262.
pub fn ns(t: Time) -> i64 {
    t.timestamp_nanos_opt().unwrap_or(if t.timestamp() < 0 {
        i64::MIN
    } else {
        i64::MAX
    })
}

/// Milliseconds since the epoch (VictoriaMetrics' resolution).
pub fn ms(t: Time) -> i64 {
    t.timestamp_millis()
}

/// Format milliseconds as `2024-01-01T00:00:00.000Z` (for the reports).
pub fn fmt_ms(v: i64) -> String {
    match Utc.timestamp_millis_opt(v).single() {
        Some(t) => t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
        None => String::new(),
    }
}

/// Nanoseconds since the epoch -> time (whole seconds, for display).
pub fn ns_to_time(ns: i64) -> Time {
    Utc.timestamp_opt(ns.div_euclid(1_000_000_000), 0)
        .single()
        .expect("valid timestamp")
}

/// Midnight (UTC) of the given day.
pub fn floor_day(t: Time) -> Time {
    Utc.from_utc_datetime(&t.date_naive().and_hms_opt(0, 0, 0).unwrap())
}

/// The first calendar boundary after `t` for the given chunk size.
fn next_boundary(t: Time, chunk: Chunk) -> Time {
    let d = t.date_naive();
    let date = match chunk {
        Chunk::Year => NaiveDate::from_ymd_opt(d.year() + 1, 1, 1),
        Chunk::Month => {
            let (y, m) = if d.month() == 12 {
                (d.year() + 1, 1)
            } else {
                (d.year(), d.month() + 1)
            };
            NaiveDate::from_ymd_opt(y, m, 1)
        }
        // next Monday (a chunk starting on a Monday ends on the following Monday)
        Chunk::Week => Some(d + Duration::days(7 - d.weekday().num_days_from_monday() as i64)),
        Chunk::Day => Some(d + Duration::days(1)),
    }
    .expect("valid date");
    Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).unwrap())
}

/// File/state label of the chunk starting at `t`.
fn label(t: Time, chunk: Chunk) -> String {
    let fmt = match chunk {
        Chunk::Year => "%Y",
        Chunk::Month => "%Y-%m",
        Chunk::Week | Chunk::Day => "%Y-%m-%d",
    };
    t.format(fmt).to_string()
}

/// One time chunk: `[start, end)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkSpan {
    pub label: String,
    pub start: Time,
    pub end: Time,
}

/// Split `[start, end)` into chunks along calendar boundaries.
/// The first and last chunk may be partial.
pub fn chunks(start: Time, end: Time, chunk: Chunk) -> Vec<ChunkSpan> {
    let mut out = Vec::new();
    let mut cur = start;
    while cur < end {
        let nxt = next_boundary(cur, chunk).min(end);
        out.push(ChunkSpan {
            label: label(cur, chunk),
            start: cur,
            end: nxt,
        });
        cur = nxt;
    }
    out
}

/// Parse an RFC3339 string stored in state.json.
pub fn parse_stored(s: &Option<String>, what: &str, label: &str) -> Result<Time> {
    let s = s
        .as_deref()
        .ok_or_else(|| anyhow!("state.json: chunk {label} has no {what}"))?;
    parse_time(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> Time {
        parse_time(s).unwrap()
    }

    #[test]
    fn parses_variants() {
        assert_eq!(rfc3339(t("2024-01-01T00:00:00Z")), "2024-01-01T00:00:00Z");
        assert_eq!(
            rfc3339(t("2024-01-01T01:00:00+01:00")),
            "2024-01-01T00:00:00Z"
        );
        assert_eq!(rfc3339(t("2024-01-01")), "2024-01-01T00:00:00Z");
        assert_eq!(rfc3339(t("2024-01-01T12:30:00")), "2024-01-01T12:30:00Z");
        assert!(parse_time("yesterday").is_err());
    }

    #[test]
    fn nano_end_is_one_ns_before_boundary() {
        assert_eq!(
            rfc3339_nano(t("2024-02-01T00:00:00Z"), 1),
            "2024-01-31T23:59:59.999999999Z"
        );
        assert_eq!(
            rfc3339_nano(t("2024-02-01T00:00:00Z"), 0),
            "2024-02-01T00:00:00.000000000Z"
        );
    }

    #[test]
    fn month_chunks_with_partial_ends() {
        let c = chunks(
            t("2024-01-30T00:00:00Z"),
            t("2024-03-04T00:00:00Z"),
            Chunk::Month,
        );
        let labels: Vec<_> = c.iter().map(|c| c.label.as_str()).collect();
        assert_eq!(labels, ["2024-01", "2024-02", "2024-03"]);
        assert_eq!(rfc3339(c[0].end), "2024-02-01T00:00:00Z");
        assert_eq!(rfc3339(c[2].end), "2024-03-04T00:00:00Z");
    }

    #[test]
    fn december_rolls_over_and_weeks_end_on_monday() {
        let c = chunks(
            t("2023-12-15T00:00:00Z"),
            t("2024-01-02T00:00:00Z"),
            Chunk::Month,
        );
        assert_eq!(c.len(), 2);
        assert_eq!(rfc3339(c[0].end), "2024-01-01T00:00:00Z");
        // 2024-01-03 is a Wednesday -> next Monday is 2024-01-08
        let w = chunks(
            t("2024-01-03T00:00:00Z"),
            t("2024-01-20T00:00:00Z"),
            Chunk::Week,
        );
        assert_eq!(rfc3339(w[0].end), "2024-01-08T00:00:00Z");
        assert_eq!(rfc3339(w[1].end), "2024-01-15T00:00:00Z");
    }

    #[test]
    fn empty_window_has_no_chunks() {
        assert!(chunks(
            t("2024-01-01T00:00:00Z"),
            t("2024-01-01T00:00:00Z"),
            Chunk::Day
        )
        .is_empty());
    }
}
