//! Guard against importing the same data twice: does VictoriaMetrics already hold points of
//! this bucket in the time range that is about to be imported?
//!
//! VictoriaMetrics stores a point that is sent twice twice (unless it runs with
//! `-dedup.minScrapeInterval`). state.json protects a repeated run - but not one with a new or
//! no volume, or against a tool or writer that already sent the same data.
//!
//! 1. The series the import will create are predicted from the TSM index, with exactly the code
//!    the check uses for its side ([`LpAgg`]), so names and labels are the real ones.
//! 2. `/api/v1/series` lists what VictoriaMetrics has under these names. Only an index lookup;
//!    for an empty target the answer is "nothing", and that is it.
//! 3. That list is not exact in time (its index works in days, or not at all for long ranges),
//!    so for series on both lists the first point inside the range is looked for.
//!
//! Live data that starts where the import ends (or where the data in InfluxDB ends) is therefore no reason to complain, and neither
//! are other series that merely share a metric name.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::BufReader;

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::cli::{CompareArgs, VmArgs};
use crate::compare::{selectors, series_key, ExportLine, LpAgg};
use crate::http::{self, Req};
use crate::native::Bucket;
use crate::stop;
use crate::timeutil::{fmt_ms, ms, ns, Time};

/// Series looked at for a point in the range, spread over all candidates.
const PROBES: usize = 300;
/// Answer lines read per series (its name and labels may also match a series with more labels).
const PROBE_LINES: usize = 1000;

/// What was found.
#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    /// series that are in the bucket and in VictoriaMetrics
    pub both: usize,
    /// series of the bucket in the range
    pub of: usize,
    /// one that has a point in the range, and when
    pub example: String,
    pub at_ms: i64,
}

impl Found {
    pub fn text(&self) -> String {
        format!(
            "VictoriaMetrics already holds this data in this time range: {} of {} series exist there, \
             e.g. {} at {}. Importing it again would store those points twice.",
            self.both,
            self.of,
            self.example,
            fmt_ms(self.at_ms)
        )
    }
}

/// Look for points of the bucket's series in VictoriaMetrics in `[start, end)`.
pub fn find(
    vm: &VmArgs,
    cmp: &CompareArgs,
    bucket: &Bucket,
    start: Time,
    end: Time,
) -> Result<Option<Found>> {
    crate::import::make_visible(vm);
    // 1. what the import will create
    let mut agg = LpAgg::new(cmp, vm.vm_db(), 0, i64::MAX);
    bucket.sample_lines(ns(start), ns(end) - 1, &mut |l| {
        stop::check()?;
        agg.add(l);
        Ok(())
    })?;
    let keys = agg.aggs.into_keys().collect();
    look(vm, cmp, &keys, &agg.names, agg.own_db, &[], (start, end))
}

/// The same for these series (`keys` as in the check) of these `names`; `common`: labels all of
/// them have.
pub fn look(
    vm: &VmArgs,
    cmp: &CompareArgs,
    keys: &HashSet<String>,
    names: &BTreeSet<String>,
    own_db: bool,
    common: &[(String, String)],
    (start, end): (Time, Time),
) -> Result<Option<Found>> {
    if keys.is_empty() {
        return Ok(None);
    }
    let agent = http::agent(vm.timeout.min(300));
    let auth = vm.auth();
    let (lo, hi) = (ms(start), ms(end) - 1);
    let secs = |v: i64| format!("{:.3}", v as f64 / 1000.0);
    let (from, to) = (secs(lo), secs(hi));
    let ask = |path: &str, matchers: &[String], extra: &[(&str, &str)]| {
        let mut query: Vec<(&str, &str)> = vec![("start", &from), ("end", &to)];
        query.extend_from_slice(extra);
        query.extend(matchers.iter().map(|m| ("match[]", m.as_str())));
        http::send(
            &agent,
            &Req {
                method: "GET",
                url: &vm.url(path),
                query: &query,
                headers: &[],
                body: None,
                auth: Some(&auth),
                attempts: 2,
            },
        )
    };

    // 2. which of them VictoriaMetrics knows: key -> selector for exactly this series
    #[derive(Deserialize)]
    struct Series {
        data: Vec<BTreeMap<String, String>>,
    }
    let mut both: BTreeMap<String, String> = BTreeMap::new();
    for batch in selectors(vm, cmp, names, own_db, common) {
        stop::check()?;
        let resp = ask("/api/v1/series", &batch, &[])?;
        let s: Series = serde_json::from_reader(BufReader::new(resp.into_reader()))
            .context("unexpected answer from /api/v1/series")?;
        for m in s.data {
            let (key, sel) = key_and_selector(m);
            if keys.contains(&key) {
                both.insert(key, sel);
            }
        }
    }

    // 3. a point of one of them inside the range?
    let step = both.len().div_ceil(PROBES).max(1);
    for (key, sel) in both.iter().step_by(step) {
        stop::check()?;
        let resp = ask(
            "/api/v1/export",
            std::slice::from_ref(sel),
            &[("max_rows_per_line", "1")],
        )?;
        let rd = BufReader::new(resp.into_reader());
        let lines = serde_json::Deserializer::from_reader(rd).into_iter::<ExportLine>();
        for line in lines.take(PROBE_LINES) {
            let line = line.context("unexpected data from /api/v1/export")?;
            let at = line.timestamps.iter().find(|t| (lo..=hi).contains(*t));
            let (k, _) = key_and_selector(line.metric);
            if let (true, Some(at)) = (k == *key, at) {
                return Ok(Some(Found {
                    both: both.len(),
                    of: keys.len(),
                    example: key.clone(),
                    at_ms: *at,
                })); // dropping the answer ends the export
            }
        }
    }
    Ok(None)
}

/// The key the check uses for a series, and a selector that matches it.
fn key_and_selector(mut metric: BTreeMap<String, String>) -> (String, String) {
    let quote = |s: &str| format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""));
    let name = metric.remove("__name__").unwrap_or_default();
    let mut sel = format!("{{__name__={}", quote(&name));
    for (k, v) in &metric {
        // unusual label names need quotes, which older versions do not accept: leave them out
        // (the key is compared anyway)
        if k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            sel += &format!(",{k}={}", quote(v));
        }
    }
    sel.push('}');
    let mut labels: Vec<(String, String)> = metric.into_iter().collect();
    (series_key(&name, &mut labels), sel)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selector_for_one_series() {
        let m: BTreeMap<String, String> = [
            ("__name__", "°C_value"),
            ("db", "ha"),
            ("e", "a\"b\\c"),
            ("odd-name", "x"),
        ]
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .into();
        let (key, sel) = key_and_selector(m);
        assert_eq!(sel, r#"{__name__="°C_value",db="ha",e="a\"b\\c"}"#);
        assert!(key.starts_with("°C_value{") && key.contains("odd-name"));
    }

    #[test]
    fn text_names_an_example() {
        let f = Found {
            both: 3,
            of: 5,
            example: "m_v{}".into(),
            at_ms: 0,
        };
        assert!(f.text().contains("3 of 5 series"));
        assert!(f.text().contains("m_v{} at 1970-01-01T00:00:00.000Z"));
    }
}
