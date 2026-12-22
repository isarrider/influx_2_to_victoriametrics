//! `i2vm plan` - before migrating: how is this data already stored in VictoriaMetrics?
//!
//! Read-only, safe to run against production:
//!
//! 1. decode a sample of the bucket (the last `SAMPLE_HOURS` of the window that hold data)
//!    and predict the VictoriaMetrics series the migration would create;
//! 2. look those metric names up in VictoriaMetrics (`/api/v1/series`, from START or the last
//!    90 days, whichever reaches further back - so live data and earlier backfills are found);
//! 3. classify every predicted series:
//!
//! | status          | meaning                                                         | suggestion            |
//! |-----------------|-----------------------------------------------------------------|-----------------------|
//! | `MATCH`         | same name and labels                                            | -                     |
//! | `MATCH_DB`      | same, plus a `db` label in VM                                   | `VM_DB=<value>`       |
//! | `LABELS_DIFFER` | same name, other labels (e.g. renamed `friendly_name`)          | look at the diff      |
//! | `NAMING`        | found under another name (separator / skip flags)               | the matching flag     |
//! | `NOT_IN_VM`     | name not found                                                  | new series, or check  |
//!
//! 4. overlap: if VictoriaMetrics already holds data for these names inside the migration
//!    window, a backfill would duplicate it - `END` is suggested as the first point found.
//!
//! The result is printed as a summary with suggested settings, and every series is written to
//! `<export dir>/plan.csv`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Read;

use anyhow::{Context, Result};
use serde::Deserialize;

use crate::cli::{CommonArgs, CompareArgs, SourceArgs, StringFields, VmArgs, WindowArgs};
use crate::compare::metric_name;
use crate::export::window;
use crate::http::{self, Req};
use crate::lineproto::{self, FieldValue};
use crate::location;
use crate::native::Bucket;
use crate::timeutil::{ns, ns_to_time, rfc3339, Time};

/// Labels of one series (without `__name__`), sorted.
type Labels = BTreeMap<String, String>;

#[derive(Deserialize)]
struct SeriesResp {
    #[serde(default)]
    data: Vec<Labels>,
}

#[derive(Deserialize)]
struct QueryResp {
    data: QueryData,
}
#[derive(Deserialize)]
struct QueryData {
    result: Vec<QueryResult>,
}
#[derive(Deserialize)]
struct QueryResult {
    value: (f64, String),
}

/// Quote a string for a PromQL/MetricsQL label matcher.
fn q(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

fn get(vm: &VmArgs, agent: &ureq::Agent, path: &str, query: &[(&str, &str)]) -> Result<String> {
    let url = vm.url(path);
    let auth = vm.auth();
    let resp = http::send(
        agent,
        &Req {
            method: "GET",
            url: &url,
            query,
            headers: &[],
            body: None,
            auth: Some(&auth),
            attempts: 3,
        },
    )?;
    let mut s = String::new();
    resp.into_reader().read_to_string(&mut s)?;
    Ok(s)
}

/// VM series with this exact metric name since `since`, cached.
fn vm_series<'c>(
    vm: &VmArgs,
    agent: &ureq::Agent,
    cache: &'c mut HashMap<String, Vec<Labels>>,
    name: &str,
    since: Time,
) -> Result<&'c Vec<Labels>> {
    if !cache.contains_key(name) {
        let m = format!("{{__name__={}}}", q(name));
        let start = since.timestamp().to_string();
        let raw = get(
            vm,
            agent,
            "/api/v1/series",
            &[("match[]", &m), ("start", &start)],
        )?;
        let mut data: SeriesResp =
            serde_json::from_str(&raw).context("unexpected answer from /api/v1/series")?;
        for l in data.data.iter_mut() {
            l.remove("__name__");
        }
        cache.insert(name.to_owned(), data.data);
    }
    Ok(&cache[name])
}

/// First timestamp VM holds for this metric name at or after `since`, if any.
fn vm_first(vm: &VmArgs, agent: &ureq::Agent, name: &str, since: Time) -> Result<Option<Time>> {
    let secs = (chrono::Utc::now() - since).num_seconds().max(1);
    let query = format!("min(tfirst_over_time({{__name__={}}}[{secs}s]))", q(name));
    let raw = get(vm, agent, "/api/v1/query", &[("query", &query)])?;
    let r: QueryResp =
        serde_json::from_str(&raw).context("unexpected answer from /api/v1/query")?;
    Ok(r.data
        .result
        .first()
        .and_then(|x| x.value.1.parse::<f64>().ok())
        .map(|t| ns_to_time((t * 1e9) as i64)))
}

/// One predicted series and what was found in VM.
struct Row {
    status: &'static str,
    name: String,
    labels: Labels,
    detail: String,
}

fn fmt_labels(l: &Labels) -> String {
    let inner: Vec<String> = l.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
    format!("{{{}}}", inner.join(","))
}

#[allow(clippy::too_many_arguments)]
pub fn run(
    common: &CommonArgs,
    src: &mut SourceArgs,
    win: &WindowArgs,
    vm: &VmArgs,
    cmp: &CompareArgs,
    sample_hours: u64,
) -> Result<u8> {
    common.ensure_export_dir()?;
    let (loc, _) = crate::view::with_aside(location::resolve(src)?, src, &Default::default())?;
    let bucket = Bucket::open(&loc)?;
    let (start, end) = window(src, win, &bucket)?;
    let bucket_id = loc.describe();

    // 1. sample: the last `sample_hours` before the end of the data (or of the window)
    let data_max = bucket.time_range().map(|r| r.1).unwrap_or(ns(end));
    let hi = data_max.min(ns(end) - 1);
    let lo = (hi - sample_hours as i64 * 3_600_000_000_000).max(ns(start));
    log!(
        "plan: sampling {} .. {} ({sample_hours} h) of {bucket_id}",
        rfc3339(ns_to_time(lo)),
        rfc3339(ns_to_time(hi))
    );
    let mut predicted: BTreeSet<(String, Labels)> = BTreeSet::new();
    let mut lines = 0u64;
    bucket.stream(lo, hi, &mut |l| {
        lines += 1;
        if let Some(p) = lineproto::parse_line(String::from_utf8_lossy(l).trim_end()) {
            let labels: Labels = p.tags.iter().cloned().collect();
            for (field, v) in &p.fields {
                if matches!(v, FieldValue::Invalid)
                    || (matches!(v, FieldValue::Str) && cmp.string_fields == StringFields::Skip)
                {
                    continue;
                }
                predicted.insert((
                    metric_name(cmp, &p.measurement, field, p.fields.len()),
                    labels.clone(),
                ));
            }
        }
        Ok(())
    })?;
    log!(
        "plan: {lines} lines in the sample -> {} series; looking them up in {}",
        predicted.len(),
        vm.vm_url
    );

    // 2./3. look up and classify (from START, or the last 90 days if START is more recent)
    let since = start.min(chrono::Utc::now() - chrono::Duration::days(90));
    let agent = http::agent(vm.timeout);
    let mut cache: HashMap<String, Vec<Labels>> = HashMap::new();
    let mut rows: Vec<Row> = Vec::new();
    let mut db_values: BTreeMap<String, u64> = BTreeMap::new();
    let mut naming_hints: BTreeMap<String, u64> = BTreeMap::new();
    let mut checked = 0usize;
    for (name, labels) in &predicted {
        checked += 1;
        if checked > 2000 {
            log!("plan: stopping after 2000 series (sample is large enough)");
            break;
        }
        let found = vm_series(vm, &agent, &mut cache, name, since)?.clone();
        // compare without the db label, but remember its value
        let mut exact_db: Option<Option<String>> = None;
        let mut best: Option<(usize, &Labels)> = None;
        for vl in &found {
            let mut v = vl.clone();
            let db = v.remove(&cmp.db_label);
            if &v == labels {
                exact_db = Some(db);
                break;
            }
            let shared = labels
                .iter()
                .filter(|(k, val)| v.get(*k) == Some(val))
                .count();
            if best.map_or(true, |(b, _)| shared > b) {
                best = Some((shared, vl));
            }
        }
        let row = match exact_db {
            Some(None) => Row {
                status: "MATCH",
                name: name.clone(),
                labels: labels.clone(),
                detail: String::new(),
            },
            Some(Some(db)) => {
                *db_values.entry(db.clone()).or_default() += 1;
                Row {
                    status: "MATCH_DB",
                    name: name.clone(),
                    labels: labels.clone(),
                    detail: format!("{}=\"{db}\"", cmp.db_label),
                }
            }
            None if !found.is_empty() => {
                let (_, vl) = best.unwrap();
                let mut v = vl.clone();
                v.remove(&cmp.db_label);
                let mut diff = Vec::new();
                for (k, val) in labels {
                    match v.get(k) {
                        None => diff.push(format!("only in InfluxDB: {k}=\"{val}\"")),
                        Some(x) if x != val => {
                            diff.push(format!("{k}: InfluxDB \"{val}\" vs VM \"{x}\""))
                        }
                        _ => {}
                    }
                }
                for (k, val) in &v {
                    if !labels.contains_key(k) {
                        diff.push(format!("only in VM: {k}=\"{val}\""));
                    }
                }
                Row {
                    status: "LABELS_DIFFER",
                    name: name.clone(),
                    labels: labels.clone(),
                    detail: diff.join("; "),
                }
            }
            None => {
                // other naming? try what the VM flags would produce
                let (meas, field) = split_name(name, &cmp.separator);
                let mut hint = None;
                for (alt, flag) in [
                    (
                        meas.clone(),
                        "SKIP_SINGLE_FIELD=true (VM -influxSkipSingleField)",
                    ),
                    (
                        field.clone(),
                        "SKIP_MEASUREMENT=true (VM -influxSkipMeasurement)",
                    ),
                    (
                        format!("{meas}.{field}"),
                        "SEPARATOR=. (VM -influxMeasurementFieldSeparator)",
                    ),
                ] {
                    if alt.is_empty() || alt == *name {
                        continue;
                    }
                    if !vm_series(vm, &agent, &mut cache, &alt, since)?.is_empty() {
                        hint = Some((alt, flag));
                        break;
                    }
                }
                match hint {
                    Some((alt, flag)) => {
                        *naming_hints.entry(flag.to_owned()).or_default() += 1;
                        Row {
                            status: "NAMING",
                            name: name.clone(),
                            labels: labels.clone(),
                            detail: format!("VM has {alt} -> {flag}"),
                        }
                    }
                    None => Row {
                        status: "NOT_IN_VM",
                        name: name.clone(),
                        labels: labels.clone(),
                        detail: String::new(),
                    },
                }
            }
        };
        rows.push(row);
    }

    // 4. overlap: VM data inside the migration window for names that exist there
    let names: BTreeSet<&String> = rows
        .iter()
        .filter(|r| r.status != "NOT_IN_VM")
        .map(|r| &r.name)
        .collect();
    let mut first_in_window: Option<Time> = None;
    for name in names.iter().take(200) {
        if let Some(t) = vm_first(vm, &agent, name, start)? {
            if t < end {
                first_in_window = Some(first_in_window.map_or(t, |f| f.min(t)));
            }
        }
    }

    // output
    let path = common.export_dir.join("plan.csv");
    let mut w = csv::Writer::from_path(&path)?;
    w.write_record(["status", "series", "detail"])?;
    for r in &rows {
        w.write_record([
            r.status,
            &format!("{}{}", r.name, fmt_labels(&r.labels)),
            &r.detail,
        ])?;
    }
    w.flush()?;

    let mut counts: BTreeMap<&str, (u64, &Row)> = BTreeMap::new();
    for r in &rows {
        counts.entry(r.status).or_insert((0, r)).0 += 1;
    }
    println!();
    println!(
        "plan for {bucket_id} -> {} (sample: {} series)",
        vm.vm_url,
        rows.len()
    );
    println!();
    println!("{:<14} {:>6}  EXAMPLE", "STATUS", "SERIES");
    for st in ["MATCH", "MATCH_DB", "LABELS_DIFFER", "NAMING", "NOT_IN_VM"] {
        if let Some((n, r)) = counts.get(st) {
            let ex = format!("{}{}", r.name, fmt_labels(&r.labels));
            let detail = if r.detail.is_empty() {
                String::new()
            } else {
                format!("  [{}]", r.detail)
            };
            println!("{st:<14} {n:>6}  {}{detail}", truncate(&ex, 90));
        }
    }
    println!();
    println!("Suggested settings:");
    match db_values.iter().max_by_key(|(_, n)| **n) {
        Some((db, _)) => println!(
            "  VM_DB={db}          (your live series carry {}=\"{db}\")",
            cmp.db_label
        ),
        None if counts.contains_key("MATCH") => println!(
            "  VM_DB=             (leave empty: your live series have no {} label)",
            cmp.db_label
        ),
        None => println!("  VM_DB: no live series found to derive it from"),
    }
    for (flag, n) in &naming_hints {
        println!("  {flag}   ({n} series only found under that name)");
    }
    match first_in_window {
        Some(t) => {
            println!(
                "  END={}   (VictoriaMetrics already has data for these series from then on:",
                rfc3339(t)
            );
            println!("        importing past it would duplicate points - or set -dedup.minScrapeInterval=1ms in VM)");
        }
        None => println!(
            "  END: no overlap - VictoriaMetrics has no data for these series inside {} .. {}",
            rfc3339(start),
            rfc3339(end)
        ),
    }
    if counts.contains_key("LABELS_DIFFER") {
        println!("  LABELS_DIFFER: history and live data would be separate series in Grafana - see plan.csv");
    }
    println!();
    println!("Every series: {}", path.display());
    Ok(0)
}

/// Split `meas<sep>field` at the last separator (field names rarely contain it).
fn split_name(name: &str, sep: &str) -> (String, String) {
    match name.rfind(sep) {
        Some(i) if !sep.is_empty() => (name[..i].to_owned(), name[i + sep.len()..].to_owned()),
        _ => (name.to_owned(), String::new()),
    }
}

fn truncate(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_owned()
    } else {
        format!("{}…", s.chars().take(n).collect::<String>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers() {
        assert_eq!(split_name("°C_value", "_"), ("°C".into(), "value".into()));
        assert_eq!(split_name("a_b_c", "_"), ("a_b".into(), "c".into()));
        assert_eq!(q(r#"a"b\c"#), r#""a\"b\\c""#);
        assert_eq!(truncate("abcdef", 3), "abc…");
    }
}
