//! `i2vm compare` - check, chunk by chunk and series by series, that VictoriaMetrics holds
//! exactly what was exported.
//!
//! For every series it compares **point count, value sum, first and last timestamp** of
//!
//! * the export file (the source of truth: exactly what was sent to `/write`), and
//! * what VictoriaMetrics returns from `/api/v1/export` for the same window.
//!
//! To match the two sides, the export side predicts VictoriaMetrics' metric names from the line
//! protocol (`<measurement><separator><field>`, tags as labels, plus the `db` label), mirroring
//! the VM flags given in [`CompareArgs`].
//!
//! Memory: the export file is streamed line by line; the VM answer is streamed series by series
//! (one JSON object per series, parsed straight from the HTTP body). Per series only the running
//! aggregate is kept, so memory does not grow with the number of points in a chunk - apart from
//! the arrays of the one series currently being parsed (16 bytes per point).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use flate2::read::MultiGzDecoder;
use serde::Deserialize;

use crate::cli::{CommonArgs, CompareArgs, StringFields, VmArgs};
use crate::http::{self, Req};
use crate::import;
use crate::lineproto::{self, FieldValue};
use crate::report::{self, ChunkSummary};
use crate::state::{chunk_file, State};
use crate::timeutil::{self, fmt_ms, ms};

/// Running aggregate of one series.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Agg {
    pub count: u64,
    pub sum: f64,
    pub first: Option<i64>,
    pub last: Option<i64>,
}

impl Agg {
    /// Add one point. `None` / non-finite values count as a point but not into the sum.
    fn add(&mut self, v: Option<f64>, ts_ms: i64) {
        self.count += 1;
        if let Some(v) = v.filter(|v| v.is_finite()) {
            self.sum += v;
        }
        self.first = Some(self.first.map_or(ts_ms, |f| f.min(ts_ms)));
        self.last = Some(self.last.map_or(ts_ms, |l| l.max(ts_ms)));
    }
}

/// Canonical series key: `name{k1="v1",k2="v2"}` with labels sorted, so both sides match.
fn series_key(name: &str, labels: &mut [(String, String)]) -> String {
    labels.sort();
    let inner: Vec<String> = labels.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
    format!("{name}{{{}}}", inner.join(","))
}

/// Mirror VictoriaMetrics' InfluxDB naming (-influxSkipMeasurement / -influxSkipSingleField /
/// -influxMeasurementFieldSeparator).
fn metric_name(cmp: &CompareArgs, meas: &str, field: &str, nfields: usize) -> String {
    if cmp.skip_measurement {
        field.to_owned()
    } else if cmp.skip_single_field && nfields == 1 {
        meas.to_owned()
    } else {
        format!("{meas}{}{field}", cmp.separator)
    }
}

/// Aggregate one export file over `[lo_ms, hi_ms]`. Returns the aggregates and the number of
/// unparsable lines.
fn aggregate_lp(
    path: &Path,
    lo_ms: i64,
    hi_ms: i64,
    cmp: &CompareArgs,
    vm_db: Option<&str>,
) -> Result<(HashMap<String, Agg>, u64)> {
    let f = std::fs::File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
    let mut rd = BufReader::with_capacity(1 << 16, MultiGzDecoder::new(f));
    let mut aggs: HashMap<String, Agg> = HashMap::new();
    let mut bad = 0u64;
    let mut buf = Vec::with_capacity(4096);
    loop {
        buf.clear();
        if rd.read_until(b'\n', &mut buf)? == 0 {
            break;
        }
        let text = String::from_utf8_lossy(&buf);
        let line = text.trim_end_matches(['\n', '\r']);
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some(p) = lineproto::parse_line(line) else {
            bad += 1;
            if bad <= 5 {
                log!(
                    "  WARN unparsable line: {}",
                    line.chars().take(200).collect::<String>()
                );
            }
            continue;
        };
        // VictoriaMetrics stores milliseconds: truncate (floor) like it does
        let ts_ms = p.ts_ns.div_euclid(1_000_000);
        if ts_ms < lo_ms || ts_ms > hi_ms {
            continue;
        }
        // VM adds the db label from /write?db=... unless the line already has such a tag
        let mut labels = p.tags.clone();
        if let Some(db) = vm_db {
            if !labels.iter().any(|(k, _)| *k == cmp.db_label) {
                labels.push((cmp.db_label.clone(), db.to_owned()));
            }
        }
        let nfields = p.fields.len();
        for (field, val) in &p.fields {
            let v = match val {
                FieldValue::Num(v) => *v,
                // VictoriaMetrics stores string fields as a series with value 0
                FieldValue::Str if cmp.string_fields == StringFields::Zero => 0.0,
                FieldValue::Str | FieldValue::Invalid => continue,
            };
            let key = series_key(
                &metric_name(cmp, &p.measurement, field, nfields),
                &mut labels.clone(),
            );
            aggs.entry(key).or_default().add(Some(v), ts_ms);
        }
    }
    Ok((aggs, bad))
}

/// One line of VictoriaMetrics' `/api/v1/export` (JSON lines, one object per series).
#[derive(Deserialize)]
struct ExportLine {
    metric: BTreeMap<String, String>,
    values: Vec<Option<f64>>,
    timestamps: Vec<i64>,
}

/// Aggregate what VictoriaMetrics holds for `[lo_ms, hi_ms]`, streaming the answer.
fn aggregate_vm(
    vm: &VmArgs,
    cmp: &CompareArgs,
    lo_ms: i64,
    hi_ms: i64,
) -> Result<HashMap<String, Agg>> {
    let default_match = match vm.vm_db() {
        Some(db) => format!("{{{}=\"{db}\"}}", cmp.db_label),
        None => r#"{__name__=~".+"}"#.to_owned(),
    };
    let matcher = cmp.match_selector().unwrap_or(&default_match).to_owned();
    let (start, end) = (
        format!("{:.3}", lo_ms as f64 / 1000.0),
        format!("{:.3}", hi_ms as f64 / 1000.0),
    );
    let url = vm.url("/api/v1/export");
    let auth = vm.auth();
    let agent = http::agent(vm.timeout);
    let resp = http::send(
        &agent,
        &Req {
            method: "GET",
            url: &url,
            query: &[("match[]", &matcher), ("start", &start), ("end", &end)],
            headers: &[],
            body: None,
            auth: Some(&auth),
            attempts: 5,
        },
    )?;
    let rd = BufReader::with_capacity(1 << 16, resp.into_reader());
    let mut aggs: HashMap<String, Agg> = HashMap::new();
    for item in serde_json::Deserializer::from_reader(rd).into_iter::<ExportLine>() {
        let line = item.context("unexpected data from /api/v1/export")?;
        let mut metric = line.metric;
        let name = metric.remove("__name__").unwrap_or_default();
        let mut labels: Vec<(String, String)> = metric.into_iter().collect();
        let agg = aggs.entry(series_key(&name, &mut labels)).or_default();
        for (v, ts) in line.values.into_iter().zip(line.timestamps) {
            if (lo_ms..=hi_ms).contains(&ts) {
                agg.add(v, ts);
            }
        }
    }
    Ok(aggs)
}

/// math.isclose(a, b, rel_tol, abs_tol=1e-9)
fn is_close(a: f64, b: f64, rel_tol: f64) -> bool {
    (a - b).abs() <= (rel_tol * a.abs().max(b.abs())).max(1e-9)
}

/// Compare status of one series.
fn status(a: Option<&Agg>, b: Option<&Agg>, rel_tol: f64) -> String {
    match (a, b) {
        (Some(_), None) => "MISSING_IN_VM".into(),
        (None, Some(_)) => "EXTRA_IN_VM".into(),
        (Some(a), Some(b)) => {
            let mut probs = Vec::new();
            if a.count != b.count {
                probs.push("COUNT");
            }
            if !is_close(a.sum, b.sum, rel_tol) {
                probs.push("SUM");
            }
            if a.first != b.first || a.last != b.last {
                probs.push("RANGE");
            }
            if probs.is_empty() {
                "OK".into()
            } else {
                format!("DIFF_{}", probs.join("+"))
            }
        }
        (None, None) => unreachable!("key comes from one of the sides"),
    }
}

/// Result of one chunk.
struct ChunkResult {
    stats: BTreeMap<String, u64>,
    pts_lp: u64,
    pts_vm: u64,
    bad: u64,
}

fn compare_chunk<W: std::io::Write>(
    common: &CommonArgs,
    vm: &VmArgs,
    cmp: &CompareArgs,
    label: &str,
    lo_ms: i64,
    hi_ms: i64,
    w: &mut csv::Writer<W>,
) -> Result<ChunkResult> {
    let (lp, bad) = aggregate_lp(
        &chunk_file(&common.export_dir, label),
        lo_ms,
        hi_ms,
        cmp,
        vm.vm_db(),
    )?;
    let vmagg = aggregate_vm(vm, cmp, lo_ms, hi_ms)?;
    let keys: BTreeSet<&String> = lp.keys().chain(vmagg.keys()).collect();
    let mut stats: BTreeMap<String, u64> = BTreeMap::new();
    let opt = |v: Option<String>| v.unwrap_or_default();
    for k in keys {
        let (a, b) = (lp.get(k), vmagg.get(k));
        let st = status(a, b, cmp.rel_tol);
        *stats.entry(st.clone()).or_default() += 1;
        w.write_record([
            label.to_owned(),
            st,
            k.clone(),
            opt(a.map(|a| a.count.to_string())),
            opt(b.map(|b| b.count.to_string())),
            opt(a
                .zip(b)
                .map(|(a, b)| (b.count as i64 - a.count as i64).to_string())),
            opt(a.map(|a| format!("{:?}", a.sum))),
            opt(b.map(|b| format!("{:?}", b.sum))),
            opt(a.and_then(|a| a.first).map(fmt_ms)),
            opt(b.and_then(|b| b.first).map(fmt_ms)),
            opt(a.and_then(|a| a.last).map(fmt_ms)),
            opt(b.and_then(|b| b.last).map(fmt_ms)),
        ])?;
    }
    Ok(ChunkResult {
        stats,
        pts_lp: lp.values().map(|a| a.count).sum(),
        pts_vm: vmagg.values().map(|b| b.count).sum(),
        bad,
    })
}

pub const CSV_HEADER: [&str; 12] = [
    "chunk",
    "status",
    "series",
    "export_count",
    "vm_count",
    "count_delta",
    "export_sum",
    "vm_sum",
    "export_first",
    "vm_first",
    "export_last",
    "vm_last",
];

/// Run the compare. Returns 0 if every series matches, 1 otherwise.
pub fn run(common: &CommonArgs, vm: &VmArgs, cmp: &CompareArgs, st: &mut State) -> Result<u8> {
    let labels = st.exported_labels();
    if labels.is_empty() {
        bail!("nothing exported in {} yet", common.export_dir.display());
    }
    let report_csv: PathBuf = cmp
        .report
        .clone()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| common.export_dir.join("compare_report.csv"));
    import::flush(vm); // make sure everything imported so far is searchable

    let mut total: BTreeMap<String, u64> = BTreeMap::new();
    let (mut tot_lp, mut tot_vm) = (0u64, 0u64);
    let mut failed: Vec<String> = Vec::new();
    let mut summary: Vec<ChunkSummary> = Vec::new();
    {
        let mut w = csv::Writer::from_path(&report_csv)
            .with_context(|| format!("cannot write {}", report_csv.display()))?;
        w.write_record(CSV_HEADER)?;
        for label in &labels {
            let cs = st.chunk(label).clone();
            let start = timeutil::parse_stored(&cs.start, "start", label)?;
            let end = timeutil::parse_stored(&cs.end, "end", label)?;
            // [start, end) in ms, inclusive upper bound = end - 1 ms
            let r = compare_chunk(common, vm, cmp, label, ms(start), ms(end) - 1, &mut w)?;
            let ok = r.stats.get("OK").copied().unwrap_or(0);
            let n: u64 = r.stats.values().sum();
            let flag = if ok == n { "OK  " } else { "DIFF" };
            let bad = if r.bad > 0 {
                format!(", {} unparsable lines", r.bad)
            } else {
                String::new()
            };
            log!(
                "{flag} {label}: {ok}/{n} series ok, points export {} / VM {}{bad}",
                r.pts_lp,
                r.pts_vm
            );
            if ok != n {
                failed.push(label.clone());
            }
            summary.push(ChunkSummary {
                label: label.clone(),
                ok,
                n,
                pts_lp: r.pts_lp,
                pts_vm: r.pts_vm,
            });
            for (s, c) in &r.stats {
                *total.entry(s.clone()).or_default() += c;
            }
            tot_lp += r.pts_lp;
            tot_vm += r.pts_vm;
            st.chunk(label).compare = Some(r.stats);
        }
        w.flush()?;
    }
    st.save()?;

    log!("");
    log!(
        "points: export {tot_lp}, VM {tot_vm}, delta {:+}",
        tot_vm as i64 - tot_lp as i64
    );
    let mut order: Vec<(&String, &u64)> = total.iter().collect();
    order.sort_by_key(|(s, _)| (s.as_str() != "OK", s.to_string()));
    for (s, c) in order {
        log!("  {s:<24} {c}");
    }
    let report_html = report_csv.with_extension("html");
    report::write_html(&report_csv, &report_html, &summary, &total, tot_lp, tot_vm)?;
    log!("report: {}", report_csv.display());
    log!("        {}", report_html.display());
    if !failed.is_empty() {
        log!("chunks with differences: {}", failed.join(", "));
        return Ok(1);
    }
    log!("all series match");
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn cmp_args(extra: &[&str]) -> CompareArgs {
        #[derive(Parser)]
        struct T {
            #[command(flatten)]
            c: CompareArgs,
        }
        let mut argv = vec!["t"];
        argv.extend_from_slice(extra);
        T::parse_from(argv).c
    }

    #[test]
    fn key_is_sorted_and_stable() {
        let mut l = vec![("z".into(), "1".into()), ("a".into(), "x y".into())];
        assert_eq!(series_key("°C_value", &mut l), r#"°C_value{a="x y",z="1"}"#);
    }

    #[test]
    fn naming_flags() {
        assert_eq!(metric_name(&cmp_args(&[]), "m", "f", 2), "m_f");
        assert_eq!(
            metric_name(&cmp_args(&["--separator", "."]), "m", "f", 2),
            "m.f"
        );
        assert_eq!(
            metric_name(&cmp_args(&["--skip-measurement"]), "m", "f", 2),
            "f"
        );
        assert_eq!(
            metric_name(&cmp_args(&["--skip-single-field"]), "m", "f", 1),
            "m"
        );
        assert_eq!(
            metric_name(&cmp_args(&["--skip-single-field"]), "m", "f", 2),
            "m_f"
        );
    }

    #[test]
    fn statuses() {
        let a = Agg {
            count: 2,
            sum: 3.0,
            first: Some(1),
            last: Some(2),
        };
        let mut b = a.clone();
        assert_eq!(status(Some(&a), Some(&b), 1e-9), "OK");
        b.count = 4;
        b.sum = 6.0;
        assert_eq!(status(Some(&a), Some(&b), 1e-9), "DIFF_COUNT+SUM");
        assert_eq!(status(Some(&a), None, 1e-9), "MISSING_IN_VM");
        assert_eq!(status(None, Some(&a), 1e-9), "EXTRA_IN_VM");
    }

    #[test]
    fn lp_side_string_fields_db_label_and_window() {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;
        let dir = std::env::temp_dir().join(format!("i2vm-cmp-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("x.lp.gz");
        let mut e = GzEncoder::new(std::fs::File::create(&p).unwrap(), Compression::fast());
        writeln!(
            e,
            r#"°C,entity_id=wz value=21.5,friendly_name_str="Wohn zimmer" 1000000123"#
        )
        .unwrap();
        writeln!(
            e,
            r#"°C,entity_id=wz value=1.5,friendly_name_str="Wohn zimmer" 2000000000"#
        )
        .unwrap();
        writeln!(e, "°C,entity_id=wz value=9 99000000000").unwrap(); // outside the window
        writeln!(e, "garbage").unwrap();
        e.finish().unwrap();

        let (aggs, bad) = aggregate_lp(&p, 0, 10_000, &cmp_args(&[]), Some("ha")).unwrap();
        assert_eq!(bad, 1);
        let v = &aggs[r#"°C_value{db="ha",entity_id="wz"}"#];
        assert_eq!(
            (v.count, v.sum, v.first, v.last),
            (2, 23.0, Some(1000), Some(2000))
        );
        assert_eq!(
            aggs[r#"°C_friendly_name_str{db="ha",entity_id="wz"}"#].count,
            2
        );

        let (aggs, _) =
            aggregate_lp(&p, 0, 10_000, &cmp_args(&["--string-fields", "skip"]), None).unwrap();
        assert_eq!(aggs.len(), 1);
        assert!(aggs.contains_key(r#"°C_value{entity_id="wz"}"#));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
