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
use std::io::BufReader;
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use crate::cli::{Check, CommonArgs, CompareArgs, SourceArgs, StringFields, VmArgs};
use crate::http::{self, Req};
use crate::import;
use crate::lineproto::{self, FieldValue};
use crate::location::{self, Location};
use crate::native;
use crate::report::{self, ChunkSummary};
use crate::source;
use crate::state::{chunk_file, State};
use crate::stop;
use crate::timeutil::{self, fmt_ms, ms, ns, Time};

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
pub(crate) fn series_key(name: &str, labels: &mut [(String, String)]) -> String {
    labels.sort();
    let inner: Vec<String> = labels.iter().map(|(k, v)| format!("{k}=\"{v}\"")).collect();
    format!("{name}{{{}}}", inner.join(","))
}

/// Mirror VictoriaMetrics' InfluxDB naming (-influxSkipMeasurement / -influxSkipSingleField /
/// -influxMeasurementFieldSeparator).
pub(crate) fn metric_name(cmp: &CompareArgs, meas: &str, field: &str, nfields: usize) -> String {
    if cmp.skip_measurement {
        field.to_owned()
    } else if cmp.skip_single_field && nfields == 1 {
        meas.to_owned()
    } else {
        format!("{meas}{}{field}", cmp.separator)
    }
}

/// Aggregates line-protocol lines (from any source) per predicted VictoriaMetrics series,
/// over the window `[lo_ms, hi_ms]`.
pub struct LpAgg<'a> {
    cmp: &'a CompareArgs,
    vm_db: Option<&'a str>,
    lo_ms: i64,
    hi_ms: i64,
    pub aggs: HashMap<String, Agg>,
    /// unparsable lines
    pub bad: u64,
}

impl<'a> LpAgg<'a> {
    pub fn new(cmp: &'a CompareArgs, vm_db: Option<&'a str>, lo_ms: i64, hi_ms: i64) -> Self {
        LpAgg {
            cmp,
            vm_db,
            lo_ms,
            hi_ms,
            aggs: HashMap::new(),
            bad: 0,
        }
    }

    /// Add one line (with or without trailing newline).
    pub fn add(&mut self, raw: &[u8]) {
        let text = String::from_utf8_lossy(raw);
        let line = text.trim_end_matches(['\n', '\r']);
        if line.is_empty() || line.starts_with('#') {
            return;
        }
        let Some(p) = lineproto::parse_line(line) else {
            self.bad += 1;
            if self.bad <= 5 {
                log!(
                    "  WARN unparsable line: {}",
                    line.chars().take(200).collect::<String>()
                );
            }
            return;
        };
        // VictoriaMetrics stores milliseconds: truncate (floor) like it does
        let ts_ms = p.ts_ns.div_euclid(1_000_000);
        if ts_ms < self.lo_ms || ts_ms > self.hi_ms {
            return;
        }
        // VM adds the db label from /write?db=... unless the line already has such a tag
        let mut labels = p.tags.clone();
        if let Some(db) = self.vm_db {
            if !labels.iter().any(|(k, _)| *k == self.cmp.db_label) {
                labels.push((self.cmp.db_label.clone(), db.to_owned()));
            }
        }
        let nfields = p.fields.len();
        for (field, val) in &p.fields {
            let v = match val {
                FieldValue::Num(v) => *v,
                // VictoriaMetrics stores string fields as a series with value 0
                FieldValue::Str if self.cmp.string_fields == StringFields::Zero => 0.0,
                FieldValue::Str | FieldValue::Invalid => continue,
            };
            let key = series_key(
                &metric_name(self.cmp, &p.measurement, field, nfields),
                &mut labels.clone(),
            );
            self.aggs.entry(key).or_default().add(Some(v), ts_ms);
        }
    }
}

/// Where the expected ("true") data of a chunk comes from.
pub enum Truth<'a> {
    /// an export file written by `i2vm export`
    File(PathBuf),
    /// InfluxDB's own exporter, streamed (independent of our decoder):
    /// `influxd inspect export-lp` (2.x) or `influx_inspect export` (1.x)
    Influxd(&'a Location),
    /// our own decoder (catches import losses, not decoder bugs)
    Native(&'a native::Bucket),
}

impl Truth<'_> {
    pub fn name(&self) -> &'static str {
        match self {
            Truth::File(_) => "export file",
            Truth::Influxd(l) if l.version == 1 => "influx_inspect",
            Truth::Influxd(_) => "influxd",
            Truth::Native(_) => "native decoder",
        }
    }

    /// Feed the chunk's lines to `agg`; `on_lines(n)` is called every 4096 lines (progress).
    /// Stops with [`stop::Stopped`] when a stop was requested.
    fn feed(
        &self,
        start: Time,
        end: Time,
        agg: &mut LpAgg,
        on_lines: &mut dyn FnMut(u64),
    ) -> Result<()> {
        let mut n = 0u64;
        let mut f = |l: &[u8]| -> Result<()> {
            agg.add(l);
            n += 1;
            if n % 4096 == 0 {
                stop::check()?;
                on_lines(n);
            }
            Ok(())
        };
        match self {
            Truth::File(p) => source::gz_file(p, &mut f)?,
            Truth::Influxd(loc) => source::influxd_stream(loc, start, end, &mut f)?,
            // uncounted: may run in parallel to the import, whose progress uses the counter
            Truth::Native(b) => b.stream_uncounted(ns(start), ns(end) - 1, &mut f)?,
        };
        Ok(())
    }
}

/// The expected data of a chunk, aggregated per predicted VictoriaMetrics series.
pub struct Expected {
    pub aggs: HashMap<String, Agg>,
    /// unparsable lines
    pub bad: u64,
    /// which source it came from (for the log)
    pub source: &'static str,
}

/// Read and aggregate the expected data of `[start, end)` from `truth`. Independent of the
/// report, so it can run in a thread while the chunk is being imported.
pub fn expected(
    truth: &Truth,
    cmp: &CompareArgs,
    vm_db: Option<&str>,
    start: Time,
    end: Time,
    on_lines: &mut dyn FnMut(u64),
) -> Result<Expected> {
    let mut agg = LpAgg::new(cmp, vm_db, ms(start), ms(end) - 1);
    truth.feed(start, end, &mut agg, on_lines)?;
    Ok(Expected {
        aggs: agg.aggs,
        bad: agg.bad,
        source: truth.name(),
    })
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

/// The compare report of one run: CSV rows, per-chunk summary, totals, then the HTML page.
pub struct Report {
    csv_path: PathBuf,
    w: csv::Writer<std::fs::File>,
    summary: Vec<ChunkSummary>,
    total: BTreeMap<String, u64>,
    tot_lp: u64,
    tot_vm: u64,
    failed: Vec<String>,
}

impl Report {
    pub fn create(common: &CommonArgs, cmp: &CompareArgs) -> Result<Report> {
        let csv_path = cmp
            .report
            .clone()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| common.export_dir.join("compare_report.csv"));
        let mut w = csv::Writer::from_path(&csv_path)
            .with_context(|| format!("cannot write {}", csv_path.display()))?;
        w.write_record(CSV_HEADER)?;
        Ok(Report {
            csv_path,
            w,
            summary: Vec::new(),
            total: BTreeMap::new(),
            tot_lp: 0,
            tot_vm: 0,
            failed: Vec::new(),
        })
    }

    /// Compare one chunk: expected data from `truth`, actual data from VictoriaMetrics.
    /// Writes the rows, logs one line and returns the per-status counts.
    /// Compare one chunk: expected data from `truth`, actual data from VictoriaMetrics.
    #[allow(clippy::too_many_arguments)]
    pub fn chunk(
        &mut self,
        vm: &VmArgs,
        cmp: &CompareArgs,
        label: &str,
        start: Time,
        end: Time,
        truth: &Truth,
        import_s: Option<f64>,
        on_lines: &mut dyn FnMut(u64),
    ) -> Result<BTreeMap<String, u64>> {
        let t = std::time::Instant::now();
        let exp = expected(truth, cmp, vm.vm_db(), start, end, on_lines)?;
        self.compare(
            vm,
            cmp,
            label,
            start,
            end,
            exp,
            import_s,
            t.elapsed().as_secs_f64(),
        )
    }

    /// Compare already aggregated expected data with VictoriaMetrics; writes the rows, logs
    /// one line and returns the per-status counts.
    #[allow(clippy::too_many_arguments)]
    pub fn compare(
        &mut self,
        vm: &VmArgs,
        cmp: &CompareArgs,
        label: &str,
        start: Time,
        end: Time,
        exp: Expected,
        import_s: Option<f64>,
        check_s: f64,
    ) -> Result<BTreeMap<String, u64>> {
        // [start, end) in ms, inclusive upper bound = end - 1 ms
        let (lo, hi) = (ms(start), ms(end) - 1);
        let (lp, bad) = (exp.aggs, exp.bad);
        let vmagg = aggregate_vm(vm, cmp, lo, hi)?;
        let keys: BTreeSet<&String> = lp.keys().chain(vmagg.keys()).collect();
        let mut stats: BTreeMap<String, u64> = BTreeMap::new();
        let opt = |v: Option<String>| v.unwrap_or_default();
        for k in keys {
            let (a, b) = (lp.get(k), vmagg.get(k));
            let st = status(a, b, cmp.rel_tol);
            *stats.entry(st.clone()).or_default() += 1;
            if st != "OK" {
                // the first ones for the status page (the CSV report has all)
                crate::status::problem(crate::status::Problem {
                    chunk: label.to_owned(),
                    status: st.clone(),
                    series: k.clone(),
                    count_expected: opt(a.map(|a| a.count.to_string())),
                    count_vm: opt(b.map(|b| b.count.to_string())),
                    sum_expected: opt(a.map(|a| format!("{:?}", a.sum))),
                    sum_vm: opt(b.map(|b| format!("{:?}", b.sum))),
                    first_expected: opt(a.and_then(|a| a.first).map(fmt_ms)),
                    first_vm: opt(b.and_then(|b| b.first).map(fmt_ms)),
                    last_expected: opt(a.and_then(|a| a.last).map(fmt_ms)),
                    last_vm: opt(b.and_then(|b| b.last).map(fmt_ms)),
                });
            }
            self.w.write_record([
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
        let pts_lp: u64 = lp.values().map(|a| a.count).sum();
        let pts_vm: u64 = vmagg.values().map(|b| b.count).sum();
        let ok_n = stats.get("OK").copied().unwrap_or(0);
        crate::status::chunk_result(
            label,
            crate::status::ChunkResult {
                source: exp.source.to_owned(),
                ok: ok_n,
                n: stats.values().sum(),
                points_expected: pts_lp,
                points_vm: pts_vm,
                unparsable: bad,
                statuses: stats.clone(),
            },
        );
        let ok = stats.get("OK").copied().unwrap_or(0);
        let n: u64 = stats.values().sum();
        let flag = if ok == n { "OK  " } else { "DIFF" };
        let bad = if bad > 0 {
            format!(", {bad} unparsable lines")
        } else {
            String::new()
        };
        log!(
            "{flag} {label}: {ok}/{n} series ok, points {} {pts_lp} / VM {pts_vm}{bad}",
            exp.source
        );
        if ok != n {
            self.failed.push(label.to_owned());
        }
        self.summary.push(ChunkSummary {
            label: label.to_owned(),
            ok,
            n,
            pts_lp,
            pts_vm,
            import_s,
            check_s: Some(check_s),
        });
        for (s, c) in &stats {
            *self.total.entry(s.clone()).or_default() += c;
        }
        self.tot_lp += pts_lp;
        self.tot_vm += pts_vm;
        self.w.flush()?;
        Ok(stats)
    }

    /// Totals to the log, HTML report, exit code (0 = all match, 1 = differences).
    /// `run`: optional summary rows (label, value) for the end of the log and the HTML page.
    pub fn finish(mut self, run: Option<&[(String, String)]>) -> Result<u8> {
        self.w.flush()?;
        drop(self.w);
        log!("");
        log!(
            "points: expected {}, VM {}, delta {:+}",
            self.tot_lp,
            self.tot_vm,
            self.tot_vm as i64 - self.tot_lp as i64
        );
        let mut order: Vec<(&String, &u64)> = self.total.iter().collect();
        order.sort_by_key(|(s, _)| (s.as_str() != "OK", s.to_string()));
        for (s, c) in order {
            log!("  {s:<24} {c}");
        }
        let html = self.csv_path.with_extension("html");
        report::write_html(
            &self.csv_path,
            &html,
            &self.summary,
            &self.total,
            self.tot_lp,
            self.tot_vm,
            run,
        )?;
        log!("report: {}", self.csv_path.display());
        log!("        {}", html.display());
        if !self.failed.is_empty() {
            log!("chunks with differences: {}", self.failed.join(", "));
            return Ok(1);
        }
        log!("all series match");
        Ok(0)
    }
}

/// `i2vm compare`: compare every known chunk again.
///
/// Expected data per chunk: the chunk's export file if there is one (1.0 / `DECODER=influxd`
/// flow), otherwise the source chosen by `CHECK` (default: influxd, streamed).
pub fn run(
    common: &CommonArgs,
    src: &mut SourceArgs,
    vm: &VmArgs,
    cmp: &CompareArgs,
    st: &mut State,
) -> Result<u8> {
    let labels = st.known_labels();
    if labels.is_empty() {
        bail!(
            "nothing exported or imported in {} yet",
            common.export_dir.display()
        );
    }
    import::flush(vm); // make sure everything imported so far is searchable
                       // where the data came from: options, else what this export folder recorded
    st.fill_source(src);
    let mut loc: Option<Location> = None;
    let mut native_bucket: Option<native::Bucket> = None;
    let mut rep = Report::create(common, cmp)?;
    for label in &labels {
        let cs = st.chunk(label).clone();
        let start = timeutil::parse_stored(&cs.start, "start", label)?;
        let end = timeutil::parse_stored(&cs.end, "end", label)?;
        let file = chunk_file(&common.export_dir, label);
        let stats = if cs.exported && file.exists() {
            rep.chunk(
                vm,
                cmp,
                label,
                start,
                end,
                &Truth::File(file),
                None,
                &mut |_| {},
            )?
        } else {
            if cmp.check == Check::Off {
                bail!("CHECK=off: nothing to compare against");
            }
            if loc.is_none() {
                loc = Some(
                    location::resolve(src)
                        .context("no export file for the chunk, and the source is not known")?,
                );
            }
            let l = loc.as_ref().unwrap();
            match cmp.check {
                Check::Native => {
                    if native_bucket.is_none() {
                        native_bucket = Some(native::Bucket::open(l)?);
                    }
                    rep.chunk(
                        vm,
                        cmp,
                        label,
                        start,
                        end,
                        &Truth::Native(native_bucket.as_ref().unwrap()),
                        None,
                        &mut |_| {},
                    )?
                }
                _ => rep.chunk(
                    vm,
                    cmp,
                    label,
                    start,
                    end,
                    &Truth::Influxd(l),
                    None,
                    &mut |_| {},
                )?,
            }
        };
        st.chunk(label).compare = Some(stats);
    }
    st.save()?;
    rep.finish(None)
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

        let feed = |c: &CompareArgs, db: Option<&str>| {
            let mut a = LpAgg::new(c, db, 0, 10_000);
            source::gz_file(&p, &mut |l| {
                a.add(l);
                Ok(())
            })
            .unwrap();
            (a.aggs, a.bad)
        };
        let c = cmp_args(&[]);
        let (aggs, bad) = feed(&c, Some("ha"));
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

        let c = cmp_args(&["--string-fields", "skip"]);
        let (aggs, _) = feed(&c, None);
        assert_eq!(aggs.len(), 1);
        assert!(aggs.contains_key(r#"°C_value{entity_id="wz"}"#));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
