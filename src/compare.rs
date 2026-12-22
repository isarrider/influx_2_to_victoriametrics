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
    /// metric names of the series, to ask VictoriaMetrics for exactly those
    pub names: BTreeSet<String>,
    /// a line brought its own db tag (then the db label is not the one from VM_DB)
    pub own_db: bool,
    /// Fast path: InfluxDB's exporters (and our decoder) write all points of one series and
    /// field one after another, so most lines start exactly like the previous one. Then only
    /// value and timestamp are new: `prefix` is the previous line up to and including the `=`
    /// of its (single) field, `key` the VictoriaMetrics series key computed for it.
    last: Option<(Vec<u8>, String)>,
    /// false = always the full parse (tests compare both)
    fast: bool,
}

/// Split a single-field line into (prefix up to and including the field's `=`, value,
/// timestamp). `None` for anything else (several fields, missing parts, extra spaces):
/// those lines take the full parse, so the fast path never decides anything on its own.
fn split_single_field(b: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    // measurement+tags end at the first unescaped space
    let mut i = 0;
    while i < b.len() && b[i] != b' ' {
        i += if b[i] == b'\\' { 2 } else { 1 };
    }
    // field key ends at the first unescaped '='
    let mut j = i + 1;
    while j < b.len() && b[j] != b'=' {
        if b[j] == b' ' || b[j] == b',' {
            return None;
        }
        j += if b[j] == b'\\' { 2 } else { 1 };
    }
    if j >= b.len() {
        return None;
    }
    let v0 = j + 1;
    let v1 = if b.get(v0) == Some(&b'"') {
        // string value: to the closing unescaped quote
        let mut k = v0 + 1;
        loop {
            match b.get(k)? {
                b'\\' => k += 2,
                b'"' => break k + 1,
                _ => k += 1,
            }
        }
    } else {
        let mut k = v0;
        while k < b.len() && b[k] != b' ' {
            if b[k] == b',' || b[k] == b'"' || b[k] == b'\\' {
                return None; // several fields, or something unusual
            }
            k += 1;
        }
        k
    };
    // exactly one space, then the timestamp and nothing else
    if b.get(v1) != Some(&b' ') {
        return None;
    }
    let ts = &b[v1 + 1..];
    if ts.is_empty() || !ts.iter().all(|c| c.is_ascii_digit() || *c == b'-') {
        return None;
    }
    Some((&b[..v0], &b[v0..v1], ts))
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
            names: BTreeSet::new(),
            own_db: false,
            last: None,
            fast: true,
        }
    }

    /// Add one line (with or without trailing newline).
    pub fn add(&mut self, raw: &[u8]) {
        if self.fast && self.add_fast(raw) {
            return;
        }
        self.add_full(raw);
    }

    /// The fast path (see [`LpAgg::last`]): only when the line has one field and starts byte
    /// for byte like the previous line. Returns false to let the full parse handle the line.
    fn add_fast(&mut self, raw: &[u8]) -> bool {
        let Some((prefix, key)) = self.last.as_ref() else {
            return false;
        };
        let line = raw.strip_suffix(b"\n").unwrap_or(raw);
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if !line.starts_with(prefix) {
            return false;
        }
        let Some((p, value, ts)) = split_single_field(line) else {
            return false;
        };
        if p.len() != prefix.len() {
            return false;
        }
        let (Ok(value), Some(ts_ns)) = (
            std::str::from_utf8(value),
            std::str::from_utf8(ts)
                .ok()
                .and_then(|t| t.parse::<i64>().ok()),
        ) else {
            return false;
        };
        // from here on exactly what the full parse does for this line
        let ts_ms = ts_ns.div_euclid(1_000_000);
        if ts_ms < self.lo_ms || ts_ms > self.hi_ms {
            return true;
        }
        let v = match lineproto::field_value(value) {
            FieldValue::Num(v) => v,
            FieldValue::Str if self.cmp.string_fields == StringFields::Zero => 0.0,
            FieldValue::Str | FieldValue::Invalid => return true,
        };
        match self.aggs.get_mut(key) {
            Some(a) => a.add(Some(v), ts_ms),
            None => self
                .aggs
                .entry(key.clone())
                .or_default()
                .add(Some(v), ts_ms),
        }
        true
    }

    /// The full parse of one line (and the cache for the fast path).
    fn add_full(&mut self, raw: &[u8]) {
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
        if labels.iter().any(|(k, _)| *k == self.cmp.db_label) {
            self.own_db = true;
        } else if let Some(db) = self.vm_db {
            labels.push((self.cmp.db_label.clone(), db.to_owned()));
        }
        let nfields = p.fields.len();
        // a single-field line: remember prefix and series key for the following lines
        self.last = None;
        if nfields == 1 {
            let bytes = line.as_bytes();
            if let Some((prefix, _, _)) = split_single_field(bytes) {
                let key = series_key(
                    &metric_name(self.cmp, &p.measurement, &p.fields[0].0, 1),
                    &mut labels.clone(),
                );
                self.last = Some((prefix.to_vec(), key));
            }
        }
        for (field, val) in &p.fields {
            let v = match val {
                FieldValue::Num(v) => *v,
                // VictoriaMetrics stores string fields as a series with value 0
                FieldValue::Str if self.cmp.string_fields == StringFields::Zero => 0.0,
                FieldValue::Str | FieldValue::Invalid => continue,
            };
            let name = metric_name(self.cmp, &p.measurement, field, nfields);
            let key = series_key(&name, &mut labels.clone());
            if !self.names.contains(&name) {
                self.names.insert(name);
            }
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
    /// metric names of these series
    pub names: BTreeSet<String>,
    /// see [`LpAgg::own_db`]
    pub own_db: bool,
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
        names: agg.names,
        own_db: agg.own_db,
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

/// Bytes of selectors per request to VictoriaMetrics (they go into the URL).
const SELECTOR_BYTES: usize = 4096;

/// The series selectors for the VM side, in batches of one request each.
///
/// VictoriaMetrics may hold much more than this bucket: live data, or other buckets migrated
/// before. So it is asked for the metric names this chunk contains, with the db label from
/// VM_DB (or without one) - other data is not a difference, and is not even transferred.
/// `MATCH` replaces all of this.
fn selectors(
    vm: &VmArgs,
    cmp: &CompareArgs,
    names: &BTreeSet<String>,
    own_db: bool,
) -> Vec<Vec<String>> {
    if let Some(m) = cmp.match_selector() {
        return vec![vec![m.to_owned()]];
    }
    let quote = |s: &str| format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""));
    let db = match vm.vm_db() {
        Some(db) => format!(",{}={}", cmp.db_label, quote(db)),
        None if own_db => String::new(),
        None => format!(",{}=\"\"", cmp.db_label), // no such label
    };
    let mut out: Vec<Vec<String>> = Vec::new();
    let mut size = usize::MAX;
    for n in names {
        let sel = format!("{{__name__={}{db}}}", quote(n));
        if size.saturating_add(sel.len()) > SELECTOR_BYTES {
            out.push(Vec::new());
            size = 0;
        }
        size += sel.len();
        out.last_mut().unwrap().push(sel);
    }
    out
}

/// Aggregate what VictoriaMetrics holds for `[lo_ms, hi_ms]`, streaming the answer.
fn aggregate_vm(
    vm: &VmArgs,
    cmp: &CompareArgs,
    names: &BTreeSet<String>,
    own_db: bool,
    lo_ms: i64,
    hi_ms: i64,
) -> Result<HashMap<String, Agg>> {
    let mut aggs = HashMap::new();
    for batch in selectors(vm, cmp, names, own_db) {
        aggregate_vm_batch(vm, &batch, lo_ms, hi_ms, &mut aggs)?;
    }
    Ok(aggs)
}

fn aggregate_vm_batch(
    vm: &VmArgs,
    matchers: &[String],
    lo_ms: i64,
    hi_ms: i64,
    aggs: &mut HashMap<String, Agg>,
) -> Result<()> {
    let (start, end) = (
        format!("{:.3}", lo_ms as f64 / 1000.0),
        format!("{:.3}", hi_ms as f64 / 1000.0),
    );
    let url = vm.url("/api/v1/export");
    let auth = vm.auth();
    let agent = http::agent(vm.timeout);
    let mut query: Vec<(&str, &str)> = vec![("start", &start), ("end", &end)];
    query.extend(matchers.iter().map(|m| ("match[]", m.as_str())));
    let resp = http::send(
        &agent,
        &Req {
            method: "GET",
            url: &url,
            query: &query,
            headers: &[],
            body: None,
            auth: Some(&auth),
            attempts: 5,
        },
    )?;
    let rd = BufReader::with_capacity(1 << 16, resp.into_reader());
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
    Ok(())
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

    /// Go on writing after the export folder moved (see `ramdir`).
    pub fn reopen(&mut self) -> Result<()> {
        self.w.flush()?;
        let f = std::fs::OpenOptions::new()
            .append(true)
            .open(&self.csv_path)
            .with_context(|| format!("cannot reopen {}", self.csv_path.display()))?;
        self.w = csv::Writer::from_writer(f);
        Ok(())
    }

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
        let vmagg = aggregate_vm(vm, cmp, &exp.names, exp.own_db, lo, hi)?;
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
        if self.total.is_empty() {
            log!("NOTE: no points in this window - nothing to compare. Check START, END and the bucket / database");
            return Ok(0);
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

    /// Deterministic pseudo-random lines like an exporter writes them: runs of the same series
    /// and field, plus everything the fast path must hand to the full parse.
    fn random_lines(n: usize, seed: u64) -> Vec<Vec<u8>> {
        let mut x = seed;
        let mut rnd = move |m: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % m
        };
        let series = [
            r"°C,domain=sensor,entity_id=wz_temp",
            r"W,domain=sensor,entity_id=pv\ power,zone=a\,b",
            r"my\ measurement,entity_id=x",
            r"state,entity_id=pump",
            r"m,t=a\=b,empty=",
            r"m",
        ];
        let fields = [r"value", r"esc\ field", r"comma\,f", r"on", r"starts"];
        let values = [
            "1.5",
            "-2",
            "1e+21",
            "1.5e-07",
            "42i",
            "-7i",
            "7u",
            "true",
            "f",
            "T",
            "FALSE",
            "nan",
            "abc",
            r#""text""#,
            r#""with, comma and = and space""#,
            r#""say \"hi\" \\ back""#,
            r#""""#,
        ];
        let mut out = Vec::new();
        let (mut s, mut f, mut v) = (0usize, 0usize, 0usize);
        let mut ts: i64 = 1_704_067_200_000_000_000;
        for _ in 0..n {
            // mostly runs of the same series+field, sometimes a switch
            if rnd(20) == 0 {
                s = rnd(series.len() as u64) as usize;
                f = rnd(fields.len() as u64) as usize;
                v = rnd(values.len() as u64) as usize;
            }
            ts += 1_000_000 * (1 + rnd(90_000) as i64);
            let val = if rnd(10) == 0 {
                values[rnd(values.len() as u64) as usize]
            } else {
                values[v]
            };
            let line = match rnd(40) {
                0 => format!("{} {}={},other=2i {}", series[s], fields[f], val, ts), // two fields
                1 => format!("{} {}={}  {}", series[s], fields[f], val, ts),         // double space
                2 => format!("{} {}={} {}", series[s], fields[f], val, -ts), // before the window
                3 => "# comment".to_string(),
                4 => String::new(),
                5 => format!("{} {}={}", series[s], fields[f], val), // no timestamp
                6 => format!("{} {}={} {}\r\n", series[s], fields[f], val, ts),
                _ => format!("{} {}={} {}\n", series[s], fields[f], val, ts),
            };
            out.push(line.into_bytes());
        }
        out
    }

    #[test]
    fn fast_path_gives_exactly_the_full_parse_result() {
        for (seed, extra) in [
            (1u64, vec![]),
            (2, vec!["--string-fields", "skip"]),
            (3, vec!["--skip-single-field"]),
            (4, vec![]),
        ] {
            let cmp = cmp_args(&extra);
            let lines = random_lines(200_000, seed);
            let lo = 1_704_067_200_000;
            let hi = lo + 400 * 86_400_000;
            let mut fast = LpAgg::new(&cmp, Some("home"), lo, hi);
            let mut full = LpAgg::new(&cmp, Some("home"), lo, hi);
            full.fast = false;
            for l in &lines {
                fast.add(l);
                full.add(l);
            }
            assert_eq!(fast.bad, full.bad, "seed {seed}");
            assert_eq!(fast.aggs.len(), full.aggs.len(), "seed {seed}");
            for (k, a) in &full.aggs {
                // same additions in the same order: bit-identical sums
                let b = fast
                    .aggs
                    .get(k)
                    .unwrap_or_else(|| panic!("seed {seed}: {k} missing"));
                assert_eq!(
                    (a.count, a.sum.to_bits(), a.first, a.last),
                    (b.count, b.sum.to_bits(), b.first, b.last),
                    "seed {seed}: {k}"
                );
            }
            assert!(full.aggs.values().map(|a| a.count).sum::<u64>() > 100_000);
        }
    }

    #[test]
    fn split_single_field_cases() {
        let ok = |l: &str| {
            split_single_field(l.as_bytes()).map(|(p, v, t)| {
                (
                    String::from_utf8_lossy(p).into_owned(),
                    String::from_utf8_lossy(v).into_owned(),
                    String::from_utf8_lossy(t).into_owned(),
                )
            })
        };
        assert_eq!(
            ok(r"m,a=b\ c f=1.5 123"),
            Some((r"m,a=b\ c f=".into(), "1.5".into(), "123".into()))
        );
        assert_eq!(
            ok(r#"m s="a, b=c \"d\"" 5"#),
            Some(("m s=".into(), r#""a, b=c \"d\"""#.into(), "5".into()))
        );
        assert_eq!(ok("m f=1,g=2 5"), None); // two fields
        assert_eq!(ok(r#"m s="x",g=2 5"#), None); // a string and another field
        assert_eq!(ok("m f=1  5"), None); // double space
        assert_eq!(ok("m f=1"), None); // no timestamp
        assert_eq!(ok("m f=1 5 6"), None); // extra part
    }

    /// `cargo test --release -- --ignored --nocapture bench_check` : lines per second.
    #[test]
    #[ignore]
    fn bench_check_aggregation() {
        let cmp = cmp_args(&[]);
        let lines = random_lines(2_000_000, 7);
        for fast in [false, true] {
            let mut a = LpAgg::new(&cmp, Some("home"), 0, i64::MAX);
            a.fast = fast;
            let t = std::time::Instant::now();
            for l in &lines {
                a.add(l);
            }
            let s = t.elapsed().as_secs_f64();
            println!(
                "fast={fast}: {:.0} k lines/s",
                lines.len() as f64 / s / 1000.0
            );
        }
    }

    #[test]
    fn vm_is_asked_for_the_own_metrics_only() {
        #[derive(clap::Parser)]
        struct V {
            #[command(flatten)]
            vm: VmArgs,
        }
        let vm = |db: &str| <V as clap::Parser>::parse_from(["t", "--vm-db", db]).vm;
        let names: BTreeSet<String> = ["°C_value".to_string(), r#"a"b\c_f"#.to_string()].into();
        let cmp = cmp_args(&[]);
        assert_eq!(
            selectors(&vm("ha"), &cmp, &names, false),
            vec![vec![
                r#"{__name__="a\"b\\c_f",db="ha"}"#.to_string(),
                r#"{__name__="°C_value",db="ha"}"#.into()
            ]]
        );
        assert!(selectors(&vm(""), &cmp, &names, false)[0][1].ends_with(r#",db=""}"#));
        assert_eq!(
            selectors(&vm(""), &cmp, &names, true)[0][1],
            r#"{__name__="°C_value"}"#
        );
        // nothing expected: nothing to ask; many names: several requests; MATCH wins
        assert!(selectors(&vm(""), &cmp, &BTreeSet::new(), false).is_empty());
        let many: BTreeSet<String> = (0..500).map(|i| format!("metric_{i}")).collect();
        let b = selectors(&vm(""), &cmp, &many, false);
        assert!(b.len() > 1 && b.iter().map(Vec::len).sum::<usize>() == 500);
        assert_eq!(
            selectors(&vm(""), &cmp_args(&["--match", "{a=\"b\"}"]), &many, false),
            vec![vec!["{a=\"b\"}".to_string()]]
        );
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
