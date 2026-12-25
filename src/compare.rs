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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::BufReader;
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use crate::agg::{diff_points, verdict, Agg, Grid};
use crate::cli::{Check, CommonArgs, CompareArgs, SourceArgs, StringFields, VmArgs};
use crate::gaps::{Gaps, Minutes};
use crate::http::{self, Req};
use crate::import;
use crate::lineproto::{self, FieldValue};
use crate::location::{self, Location};
use crate::mapping::Decision;
use crate::native;
use crate::report::{self, ChunkSummary};
use crate::source;
use crate::speed::Pace;
use crate::state::{chunk_file, State};
use crate::stop;
use crate::timeutil::{self, fmt_ms, ms, ns, Time};
use crate::vmsource::{self, plain_label as plain, quote, VmSource};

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

/// A series as VictoriaMetrics will have it.
pub(crate) struct Series {
    pub key: String,
    /// metric name
    pub name: String,
    pub labels: Vec<(String, String)>,
    /// it has a db label of its own (then the one from VM_DB is not added)
    pub own_db: bool,
}

/// The series VictoriaMetrics will have for this name and labels, after the user's rules (see
/// `mapping.rs`). `None`: excluded.
///
/// The db label from VM_DB is added unless there is one, because `/write?db=...` does the same.
/// `db_wins`: data from another VictoriaMetrics; there VM_DB replaces it.
pub(crate) fn target_series(
    cmp: &CompareArgs,
    vm_db: Option<&str>,
    db_wins: bool,
    mut name: String,
    mut labels: Vec<(String, String)>,
) -> Option<Series> {
    match cmp.map.as_ref().map(|m| m.decide(&name, &labels)) {
        None | Some(Decision::Keep) => {}
        Some(Decision::Exclude) => return None,
        Some(Decision::As(n, l)) => (name, labels) = (n, l),
    }
    if db_wins && vm_db.is_some() {
        labels.retain(|(k, _)| *k != cmp.db_label);
    }
    let own_db = labels.iter().any(|(k, _)| *k == cmp.db_label);
    if let (false, Some(db)) = (own_db, vm_db) {
        labels.push((cmp.db_label.clone(), db.to_owned()));
    }
    Some(Series {
        key: series_key(&name, &mut labels),
        name,
        labels,
        own_db,
    })
}

/// Aggregates line-protocol lines (from any source) per predicted VictoriaMetrics series,
/// over the window `[lo_ms, hi_ms]`.
pub struct LpAgg<'a> {
    cmp: &'a CompareArgs,
    vm_db: Option<&'a str>,
    lo_ms: i64,
    hi_ms: i64,
    grid: Grid,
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
    /// `None`: the series is excluded.
    last: Option<(Vec<u8>, Option<Series>)>,
    /// false = always the full parse (tests compare both)
    fast: bool,
    /// keep the points of these series (to show which ones differ)
    keep: HashSet<String>,
    /// look for gaps: the minutes with data (`None` = do not look)
    minutes: Option<Minutes>,
    /// labels all series have in common (only for VictoriaMetrics as the source)
    common: Option<Vec<(String, String)>>,
}

/// A new aggregate for `key`; with its points if the series is in `keep`.
fn new_agg(grid: Grid, keep: &HashSet<String>, key: &str) -> Agg {
    let a = Agg::new(grid);
    if keep.contains(key) {
        a.keep_points()
    } else {
        a
    }
}

/// Split a single-field line into (prefix up to and including the field's `=`, value,
/// timestamp). `None` for anything else (several fields, missing parts, extra spaces):
/// those lines take the full parse, so the fast path never decides anything on its own.
pub(crate) fn split_single_field(b: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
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
            grid: Grid::new(lo_ms, hi_ms),
            aggs: HashMap::new(),
            bad: 0,
            names: BTreeSet::new(),
            own_db: false,
            last: None,
            fast: true,
            keep: HashSet::new(),
            minutes: None,
            common: None,
        }
    }

    /// Points of a series of another VictoriaMetrics.
    fn add_series(&mut self, l: ExportLine) {
        let (name, labels, points) = l.parts();
        let Some(s) = target_series(self.cmp, self.vm_db, true, name, labels) else {
            return; // excluded
        };
        let agg = match self.aggs.get_mut(&s.key) {
            Some(a) => a,
            None => {
                match self.common.as_mut() {
                    Some(c) => c.retain(|p| s.labels.contains(p)),
                    None => self.common = Some(s.labels),
                }
                self.own_db |= s.own_db;
                self.names.insert(s.name);
                let a = new_agg(self.grid, &self.keep, &s.key);
                self.aggs.entry(s.key).or_insert(a)
            }
        };
        for (v, ts) in points {
            if (self.lo_ms..=self.hi_ms).contains(&ts) {
                agg.add(v, ts);
            }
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
        let Some((prefix, series)) = self.last.as_ref() else {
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
        let Some(Series { key, name, .. }) = series else {
            return true; // excluded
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
        if let Some(m) = self.minutes.as_mut() {
            m.mark(ts_ms);
        }
        match self.aggs.get_mut(key) {
            Some(a) => a.add(Some(v), ts_ms),
            None => {
                // the line that filled the cache had no usable value, so its series is new
                self.names.insert(name.clone());
                let mut a = new_agg(self.grid, &self.keep, key);
                if self.minutes.is_some() {
                    a = a.track_gaps();
                }
                a.add(Some(v), ts_ms);
                self.aggs.insert(key.clone(), a);
            }
        }
        true
    }

    /// The series VictoriaMetrics will have for this measurement, field and tags, after the
    /// user's rules (see `mapping.rs`). `None`: excluded.
    fn series(
        &self,
        measurement: &str,
        field: &str,
        nfields: usize,
        tags: &[(String, String)],
    ) -> Option<Series> {
        let name = metric_name(self.cmp, measurement, field, nfields);
        target_series(self.cmp, self.vm_db, false, name, tags.to_vec())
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
        let nfields = p.fields.len();
        // a single-field line: remember prefix and series for the following lines
        self.last = None;
        if nfields == 1 {
            let bytes = line.as_bytes();
            if let Some((prefix, _, _)) = split_single_field(bytes) {
                let s = self.series(&p.measurement, &p.fields[0].0, 1, &p.tags);
                self.last = Some((prefix.to_vec(), s));
            }
        }
        for (field, val) in &p.fields {
            let v = match val {
                FieldValue::Num(v) => *v,
                // VictoriaMetrics stores string fields as a series with value 0
                FieldValue::Str if self.cmp.string_fields == StringFields::Zero => 0.0,
                FieldValue::Str | FieldValue::Invalid => continue,
            };
            let Some(Series {
                key, name, own_db, ..
            }) = self.series(&p.measurement, field, nfields, &p.tags)
            else {
                continue; // excluded
            };
            self.own_db |= own_db;
            if let Some(m) = self.minutes.as_mut() {
                m.mark(ts_ms);
            }
            if !self.names.contains(&name) {
                self.names.insert(name);
            }
            // (not entry(): the key is needed for a new aggregate, too)
            match self.aggs.get_mut(&key) {
                Some(a) => a.add(Some(v), ts_ms),
                None => {
                    let mut a = new_agg(self.grid, &self.keep, &key);
                    if self.minutes.is_some() {
                        a = a.track_gaps();
                    }
                    a.add(Some(v), ts_ms);
                    self.aggs.insert(key, a);
                }
            }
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
    /// the other VictoriaMetrics, read through another API than for the copy
    Vm(&'a VmSource),
}

impl Truth<'_> {
    pub fn name(&self) -> &'static str {
        match self {
            Truth::File(_) => "export file",
            Truth::Influxd(l) if l.version == 1 => "influx_inspect",
            Truth::Influxd(_) => "influxd",
            Truth::Native(_) => "native decoder",
            Truth::Vm(_) => "source VictoriaMetrics",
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
        let mut pace = Pace::new(false);
        if let Truth::Vm(v) = self {
            let (lo, hi) = (ms(start).max(1), ms(end) - 1);
            for names in vmsource::steps(&v.names(lo, hi)?) {
                v.points(&names, lo, hi, &mut |l| {
                    stop::check()?;
                    n += l.timestamps.len() as u64;
                    agg.add_series(l);
                    pace.keep();
                    on_lines(n);
                    Ok(())
                })?;
            }
            return Ok(());
        }
        let mut f = |l: &[u8]| -> Result<()> {
            agg.add(l);
            n += 1;
            if n % 4096 == 0 {
                pace.keep();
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
            Truth::Vm(_) => unreachable!("handled above"),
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
    /// minutes with data (for the gaps)
    pub minutes: Minutes,
    /// which source it came from (for the log)
    pub source: &'static str,
    /// VictoriaMetrics as the source: labels all series have in common
    pub common: Option<Vec<(String, String)>>,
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
    // (blocks of VictoriaMetrics do not arrive in time order, so no gaps there)
    let vm_source = matches!(truth, Truth::Vm(_));
    agg.minutes = (!vm_source).then(Minutes::default);
    truth.feed(start, end, &mut agg, on_lines)?;
    Ok(Expected {
        minutes: agg.minutes.unwrap_or_default(),
        aggs: agg.aggs,
        names: agg.names,
        own_db: agg.own_db,
        bad: agg.bad,
        source: truth.name(),
        common: vm_source.then(|| agg.common.unwrap_or_default()),
    })
}

/// One line of VictoriaMetrics' `/api/v1/export` (JSON lines, one object per series).
#[derive(Deserialize)]
pub(crate) struct ExportLine {
    pub metric: BTreeMap<String, String>,
    values: Vec<Number>,
    pub timestamps: Vec<i64>,
}

impl ExportLine {
    /// Name, labels and points.
    #[allow(clippy::type_complexity)]
    fn parts(
        self,
    ) -> (
        String,
        Vec<(String, String)>,
        impl Iterator<Item = (Option<f64>, i64)>,
    ) {
        let mut metric = self.metric;
        let name = metric.remove("__name__").unwrap_or_default();
        let values = self.values.into_iter().map(|v| v.0);
        (
            name,
            metric.into_iter().collect(),
            values.zip(self.timestamps),
        )
    }
}

/// A value in the JSON export: a number, `null` (not a number), or `"Infinity"` / `"-Infinity"`.
struct Number(Option<f64>);

impl<'de> Deserialize<'de> for Number {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Number, D::Error> {
        struct V;
        impl serde::de::Visitor<'_> for V {
            type Value = Number;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a number, null or \"Infinity\"")
            }
            fn visit_f64<E>(self, v: f64) -> Result<Number, E> {
                Ok(Number(Some(v)))
            }
            fn visit_i64<E>(self, v: i64) -> Result<Number, E> {
                Ok(Number(Some(v as f64)))
            }
            fn visit_u64<E>(self, v: u64) -> Result<Number, E> {
                Ok(Number(Some(v as f64)))
            }
            fn visit_unit<E>(self) -> Result<Number, E> {
                Ok(Number(None))
            }
            fn visit_str<E>(self, v: &str) -> Result<Number, E> {
                Ok(Number(v.parse().ok()))
            }
        }
        d.deserialize_any(V)
    }
}

/// Bytes of selectors per request to VictoriaMetrics (they go into the URL).
const SELECTOR_BYTES: usize = 4096;

/// The series selectors for the VM side, in batches of one request each.
///
/// VictoriaMetrics may hold much more than this bucket: live data, or other buckets migrated
/// before. So it is asked for the metric names this chunk contains, with the db label from
/// VM_DB (or without one) - other data is not a difference, and is not even transferred.
/// `MATCH` replaces all of this.
pub(crate) fn selectors(
    vm: &VmArgs,
    cmp: &CompareArgs,
    names: &BTreeSet<String>,
    own_db: bool,
    common: &[(String, String)],
) -> Vec<Vec<String>> {
    if let Some(m) = cmp.match_selector() {
        return vec![vec![m.to_owned()]];
    }
    let db = match vm.vm_db() {
        Some(db) => format!(",{}={}", cmp.db_label, quote(db)),
        None if own_db => String::new(),
        None => format!(",{}=\"\"", cmp.db_label), // no such label
    };
    let db = common
        .iter()
        .filter(|(k, _)| plain(k) && *k != cmp.db_label || (own_db && vm.vm_db().is_none()))
        .filter(|(k, _)| plain(k))
        .fold(db, |s, (k, v)| s + &format!(",{k}={}", quote(v)));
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
/// `common`: the data came from another VictoriaMetrics (see [`Expected::common`]).
#[allow(clippy::too_many_arguments)]
pub(crate) fn aggregate_vm(
    vm: &VmArgs,
    cmp: &CompareArgs,
    names: &BTreeSet<String>,
    own_db: bool,
    common: Option<&[(String, String)]>,
    lo_ms: i64,
    hi_ms: i64,
    keep: &HashSet<String>,
) -> Result<HashMap<String, Agg>> {
    let mut aggs = HashMap::new();
    for batch in selectors(vm, cmp, names, own_db, common.unwrap_or(&[])) {
        aggregate_vm_batch(vm, &batch, lo_ms, hi_ms, keep, &mut aggs)?;
    }
    Ok(aggs)
}

fn aggregate_vm_batch(
    vm: &VmArgs,
    matchers: &[String],
    lo_ms: i64,
    hi_ms: i64,
    keep: &HashSet<String>,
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
    let matchers = vmsource::unseen(matchers);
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
    let grid = Grid::new(lo_ms, hi_ms); // the same as on the expected side
    let rd = BufReader::with_capacity(1 << 16, resp.into_reader());
    for item in serde_json::Deserializer::from_reader(rd).into_iter::<ExportLine>() {
        let line = item.context("unexpected data from /api/v1/export")?;
        let (name, mut labels, points) = line.parts();
        let key = series_key(&name, &mut labels);
        let new = || new_agg(grid, keep, &key);
        let agg = aggs.entry(key.clone()).or_insert_with(new);
        for (v, ts) in points {
            if (lo_ms..=hi_ms).contains(&ts) {
                agg.add(v, ts);
            }
        }
    }
    Ok(())
}

/// `2024-03-05T14:00:00.000Z .. 2024-03-05T15:00:00.000Z (+2 more)`
fn differs_in(d: Option<(i64, i64, usize)>) -> String {
    match d {
        None => String::new(),
        Some((a, b, 1)) => format!("{} .. {}", fmt_ms(a), fmt_ms(b)),
        Some((a, b, n)) => format!("{} .. {} (+{} more)", fmt_ms(a), fmt_ms(b), n - 1),
    }
}

pub const CSV_HEADER: [&str; 13] = [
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
    "differs_in",
];

/// Seconds to wait before looking for missing points again. Together more than the 10 s for which
/// VictoriaMetrics may remember an older answer.
const LOOK_AGAIN: [u64; 4] = [1, 2, 4, 5];

/// Does VictoriaMetrics have fewer points of any series than expected?
fn falls_short(expected: &HashMap<String, Agg>, vm: &HashMap<String, Agg>) -> bool {
    (expected.iter()).any(|(k, a)| vm.get(k).map_or(0, |b| b.count) < a.count)
}

/// The compare report of one run: CSV rows, per-chunk summary, totals, then the HTML page.
pub struct Report {
    csv_path: PathBuf,
    w: csv::Writer<std::fs::File>,
    summary: Vec<ChunkSummary>,
    total: BTreeMap<String, u64>,
    tot_lp: u64,
    tot_vm: u64,
    failed: Vec<String>,
    /// of the chunk compared last: series whose points can be looked at ([`Report::points`])
    bad: Vec<BadSeries>,
    names: BTreeSet<String>,
    own_db: bool,
    common: Option<Vec<(String, String)>>,
    /// chunks whose points were looked at
    looked: usize,
    /// has waited for points once already
    looked_again: bool,
    /// gaps in the InfluxDB data
    pub gaps: Gaps,
}

/// A series that differs in `[from, to)`; `max`: its largest value.
struct BadSeries {
    key: String,
    from: i64,
    to: i64,
    max: f64,
}

/// The exact points that differ, next to the report.
pub const POINTS_CSV: &str = "compare_points.csv";
/// Limits: series per chunk, different hours per chunk, chunks per run (each hour is read again
/// from both sides), points per series in the CSV and in the page.
const POINT_SERIES: usize = 20;
const POINT_HOURS: usize = 3;
const POINT_CHUNKS: usize = 3;
const POINTS_FILE: usize = 1000;
const POINTS_PAGE: usize = 50;

impl Report {
    /// `fresh`: do not continue the gaps of an earlier run (all chunks are read again).
    pub fn create(common: &CommonArgs, cmp: &CompareArgs, fresh: bool) -> Result<Report> {
        let csv_path = cmp
            .report
            .clone()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| common.export_dir.join("compare_report.csv"));
        let mut w = csv::Writer::from_path(&csv_path)
            .with_context(|| format!("cannot write {}", csv_path.display()))?;
        w.write_record(CSV_HEADER)?;
        // of an earlier run
        let _ = std::fs::remove_file(csv_path.with_file_name(POINTS_CSV));
        Ok(Report {
            csv_path,
            w,
            summary: Vec::new(),
            total: BTreeMap::new(),
            tot_lp: 0,
            tot_vm: 0,
            failed: Vec::new(),
            bad: Vec::new(),
            names: BTreeSet::new(),
            own_db: false,
            common: None,
            looked: 0,
            looked_again: false,
            gaps: Gaps::open(&common.export_dir, fresh),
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
        let stats = self.compare(
            vm,
            cmp,
            label,
            start,
            end,
            exp,
            import_s,
            t.elapsed().as_secs_f64(),
        )?;
        self.points(vm, cmp, label, start, end, truth)?;
        Ok(stats)
    }

    /// Call after [`Report::compare`]: which points exactly differ? Reads the first differing
    /// hour of the affected series again from both sides (that is all the fingerprints tell),
    /// this time keeping the points, and lists the differing ones in [`POINTS_CSV`] and the
    /// page. A problem here is only logged: the result of the check is known already.
    pub fn points(
        &mut self,
        vm: &VmArgs,
        cmp: &CompareArgs,
        label: &str,
        start: Time,
        end: Time,
        truth: &Truth,
    ) -> Result<()> {
        if self.bad.is_empty() || self.looked >= POINT_CHUNKS {
            return Ok(());
        }
        self.looked += 1;
        let mut hours: Vec<(i64, i64)> = Vec::new();
        for b in &self.bad {
            if !hours.contains(&(b.from, b.to)) && hours.len() < POINT_HOURS {
                hours.push((b.from, b.to));
            }
        }
        let path = self.csv_path.with_file_name(POINTS_CSV);
        let mut total = 0;
        for (from, to) in hours {
            // the groups may reach beyond the chunk
            let (lo, hi) = (from.max(ms(start)), (to - 1).min(ms(end) - 1));
            log!(
                "{label}: reading {} .. {} again from both sides to find the points",
                fmt_ms(lo),
                fmt_ms(hi)
            );
            match self.points_of(vm, cmp, label, truth, (from, to), (lo, hi), &path) {
                Ok(n) => total += n,
                Err(e) if e.downcast_ref::<stop::Stopped>().is_some() => return Err(e),
                Err(e) => log!("NOTE: cannot list the differing points: {e:#}"),
            }
        }
        if total > 0 {
            log!(
                "{label}: {total} differing points listed in {}",
                path.display()
            );
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn points_of(
        &self,
        vm: &VmArgs,
        cmp: &CompareArgs,
        label: &str,
        truth: &Truth,
        group: (i64, i64),
        (lo, hi): (i64, i64),
        path: &std::path::Path,
    ) -> Result<usize> {
        let bad: Vec<&BadSeries> = self
            .bad
            .iter()
            .filter(|b| (b.from, b.to) == group)
            .collect();
        let keep: HashSet<String> = bad.iter().map(|b| b.key.clone()).collect();
        let mut lp = LpAgg::new(cmp, vm.vm_db(), lo, hi);
        lp.keep = keep.clone();
        let t = |v: i64| timeutil::ns_to_time(v * 1_000_000);
        truth.feed(t(lo), t(hi + 1), &mut lp, &mut |_| {})?;
        let vmagg = aggregate_vm(
            vm,
            cmp,
            &self.names,
            self.own_db,
            self.common.as_deref(),
            lo,
            hi,
            &keep,
        )?;
        let new = !path.exists();
        let f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?;
        let mut w = csv::Writer::from_writer(f);
        if new {
            w.write_record(["chunk", "series", "time", "influxdb", "victoriametrics"])?;
        }
        // several values at one timestamp: `1.5; 2`; none: empty
        let list = |v: &[f64]| {
            let s: Vec<String> = v.iter().map(|x| format!("{x:?}")).collect();
            s.join("; ")
        };
        let mut total = 0;
        for b in bad {
            let d = diff_points(cmp, lp.aggs.get(&b.key), vmagg.get(&b.key), b.max);
            let rows: Vec<[String; 3]> = d
                .iter()
                .take(POINTS_FILE)
                .map(|p| [fmt_ms(p.ts_ms), list(&p.influx), list(&p.vm)])
                .collect();
            for [t, a, v] in &rows {
                w.write_record([label, &b.key, t, a, v])?;
            }
            total += d.len();
            let page = rows.into_iter().take(POINTS_PAGE).collect();
            crate::status::problem_points(label, &b.key, page, d.len());
        }
        w.flush()?;
        Ok(total)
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
        let (mut lp, bad) = (exp.aggs, exp.bad);
        // gaps in InfluxDB: information only, independent of the result
        if exp.common.is_none() {
            let tracks = lp
                .iter_mut()
                .filter_map(|(k, a)| Some((k.clone(), *a.track.take()?)))
                .collect();
            self.gaps.chunk(label, &exp.minutes, tracks);
            crate::status::set_gaps(self.gaps.for_page());
        }
        let look = || {
            aggregate_vm(
                vm,
                cmp,
                &exp.names,
                exp.own_db,
                exp.common.as_deref(),
                lo,
                hi,
                &HashSet::new(),
            )
        };
        let mut vmagg = look()?;
        // Points missing? Perhaps they cannot be found yet: a flush does not wait for what
        // VictoriaMetrics is just storing by itself. So look again before calling it an error -
        // after an import, and once for data imported earlier.
        if import_s.is_some() || !self.looked_again {
            for wait in LOOK_AGAIN {
                if !falls_short(&lp, &vmagg) {
                    break;
                }
                self.looked_again = true;
                log!("{label}: not all points can be found yet, looking again in {wait} s");
                stop::sleep(std::time::Duration::from_secs(wait))?;
                import::flush(vm);
                vmagg = look()?;
            }
        }
        if exp.common.is_some() {
            // Labels can be anything here, so the target may well hold other series under the same
            // names. They are none of our business: a copy that went to a wrong name would be
            // missing under the right one.
            vmagg.retain(|k, _| lp.contains_key(k));
        }
        self.bad.clear();
        (self.names, self.own_db, self.common) = (exp.names, exp.own_db, exp.common);
        let keys: BTreeSet<&String> = lp.keys().chain(vmagg.keys()).collect();
        let mut stats: BTreeMap<String, u64> = BTreeMap::new();
        let opt = |v: Option<String>| v.unwrap_or_default();
        for k in keys {
            let (a, b) = (lp.get(k), vmagg.get(k));
            let v = verdict(cmp, a, b);
            let (st, wh) = (v.status, differs_in(v.differs));
            if let (Some((from, to, _)), Some(a), Some(b)) = (v.differs, a, b) {
                if self.bad.len() < POINT_SERIES {
                    self.bad.push(BadSeries {
                        key: k.clone(),
                        from,
                        to,
                        max: a.max().max(b.max()),
                    });
                }
            }
            *stats.entry(st.clone()).or_default() += 1;
            if st != "OK" {
                // the first ones for the status page (the CSV report has all)
                crate::status::problem(crate::status::Problem {
                    chunk: label.to_owned(),
                    status: st.clone(),
                    series: k.clone(),
                    count_expected: opt(a.map(|a| a.count.to_string())),
                    count_vm: opt(b.map(|b| b.count.to_string())),
                    sum_expected: opt(a.map(|a| format!("{:?}", a.total()))),
                    sum_vm: opt(b.map(|b| format!("{:?}", b.total()))),
                    first_expected: opt(a.and_then(|a| a.first).map(fmt_ms)),
                    first_vm: opt(b.and_then(|b| b.first).map(fmt_ms)),
                    last_expected: opt(a.and_then(|a| a.last).map(fmt_ms)),
                    last_vm: opt(b.and_then(|b| b.last).map(fmt_ms)),
                    differs_in: wh.clone(),
                    points: Vec::new(),
                    points_total: 0,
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
                opt(a.map(|a| format!("{:?}", a.total()))),
                opt(b.map(|b| format!("{:?}", b.total()))),
                opt(a.and_then(|a| a.first).map(fmt_ms)),
                opt(b.and_then(|b| b.first).map(fmt_ms)),
                opt(a.and_then(|a| a.last).map(fmt_ms)),
                opt(b.and_then(|b| b.last).map(fmt_ms)),
                wh,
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
        if self.common.is_none() {
            log!("gaps in the InfluxDB data: {}", self.gaps.summary());
        }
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
    let mut cmp = cmp.clone();
    st.agree_on_rules(&mut cmp)?;
    let cmp = &cmp;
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
    let vm_source = VmSource::open(src, vm)?;
    let mut rep = Report::create(common, cmp, true)?;
    for label in &labels {
        let cs = st.chunk(label).clone();
        let start = timeutil::parse_stored(&cs.start, "start", label)?;
        let end = timeutil::parse_stored(&cs.end, "end", label)?;
        let file = chunk_file(&common.export_dir, label);
        let stats = if let Some(v) = &vm_source {
            rep.chunk(vm, cmp, label, start, end, &Truth::Vm(v), None, &mut |_| {})?
        } else if cs.exported && file.exists() {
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
                        .context("no export file for the chunk, and the source is not known")
                        .and_then(|l| Ok(crate::view::with_aside(l, src, st)?.0))?,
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
            assert_eq!(fast.names, full.names, "seed {seed}");
            assert_eq!(fast.aggs.len(), full.aggs.len(), "seed {seed}");
            for (k, a) in &full.aggs {
                // same additions in the same order: bit-identical sums
                let b = fast
                    .aggs
                    .get(k)
                    .unwrap_or_else(|| panic!("seed {seed}: {k} missing"));
                assert_eq!(a, b, "seed {seed}: {k}"); // fingerprints included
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
            selectors(&vm("ha"), &cmp, &names, false, &[]),
            vec![vec![
                r#"{__name__="a\"b\\c_f",db="ha"}"#.to_string(),
                r#"{__name__="°C_value",db="ha"}"#.into()
            ]]
        );
        assert!(selectors(&vm(""), &cmp, &names, false, &[])[0][1].ends_with(r#",db=""}"#));
        assert_eq!(
            selectors(&vm(""), &cmp, &names, true, &[])[0][1],
            r#"{__name__="°C_value"}"#
        );
        // nothing expected: nothing to ask; many names: several requests; MATCH wins
        assert!(selectors(&vm(""), &cmp, &BTreeSet::new(), false, &[]).is_empty());
        let many: BTreeSet<String> = (0..500).map(|i| format!("metric_{i}")).collect();
        let b = selectors(&vm(""), &cmp, &many, false, &[]);
        assert!(b.len() > 1 && b.iter().map(Vec::len).sum::<usize>() == 500);
        assert_eq!(
            selectors(
                &vm(""),
                &cmp_args(&["--match", "{a=\"b\"}"]),
                &many,
                false,
                &[]
            ),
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
    fn differs_in_text() {
        assert_eq!(differs_in(None), "");
        assert!(differs_in(Some((0, 3_600_000, 1))).ends_with("T01:00:00.000Z"));
        assert!(differs_in(Some((0, 3_600_000, 3))).ends_with(" (+2 more)"));
    }

    #[test]
    fn name_is_known_when_the_first_value_was_unusable() {
        let cmp = cmp_args(&["--string-fields", "skip"]);
        let mut a = LpAgg::new(&cmp, None, 0, 10_000);
        a.add(br#"m,t=a f="text" 1000000000"#);
        assert!(a.names.is_empty());
        a.add(b"m,t=a f=1 2000000000");
        assert_eq!((a.aggs.len(), a.names.contains("m_f")), (1, true));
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
            (v.count, v.total(), v.first, v.last),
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
