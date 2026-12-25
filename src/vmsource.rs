//! VictoriaMetrics as the **source**: copy all or some of its data to another VictoriaMetrics.
//!
//! Everything goes through its HTTP API, so the source keeps running and nothing is mounted.
//! Two different paths are used on purpose:
//!
//! | | API of the source | what it is |
//! |---|---|---|
//! | copy | `/api/v1/export/native` | the stored blocks as they are: compressed, and exact |
//! | check | `/api/v1/export` | every point as JSON, compared with the same from the target |
//!
//! **The native stream** (all numbers big endian):
//!
//! ```text
//! 16 bytes   time range of the request: first and last ms; the importer drops points outside
//! then per block (up to 8192 points of one series):
//!   u32 + name    metric name and labels, see [`Series::from_native`]
//!   u32 + block   header (time range, number of points, …), timestamps, values
//! ```
//!
//! Blocks are passed on without looking into the values. Only the name is rewritten if there are
//! rules (EXCLUDE, RENAME, VM_DB), so renaming costs almost nothing.
//!
//! **What there is** is asked from the index, not from the data. For periods of up to 40 days it
//! works in whole days, so "is there anything in this month" is a quick question; the exact first
//! and last point are then looked up within one day.
//!
//! `start=0` means "not set" for VictoriaMetrics, so all times start at 1 ms here.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufReader, Read};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use crate::cli::{Chunk, SourceArgs, VmArgs};
use crate::compare::ExportLine;
use crate::http::{self, Req};
use crate::native::Metric;
use crate::timeutil::{self, ms, Time};
use crate::{import, stop};

pub type Labels = Vec<(String, String)>;

const DAY: i64 = 86_400_000;
/// Bytes of selectors per request (they go into the URL).
const SELECTOR_BYTES: usize = 4096;
/// The copy of a chunk is split into about this many steps; a stop waits for the current one.
const STEPS: usize = 50;
/// Limits of the format (the same as in VictoriaMetrics).
const MAX_PART: usize = 1 << 20;
/// Names per request when all series are listed (`-search.maxSeries` is 30000 by default).
const NAMES_AT_ONCE: usize = 100;

/// A selector for everything.
pub const EVERYTHING: &str = "{__name__!=\"\"}";

/// A VictoriaMetrics to read from, and what to read.
#[derive(Clone)]
pub struct VmSource {
    /// URL and login (the other settings are those of the target)
    vm: VmArgs,
    /// what was asked for, as given
    pub selector: String,
    /// the same as filter lists without braces, one per alternative (`a="b" or c="d"`)
    filters: Vec<String>,
}

/// A name and labels as they are in the native format.
#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    pub name: String,
    pub labels: Labels,
}

impl Series {
    /// Name, then label names and values in turn, each ended by byte 1. The bytes 0, 1 and 2
    /// themselves are written as 0 followed by `0`, `1` or `2`.
    pub fn from_native(b: &[u8]) -> Result<Series> {
        let mut parts = Vec::new();
        let mut cur = Vec::new();
        let mut it = b.iter();
        while let Some(c) = it.next() {
            match c {
                // (a lossy conversion would quietly change the name)
                1 => parts.push(
                    String::from_utf8(std::mem::take(&mut cur))
                        .context("a series name is not valid UTF-8, it cannot be renamed")?,
                ),
                0 => match it.next() {
                    Some(d @ b'0'..=b'2') => cur.push(d - b'0'),
                    _ => bail!("unexpected data in a series name of the native export"),
                },
                c => cur.push(*c),
            }
        }
        if !cur.is_empty() || parts.len() % 2 == 0 {
            bail!("incomplete series name in the native export");
        }
        let mut it = parts.into_iter();
        let name = it.next().unwrap_or_default();
        let mut labels = Labels::new();
        while let (Some(k), Some(v)) = (it.next(), it.next()) {
            labels.push((k, v));
        }
        Ok(Series { name, labels })
    }

    pub fn to_native(&self) -> Vec<u8> {
        let mut out = Vec::new();
        let mut put = |s: &str| {
            for c in s.bytes() {
                match c {
                    0..=2 => out.extend_from_slice(&[0, b'0' + c]),
                    c => out.push(c),
                }
            }
            out.push(1);
        };
        put(&self.name);
        for (k, v) in &self.labels {
            put(k);
            put(v);
        }
        out
    }
}

/// Time range (ms) and number of points of a block, from its header.
fn block_info(b: &[u8]) -> Option<(i64, i64, u64)> {
    let mut b = b;
    let mut uvarint = || -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let (c, rest) = b.split_first()?;
            b = rest;
            v |= u64::from(c & 0x7f) << shift;
            if c & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    };
    let signed = |v: u64| ((v >> 1) as i64) ^ -((v & 1) as i64);
    let (min, max) = (signed(uvarint()?), signed(uvarint()?));
    uvarint()?; // first value
    Some((min, max, uvarint()?))
}

/// Points of a block inside `[lo, hi]`. Exact for a block that lies inside; for one that reaches
/// beyond, its share (the importer cuts it, but does not tell), and at least 1: 0 only means that
/// the block lies outside. Its share may round to 0 although some of its points are inside.
fn points_inside((min, max, n): (i64, i64, u64), lo: i64, hi: i64) -> u64 {
    let (a, b) = (min.max(lo), max.min(hi));
    if a > b {
        return 0;
    }
    if (a, b) == (min, max) {
        return n;
    }
    ((n as f64 * (b - a + 1) as f64 / (max - min + 1) as f64).round() as u64).max(1)
}

/// A string for a selector. Line breaks and other control characters need an escape, too.
pub fn quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '\\' | '"' => out.extend(['\\', c]),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_ascii_control() => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// The same selectors as VictoriaMetrics has never seen them before (in one request).
///
/// VictoriaMetrics remembers for up to 10 s which series a selector matches on a day.
/// `/internal/force_flush` ends this only if there was something left to flush. So after "is
/// there anything of this week?" - "no", the week is copied, and the same question is still
/// answered with "no": the check would miss everything, or a second run would copy it again.
/// A condition that is always true (nothing has this label) makes it a new question. One per
/// request is enough: the answer is remembered for all its selectors together.
pub fn unseen(selectors: &[String]) -> Vec<String> {
    let mut v = selectors.to_vec();
    if let Some(s) = v.first_mut() {
        *s = unseen_one(s);
    }
    v
}

fn unseen_one(selector: &str) -> String {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = chrono::Utc::now().timestamp_micros() as u64;
    let last = LAST.fetch_max(now, Ordering::Relaxed);
    let n = if now > last {
        now
    } else {
        LAST.fetch_add(1, Ordering::Relaxed) + 1
    };
    let never = format!("i2vm_look!=\"{n}\"}}");
    let s = selector.trim_end();
    match s.strip_suffix('}') {
        None => format!("{s}{{{never}"), // only a name
        Some(s) => {
            let s = s.trim_end();
            let comma = if s.ends_with(['{', ',']) { "" } else { "," };
            format!("{s}{comma}{never}")
        }
    }
}

/// Can this label be named in a selector? Others need quotes, which older versions do not accept.
pub fn plain_label(k: &str) -> bool {
    k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !k.starts_with(|c: char| c.is_ascii_digit())
}

/// `{a="b"}`, `name{a="b"}`, `name` or `{a="b" or c="d"}` → the filters of each alternative.
fn parse_selector(s: &str) -> Result<Vec<String>> {
    let s = s.trim();
    let (name, inner) = match s.find('{') {
        None => (s, ""),
        Some(i) => {
            let Some(inner) = s[i + 1..].strip_suffix('}') else {
                bail!("SOURCE_MATCH: '{s}': the closing }} is missing");
            };
            (s[..i].trim(), inner.trim())
        }
    };
    let name = (!name.is_empty()).then(|| format!("__name__={}", quote(name)));
    // the parts between " or ", which may also be part of a value
    let mut parts = vec![String::new()];
    let (mut quoted, mut escaped) = (None, false);
    let chars: Vec<char> = inner.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if quoted.is_none() && chars[i..].starts_with(&[' ', 'o', 'r', ' ']) {
            parts.push(String::new());
            i += 4;
            continue;
        }
        match quoted {
            Some(q) if c == q && !escaped => quoted = None,
            None if c == '"' || c == '\'' => quoted = Some(c),
            _ => {}
        }
        escaped = c == '\\' && !escaped && quoted.is_some();
        parts.last_mut().unwrap().push(c);
        i += 1;
    }
    if quoted.is_some() {
        bail!("SOURCE_MATCH: '{s}': a quote is not closed");
    }
    let mut out = Vec::new();
    for p in parts {
        let p = p.trim().trim_end_matches(',').trim();
        let all: Vec<&str> = name
            .iter()
            .map(String::as_str)
            .chain((!p.is_empty()).then_some(p))
            .collect();
        if all.is_empty() {
            bail!("SOURCE_MATCH: '{s}' selects nothing; {EVERYTHING} is everything");
        }
        out.push(all.join(","));
    }
    Ok(out)
}

#[derive(Deserialize)]
struct Data<T> {
    data: T,
}

/// What `/api/v1/query` answers for a single number.
#[derive(Deserialize)]
struct Vector {
    result: Vec<Sample>,
}
#[derive(Deserialize)]
struct Sample {
    value: (f64, String),
}

/// The flags of a VictoriaMetrics that decide what it keeps (`/flags` lists those that are set).
/// `None`: not set, or it does not tell.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Flags {
    pub dedup: Option<String>,
    pub retention: Option<String>,
    /// it told
    known: bool,
}

impl Flags {
    pub fn of(vm: &VmArgs) -> Flags {
        let get = |path: &str| -> Result<String> {
            let resp = http::send(
                &http::agent(15),
                &Req {
                    method: "GET",
                    url: &vm.url(path),
                    query: &[],
                    headers: &[],
                    body: None,
                    auth: Some(&vm.auth()),
                    attempts: 1,
                },
            )?;
            Ok(resp.into_string()?)
        };
        let mut f = get("/flags").map(|t| Flags::parse(&t)).unwrap_or_default();
        // Not set means one month, but only if this is the database itself (single node) and not,
        // for example, a vmauth in front of it, which has flags of its own.
        let single = |t: String| t.contains("vm_app_version{version=\"victoria-metrics-");
        if f.known && f.retention.is_none() && get("/metrics").is_ok_and(single) {
            f.retention = Some("1".into());
        }
        f
    }

    fn parse(text: &str) -> Flags {
        let value = |name: &str| {
            text.lines().find_map(|l| {
                let v = l.trim().strip_prefix(name)?.strip_prefix('=')?;
                Some(v.trim_matches('"').to_owned())
            })
        };
        Flags {
            dedup: value("-dedup.minScrapeInterval")
                .filter(|v| !["0", "0s", "0ms"].contains(&v.as_str())),
            retention: value("-retentionPeriod"),
            known: true,
        }
    }

    /// The retention period in days. A number without a unit means months of 31 days.
    pub fn retention_days(&self) -> Option<f64> {
        let v = self.retention.as_deref()?;
        let (n, unit) = v.split_at(v.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(v.len()));
        let days = match unit {
            "" => 31.0,
            "h" => 1.0 / 24.0,
            "d" => 1.0,
            "w" => 7.0,
            "y" => 365.0,
            _ => return None,
        };
        Some(n.parse::<f64>().ok()? * days)
    }

    /// An error if a target with these flags would drop data from `start` on.
    pub fn keeps(&self, start: Time) -> Result<()> {
        let Some(days) = self.retention_days() else {
            return Ok(());
        };
        let oldest = timeutil::now() - chrono::Duration::hours((days * 24.0) as i64);
        if start >= oldest {
            return Ok(());
        }
        bail!(
            "VictoriaMetrics (the target) only keeps {days:.0} days (-retentionPeriod={}), but the data starts at {}: \
             it would drop everything older. Nothing was imported. Start it with a longer -retentionPeriod, e.g. \
             100y, or set START={} or later.",
            self.retention.as_deref().unwrap_or(""),
            timeutil::rfc3339(start),
            timeutil::rfc3339(timeutil::floor_day(oldest) + chrono::Duration::days(1))
        )
    }
}

/// A part of the data that can be chosen in the page.
#[derive(Debug, Clone)]
pub struct Group {
    /// value of the db (or job) label
    pub name: String,
    pub selector: String,
    /// VictoriaMetrics' data about itself
    pub system: bool,
}

/// `f(name, block, points)` for every block of the copy.
type OnBlock<'a> = &'a mut dyn FnMut(&[u8], &[u8], u64) -> Result<()>;

/// One step of the copy: metric names that are copied together.
pub type Step = Vec<String>;

/// The steps for these names, in order.
pub fn steps(names: &[String]) -> Vec<Step> {
    let per = names.len().div_ceil(STEPS).max(1);
    let mut out: Vec<Step> = Vec::new();
    let mut size = 0;
    for n in names {
        let new = match out.last() {
            Some(s) => s.len() >= per || size + n.len() > SELECTOR_BYTES / 2,
            None => true,
        };
        if new {
            out.push(Vec::new());
            size = 0;
        }
        size += n.len() + 20;
        out.last_mut().unwrap().push(n.clone());
    }
    out
}

impl VmSource {
    /// The source of the options, if it is a VictoriaMetrics. `target`: for the timeouts.
    pub fn open(src: &SourceArgs, target: &VmArgs) -> Result<Option<VmSource>> {
        let Some(url) = src.source_vm_url() else {
            return Ok(None);
        };
        let mut vm = target.clone();
        vm.vm_url = url.to_owned();
        vm.vm_user = src.source_vm_user.clone();
        vm.vm_password = src.source_vm_password.clone();
        vm.vm_db = None;
        let selector = src.source_match().unwrap_or(EVERYTHING).to_owned();
        Ok(Some(VmSource {
            filters: parse_selector(&selector)?,
            vm,
            selector,
        }))
    }

    /// Without a target (`inspect`).
    pub fn open_alone(src: &SourceArgs) -> Result<Option<VmSource>> {
        use clap::Parser;
        #[derive(Parser)]
        struct Defaults {
            #[command(flatten)]
            vm: VmArgs,
        }
        VmSource::open(src, &Defaults::parse_from(["i2vm"]).vm)
    }

    /// The same source, but this part of it.
    pub fn part(&self, selector: &str) -> Result<VmSource> {
        Ok(VmSource {
            vm: self.vm.clone(),
            filters: parse_selector(selector)?,
            selector: selector.to_owned(),
        })
    }

    pub fn url(&self) -> String {
        crate::migrate::without_userinfo(&self.vm.vm_url)
    }

    /// For the log and the page.
    pub fn describe(&self) -> String {
        if self.selector == EVERYTHING {
            format!("{} (everything)", self.url())
        } else {
            format!("{} {}", self.url(), self.selector)
        }
    }

    /// Size and number of points of the whole source (not only of the part that is copied).
    pub fn holds(&self) -> Option<import::Target> {
        import::target(&self.vm)
    }

    /// Its command line flags, see [`Flags`].
    pub fn flags(&self) -> Flags {
        Flags::of(&self.vm)
    }

    /// Make the newest points visible (they are kept in RAM for a moment).
    pub fn flush(&self) {
        import::flush(&self.vm);
    }

    fn get(&self, path: &str, query: &[(&str, &str)]) -> Result<ureq::Response> {
        http::send(
            &http::agent(self.vm.timeout),
            &Req {
                method: "GET",
                url: &self.vm.url(path),
                query,
                headers: &[],
                body: None,
                auth: Some(&self.vm.auth()),
                attempts: 3,
            },
        )
    }

    fn ask<T: serde::de::DeserializeOwned>(&self, path: &str, query: &[(&str, &str)]) -> Result<T> {
        let resp = self.get(path, query)?;
        let d: Data<T> = serde_json::from_reader(BufReader::new(resp.into_reader()))
            .with_context(|| format!("unexpected answer from {} {path}", self.url()))?;
        Ok(d.data)
    }

    /// Selectors for all of this source. Only what has a name: with `limit=1`, a series without one
    /// could otherwise be the only answer, and it looks like "nothing".
    fn all(&self) -> Vec<String> {
        (self.filters.iter())
            .map(|f| format!("{{__name__!=\"\",{f}}}"))
            .collect()
    }

    /// Selectors for these names of it.
    fn of_names(&self, names: &[String]) -> Vec<String> {
        let mut v = Vec::new();
        for n in names {
            for f in &self.filters {
                v.push(format!("{{__name__={},{f}}}", quote(n)));
            }
        }
        v
    }

    /// Values of a label in `[lo, hi]` (ms; exact to the day, if it is not more than 40 days).
    fn values(&self, label: &str, lo: i64, hi: i64, limit: usize) -> Result<Vec<String>> {
        let (a, b) = (secs(lo), secs(hi));
        let all = self.all();
        let limit = limit.to_string();
        let mut q: Vec<(&str, &str)> = vec![("start", &a), ("end", &b)];
        if limit != "0" {
            q.push(("limit", &limit));
        }
        q.extend(all.iter().map(|m| ("match[]", m.as_str())));
        let mut v: Vec<String> = self.ask(&format!("/api/v1/label/{label}/values"), &q)?;
        v.sort();
        Ok(v)
    }

    /// Metric names with data in `[lo, hi]`, sorted.
    pub fn names(&self, lo: i64, hi: i64) -> Result<Vec<String>> {
        self.values("__name__", lo, hi, 0)
    }

    fn any(&self, lo: i64, hi: i64) -> Result<bool> {
        Ok(!self.values("__name__", lo, hi, 1)?.is_empty())
    }

    /// Are there series without a metric name in what was selected? `__name__!=""` and the list
    /// of names both leave them out.
    pub fn has_nameless(&self) -> bool {
        let sel: Vec<String> = match self.selector == EVERYTHING {
            true => vec!["{__name__=\"\"}".into()],
            false => (self.filters.iter())
                .map(|f| format!("{{__name__=\"\",{f}}}"))
                .collect(),
        };
        let mut q: Vec<(&str, &str)> = vec![("start", "1"), ("limit", "1")];
        q.extend(sel.iter().map(|m| ("match[]", m.as_str())));
        self.ask::<Vec<BTreeMap<String, String>>>("/api/v1/series", &q)
            .is_ok_and(|v| v.iter().any(|m| !m.contains_key("__name__")))
    }

    /// The labels of all series with these names in `[lo, hi]`.
    pub fn series(&self, names: &[String], lo: i64, hi: i64) -> Result<Vec<Series>> {
        let mut out = Vec::new();
        for some in steps(names).concat().chunks(NAMES_AT_ONCE) {
            self.series_of(some, lo, hi, &mut out)?;
        }
        Ok(out)
    }

    fn series_of(&self, names: &[String], lo: i64, hi: i64, out: &mut Vec<Series>) -> Result<()> {
        stop::check()?;
        let sel = self.of_names(names);
        if names.len() > 1 && sel.iter().map(String::len).sum::<usize>() > SELECTOR_BYTES {
            let (a, b) = names.split_at(names.len() / 2);
            self.series_of(a, lo, hi, out)?;
            return self.series_of(b, lo, hi, out);
        }
        let (a, b) = (secs(lo), secs(hi));
        let mut q: Vec<(&str, &str)> = vec![("start", &a), ("end", &b)];
        q.extend(sel.iter().map(|m| ("match[]", m.as_str())));
        match self.ask::<Vec<BTreeMap<String, String>>>("/api/v1/series", &q) {
            Ok(v) => out.extend(v.into_iter().map(|mut m| Series {
                name: m.remove("__name__").unwrap_or_default(),
                labels: m.into_iter().collect(),
            })),
            // too many for one answer: ask in smaller parts
            Err(_) if names.len() > 1 => {
                let (a, b) = names.split_at(names.len() / 2);
                self.series_of(a, lo, hi, out)?;
                self.series_of(b, lo, hi, out)?;
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// All names with their series, for the page.
    pub fn inventory(&self) -> Result<Vec<Metric>> {
        let names = self.names(1, far())?;
        let mut by_name: BTreeMap<String, Vec<Labels>> = BTreeMap::new();
        match self.series(&names, 1, far()) {
            Ok(all) => {
                for s in all {
                    by_name.entry(s.name).or_default().push(s.labels);
                }
            }
            Err(e) if e.downcast_ref::<stop::Stopped>().is_some() => return Err(e),
            // More than 30000 series under one name cannot be listed. Only the page and `inspect`
            // want to show them, so go name by name and leave the list of these empty.
            Err(_) => {
                for n in &names {
                    let l = by_name.entry(n.clone()).or_default();
                    match self.series(std::slice::from_ref(n), 1, far()) {
                        Ok(all) => l.extend(all.into_iter().map(|s| s.labels)),
                        Err(e) if e.downcast_ref::<stop::Stopped>().is_some() => return Err(e),
                        Err(_) => log!(
                            "NOTE: {n} has too many series to list them; it can be copied nevertheless"
                        ),
                    }
                }
            }
        }
        Ok(by_name
            .into_iter()
            .map(|(name, series)| Metric {
                field: name.clone(),
                name,
                measurement: String::new(),
                text: false,
                bytes: 0,
                series,
            })
            .collect())
    }

    /// First and last point (ms), or `None` if there is nothing.
    pub fn range(&self) -> Result<Option<(i64, i64)>> {
        let months = self.months()?;
        let (Some(first), Some(last)) = (months.first(), months.last()) else {
            return Ok(None);
        };
        Ok(Some((self.edge(*first, true)?, self.edge(*last, false)?)))
    }

    /// The months with data, as `(first, last ms)`.
    fn months(&self) -> Result<Vec<(i64, i64)>> {
        if !self.any(1, far())? {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for (lo, hi) in all_months() {
            stop::check()?;
            if self.any(lo, hi)? {
                out.push((lo, hi));
            }
        }
        Ok(out)
    }

    /// The first or last point in a month with data.
    fn edge(&self, (lo, hi): (i64, i64), first: bool) -> Result<i64> {
        // the day: is there anything from the start of the month up to the day (or from it on)?
        let days = (hi - lo) / DAY;
        let start = lo;
        let (mut a, mut b) = (0, days);
        while a < b {
            let mid = if first { (a + b) / 2 } else { (a + b + 1) / 2 };
            let found = if first {
                self.any(lo, start + (mid + 1) * DAY - 1)?
            } else {
                self.any(start + mid * DAY, hi)?
            };
            match (first, found) {
                (true, true) => b = mid,
                (true, false) => a = mid + 1,
                (false, true) => a = mid,
                (false, false) => b = mid - 1,
            }
        }
        // the point
        let day = start + a * DAY;
        let (f, agg) = if first {
            ("tfirst", "min")
        } else {
            ("tlast", "max")
        };
        let mut best: Option<i64> = None;
        for m in self.all() {
            let q = format!("{agg}({f}_over_time({m}[1d]))");
            // 1d back from the last ms of the day: exactly the day
            let t = secs(day + DAY - 1);
            // nocache: otherwise the newest 30 s are left out
            let v: Vector = self.ask(
                "/api/v1/query",
                &[("query", &q), ("time", &t), ("nocache", "1")],
            )?;
            if let Some(s) = v.result.first().and_then(|s| s.value.1.parse::<f64>().ok()) {
                let t = (s * 1000.0).round() as i64;
                best = Some(best.map_or(t, |b| if first { b.min(t) } else { b.max(t) }));
            }
        }
        // the index can name a day whose points are gone: then the day has to do
        Ok(best.unwrap_or(if first { day } else { day + DAY - 1 }))
    }

    /// The parts to choose from: one per value of the db label, and what has none by its `job`.
    pub fn groups(&self, db_label: &str) -> Result<Vec<Group>> {
        let mut out = Vec::new();
        let mut add = |name: &str, filters: &str, system: bool| -> Result<()> {
            let selector = format!("{{{filters}}}");
            out.push(Group {
                name: name.to_owned(),
                selector,
                system,
            });
            Ok(())
        };
        let dbs = self.part(EVERYTHING)?.values(db_label, 1, far(), 0)?;
        for v in &dbs {
            add(v, &format!("{db_label}={}", quote(v)), false)?;
        }
        let none = format!("{db_label}=\"\"");
        for v in self
            .part(&format!("{{{none},job!=\"\"}}"))?
            .values("job", 1, far(), 0)?
        {
            let system =
                ["victoriametrics", "victoria-metrics", "vmagent", "vmalert"].contains(&v.as_str());
            add(
                &format!("job {v}"),
                &format!("{none},job={}", quote(&v)),
                system,
            )?;
        }
        let rest = format!("{none},job=\"\"");
        if self.part(&format!("{{{rest}}}"))?.any(1, far())? {
            let name = if out.is_empty() {
                "everything"
            } else {
                "without db label"
            };
            // nothing to tell apart: simply all
            let filters = if out.is_empty() {
                "__name__!=\"\""
            } else {
                &rest
            };
            out.push(Group {
                name: name.into(),
                selector: format!("{{{filters}}}"),
                system: false,
            });
        }
        Ok(out)
    }

    /// The weeks (or whatever `chunk` says) of `[start, end)` that have data. `known`: what an
    /// earlier run did (label, start, end). These chunks stay as they are; only what they leave
    /// open is added. So a second run copies what was written since the first one.
    pub fn plan(
        &self,
        start: Time,
        end: Time,
        chunk: Chunk,
        known: &[timeutil::ChunkSpan],
    ) -> Result<Vec<(timeutil::ChunkSpan, Vec<String>)>> {
        let mut out = Vec::new();
        for c in spans(start, end, chunk, known) {
            stop::check()?;
            let names = self.names(ms(c.start).max(1), ms(c.end) - 1)?;
            if !names.is_empty() || known.iter().any(|k| k.label == c.label) {
                out.push((c, names));
            }
        }
        Ok(out)
    }

    /// Stream the blocks of these names in `[lo, hi]`: `f(name, block, points)`.
    /// `read(bytes)` is called for the progress.
    pub fn copy(
        &self,
        names: &[String],
        lo: i64,
        hi: i64,
        read: &mut dyn FnMut(u64),
        f: OnBlock,
    ) -> Result<()> {
        let sel = self.of_names(names);
        let (a, b) = (secs(lo), secs(hi));
        let mut q: Vec<(&str, &str)> = vec![("start", &a), ("end", &b)];
        q.extend(sel.iter().map(|m| ("match[]", m.as_str())));
        let resp = self.get("/api/v1/export/native", &q)?;
        let mut rd = BufReader::with_capacity(1 << 18, resp.into_reader());
        let broken = || format!("the connection to {} broke while reading", self.url());
        let mut head = [0u8; 16];
        rd.read_exact(&mut head).with_context(broken)?;
        read(16);
        let (mut name, mut block) = (Vec::new(), Vec::new());
        loop {
            // the end of the stream is only allowed here
            let mut size = [0u8; 4];
            if rd.read(&mut size[..1]).with_context(broken)? == 0 {
                return Ok(());
            }
            rd.read_exact(&mut size[1..]).with_context(broken)?;
            fill(&mut rd, size, &mut name).with_context(broken)?;
            rd.read_exact(&mut size).with_context(broken)?;
            fill(&mut rd, size, &mut block).with_context(broken)?;
            read((8 + name.len() + block.len()) as u64);
            let Some(info) = block_info(&block) else {
                bail!("unexpected data in the native export of {}", self.url());
            };
            f(&name, &block, points_inside(info, lo, hi))?;
        }
    }

    /// Stream every point of these names in `[lo, hi]` for the check, series by series:
    /// `f(name, labels, values, timestamps)`.
    pub fn points(
        &self,
        names: &[String],
        lo: i64,
        hi: i64,
        f: &mut dyn FnMut(ExportLine) -> Result<()>,
    ) -> Result<()> {
        let sel = self.of_names(names);
        let (a, b) = (secs(lo), secs(hi));
        // Not with reduce_mem_usage=1: VictoriaMetrics before v1.157.0 (LTS: v1.148.10, v1.136.24)
        // then sometimes returns wrong timestamps if other exports ran before, because two of its
        // workers share a buffer (VictoriaMetrics issue 11912).
        // The native export does not use these buffers.
        let mut q: Vec<(&str, &str)> = vec![("start", &a), ("end", &b)];
        q.extend(sel.iter().map(|m| ("match[]", m.as_str())));
        let resp = self.get("/api/v1/export", &q)?;
        let rd = BufReader::with_capacity(1 << 18, resp.into_reader());
        for l in serde_json::Deserializer::from_reader(rd).into_iter::<ExportLine>() {
            f(l.with_context(|| format!("unexpected data from {} /api/v1/export", self.url()))?)?;
        }
        Ok(())
    }
}

fn fill(rd: &mut impl Read, size: [u8; 4], buf: &mut Vec<u8>) -> std::io::Result<()> {
    let n = u32::from_be_bytes(size) as usize;
    if n > MAX_PART {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "not VictoriaMetrics' native format",
        ));
    }
    buf.resize(n, 0);
    rd.read_exact(buf)
}

fn secs(v: i64) -> String {
    format!("{:.3}", v as f64 / 1000.0)
}

/// Later than any point can be (VictoriaMetrics accepts up to two days in the future).
fn far() -> i64 {
    ms(timeutil::now()) + 3 * DAY
}

/// From 1970-01-02 on: VictoriaMetrics' index uses day 0 for "all days", so a question about
/// 1970-01-01 is answered for all time.
fn all_months() -> Vec<(i64, i64)> {
    let t = |v: i64| timeutil::ns_to_time(v * 1_000_000);
    timeutil::chunks(t(0), t(far()), Chunk::Month)
        .iter()
        .map(|c| (ms(c.start).max(DAY), ms(c.end) - 1))
        .collect()
}

/// Calendar chunks of `[start, end)`; what `known` covers is kept, gaps between are filled.
fn spans(
    start: Time,
    end: Time,
    chunk: Chunk,
    known: &[timeutil::ChunkSpan],
) -> Vec<timeutil::ChunkSpan> {
    // there are no shards here; a week is what they usually are
    let chunk = if chunk == Chunk::Shard {
        Chunk::Week
    } else {
        chunk
    };
    let mut known: Vec<&timeutil::ChunkSpan> = known
        .iter()
        .filter(|k| k.start < end && k.end > start && k.start < k.end)
        .collect();
    known.sort_by_key(|k| k.start);
    let mut out: Vec<timeutil::ChunkSpan> = Vec::new();
    let mut at = start;
    let open = |from: Time, to: Time, out: &mut Vec<timeutil::ChunkSpan>| {
        for mut c in timeutil::chunks(from, to, chunk) {
            // the rest of a month that was begun before: 2026-12-16_150000
            if known.iter().any(|k| k.label == c.label) {
                c.label = format!(
                    "{}_{}",
                    c.start.format("%Y-%m-%d"),
                    c.start.format("%H%M%S")
                );
            }
            out.push(c);
        }
    };
    for k in known.clone() {
        if k.start > at {
            open(at, k.start, &mut out);
        }
        if k.end > at {
            out.push(k.clone());
            at = k.end;
        }
    }
    if at < end {
        open(at, end, &mut out);
    }
    out
}

/// Labels and values that all of these series have in common: with them, the target is asked for
/// as little as possible (it may hold much more under the same names).
pub fn common_labels<'a>(mut all: impl Iterator<Item = &'a Labels>) -> Labels {
    let mut both: BTreeSet<(String, String)> = match all.next() {
        Some(l) => l.iter().cloned().collect(),
        None => return Labels::new(),
    };
    for l in all {
        both.retain(|p| l.contains(p));
    }
    both.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_survive_the_native_format() {
        let s = Series {
            name: "°C_value".into(),
            labels: vec![
                ("db".into(), "ha".into()),
                ("odd".into(), "a\u{0}b\u{1}c\u{2}d".into()),
            ],
        };
        let b = s.to_native();
        assert_eq!(Series::from_native(&b).unwrap(), s);
        assert_eq!(&b[..10], "°C_value\u{1}".as_bytes());
        assert!(Series::from_native(b"abc").is_err());
        assert!(Series::from_native(b"abc\x01k\x01").is_err());
    }

    #[test]
    fn block_headers() {
        // zigzag varints: min 1, max 300, first value -1, 5 points
        let b = [2, 0xd8, 0x04, 1, 5, 0, 0, 0];
        assert_eq!(block_info(&b), Some((1, 300, 5)));
        assert_eq!(block_info(&[0x80]), None);
        assert_eq!(points_inside((0, 99, 100), 0, 200), 100);
        assert_eq!(points_inside((0, 99, 100), 50, 200), 50);
        assert_eq!(points_inside((0, 99, 100), 100, 200), 0);
        // one point at the very end of a week, the rest of the block in the next ones
        assert_eq!(points_inside((1000, 9_000_000, 3000), 0, 1000), 1);
    }

    #[test]
    fn quoted_names() {
        assert_eq!(quote("a\"b\\c"), r#""a\"b\\c""#);
        assert_eq!(quote("n\nl\t\u{0}\u{1}°"), r#""n\nl\t\x00\x01°""#);
    }

    #[test]
    fn a_selector_never_seen_before() {
        let strip = |s: String| s.split("i2vm_look!=\"").next().unwrap().to_owned();
        assert_eq!(strip(unseen_one(r#"{a="1"}"#)), r#"{a="1","#);
        assert_eq!(strip(unseen_one(r#"{a="1", } "#)), r#"{a="1","#);
        assert_eq!(strip(unseen_one("up")), "up{");
        assert_eq!(strip(unseen_one("{}")), "{");
        let many: BTreeSet<String> = (0..1000).map(|_| unseen_one("{}")).collect();
        assert_eq!(many.len(), 1000);
        assert!(unseen_one("up").ends_with("\"}"));
    }

    #[test]
    fn selectors() {
        let p = |s: &str| parse_selector(s).unwrap();
        assert_eq!(p(r#"{db="PV"}"#), [r#"db="PV""#]);
        assert_eq!(p(r#"PV_power{id="b",}"#), [r#"__name__="PV_power",id="b""#]);
        assert_eq!(p("PV_power"), [r#"__name__="PV_power""#]);
        assert_eq!(
            p(r#"{a="x or y" or b=~"c"}"#),
            [r#"a="x or y""#, r#"b=~"c""#]
        );
        assert_eq!(
            p(r#"m{a="1" or b="2"}"#),
            [r#"__name__="m",a="1""#, r#"__name__="m",b="2""#]
        );
        for bad in ["", "{}", r#"{a="b""#, r#"{a="b}"#] {
            assert!(parse_selector(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_second_run_adds_only_what_is_open() {
        let t = |s: &str| timeutil::parse_time(s).unwrap();
        let show = |v: &[timeutil::ChunkSpan]| -> Vec<String> {
            v.iter()
                .map(|c| {
                    format!(
                        "{} {}..{}",
                        c.label,
                        c.start.format("%dT%H"),
                        c.end.format("%dT%H")
                    )
                })
                .collect()
        };
        // 2026-12-07 is a Monday
        let (a, b) = (t("2026-12-07T00:00:00Z"), t("2026-12-16T15:00:00Z"));
        let first = spans(a, b, Chunk::Shard, &[]);
        assert_eq!(
            show(&first),
            ["2026-12-07 07T00..14T00", "2026-12-14 14T00..16T15"]
        );
        // the same again: nothing new
        assert_eq!(spans(a, b, Chunk::Shard, &first), first);
        // a week later
        let second = spans(a, t("2026-12-22T00:00:00Z"), Chunk::Shard, &first);
        assert_eq!(
            show(&second)[2..],
            ["2026-12-16 16T15..21T00", "2026-12-21 21T00..22T00"]
        );
        // earlier data as well
        let third = spans(t("2026-12-01T00:00:00Z"), b, Chunk::Shard, &first);
        assert_eq!(show(&third)[0], "2026-12-01 01T00..07T00");
        assert_eq!(third[1..], first);
    }

    #[test]
    fn flags() {
        let f = Flags::parse("-dedup.minScrapeInterval=\"30s\"\n-retentionPeriod=\"100y\"\n");
        assert_eq!(
            (f.dedup.as_deref(), f.retention_days()),
            (Some("30s"), Some(36500.0))
        );
        let f = Flags::parse("-retentionPeriod=\"3\"");
        assert_eq!((f.dedup.clone(), f.retention_days()), (None, Some(93.0)));
        assert_eq!(Flags::default().retention_days(), None);
    }

    #[test]
    fn steps_keep_the_order() {
        let names: Vec<String> = (0..500).map(|i| format!("m{i:04}")).collect();
        let s = steps(&names);
        assert!(s.len() <= STEPS && s.concat() == names);
        assert_eq!(steps(&names[..3]).len(), 3);
        assert!(steps(&[]).is_empty());
    }

    #[test]
    fn labels_in_common() {
        let l = |v: &[(&str, &str)]| -> Labels {
            v.iter()
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect()
        };
        let a = [
            l(&[("db", "PV"), ("id", "1")]),
            l(&[("db", "PV"), ("id", "2")]),
        ];
        assert_eq!(common_labels(a.iter()), l(&[("db", "PV")]));
        assert!(common_labels([].iter()).is_empty());
    }
}
