//! What is in a file? Told by its content, not by its name.
//!
//! InfluxDB renames a TSM file it cannot open to `….tsm.bad` and goes on without it. The file is
//! often intact (too little memory or a read error at that moment is enough), but its weeks are
//! missing from then on. Exports, single WAL segments or copies with other names are data, too.
//!
//! | content | used |
//! |---------|------|
//! | TSM file with any name | yes; blocks with a wrong checksum are left out, and those whose period the other files have already |
//! | WAL segment | yes, converted |
//! | line protocol (`influx_inspect export`, `influxd inspect export-lp`, any other) | yes, converted |
//! | CSV of `influx query --raw` / the InfluxDB 2.x UI (annotated CSV) | yes, converted |
//! | TSM file without its index (cut off at the end) | no: the names of the series are only there |
//! | shard archives, metadata, InfluxDB 3 (Parquet), … | named, not used |
//!
//! All may be compressed with gzip. Converted means: written to TSM files below `WORK_DIR`
//! (`tsmenc.rs`), then read again and compared with the original, series by series, with the code
//! of the check (`agg.rs`).

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::SystemTime;

use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use serde::Serialize;

use crate::cli::CompareArgs;
use crate::compare::LpAgg;
use crate::lineproto::{split_first, split_unescaped, unescape};
use crate::timeutil::{ns_to_time, rfc3339};
use crate::tsmdec::{self, BlockDecoder, Value};
use crate::tsmenc::{copy_blocks, Writer};
use crate::{agg, native, stop, tsm};

/// Kind of content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum What {
    Tsm,
    Wal,
    Lines,
    Csv,
    /// known, but nothing that can be imported (see [`Found::note`])
    Other,
}

/// A file that was looked at.
#[derive(Debug, Clone, Serialize)]
pub struct Found {
    #[serde(skip)]
    pub path: PathBuf,
    /// below the folder that was searched
    pub name: String,
    pub what: What,
    pub bytes: u64,
    #[serde(skip)]
    pub range: Option<(i64, i64)>,
    pub first: Option<String>,
    pub last: Option<String>,
    pub series: usize,
    /// TSM: blocks, damaged ones, ones the other files have already
    pub blocks: u64,
    pub damaged: u64,
    pub there: u64,
    /// will be imported
    pub used: bool,
    /// for the user: what it is, and why it is (not) used
    pub note: String,
}

/// Time ranges per key of the files that are imported anyway.
#[derive(Default)]
pub struct Covered(HashMap<Vec<u8>, Vec<(i64, i64)>>);

impl Covered {
    /// Add a TSM file.
    pub fn add(&mut self, path: &Path) -> Result<()> {
        tsm::read_index(path, |key, _, blocks| {
            let v = self.0.entry(key.to_vec()).or_default();
            v.extend(blocks.iter().map(|b| (b.min, b.max)));
            Ok(())
        })?;
        Ok(())
    }

    fn has(&self, key: &[u8], min: i64, max: i64) -> bool {
        self.0
            .get(key)
            .is_some_and(|v| v.iter().any(|(a, b)| *a <= max && *b >= min))
    }
}

// ---------------------------------------------------------------------------------------------
// recognising
// ---------------------------------------------------------------------------------------------

/// All files below `dir`, sorted; links to folders are not followed.
pub fn all_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    let mut entries: Vec<PathBuf> = rd.filter_map(|e| e.ok()).map(|e| e.path()).collect();
    entries.sort();
    for p in entries {
        if fs::symlink_metadata(&p).is_ok_and(|m| m.is_dir()) {
            all_files(&p, out);
        } else if p.is_file() {
            out.push(p);
        }
    }
}

/// Open a file, unpacked if it is gzip.
fn open(p: &Path) -> Result<Box<dyn BufRead>> {
    let mut f = File::open(p).with_context(|| format!("cannot open {}", p.display()))?;
    let mut magic = [0u8; 2];
    let n = f.read(&mut magic)?;
    f.seek(SeekFrom::Start(0))?;
    let rd = BufReader::with_capacity(1 << 18, f);
    Ok(if n == 2 && magic == [0x1f, 0x8b] {
        let gz = flate2::bufread::MultiGzDecoder::new(rd);
        Box::new(BufReader::with_capacity(1 << 18, gz))
    } else {
        Box::new(rd)
    })
}

fn is_gzip(p: &Path) -> bool {
    let mut b = [0u8; 2];
    File::open(p).is_ok_and(|mut f| f.read_exact(&mut b).is_ok()) && b == [0x1f, 0x8b]
}

/// The kind of content, from its first bytes. `None`: nothing i2vm knows.
pub fn sniff(p: &Path) -> Option<(What, &'static str)> {
    let mut head = Vec::new();
    open(p).ok()?.take(64 * 1024).read_to_end(&mut head).ok()?;
    let starts = |m: &[u8]| head.starts_with(m);
    if starts(&[0x16, 0xD1, 0x16, 0xD1]) {
        return Some((What::Tsm, "TSM file"));
    }
    if starts(&[0, 0, 0x15]) {
        return Some((What::Other, "list of deleted data (tombstone)"));
    }
    if head.get(16..20) == Some(&[0xED, 0xDA, 0x0C, 0xED]) {
        return Some((What::Other, "InfluxDB metadata (names of buckets, users)"));
    }
    if starts(b"SQLite format 3\0") {
        return Some((What::Other, "SQLite database"));
    }
    if starts(b"PAR1") {
        return Some((What::Other, "Parquet file (InfluxDB 3 is not supported)"));
    }
    if head.get(257..262) == Some(b"ustar") {
        return Some((
            What::Other,
            "archive (a shard of a backup? then the whole backup folder is needed)",
        ));
    }
    if starts(b"TSI1") || starts(b"TSL1") || starts(b"TSSI") {
        return Some((What::Other, "InfluxDB index (not needed)"));
    }
    if is_wal(&head) {
        return Some((What::Wal, "WAL segment"));
    }
    let text = match std::str::from_utf8(&head) {
        Ok(t) => t,
        // cut in the middle of a character
        Err(e) if head.len() - e.valid_up_to() < 4 => {
            std::str::from_utf8(&head[..e.valid_up_to()]).ok()?
        }
        Err(_) => return None,
    };
    let mut lines = text.lines().map(str::trim_end).filter(|l| !l.is_empty());
    if text.starts_with("#datatype,") || text.starts_with("#group,") {
        return Some((What::Csv, "annotated CSV of InfluxDB 2.x"));
    }
    if lines.next()?.starts_with("name,tags,time,") {
        return Some((
            What::Other,
            "CSV of the InfluxDB 1.x shell (does not say which numbers are integers; export with \
             influx_inspect export instead)",
        ));
    }
    // the first lines of data; the last one may be cut off
    let mut data = text.lines().filter(|l| !is_comment(l)).peekable();
    let (mut good, mut n) = (0, 0);
    while let Some(l) = data.next() {
        if n >= 20 || (data.peek().is_none() && n > 0) {
            break;
        }
        n += 1;
        good += usize::from(parse(l.as_bytes()).is_some());
    }
    (n > 0 && good == n).then_some((What::Lines, "line protocol"))
}

/// First entry of a WAL segment: type, length, snappy.
fn is_wal(head: &[u8]) -> bool {
    let (Some(&typ), Some(len)) = (head.first(), head.get(1..5)) else {
        return false;
    };
    let len = u32::from_be_bytes(len.try_into().unwrap()) as usize;
    if !(1..=3).contains(&typ) || len == 0 || len > 1 << 28 {
        return false;
    }
    match head.get(5..5 + len) {
        Some(b) => snap::raw::Decoder::new().decompress_vec(b).is_ok(),
        // longer than what was read: at least the length in front of the snappy data must fit
        None => snap::raw::decompress_len(&head[5..]).is_ok_and(|n| n >= len / 2 && n < len * 60),
    }
}

/// Lines `influx_inspect export` and people write around the data.
fn is_comment(l: &str) -> bool {
    let l = l.trim_start();
    l.is_empty() || l.starts_with('#') || l.starts_with("CREATE ") || l.starts_with("DROP ")
}

/// Cache of [`look`]: checking all blocks of a file means reading all of it.
type Key = (PathBuf, u64, Option<SystemTime>);
static LOOKED: Mutex<Option<HashMap<Key, Found>>> = Mutex::new(None);

/// Look at a file closely. `root`: for the shown name.
pub fn look(p: &Path, root: &Path) -> Option<Found> {
    let meta = fs::metadata(p).ok()?;
    let key = (p.to_path_buf(), meta.len(), meta.modified().ok());
    if let Ok(mut g) = LOOKED.lock() {
        if let Some(f) = g.get_or_insert_with(HashMap::new).get(&key) {
            return Some(f.clone());
        }
    }
    let (what, text) = sniff(p)?;
    let mut f = Found {
        path: p.to_path_buf(),
        name: p
            .strip_prefix(root)
            .ok()
            .filter(|n| !n.as_os_str().is_empty())
            .unwrap_or(Path::new(p.file_name()?))
            .to_string_lossy()
            .into_owned(),
        what,
        bytes: meta.len(),
        range: None,
        first: None,
        last: None,
        series: 0,
        blocks: 0,
        damaged: 0,
        there: 0,
        used: what != What::Other,
        note: text.into(),
    };
    let res = match what {
        What::Tsm if is_gzip(p) => {
            f.used = false;
            f.note = "compressed TSM file: unpack it first (gunzip)".into();
            Ok(())
        }
        What::Tsm => look_tsm(&mut f),
        What::Wal if is_gzip(p) => {
            f.used = false;
            f.note = "compressed WAL segment: unpack it first (gunzip)".into();
            Ok(())
        }
        What::Wal => File::open(p)
            .map_err(anyhow::Error::from)
            .and_then(native::wal_file_range)
            .map(|r| f.range = r),
        _ => Ok(()), // line protocol and CSV: only known after reading everything
    };
    if let Err(e) = res {
        f.used = false;
        f.note = format!("{text}, not readable: {e:#}");
    }
    let t = |ns: i64| rfc3339(ns_to_time(ns));
    (f.first, f.last) = (f.range.map(|r| t(r.0)), f.range.map(|r| t(r.1)));
    if let Ok(mut g) = LOOKED.lock() {
        g.get_or_insert_with(HashMap::new).insert(key, f.clone());
    }
    Some(f)
}

/// Index, checksum of every block, time range.
fn look_tsm(f: &mut Found) -> Result<()> {
    let mut file = File::open(&f.path)?;
    let mut buf = Vec::new();
    let mut keys = HashSet::new();
    let mut todo = Vec::new();
    let has_index = tsm::read_index(&f.path, |key, _, blocks| {
        keys.insert(key.to_vec());
        todo.extend_from_slice(blocks);
        Ok(())
    })
    .context("its index is missing or damaged, and only that has the names of the series")?;
    ensure!(has_index && !todo.is_empty(), "it is empty");
    todo.sort_by_key(|b| b.offset);
    for b in &todo {
        f.blocks += 1;
        if !block_ok(&mut file, b, &mut buf) {
            f.damaged += 1;
            continue;
        }
        f.range = Some(
            f.range
                .map_or((b.min, b.max), |(x, y)| (x.min(b.min), y.max(b.max))),
        );
    }
    f.series = keys.len();
    ensure!(f.damaged < f.blocks, "all of its blocks are damaged");
    if f.damaged > 0 {
        f.note = format!(
            "TSM file, {} of {} blocks are damaged and left out",
            f.damaged, f.blocks
        );
    } else {
        f.note = "TSM file, all blocks intact".into();
    }
    Ok(())
}

fn block_ok(file: &mut File, b: &tsm::BlockEntry, buf: &mut Vec<u8>) -> bool {
    if b.size < 5 || b.size > 1 << 28 {
        return false;
    }
    buf.resize(b.size as usize, 0);
    file.seek(SeekFrom::Start(b.offset)).is_ok()
        && file.read_exact(buf).is_ok()
        && crc32fast::hash(&buf[4..]).to_be_bytes() == buf[..4]
}

/// Files InfluxDB does not read below `dirs` (the folders of one bucket or retention policy),
/// compared with those it does read.
pub fn set_aside(dirs: &[PathBuf]) -> Vec<Found> {
    let mut out = Vec::new();
    for dir in dirs {
        let mut files = Vec::new();
        all_files(dir, &mut files);
        let (normal, odd): (Vec<PathBuf>, Vec<PathBuf>) = files
            .into_iter()
            .partition(|p| p.extension().is_some_and(|e| e == "tsm"));
        let odd = odd
            .iter()
            .filter(|p| matches!(sniff(p), Some((What::Tsm, _))))
            .filter_map(|p| look(p, dir));
        let mut odd: Vec<Found> = odd.collect();
        if odd.is_empty() {
            continue;
        }
        let mut covered = Covered::default();
        for p in &normal {
            // only files of the same time matter
            let near = tsm::file_range(p).ok().flatten().is_some_and(|r| {
                odd.iter()
                    .filter_map(|o| o.range)
                    .any(|(a, b)| r.min_ns <= b && r.max_ns >= a)
            });
            if near {
                let _ = covered.add(p);
            }
        }
        compare_with(&mut odd, &mut covered);
        out.append(&mut odd);
    }
    out
}

/// Mark what `covered` has already, and add what is used to it: of two copies, one is used.
pub fn compare_with(files: &mut [Found], covered: &mut Covered) {
    // Of several copies the first one is used. So the best ones go first: an intact one before a
    // damaged one (its lost blocks would count as there), and one that still has its deletions
    // before one without (the deleted points would come back).
    files.sort_by_cached_key(|f| {
        let deletions = crate::anysource::tombstone(&f.path).is_some();
        (f.damaged > 0, !deletions, f.path.clone())
    });
    for f in files.iter_mut().filter(|f| f.what == What::Tsm && f.used) {
        f.there = 0;
        let _ = tsm::read_index(&f.path, |key, _, blocks| {
            f.there += blocks
                .iter()
                .filter(|b| covered.has(key, b.min, b.max))
                .count() as u64;
            Ok(())
        });
        if f.there >= f.blocks {
            f.used = false;
            f.note = "TSM file, but other files have its data already".into();
            continue;
        }
        if f.there > 0 {
            f.note += &format!(
                "; {} of {} blocks are left out, because other files have data of the same time",
                f.there, f.blocks
            );
        }
        let _ = covered.add(&f.path);
    }
}

// ---------------------------------------------------------------------------------------------
// making TSM files of it
// ---------------------------------------------------------------------------------------------

/// The files to read for `f`, below `dir` if something had to be changed. `covered`: as it was
/// before `f` was added.
pub fn make_readable(
    f: &Found,
    dir: &Path,
    n: usize,
    covered: &mut Covered,
) -> Result<Vec<PathBuf>> {
    let stem = format!("found{n:04}");
    match f.what {
        What::Tsm if f.damaged == 0 && f.there == 0 => {
            covered.add(&f.path)?;
            Ok(vec![f.path.clone()])
        }
        What::Tsm => {
            let to = dir.join(format!("{stem}.tsm"));
            let (mut file, mut buf) = (File::open(&f.path)?, Vec::new());
            let (kept, _) = copy_blocks(&f.path, &to, &mut |key, b| {
                !covered.has(key, b.min, b.max) && block_ok(&mut file, b, &mut buf)
            })?;
            log!("{}: {kept} of {} blocks can be used", f.name, f.blocks);
            covered.add(&f.path)?;
            Ok(if kept > 0 { vec![to] } else { Vec::new() })
        }
        What::Wal | What::Lines | What::Csv => convert(f, dir, &stem),
        What::Other => Ok(Vec::new()),
    }
}

/// Takes one value: series and field as in a TSM key, value, nanoseconds.
type Emit<'a> = &'a mut dyn FnMut(&[u8], &[u8], &Value, i64) -> Result<()>;

/// Feed the content as line protocol, one field per line, with nanoseconds.
fn feed(f: &Found, emit: Emit) -> Result<u64> {
    let mut skipped = 0;
    match f.what {
        What::Wal => {
            let mut buf = Vec::new();
            native::stream_wal(
                File::open(&f.path)?,
                i64::MIN,
                i64::MAX,
                &mut buf,
                &mut |l| {
                    match parse(l.trim_ascii_end()) {
                        Some(p) => p.each(1, emit)?,
                        None => skipped += 1,
                    }
                    Ok(())
                },
            )?;
        }
        What::Csv => skipped = csv_points(open(&f.path)?, emit)?,
        _ => {
            let (mut rd, mut l, mut factor) = (open(&f.path)?, Vec::new(), None);
            loop {
                l.clear();
                if rd
                    .read_until(b'\n', &mut l)
                    .context("damaged or incomplete file")?
                    == 0
                {
                    break;
                }
                let line = l.trim_ascii_end();
                if line.is_empty() || std::str::from_utf8(line).is_ok_and(is_comment) {
                    continue;
                }
                match parse(line) {
                    Some(p) => {
                        // the precision is not in the file: the size of the first number tells
                        let k = *factor.get_or_insert_with(|| {
                            let k = precision(p.ts);
                            if k > 1 {
                                log!("{}: the timestamps are in {}", f.name, unit(k));
                            }
                            k
                        });
                        p.each(k, emit)?;
                    }
                    None => skipped += 1,
                }
            }
        }
    }
    Ok(skipped)
}

/// What a timestamp has to be multiplied with to be nanoseconds, by its size (1973 to 5138).
fn precision(ts: i64) -> i64 {
    match ts.unsigned_abs() {
        0..=99_999_999_999 => 1_000_000_000,
        100_000_000_000..=99_999_999_999_999 => 1_000_000,
        100_000_000_000_000..=99_999_999_999_999_999 => 1_000,
        _ => 1,
    }
}

fn unit(factor: i64) -> &'static str {
    match factor {
        1_000_000_000 => "seconds",
        1_000_000 => "milliseconds",
        1_000 => "microseconds",
        _ => "nanoseconds",
    }
}

fn convert(f: &Found, dir: &Path, stem: &str) -> Result<Vec<PathBuf>> {
    log!("{}: {} - converting", f.name, f.note);
    // the settings of the check do not matter, only that both sides use the same
    #[derive(Parser)]
    struct Plain {
        #[command(flatten)]
        c: CompareArgs,
    }
    let mut cmp = Plain::parse_from(["i2vm"]).c;
    cmp.map = None;
    let mut w = Writer::new(dir, stem);
    let mut before = LpAgg::new(&cmp, None, i64::MIN / 2, i64::MAX / 2);
    let (mut key, mut line, mut n) = (Vec::new(), Vec::new(), 0u64);
    let skipped = feed(f, &mut |series, field, v, ts| {
        n += 1;
        if n % 4096 == 0 {
            stop::check()?;
            if n % (1 << 22) == 0 {
                crate::status::set_activity(&format!("converting {} · {n} points", f.name));
            }
        }
        key.clear();
        key.extend_from_slice(series);
        key.extend_from_slice(b"#!~#");
        key.extend_from_slice(field);
        line.clear();
        tsmdec::write_line(&mut line, series, field, v, ts);
        before.add(&line);
        w.add(&key, ts, v.clone())
    })
    .with_context(|| format!("reading {}", f.path.display()))?;
    let points = w.points;
    let files = w.finish()?;

    // read again and compare every series
    let mut after = LpAgg::new(&cmp, None, i64::MIN / 2, i64::MAX / 2);
    let mut dec = BlockDecoder::default();
    for p in &files {
        let (mut file, mut buf) = (File::open(p)?, Vec::new());
        tsm::read_index(p, |key, _, blocks| {
            let (series, field) = tsmdec::split_key(key);
            for b in blocks {
                stop::check()?;
                ensure!(block_ok(&mut file, b, &mut buf), "damaged block");
                dec.decode(&buf, |t, v| {
                    line.clear();
                    tsmdec::write_line(&mut line, series, field, &v, t);
                    after.add(&line);
                    Ok(())
                })?;
            }
            Ok(())
        })?;
    }
    for k in before.aggs.keys().chain(after.aggs.keys()) {
        let v = agg::verdict(&cmp, before.aggs.get(k), after.aggs.get(k));
        ensure!(
            v.status == "OK",
            "the converted copy differs ({}): {k}",
            v.status
        );
    }
    log!(
        "{}: {points} points in {} series converted and compared{}",
        f.name,
        before.aggs.len(),
        if skipped > 0 {
            format!("; {skipped} lines were not readable")
        } else {
            String::new()
        }
    );
    if skipped > 0 {
        crate::status::warn(&format!("{}: {skipped} lines were not readable", f.name));
    }
    Ok(files)
}

// ---------------------------------------------------------------------------------------------
// line protocol and CSV
// ---------------------------------------------------------------------------------------------

/// A line with exact values (`lineproto::Line` has numbers only).
#[derive(Debug)]
struct Point {
    /// measurement and tags, escaped, tags sorted - as in a TSM key
    series: Vec<u8>,
    fields: Vec<(Vec<u8>, Value)>,
    ts: i64,
}

impl Point {
    fn each(&self, factor: i64, emit: Emit) -> Result<()> {
        let ts = self
            .ts
            .checked_mul(factor)
            .context("timestamp out of range")?;
        for (f, v) in &self.fields {
            emit(&self.series, f, v, ts)?;
        }
        Ok(())
    }
}

/// `None`: not line protocol, or without a timestamp.
fn parse(line: &[u8]) -> Option<Point> {
    let line = std::str::from_utf8(line).ok()?;
    let mut parts = split_unescaped(line, ' ', true)
        .into_iter()
        .filter(|p| !p.is_empty());
    let (head, body, ts) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let ts = ts.parse().ok()?;
    let mut head = split_unescaped(&head, ',', false);
    let mut series = head.remove(0);
    head.retain(|t| split_first(t, '=', false).is_some_and(|(_, v)| !v.is_empty()));
    head.sort();
    for t in head {
        series.push(',');
        series += &t;
    }
    let mut fields = Vec::new();
    for f in split_unescaped(&body, ',', true) {
        let (k, v) = split_first(&f, '=', true)?;
        fields.push((unescape(&k).into_bytes(), value(&v)?));
    }
    Some(Point {
        series: series.into_bytes(),
        fields,
        ts,
    })
}

fn value(v: &str) -> Option<Value> {
    if let Some(s) = v.strip_prefix('"') {
        // only \" and \\ are escapes in a text
        let s = s.strip_suffix('"')?;
        let (mut out, mut it) = (String::new(), s.chars().peekable());
        while let Some(c) = it.next() {
            match (c, it.peek()) {
                ('\\', Some('"' | '\\')) => out.extend(it.next()),
                _ => out.push(c),
            }
        }
        return Some(Value::Str(out.into_bytes()));
    }
    match v {
        "t" | "T" | "true" | "True" | "TRUE" => return Some(Value::Bool(true)),
        "f" | "F" | "false" | "False" | "FALSE" => return Some(Value::Bool(false)),
        _ => {}
    }
    if let Some(n) = v.strip_suffix('i') {
        return n.parse().ok().map(Value::Int);
    }
    if let Some(n) = v.strip_suffix('u') {
        return n.parse().ok().map(Value::Uint);
    }
    let f: f64 = v.parse().ok()?;
    f.is_finite().then_some(Value::Float(f))
}

/// Annotated CSV (`#datatype` row): one point per row, tables one after the other. Returns the
/// number of rows that could not be used.
fn csv_points(rd: Box<dyn BufRead>, emit: Emit) -> Result<u64> {
    let mut rows = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(rd);
    let (mut types, mut head): (Vec<String>, Option<Vec<String>>) = (Vec::new(), None);
    let (mut skipped, mut any) = (0, false);
    let esc = |s: &str| {
        let mut o = Vec::new();
        for &c in s.as_bytes() {
            if matches!(c, b',' | b' ' | b'=') {
                o.push(b'\\');
            }
            o.push(c);
        }
        o
    };
    for r in rows.records() {
        let r = r.context("not a valid CSV")?;
        let first = r.get(0).unwrap_or("");
        if first.starts_with('#') {
            if first == "#datatype" {
                types = r.iter().map(str::to_owned).collect();
            }
            head = None; // a new table: its header follows
            continue;
        }
        let Some(h) = &head else {
            let h: Vec<String> = r.iter().map(str::to_owned).collect();
            for c in ["_time", "_value", "_field", "_measurement"] {
                if !h.iter().any(|x| x == c) {
                    bail!("the CSV has no column {c} (a pivoted or aggregated query cannot be imported)");
                }
            }
            head = Some(h);
            continue;
        };
        let col = |n: &str| {
            h.iter()
                .position(|x| x == n)
                .and_then(|i| Some((i, r.get(i)?)))
        };
        let mut tags: Vec<(Vec<u8>, Vec<u8>)> = h
            .iter()
            .zip(r.iter())
            .filter(|(k, v)| {
                let own = [
                    "",
                    "result",
                    "table",
                    "_start",
                    "_stop",
                    "_time",
                    "_value",
                    "_field",
                    "_measurement",
                ];
                !own.contains(&k.as_str()) && !v.is_empty()
            })
            .map(|(k, v)| (esc(k), esc(v)))
            .collect();
        tags.sort();
        let point = (|| {
            let ts = chrono::DateTime::parse_from_rfc3339(col("_time")?.1).ok()?;
            let (i, v) = col("_value")?;
            let v = match types.get(i).map(String::as_str)? {
                "double" => v
                    .parse()
                    .ok()
                    .filter(|f: &f64| f.is_finite())
                    .map(Value::Float),
                "long" => v.parse().ok().map(Value::Int),
                "unsignedLong" => v.parse().ok().map(Value::Uint),
                "boolean" => v.parse().ok().map(Value::Bool),
                "string" => Some(Value::Str(v.as_bytes().to_vec())),
                _ => None,
            }?;
            Some((
                ts.timestamp_nanos_opt()?,
                v,
                col("_measurement")?.1,
                col("_field")?.1,
            ))
        })();
        let Some((ts, v, m, field)) = point else {
            skipped += 1;
            continue;
        };
        any = true;
        let mut series = esc(m);
        for (k, v) in tags {
            series.push(b',');
            series.extend(k);
            series.push(b'=');
            series.extend(v);
        }
        emit(&series, field.as_bytes(), &v, ts)?;
    }
    ensure!(any, "no points in the CSV");
    Ok(skipped)
}
