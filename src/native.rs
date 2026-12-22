//! Native reader for an InfluxDB 2.x bucket: TSM files + tombstones + WAL -> line protocol.
//!
//! Output semantics mirror `influxd inspect export-lp` exactly, so the two can be compared
//! line by line (CI does that):
//!
//! | source        | what is emitted                                                          |
//! |---------------|--------------------------------------------------------------------------|
//! | TSM files     | every point in the window, minus ranges deleted by the file's tombstones |
//! | WAL segments  | every written point in the window (delete entries are ignored, like export-lp) |
//!
//! Files are read one after the other; points that exist in several files (before InfluxDB
//! compacted them) are emitted once per file, exactly like export-lp. With
//! `-dedup.minScrapeInterval` VictoriaMetrics then keeps one of them.
//!
//! Layout of a bucket on disk (InfluxDB 2.x uses the 1.x storage engine, bucket = "database"):
//!
//! ```text
//! engine/data/<bucket-id>/<retention-policy>/<shard-id>/*.tsm  (+ *.tombstone next to them)
//! engine/wal/<bucket-id>/<retention-policy>/<shard-id>/_00001.wal ...
//! ```

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use anyhow::{bail, ensure, Context, Result};
use flate2::read::MultiGzDecoder;

use crate::cli::CompareArgs;
use crate::compare::metric_name;
use crate::lineproto;
use crate::location::Location;
use crate::mapping::{Decision, Mapping};
use crate::tsm::{self, BlockEntry};
use crate::tsmdec::{self, BlockDecoder, Value};

/// A bucket opened for native reading.
///
/// InfluxDB may still be running and compacting while we read: files are replaced (new file
/// written, old one deleted) and WAL segments are removed after a snapshot. So the file list
/// is taken again before every chunk, and all files a chunk needs are opened immediately - on
/// Linux an open file stays readable even if InfluxDB deletes it afterwards. The time range of
/// each TSM file is read once and cached by path, size and modification time.
pub struct Bucket {
    loc: Location,
    /// path -> (size, mtime, time range or None for an empty file)
    ranges: Mutex<HashMap<PathBuf, CachedRange>>,
    counts: Mutex<(usize, usize)>,
    /// TSM block bytes read so far (for progress and the summary)
    read_bytes: AtomicU64,
    /// path -> (size, time range) of the WAL segments
    wal_ranges: Mutex<HashMap<PathBuf, WalRange>>,
    /// what the user chose (`None` = everything), see [`Bucket::choose`]
    chosen: Option<Chosen>,
}

struct Chosen {
    cmp: CompareArgs,
    map: Arc<Mapping>,
    /// share of the block bytes that are read, per file
    shares: HashMap<PathBuf, f64>,
}

impl Chosen {
    fn wants(&self, key: &[u8]) -> bool {
        let (series, field) = tsmdec::split_key(key);
        self.map.of_key(&self.cmp, series, field) != Decision::Exclude
    }
}

/// One metric name of a bucket (see [`Bucket::inventory`]).
#[derive(Debug, Clone)]
pub struct Metric {
    /// as VictoriaMetrics would call it
    pub name: String,
    pub measurement: String,
    pub field: String,
    /// text values
    pub text: bool,
    pub bytes: u64,
    /// the labels of each series
    pub series: Vec<Vec<(String, String)>>,
}

/// Cached per TSM file: size, modification time, time range (None = empty file).
type CachedRange = (u64, SystemTime, Option<(i64, i64)>);

type WalRange = (u64, Option<(i64, i64)>);

/// Current TSM files (with time range) and WAL segments.
type Listing = (Vec<(PathBuf, Option<(i64, i64)>)>, Vec<PathBuf>);

/// The files of one chunk, already opened.
struct Opened {
    /// (path, handle for the index, handle for the blocks, tombstones)
    tsm: Vec<(PathBuf, File, File, Tombstones)>,
    wal: Vec<(PathBuf, File)>,
}

/// Sorted subdirectories of `dir` (numeric names sort numerically).
fn subdirs(dir: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
                .map(|e| e.path())
                .collect()
        })
        .unwrap_or_default();
    v.sort_by_key(|p| {
        let name = p
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        (name.parse::<u64>().unwrap_or(u64::MAX), name)
    });
    v
}

/// Sorted files with the given extension in `dir`.
fn files_with_ext(dir: &Path, ext: &str) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|x| x == ext))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

impl Bucket {
    /// Open a bucket (2.x) or database/retention policy (1.x) and read each TSM file's time
    /// range once.
    pub fn open(loc: &Location) -> Result<Bucket> {
        let data = loc.data_dir();
        ensure!(
            data.is_dir(),
            "{} not found (run `i2vm inspect` to list what is there)",
            data.display()
        );
        let b = Bucket {
            loc: loc.clone(),
            ranges: Mutex::new(HashMap::new()),
            counts: Mutex::new((0, 0)),
            read_bytes: AtomicU64::new(0),
            wal_ranges: Mutex::new(HashMap::new()),
            chosen: None,
        };
        b.list()?; // fills the range cache and the counts
        Ok(b)
    }

    /// Leave out what `cmp.map` excludes: its blocks are not even read. (Lines from the WAL may
    /// still contain it, so whoever reads the lines has to look, too.)
    pub fn choose(&mut self, cmp: &CompareArgs) -> Result<()> {
        let Some(map) = cmp.map.clone().filter(|m| !m.rules.exclude.is_empty()) else {
            return Ok(());
        };
        let mut c = Chosen {
            cmp: cmp.clone(),
            map,
            shares: HashMap::new(),
        };
        // for the size estimates (progress, ETA)
        for (path, _) in self.list()?.0 {
            let (mut wanted, mut all) = (0u64, 0u64);
            tsm::read_index(&path, |key, _, blocks| {
                let n: u64 = blocks.iter().map(|b| b.size as u64).sum();
                all += n;
                if c.wants(key) {
                    wanted += n;
                }
                Ok(())
            })?;
            c.shares.insert(path, wanted as f64 / all.max(1) as f64);
        }
        self.chosen = Some(c);
        Ok(())
    }

    /// Everything in the TSM files by name in VictoriaMetrics: series, fields and size. For
    /// choosing in the page.
    pub fn inventory(&self, cmp: &CompareArgs) -> Result<Vec<Metric>> {
        let mut found: std::collections::BTreeMap<String, Metric> = Default::default();
        let mut keys: HashMap<Vec<u8>, String> = HashMap::new();
        for (path, _) in self.list()?.0 {
            tsm::read_index(&path, |key, typ, blocks| {
                if !keys.contains_key(key) {
                    let (series, field) = tsmdec::split_key(key);
                    let mut line = Vec::new();
                    tsmdec::write_line(&mut line, series, field, &tsmdec::Value::Bool(true), 0);
                    let Some(p) = lineproto::parse_line(&String::from_utf8_lossy(&line)) else {
                        return Ok(());
                    };
                    let Some((field, _)) = p.fields.first() else {
                        return Ok(());
                    };
                    let name = metric_name(cmp, &p.measurement, field, 1);
                    let m = found.entry(name.clone()).or_insert_with(|| Metric {
                        name: name.clone(),
                        measurement: p.measurement.clone(),
                        field: field.clone(),
                        text: typ == 3,
                        bytes: 0,
                        series: Vec::new(),
                    });
                    m.series.push(p.tags);
                    keys.insert(key.to_vec(), name);
                }
                if let Some(m) = keys.get(key).and_then(|n| found.get_mut(n)) {
                    m.bytes += blocks.iter().map(|b| b.size as u64).sum::<u64>();
                }
                Ok(())
            })?;
        }
        Ok(found.into_values().collect())
    }

    /// Retention-policy folders to read below `dir`: the chosen one (1.x) or all (2.x).
    fn rp_dirs(&self, dir: &Path) -> Vec<PathBuf> {
        match &self.loc.rp {
            Some(rp) => vec![dir.join(rp)]
                .into_iter()
                .filter(|p| p.is_dir())
                .collect(),
            None => subdirs(dir),
        }
    }

    /// Current TSM files (with time range) and WAL segments.
    fn list(&self) -> Result<Listing> {
        let mut tsm = Vec::new();
        let mut ranges = self.ranges.lock().unwrap();
        for rp in self.rp_dirs(&self.loc.data_dir()) {
            for shard in subdirs(&rp) {
                for path in files_with_ext(&shard, "tsm") {
                    let Ok(meta) = fs::metadata(&path) else {
                        continue;
                    }; // just removed by a compaction
                    let (len, mtime) = (
                        meta.len(),
                        meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                    );
                    let cached = ranges
                        .get(&path)
                        .filter(|(l, m, _)| *l == len && *m == mtime)
                        .map(|c| c.2);
                    let range = match cached {
                        Some(r) => r,
                        None => match tsm::file_range(&path) {
                            Ok(r) => {
                                let r = r.map(|r| (r.min_ns, r.max_ns));
                                ranges.insert(path.clone(), (len, mtime, r));
                                r
                            }
                            Err(_) if !path.exists() => continue, // removed while reading
                            Err(e) => bail!("cannot read {}: {e:#}", path.display()),
                        },
                    };
                    tsm.push((path, range));
                }
            }
        }
        let mut wal = Vec::new();
        for rp in self.rp_dirs(&self.loc.wal_dir()) {
            for shard in subdirs(&rp) {
                wal.extend(files_with_ext(&shard, "wal"));
            }
        }
        *self.counts.lock().unwrap() = (tsm.len(), wal.len());
        Ok((tsm, wal))
    }

    /// Open every file the window `[lo, hi]` needs. Retries if InfluxDB removes a file between
    /// listing and opening (compaction, WAL snapshot).
    fn open_window(&self, lo: i64, hi: i64) -> Result<Opened> {
        'retry: for _ in 0..10 {
            self.loc.sync()?;
            let (tsm, wal) = self.list()?;
            let mut opened = Opened {
                tsm: Vec::new(),
                wal: Vec::new(),
            };
            for (path, range) in tsm {
                let Some((min, max)) = range else { continue };
                if max < lo || min > hi {
                    continue;
                }
                let (Ok(a), Ok(b)) = (File::open(&path), File::open(&path)) else {
                    continue 'retry;
                };
                let tomb = read_tombstones(&path.with_extension("tombstone"))?;
                opened.tsm.push((path, a, b, tomb));
            }
            for path in wal {
                match File::open(&path) {
                    Ok(f) => opened.wal.push((path, f)),
                    Err(_) => continue 'retry,
                }
            }
            if self.loc.sync()? {
                continue 'retry; // the links were older than the folder
            }
            return Ok(opened);
        }
        bail!("files keep changing while reading - stop InfluxDB for the migration")
    }

    /// Oldest point of every shard that has TSM files (ns), with the shard id (folder name):
    /// the boundaries of `CHUNK=shard`.
    pub fn shard_starts(&self) -> Result<Vec<(i64, String)>> {
        let (tsm, _) = self.list()?;
        let mut by_shard: HashMap<PathBuf, i64> = HashMap::new();
        for (path, range) in tsm {
            if let (Some(dir), Some((min, _))) = (path.parent(), range) {
                let e = by_shard.entry(dir.to_path_buf()).or_insert(min);
                *e = (*e).min(min);
            }
        }
        let mut v: Vec<(i64, String)> = by_shard
            .into_iter()
            .map(|(dir, min)| {
                (
                    min,
                    dir.file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                )
            })
            .collect();
        v.sort();
        Ok(v)
    }

    /// Overall time range of the TSM files (ns), from the cached index ranges.
    pub fn time_range(&self) -> Option<(i64, i64)> {
        let ranges = self.ranges.lock().unwrap();
        ranges
            .values()
            .filter_map(|(_, _, r)| *r)
            .fold(None, |acc, (a, b)| match acc {
                None => Some((a, b)),
                Some((x, y)) => Some((x.min(a), y.max(b))),
            })
    }

    /// TSM block bytes read so far.
    pub fn read_bytes(&self) -> u64 {
        self.read_bytes.load(Ordering::Relaxed)
    }

    /// Estimated TSM bytes holding `[lo, hi]`: each file's size times the share of its time
    /// range that overlaps the window. Good enough for an ETA and the summary, not exact.
    pub fn estimate_bytes(&self, lo: i64, hi: i64) -> u64 {
        let ranges = self.ranges.lock().unwrap();
        let mut total = 0f64;
        for (path, (len, _, range)) in ranges.iter() {
            let Some((min, max)) = range else { continue };
            if *max < lo || *min > hi {
                continue;
            }
            let span = (*max as f64 - *min as f64).max(1.0);
            let overlap = (hi.min(*max) as f64 - lo.max(*min) as f64).max(0.0) + 1.0;
            let share = self.chosen.as_ref().and_then(|c| c.shares.get(path));
            total += *len as f64 * (overlap / span).min(1.0) * share.unwrap_or(&1.0);
        }
        total as u64
    }

    /// Seconds since the newest WAL segment was modified, if there is one. Recent writes
    /// mean InfluxDB is still running (and may compact files while we read).
    pub fn wal_age_secs(&self) -> Option<u64> {
        let (_, wal) = self.list().ok()?;
        wal.iter()
            .filter_map(|p| fs::metadata(p).ok()?.modified().ok())
            .max()
            .and_then(|t| t.elapsed().ok())
            .map(|d| d.as_secs())
    }

    /// Number of TSM / WAL files at the last listing (for the log).
    pub fn counts(&self) -> (usize, usize) {
        *self.counts.lock().unwrap()
    }

    /// The last point in `[lo, hi]`, WAL included (ns). From the time ranges of the files, so it
    /// may be later than the last point really is (deleted points, a file that goes beyond
    /// `hi`), but never earlier.
    pub fn last_point(&self, lo: i64, hi: i64) -> Result<Option<i64>> {
        let (tsm, wal) = self.list()?;
        let mut ranges: Vec<(i64, i64)> = tsm.iter().filter_map(|(_, r)| *r).collect();
        for path in wal {
            ranges.extend(self.wal_range(&path)?);
        }
        let inside = ranges.iter().filter(|(a, b)| *b >= lo && *a <= hi);
        Ok(inside.map(|(_, b)| *b.min(&hi)).max())
    }

    /// Time range of a WAL segment; read once per size.
    fn wal_range(&self, path: &Path) -> Result<Option<(i64, i64)>> {
        let len = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        let mut known = self.wal_ranges.lock().unwrap();
        if let Some((l, r)) = known.get(path) {
            if *l == len {
                return Ok(*r);
            }
        }
        let Ok(f) = File::open(path) else {
            return Ok(None); // written to a TSM file meanwhile
        };
        let r = wal_file_range(f).with_context(|| format!("reading {}", path.display()))?;
        known.insert(path.to_path_buf(), (len, r));
        Ok(r)
    }

    /// One line per series and field with data in `[lo, hi]` (value 0, timestamp 1 ms), from the
    /// index of the TSM files alone: which series a chunk has, not their points. What is only in
    /// the WAL so far is left out.
    pub fn sample_lines(
        &self,
        lo: i64,
        hi: i64,
        emit: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut seen: std::collections::HashSet<Vec<u8>> = Default::default();
        let mut line = Vec::new();
        for (path, _, idx, _) in self.open_window(lo, hi)?.tsm {
            tsm::read_index_from(idx, |key, typ, blocks| {
                let inside = blocks.iter().any(|b| b.max >= lo && b.min <= hi);
                if inside && !seen.contains(key) {
                    seen.insert(key.to_vec());
                    let (series, field) = tsmdec::split_key(key);
                    // block type 3: strings (they may be left out, see STRING_FIELDS)
                    let v = match typ {
                        3 => tsmdec::Value::Str(Vec::new()),
                        _ => tsmdec::Value::Float(0.0),
                    };
                    line.clear();
                    tsmdec::write_line(&mut line, series, field, &v, 1_000_000);
                    emit(&line)?;
                }
                Ok(())
            })
            .with_context(|| format!("cannot read {}", path.display()))?;
        }
        Ok(())
    }

    /// Stream every point with `lo <= ts <= hi` (ns) as one line-protocol line to `emit`.
    /// Returns the number of lines.
    pub fn stream(
        &self,
        lo: i64,
        hi: i64,
        emit: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<u64> {
        self.stream_impl(lo, hi, emit, true)
    }

    /// Like [`Bucket::stream`], but not counted in [`Bucket::read_bytes`] (used by a check that
    /// runs in parallel to the import, so the import progress stays accurate).
    pub fn stream_uncounted(
        &self,
        lo: i64,
        hi: i64,
        emit: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<u64> {
        self.stream_impl(lo, hi, emit, false)
    }

    fn stream_impl(
        &self,
        lo: i64,
        hi: i64,
        emit: &mut dyn FnMut(&[u8]) -> Result<()>,
        count: bool,
    ) -> Result<u64> {
        let opened = self.open_window(lo, hi)?;
        let mut n = 0u64;
        let mut dec = BlockDecoder::default();
        let mut line = Vec::with_capacity(256);
        for (path, idx, blocks, tomb) in opened.tsm {
            n += stream_tsm(
                idx,
                blocks,
                self.loc.read_ahead,
                &tomb,
                self.chosen.as_ref(),
                lo,
                hi,
                count.then_some(&self.read_bytes),
                &mut dec,
                &mut line,
                emit,
            )
            .with_context(|| format!("reading {}", path.display()))?;
        }
        for (path, f) in opened.wal {
            n += stream_wal(f, lo, hi, &mut line, emit)
                .with_context(|| format!("reading {}", path.display()))?;
        }
        Ok(n)
    }
}

// =============================================================================================
// read-ahead hints
// =============================================================================================

/// What the kernel is told about a file.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Advice {
    /// read front to back: larger kernel read-ahead for this handle
    Sequential,
    /// these bytes are needed soon: start reading them in the background
    WillNeed,
}

/// `posix_fadvise` (Linux; a no-op elsewhere). Only a hint: errors are ignored.
/// `len` 0 = to the end of the file.
fn fadvise(f: &File, offset: u64, len: u64, advice: Advice) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        let a = match advice {
            Advice::Sequential => libc::POSIX_FADV_SEQUENTIAL,
            Advice::WillNeed => libc::POSIX_FADV_WILLNEED,
        };
        // SAFETY: plain syscall on a valid open fd; it neither reads nor writes our memory
        unsafe {
            libc::posix_fadvise(f.as_raw_fd(), offset as libc::off_t, len as libc::off_t, a);
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (f, offset, len, advice);
}

/// Gaps up to this size between needed blocks are read along (one larger read is cheaper
/// than two small ones, especially on SD cards).
const READ_AHEAD_MERGE_GAP: u64 = 64 * 1024;

/// Keeps the kernel `window` bytes ahead of the decoder.
///
/// The SD card's own read-ahead (often 128 KiB) only helps a strictly sequential reader; the
/// decoder reads exactly the blocks a chunk needs, which can skip parts of a file (other
/// months, deleted keys). Here the needed byte ranges are known from the index, so the kernel
/// is told precisely what comes next: it reads those ranges in the background while the
/// decoder works on the current block. Ranges are only requested when less than half the
/// window is left, so there are few syscalls; RAM use is the window per reader (the page
/// cache can drop these pages again at any time).
pub(crate) struct ReadAhead {
    /// needed byte ranges (offset, len) in read order, small gaps merged
    ranges: Vec<(u64, u64)>,
    /// next range to hint
    next: usize,
    /// bytes hinted so far / bytes read so far
    hinted: u64,
    read: u64,
    window: u64,
}

impl ReadAhead {
    fn new(needed: &[(Vec<u8>, Vec<BlockEntry>)], window: u64) -> ReadAhead {
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        if window > 0 {
            for b in needed.iter().flat_map(|(_, bl)| bl.iter()) {
                match ranges.last_mut() {
                    // continues the previous range (gap small and forward)
                    Some((off, len))
                        if b.offset >= *off + *len
                            && b.offset - (*off + *len) <= READ_AHEAD_MERGE_GAP =>
                    {
                        *len = b.offset + b.size as u64 - *off;
                    }
                    _ => ranges.push((b.offset, b.size as u64)),
                }
            }
        }
        ReadAhead {
            ranges,
            next: 0,
            hinted: 0,
            read: 0,
            window,
        }
    }

    /// Call before reading a block of `size` bytes.
    fn before_read(&mut self, f: &File, size: u64) {
        self.read += size;
        if self.window == 0 || self.next >= self.ranges.len() {
            return;
        }
        // refill when less than half a window is hinted ahead of the read position
        if self.hinted >= self.read + self.window / 2 {
            return;
        }
        while self.next < self.ranges.len() && self.hinted < self.read + self.window {
            let (off, len) = self.ranges[self.next];
            fadvise(f, off, len, Advice::WillNeed);
            self.hinted += len;
            self.next += 1;
        }
    }
}

// =============================================================================================
// TSM files
// =============================================================================================

/// Deleted time ranges per TSM key.
type Tombstones = HashMap<Vec<u8>, Vec<(i64, i64)>>;

fn is_deleted(ts: &Option<&Vec<(i64, i64)>>, t: i64) -> bool {
    ts.is_some_and(|r| r.iter().any(|(a, b)| *a <= t && t <= *b))
}

#[allow(clippy::too_many_arguments)]
fn stream_tsm(
    idx: File,
    mut file: File,
    read_ahead: u64,
    tombstones: &Tombstones,
    chosen: Option<&Chosen>,
    lo: i64,
    hi: i64,
    read_bytes: Option<&AtomicU64>,
    dec: &mut BlockDecoder,
    line: &mut Vec<u8>,
    emit: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<u64> {
    // 1. the index: which blocks of which keys the chunk needs (read sequentially; only the
    //    needed entries are kept, so memory is a small part of the index)
    fadvise(&idx, 0, 0, Advice::Sequential);
    let mut needed: Vec<(Vec<u8>, Vec<BlockEntry>)> = Vec::new();
    tsm::read_index_from(idx, |key, _typ, blocks: &[BlockEntry]| {
        let deleted = tombstones.get(key);
        // a key deleted completely (MinInt64..MaxInt64) is skipped without reading any block
        if deleted.is_some_and(|r| r.iter().any(|(a, b)| *a == i64::MIN && *b == i64::MAX)) {
            return Ok(());
        }
        let bl: Vec<BlockEntry> = blocks
            .iter()
            .filter(|b| b.max >= lo && b.min <= hi)
            .copied()
            .collect();
        if !bl.is_empty() && chosen.map_or(true, |c| c.wants(key)) {
            needed.push((key.to_vec(), bl));
        }
        Ok(())
    })?;

    // 2. the blocks, in index order (= file order, and the same line order as before, which
    //    the exact resume relies on), with read-ahead hints a window ahead
    let mut ra = ReadAhead::new(&needed, read_ahead);
    let mut block = Vec::new();
    let mut n = 0u64;
    for (key, blocks) in &needed {
        let deleted = tombstones.get(key.as_slice());
        let (series, field) = tsmdec::split_key(key);
        for b in blocks {
            ra.before_read(&file, b.size as u64);
            block.resize(b.size as usize, 0);
            file.seek(SeekFrom::Start(b.offset))?;
            file.read_exact(&mut block).context("block truncated")?;
            if let Some(c) = read_bytes {
                c.fetch_add(b.size as u64, Ordering::Relaxed);
            }
            dec.decode(&block, |t, v| {
                if t >= lo && t <= hi && !is_deleted(&deleted, t) {
                    line.clear();
                    tsmdec::write_line(line, series, field, &v, t);
                    emit(line)?;
                    n += 1;
                }
                Ok(())
            })?;
        }
    }
    Ok(n)
}

/// Read a `.tombstone` file (all four on-disk versions). Missing file = no deletions.
///
/// | version | layout                                                                    |
/// |---------|---------------------------------------------------------------------------|
/// | v1      | text, one key per line, the whole key is deleted                          |
/// | v2      | `0x00001502`, then entries                                                |
/// | v3      | `0x00001503`, then one gzip stream of entries                             |
/// | v4      | `0x00001504`, then one or more appended gzip streams of entries           |
///
/// Entry: key length (u32 BE), key, min (i64 BE), max (i64 BE).
fn read_tombstones(path: &Path) -> Result<Tombstones> {
    let mut out: Tombstones = HashMap::new();
    let Ok(raw) = fs::read(path) else {
        return Ok(out);
    };
    if raw.is_empty() {
        return Ok(out);
    }
    let header = raw
        .get(..4)
        .map(|h| u32::from_be_bytes(h.try_into().unwrap()));
    let entries: Vec<u8> = match header {
        Some(0x1502) => raw[4..].to_vec(),
        Some(0x1503) | Some(0x1504) => {
            let mut v = Vec::new();
            MultiGzDecoder::new(&raw[4..])
                .read_to_end(&mut v)
                .context("tombstone gzip")?;
            v
        }
        _ => {
            // v1: plain keys, one per line
            for k in raw.split(|c| *c == b'\n').filter(|k| !k.is_empty()) {
                out.entry(k.to_vec())
                    .or_default()
                    .push((i64::MIN, i64::MAX));
            }
            return Ok(out);
        }
    };
    let mut i = 0usize;
    while i < entries.len() {
        let klen = u32::from_be_bytes(
            entries
                .get(i..i + 4)
                .context("tombstone truncated")?
                .try_into()?,
        ) as usize;
        i += 4;
        let key = entries
            .get(i..i + klen)
            .context("tombstone truncated")?
            .to_vec();
        i += klen;
        let min = i64::from_be_bytes(
            entries
                .get(i..i + 8)
                .context("tombstone truncated")?
                .try_into()?,
        );
        let max = i64::from_be_bytes(
            entries
                .get(i + 8..i + 16)
                .context("tombstone truncated")?
                .try_into()?,
        );
        i += 16;
        out.entry(key).or_default().push((min, max));
    }
    Ok(out)
}

// =============================================================================================
// WAL
// =============================================================================================
//
// A WAL segment is a sequence of entries:
//
//   type (1 B) | length (u32 BE) | snappy block (length B)
//
//   type 1 = write, 2 = delete keys, 3 = delete range   (deletes are ignored, like export-lp)
//
// A decompressed write entry is a sequence of:
//
//   value type (1 B) | key length (u16 BE) | key | count (u32 BE) | count x (ts i64 BE, value)
//
//   value type 1 float (8 B bits), 2 integer (8 B), 3 boolean (1 B), 4 string (u32 len + bytes),
//              5 unsigned (8 B)
//
// The segment InfluxDB is currently writing may end with a partial entry: reading stops there.

/// First and last point of a WAL segment.
pub fn wal_file_range(f: File) -> Result<Option<(i64, i64)>> {
    let mut r: Option<(i64, i64)> = None;
    let mut line = Vec::new();
    stream_wal(f, i64::MIN, i64::MAX, &mut line, &mut |l| {
        // the timestamp is what follows the last space
        let ts = l.trim_ascii_end().rsplit(|c| *c == b' ').next();
        let ts = ts.and_then(|t| std::str::from_utf8(t).ok()?.parse().ok());
        if let Some(t) = ts {
            r = Some(r.map_or((t, t), |(a, b)| (a.min(t), b.max(t))));
        }
        Ok(())
    })?;
    Ok(r)
}

pub fn stream_wal(
    file: File,
    lo: i64,
    hi: i64,
    line: &mut Vec<u8>,
    emit: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<u64> {
    fadvise(&file, 0, 0, Advice::Sequential); // WAL segments are read front to back
    let mut rd = BufReader::new(file);
    let mut n = 0u64;
    let mut comp = Vec::new();
    let mut snappy = snap::raw::Decoder::new();
    loop {
        let mut head = [0u8; 5];
        match rd.read_exact(&mut head) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }
        let typ = head[0];
        let len = u32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
        comp.resize(len, 0);
        if rd.read_exact(&mut comp).is_err() {
            break; // partial last entry of the active segment
        }
        if typ != 1 {
            continue; // delete entries: ignored like export-lp
        }
        let data = snappy.decompress_vec(&comp).context("WAL snappy")?;
        n += wal_write_entry(&data, lo, hi, line, emit)?;
    }
    Ok(n)
}

fn wal_write_entry(
    b: &[u8],
    lo: i64,
    hi: i64,
    line: &mut Vec<u8>,
    emit: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<u64> {
    let take = |i: &mut usize, k: usize| -> Result<&[u8]> {
        let s = b.get(*i..*i + k).context("WAL entry truncated")?;
        *i += k;
        Ok(s)
    };
    let mut i = 0usize;
    let mut n = 0u64;
    while i < b.len() {
        let vt = take(&mut i, 1)?[0];
        let klen = u16::from_be_bytes(take(&mut i, 2)?.try_into()?) as usize;
        let key = take(&mut i, klen)?;
        let count = u32::from_be_bytes(take(&mut i, 4)?.try_into()?);
        let (series, field) = tsmdec::split_key(key);
        for _ in 0..count {
            let t = i64::from_be_bytes(take(&mut i, 8)?.try_into()?);
            let v = match vt {
                1 => Value::Float(f64::from_bits(u64::from_be_bytes(
                    take(&mut i, 8)?.try_into()?,
                ))),
                2 => Value::Int(i64::from_be_bytes(take(&mut i, 8)?.try_into()?)),
                3 => Value::Bool(take(&mut i, 1)?[0] == 1),
                4 => {
                    let l = u32::from_be_bytes(take(&mut i, 4)?.try_into()?) as usize;
                    Value::Str(take(&mut i, l)?.to_vec())
                }
                5 => Value::Uint(u64::from_be_bytes(take(&mut i, 8)?.try_into()?)),
                x => bail!("unknown WAL value type {x}"),
            };
            if t >= lo && t <= hi {
                line.clear();
                tsmdec::write_line(line, series, field, &v, t);
                emit(line)?;
                n += 1;
            }
        }
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tsmdec::put_uvarint;
    use crate::tsmdec::tests::encode_floats;

    /// 2.x-style location for a test engine dir with bucket "b1".
    fn test_loc(root: &Path) -> Location {
        Location {
            version: 2,
            data_root: root.join("data"),
            wal_root: root.join("wal"),
            db: "b1".into(),
            rp: None,
            read_ahead: 1 << 20,
            origin: None,
            view: None,
        }
    }

    /// Build a TSM file with one float key and real (encoded) blocks.
    fn tsm_with_points(key: &[u8], blocks: &[&[(i64, f64)]]) -> Vec<u8> {
        let mut out = 0x16D1_16D1u32.to_be_bytes().to_vec();
        out.push(1);
        let mut entries = Vec::new();
        for pts in blocks {
            // raw timestamps (first absolute, then deltas)
            let mut ts = vec![0u8];
            let mut prev = 0i64;
            for (i, (t, _)) in pts.iter().enumerate() {
                let d = if i == 0 { *t } else { t - prev };
                prev = *t;
                ts.extend_from_slice(&(d as u64).to_be_bytes());
            }
            let mut data = vec![0u8];
            put_uvarint(&mut data, ts.len() as u64);
            data.extend_from_slice(&ts);
            data.extend(encode_floats(&pts.iter().map(|p| p.1).collect::<Vec<_>>()));
            let mut blk = crc32fast::hash(&data).to_be_bytes().to_vec();
            blk.extend_from_slice(&data);
            entries.push((
                pts[0].0,
                pts[pts.len() - 1].0,
                out.len() as u64,
                blk.len() as u32,
            ));
            out.extend_from_slice(&blk);
        }
        let index_start = out.len() as u64;
        out.extend_from_slice(&(key.len() as u16).to_be_bytes());
        out.extend_from_slice(key);
        out.push(0);
        out.extend_from_slice(&(entries.len() as u16).to_be_bytes());
        for (mn, mx, off, sz) in entries {
            out.extend_from_slice(&mn.to_be_bytes());
            out.extend_from_slice(&mx.to_be_bytes());
            out.extend_from_slice(&off.to_be_bytes());
            out.extend_from_slice(&sz.to_be_bytes());
        }
        out.extend_from_slice(&index_start.to_be_bytes());
        out
    }

    #[test]
    fn read_ahead_merges_small_gaps_and_stays_a_window_ahead() {
        let be = |offset, size| BlockEntry {
            min: 0,
            max: 0,
            offset,
            size,
        };
        let needed = vec![
            (b"a".to_vec(), vec![be(5, 100), be(105, 100)]), // contiguous
            (b"b".to_vec(), vec![be(10_205, 100)]),          // 10 KB gap: merged
            (b"c".to_vec(), vec![be(1_000_000, 50), be(2_000_000, 50)]), // big gaps: separate
        ];
        let ra = ReadAhead::new(&needed, 1000);
        assert_eq!(
            ra.ranges,
            vec![(5, 10_300), (1_000_000, 50), (2_000_000, 50)]
        );
        // off: no ranges, no hints
        assert!(ReadAhead::new(&needed, 0).ranges.is_empty());
        // window logic: hints only when less than half a window is left
        let mut ra = ReadAhead {
            ranges: vec![(0, 100); 50],
            next: 0,
            hinted: 0,
            read: 0,
            window: 1000,
        };
        let f = File::open("/dev/null").unwrap();
        ra.before_read(&f, 100);
        assert_eq!((ra.next, ra.hinted), (11, 1100)); // read 100 + window 1000
        ra.before_read(&f, 100); // 900 ahead: nothing to do
        assert_eq!(ra.next, 11);
        for _ in 0..5 {
            ra.before_read(&f, 100);
        }
        assert!(ra.hinted >= ra.read + 500);
    }

    #[test]
    fn bucket_stream_with_tombstone_and_wal() {
        let root = std::env::temp_dir().join(format!("i2vm-native-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let shard = root.join("data/b1/autogen/1");
        fs::create_dir_all(&shard).unwrap();
        let key = b"cpu,host=a#!~#usage";
        fs::write(
            shard.join("000000001-000000001.tsm"),
            tsm_with_points(key, &[&[(10, 1.5), (20, 2.5)], &[(30, 3.5), (40, 4.5)]]),
        )
        .unwrap();
        // v4 tombstone: delete 15..=30 of the key
        let mut entry = (key.len() as u32).to_be_bytes().to_vec();
        entry.extend_from_slice(key);
        entry.extend_from_slice(&15i64.to_be_bytes());
        entry.extend_from_slice(&30i64.to_be_bytes());
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(&mut gz, &entry).unwrap();
        let mut tomb = 0x1504u32.to_be_bytes().to_vec();
        tomb.extend(gz.finish().unwrap());
        fs::write(shard.join("000000001-000000001.tombstone"), tomb).unwrap();
        // WAL: one write entry with an integer and a string point, plus a delete entry
        let walds = root.join("wal/b1/autogen/1");
        fs::create_dir_all(&walds).unwrap();
        let mut w = Vec::new();
        w.push(2);
        w.extend_from_slice(&(b"m#!~#n".len() as u16).to_be_bytes());
        w.extend_from_slice(b"m#!~#n");
        w.extend_from_slice(&1u32.to_be_bytes());
        w.extend_from_slice(&50i64.to_be_bytes());
        w.extend_from_slice(&7i64.to_be_bytes());
        w.push(4);
        w.extend_from_slice(&(b"m#!~#s".len() as u16).to_be_bytes());
        w.extend_from_slice(b"m#!~#s");
        w.extend_from_slice(&1u32.to_be_bytes());
        w.extend_from_slice(&60i64.to_be_bytes());
        w.extend_from_slice(&2u32.to_be_bytes());
        w.extend_from_slice(b"ok");
        let c = snap::raw::Encoder::new().compress_vec(&w).unwrap();
        let mut seg = vec![1u8];
        seg.extend_from_slice(&(c.len() as u32).to_be_bytes());
        seg.extend_from_slice(&c);
        seg.extend_from_slice(&[2, 0, 0, 0, 0]); // empty delete entry (ignored)
        seg.extend_from_slice(&[1, 0, 0]); // partial trailing entry (active segment)
        fs::write(walds.join("_00001.wal"), seg).unwrap();

        let b = Bucket::open(&test_loc(&root)).unwrap();
        assert_eq!(b.counts(), (1, 1));
        let mut out = Vec::new();
        let n = b
            .stream(0, 100, &mut |l| {
                out.extend_from_slice(l);
                Ok(())
            })
            .unwrap();
        assert_eq!(n, 4);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "cpu,host=a usage=1.5 10\ncpu,host=a usage=4.5 40\nm n=7i 50\nm s=\"ok\" 60\n"
        );
        // window filter
        let mut out = Vec::new();
        assert_eq!(
            b.stream(35, 55, &mut |l| {
                out.extend_from_slice(l);
                Ok(())
            })
            .unwrap(),
            2
        );
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn file_replaced_by_compaction_after_open() {
        let root = std::env::temp_dir().join(format!("i2vm-compact-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let shard = root.join("data/b1/autogen/1");
        fs::create_dir_all(&shard).unwrap();
        let key = b"cpu#!~#v";
        fs::write(
            shard.join("000000001-000000001.tsm"),
            tsm_with_points(key, &[&[(10, 1.0), (20, 2.0)]]),
        )
        .unwrap();
        let b = Bucket::open(&test_loc(&root)).unwrap();
        // InfluxDB compacts: new file with the same data plus one point, old file removed
        fs::write(
            shard.join("000000002-000000002.tsm"),
            tsm_with_points(key, &[&[(10, 1.0), (20, 2.0), (30, 3.0)]]),
        )
        .unwrap();
        fs::remove_file(shard.join("000000001-000000001.tsm")).unwrap();
        let mut out = Vec::new();
        let n = b
            .stream(0, 100, &mut |l| {
                out.extend_from_slice(l);
                Ok(())
            })
            .unwrap();
        assert_eq!(n, 3);
        assert_eq!(b.counts(), (1, 0));
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn tombstone_versions() {
        let dir = std::env::temp_dir().join(format!("i2vm-tomb-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let p = dir.join("x.tombstone");
        fs::write(&p, b"a#!~#v\nb#!~#v\n").unwrap();
        let t = read_tombstones(&p).unwrap();
        assert_eq!(t[&b"a#!~#v".to_vec()], vec![(i64::MIN, i64::MAX)]);
        let mut v2 = 0x1502u32.to_be_bytes().to_vec();
        v2.extend_from_slice(&1u32.to_be_bytes());
        v2.push(b'k');
        v2.extend_from_slice(&5i64.to_be_bytes());
        v2.extend_from_slice(&9i64.to_be_bytes());
        fs::write(&p, v2).unwrap();
        assert_eq!(read_tombstones(&p).unwrap()[&b"k".to_vec()], vec![(5, 9)]);
        assert!(read_tombstones(&dir.join("missing.tombstone"))
            .unwrap()
            .is_empty());
        fs::remove_dir_all(&dir).unwrap();
    }
}
