//! Writing TSM files: for data that comes in another format, and for damaged files.
//!
//! Everything that is not a readable TSM file is turned into one, below `WORK_DIR`. After that it
//! goes the usual way: the decoder, InfluxDB's own exporter for the check, one chunk per week.
//!
//! * [`Writer`]: points (from line protocol or WAL segments) -> one TSM file per week.
//! * [`copy_blocks`]: a TSM file with only some of its blocks, e.g. without the damaged ones.
//!
//! The encodings are the simple variants InfluxDB itself falls back to (raw timestamps and
//! integers), Gorilla for floats, for which there is no other. The files are temporary, so their
//! size matters little.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::tsm::{self, BlockEntry};
use crate::tsmdec::{put_uvarint, FloatEncoder, Value};

/// Points per block, like InfluxDB.
const BLOCK: usize = 1000;
/// Points held in memory at most, over all series and weeks.
const BUFFERED: usize = 2_000_000;
/// One file per week (InfluxDB's shards for infinite retention start on Mondays, 00:00 UTC).
const WEEK: i64 = 7 * 86_400_000_000_000;
/// 1970-01-05 was a Monday.
const MONDAY: i64 = 4 * 86_400_000_000_000;

fn week_of(ts: i64) -> i64 {
    (ts - MONDAY).div_euclid(WEEK)
}

/// The index part of a TSM file: blocks per key.
#[derive(Default)]
struct Index(BTreeMap<Vec<u8>, (u8, Vec<BlockEntry>)>);

impl Index {
    fn add(&mut self, key: &[u8], typ: u8, b: BlockEntry) {
        match self.0.get_mut(key) {
            Some((_, v)) => v.push(b),
            None => drop(self.0.insert(key.to_vec(), (typ, vec![b]))),
        }
    }

    /// Index and footer. `at`: where the index starts in the file.
    fn write(mut self, out: &mut dyn Write, at: u64) -> Result<()> {
        for (key, (typ, blocks)) in self.0.iter_mut() {
            blocks.sort_by_key(|b| b.min);
            // a key may appear several times if it has more blocks than the counter can hold
            for part in blocks.chunks(u16::MAX as usize) {
                out.write_all(&(key.len() as u16).to_be_bytes())?;
                out.write_all(key)?;
                out.write_all(&[*typ])?;
                out.write_all(&(part.len() as u16).to_be_bytes())?;
                for b in part {
                    out.write_all(&b.min.to_be_bytes())?;
                    out.write_all(&b.max.to_be_bytes())?;
                    out.write_all(&b.offset.to_be_bytes())?;
                    out.write_all(&b.size.to_be_bytes())?;
                }
            }
        }
        out.write_all(&at.to_be_bytes())?;
        Ok(())
    }
}

const HEADER: [u8; 5] = [0x16, 0xD1, 0x16, 0xD1, 1];

/// Encode one block (with its checksum). The points must be sorted by time and of one type.
fn encode(points: &[(i64, Value)]) -> (u8, Vec<u8>) {
    let typ = kind(&points[0].1);
    let mut ts = vec![0u8]; // raw: the first one, then deltas
    let mut prev = 0i64;
    for (t, _) in points {
        ts.extend_from_slice(&t.wrapping_sub(prev).to_be_bytes());
        prev = *t;
    }
    let mut vals = Vec::new();
    match typ {
        0 => {
            let mut e = FloatEncoder::new();
            for (_, v) in points {
                if let Value::Float(f) = v {
                    e.push(*f);
                }
            }
            vals = e.finish();
        }
        1 | 4 => {
            vals.push(0); // raw: zigzag deltas
            let mut prev = 0i64;
            for (_, v) in points {
                let v = match v {
                    Value::Int(i) => *i,
                    Value::Uint(u) => *u as i64,
                    _ => 0,
                };
                let d = v.wrapping_sub(prev);
                vals.extend_from_slice(&(((d << 1) ^ (d >> 63)) as u64).to_be_bytes());
                prev = v;
            }
        }
        2 => {
            vals.push(1 << 4);
            put_uvarint(&mut vals, points.len() as u64);
            for c in points.chunks(8) {
                let bit = |(i, p): (usize, &(i64, Value))| match p.1 {
                    Value::Bool(true) => 0x80u8 >> i,
                    _ => 0,
                };
                vals.push(c.iter().enumerate().map(bit).sum());
            }
        }
        _ => {
            let mut raw = Vec::new();
            for (_, v) in points {
                if let Value::Str(s) = v {
                    put_uvarint(&mut raw, s.len() as u64);
                    raw.extend_from_slice(s);
                }
            }
            vals.push(1 << 4);
            // (only fails for more than 4 GiB)
            vals.extend(
                snap::raw::Encoder::new()
                    .compress_vec(&raw)
                    .unwrap_or_default(),
            );
        }
    }
    let mut body = vec![typ];
    put_uvarint(&mut body, ts.len() as u64);
    body.extend_from_slice(&ts);
    body.extend_from_slice(&vals);
    let mut block = crc32fast::hash(&body).to_be_bytes().to_vec();
    block.extend_from_slice(&body);
    (typ, block)
}

fn kind(v: &Value) -> u8 {
    match v {
        Value::Float(_) => 0,
        Value::Int(_) => 1,
        Value::Bool(_) => 2,
        Value::Str(_) => 3,
        Value::Uint(_) => 4,
    }
}

type Points = Vec<(i64, Value)>;

/// The file of one week while it is written.
struct Week {
    out: BufWriter<File>,
    at: u64,
    index: Index,
}

/// Points of any order and number of series -> one TSM file per week in `dir`.
pub struct Writer {
    dir: PathBuf,
    stem: String,
    weeks: BTreeMap<i64, Week>,
    /// (week, key) -> points not written yet
    buf: HashMap<(i64, Vec<u8>), Points>,
    buffered: usize,
    pub points: u64,
}

impl Writer {
    pub fn new(dir: &Path, stem: &str) -> Writer {
        Writer {
            dir: dir.to_path_buf(),
            stem: stem.to_owned(),
            weeks: BTreeMap::new(),
            buf: HashMap::new(),
            buffered: 0,
            points: 0,
        }
    }

    /// `key`: `measurement,tag=value#!~#field`, as in TSM files.
    pub fn add(&mut self, key: &[u8], ts: i64, v: Value) -> Result<()> {
        let id = (week_of(ts), key.to_vec());
        let b = self.buf.entry(id.clone()).or_default();
        // one type per block
        let full = b.len() >= BLOCK || b.first().is_some_and(|p| kind(&p.1) != kind(&v));
        if full {
            let points = std::mem::take(b);
            self.block(&id, points)?;
        }
        self.buf.entry(id).or_default().push((ts, v));
        self.buffered += 1;
        self.points += 1;
        if self.buffered >= BUFFERED {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        for (id, points) in std::mem::take(&mut self.buf) {
            self.block(&id, points)?;
        }
        Ok(())
    }

    fn block(&mut self, id: &(i64, Vec<u8>), mut points: Vec<(i64, Value)>) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        self.buffered -= points.len();
        points.sort_by_key(|p| p.0);
        let (typ, block) = encode(&points);
        let w = match self.weeks.entry(id.0) {
            std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
            std::collections::btree_map::Entry::Vacant(v) => {
                let p = self.dir.join(format!("{}-{:06}.tsm", self.stem, id.0));
                let f =
                    File::create(&p).with_context(|| format!("cannot create {}", p.display()))?;
                let mut out = BufWriter::with_capacity(1 << 18, f);
                out.write_all(&HEADER)?;
                v.insert(Week {
                    out,
                    at: HEADER.len() as u64,
                    index: Index::default(),
                })
            }
        };
        w.out.write_all(&block)?;
        let entry = BlockEntry {
            min: points[0].0,
            max: points[points.len() - 1].0,
            offset: w.at,
            size: block.len() as u32,
        };
        w.at += block.len() as u64;
        w.index.add(&id.1, typ, entry);
        Ok(())
    }

    /// Write what is left. Returns the files.
    pub fn finish(mut self) -> Result<Vec<PathBuf>> {
        self.flush()?;
        let mut files = Vec::new();
        for (week, mut w) in std::mem::take(&mut self.weeks) {
            w.index.write(&mut w.out, w.at)?;
            w.out.flush()?;
            files.push(self.dir.join(format!("{}-{week:06}.tsm", self.stem)));
        }
        Ok(files)
    }
}

/// Copy a TSM file with only the blocks `keep` wants. Returns how many blocks were copied and left
/// out. No file is written if nothing is left.
pub fn copy_blocks(
    from: &Path,
    to: &Path,
    keep: &mut dyn FnMut(&[u8], &BlockEntry) -> bool,
) -> Result<(u64, u64)> {
    let mut wanted: Vec<(Vec<u8>, u8, BlockEntry)> = Vec::new();
    let mut left_out = 0;
    tsm::read_index(from, |key, typ, blocks| {
        for b in blocks {
            if keep(key, b) {
                wanted.push((key.to_vec(), typ, *b));
            } else {
                left_out += 1;
            }
        }
        Ok(())
    })?;
    if wanted.is_empty() {
        return Ok((0, left_out));
    }
    let n = wanted.len() as u64;
    let mut src = File::open(from)?;
    let mut out = BufWriter::with_capacity(1 << 20, File::create(to)?);
    out.write_all(&HEADER)?;
    let (mut at, mut index, mut buf) = (HEADER.len() as u64, Index::default(), Vec::new());
    for (key, typ, mut b) in wanted {
        buf.resize(b.size as usize, 0);
        src.seek(SeekFrom::Start(b.offset))?;
        src.read_exact(&mut buf)?;
        out.write_all(&buf)?;
        b.offset = at;
        at += b.size as u64;
        index.add(&key, typ, b);
    }
    index.write(&mut out, at)?;
    out.flush()?;
    Ok((n, left_out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tsmdec::BlockDecoder;

    fn read(p: &Path) -> Vec<(String, i64, String)> {
        let (mut out, mut dec) = (Vec::new(), BlockDecoder::default());
        let all = std::fs::read(p).unwrap();
        tsm::read_index(p, |key, _, blocks| {
            for b in blocks {
                let (mut n, k) = (
                    (i64::MAX, i64::MIN),
                    String::from_utf8_lossy(key).into_owned(),
                );
                dec.decode(&all[b.offset as usize..][..b.size as usize], |t, v| {
                    n = (n.0.min(t), n.1.max(t));
                    out.push((k.clone(), t, format!("{v:?}")));
                    Ok(())
                })?;
                assert_eq!(n, (b.min, b.max));
            }
            Ok(())
        })
        .unwrap();
        out
    }

    #[test]
    fn what_is_written_is_what_is_read() {
        let dir = std::env::temp_dir().join(format!("i2vm-enc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut w = Writer::new(&dir, "x");
        let t0 = MONDAY + 2600 * WEEK;
        let mut want = Vec::new();
        // all types, two weeks, more than one block, not in time order
        for i in (0..2500i64).rev() {
            let t = t0 + i * (2 * WEEK / 2500);
            for (k, v) in [
                ("a,x=1#!~#f", Value::Float((i as f64 * 0.37).sin() * 1e3)),
                (
                    "a,x=1#!~#i",
                    Value::Int(if i % 7 == 0 {
                        i64::MIN + i
                    } else {
                        i64::MAX - i
                    }),
                ),
                ("a,x=2#!~#u", Value::Uint(u64::MAX - i as u64)),
                ("b#!~#b", Value::Bool(i % 3 == 0)),
                ("b#!~#s", Value::Str(format!("Zeile \"{i}\"").into_bytes())),
            ] {
                want.push((k.to_owned(), t, format!("{v:?}")));
                w.add(k.as_bytes(), t, v).unwrap();
            }
        }
        // a type change within a series
        w.add(b"b#!~#b", t0 + 5, Value::Float(2.5)).unwrap();
        want.push(("b#!~#b".into(), t0 + 5, "Float(2.5)".into()));
        assert_eq!(w.points, 12_501);
        let files = w.finish().unwrap();
        assert_eq!(files.len(), 2);
        let mut got: Vec<_> = files.iter().flat_map(|f| read(f)).collect();
        got.sort();
        want.sort();
        assert_eq!(got, want);

        // without the blocks of one series
        let part = dir.join("part.tsm");
        let (n, out) = copy_blocks(&files[0], &part, &mut |k, _| k != b"b#!~#s").unwrap();
        assert!(n > 0 && out > 0);
        let mut left: Vec<_> = read(&files[0]);
        left.retain(|p| p.0 != "b#!~#s");
        assert_eq!(read(&part), left);
        assert_eq!(
            copy_blocks(&files[0], &dir.join("no"), &mut |_, _| false)
                .unwrap()
                .0,
            0
        );
        assert!(!dir.join("no").exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
