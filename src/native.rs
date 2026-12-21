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

use anyhow::{bail, ensure, Context, Result};
use flate2::read::MultiGzDecoder;

use crate::tsm::{self, BlockEntry};
use crate::tsmdec::{self, BlockDecoder, Value};

/// One TSM file with its overall time range (read once from the index, then cached).
struct TsmFile {
    path: PathBuf,
    min: i64,
    max: i64,
}

/// A bucket opened for native reading.
pub struct Bucket {
    files: Vec<TsmFile>,
    wals: Vec<PathBuf>,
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
    /// Find all TSM and WAL files of the bucket and read each TSM file's time range once.
    pub fn open(engine: &Path, bucket_id: &str) -> Result<Bucket> {
        let data = engine.join("data").join(bucket_id);
        ensure!(
            data.is_dir(),
            "{} not found (run `i2vm inspect` to list the buckets)",
            data.display()
        );
        let mut files = Vec::new();
        for rp in subdirs(&data) {
            for shard in subdirs(&rp) {
                for path in files_with_ext(&shard, "tsm") {
                    match tsm::file_range(&path) {
                        Ok(Some(r)) => files.push(TsmFile {
                            path,
                            min: r.min_ns,
                            max: r.max_ns,
                        }),
                        Ok(None) => {}
                        Err(e) => bail!("cannot read {}: {e:#}", path.display()),
                    }
                }
            }
        }
        let mut wals = Vec::new();
        for rp in subdirs(&engine.join("wal").join(bucket_id)) {
            for shard in subdirs(&rp) {
                wals.extend(files_with_ext(&shard, "wal"));
            }
        }
        Ok(Bucket { files, wals })
    }

    /// Number of TSM / WAL files (for the log).
    pub fn counts(&self) -> (usize, usize) {
        (self.files.len(), self.wals.len())
    }

    /// Stream every point with `lo <= ts <= hi` (ns) as one line-protocol line to `emit`.
    /// Returns the number of lines.
    pub fn stream(
        &self,
        lo: i64,
        hi: i64,
        emit: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<u64> {
        let mut n = 0u64;
        let mut dec = BlockDecoder::default();
        let mut line = Vec::with_capacity(256);
        for f in self.files.iter().filter(|f| f.max >= lo && f.min <= hi) {
            n += stream_tsm(&f.path, lo, hi, &mut dec, &mut line, emit)
                .with_context(|| format!("reading {}", f.path.display()))?;
        }
        for w in &self.wals {
            n += stream_wal(w, lo, hi, &mut line, emit)
                .with_context(|| format!("reading {}", w.display()))?;
        }
        Ok(n)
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

fn stream_tsm(
    path: &Path,
    lo: i64,
    hi: i64,
    dec: &mut BlockDecoder,
    line: &mut Vec<u8>,
    emit: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<u64> {
    let tombstones = read_tombstones(&path.with_extension("tombstone"))?;
    let mut file = File::open(path)?;
    let mut block = Vec::new();
    let mut n = 0u64;
    tsm::read_index(path, |key, _typ, blocks: &[BlockEntry]| {
        let deleted = tombstones.get(key);
        // a key deleted completely (MinInt64..MaxInt64) is skipped without reading any block
        if deleted.is_some_and(|r| r.iter().any(|(a, b)| *a == i64::MIN && *b == i64::MAX)) {
            return Ok(());
        }
        let (series, field) = tsmdec::split_key(key);
        for b in blocks.iter().filter(|b| b.max >= lo && b.min <= hi) {
            block.resize(b.size as usize, 0);
            file.seek(SeekFrom::Start(b.offset))?;
            file.read_exact(&mut block).context("block truncated")?;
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
        Ok(())
    })?;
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

fn stream_wal(
    path: &Path,
    lo: i64,
    hi: i64,
    line: &mut Vec<u8>,
    emit: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<u64> {
    let mut rd = BufReader::new(File::open(path)?);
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
    use crate::tsmdec::tests::{encode_floats, put_uvarint};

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

        let b = Bucket::open(&root, "b1").unwrap();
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
