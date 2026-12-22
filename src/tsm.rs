//! Offline reader for the index of InfluxDB's TSM files (no influxd, no API needed).
//!
//! A TSM file (InfluxDB's on-disk format, also used by 2.x) looks like this:
//!
//! ```text
//!   +--------+------------------------+------------------+--------+
//!   | Header | Blocks (compressed     | Index            | Footer |
//!   | 5 B    |  values, skipped here) |                  | 8 B    |
//!   +--------+------------------------+------------------+--------+
//!
//!   Header : magic 0x16D116D1 (u32 BE) + version (u8)
//!   Footer : u64 BE byte offset where the index starts
//!   Index  : one entry per key (series + field), sorted by key:
//!              key length  u16 BE
//!              key         bytes
//!              block type  u8
//!              count       u16 BE   number of blocks for this key
//!              count x     min time i64 | max time i64 | offset i64 | size u32   (28 B each)
//! ```
//!
//! The blocks of one key are sorted by time, so the first block's min time and the last block's
//! max time give the key's time range - without reading or decoding any data block.
//!
//! Limits: data that is still only in the WAL (written in the last minutes before InfluxDB
//! snapshots its cache to TSM) is not visible here, and deleted data whose tombstones were not
//! compacted yet is still counted. For START this is harmless: at worst a few empty chunks.
//! (The export itself uses `influxd inspect export-lp`, which handles WAL and tombstones.)

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use anyhow::{bail, Context, Result};

const TSM_MAGIC: u32 = 0x16D1_16D1;
/// min(8) + max(8) + offset(8) + size(4)
const BLOCK_ENTRY: usize = 28;
/// header (5) + footer (8)
const MIN_FILE: u64 = 13;

/// One block of a key, as listed in the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockEntry {
    pub min: i64,
    pub max: i64,
    /// Byte offset of the block in the file (the block starts with its CRC32).
    pub offset: u64,
    /// Block size in bytes, including the CRC32.
    pub size: u32,
}

/// Stream the index of one `.tsm` file: `f(key, block_type, blocks)` per key, in file order
/// (sorted by key). The index is read through a buffer, never loaded as a whole, so even a
/// large index needs only a few KB of RAM. Returns `false` for an empty file/index.
pub fn read_index(
    path: &Path,
    f: impl FnMut(&[u8], u8, &[BlockEntry]) -> Result<()>,
) -> Result<bool> {
    read_index_from(File::open(path)?, f)
}

/// Like [`read_index`], from an already opened file. The native decoder opens all files of a
/// chunk up front: on Linux an open file stays readable even if a compaction deletes it.
pub fn read_index_from(
    mut file: File,
    mut f: impl FnMut(&[u8], u8, &[BlockEntry]) -> Result<()>,
) -> Result<bool> {
    let size = file.metadata()?.len();
    if size < MIN_FILE {
        return Ok(false);
    }
    let mut b4 = [0u8; 4];
    file.read_exact(&mut b4)?;
    let magic = u32::from_be_bytes(b4);
    if magic != TSM_MAGIC {
        bail!("not a TSM file (magic {magic:#x})");
    }
    let mut b8 = [0u8; 8];
    file.seek(SeekFrom::Start(size - 8))?;
    file.read_exact(&mut b8)?;
    let index_start = u64::from_be_bytes(b8);
    if index_start == size - 8 {
        return Ok(false); // complete, but empty
    }
    if index_start < 5 || index_start > size - 8 {
        // the last 8 bytes are not a position in the file. Never pass over that in silence
        bail!("no index at its end: the file was cut off or is damaged");
    }
    file.seek(SeekFrom::Start(index_start))?;
    let mut rd = std::io::BufReader::with_capacity(1 << 16, file.take(size - 8 - index_start));
    let mut remaining = size - 8 - index_start;
    let mut key = Vec::new();
    let mut blocks: Vec<BlockEntry> = Vec::new();
    let mut entry = [0u8; BLOCK_ENTRY];
    while remaining > 0 {
        let mut b2 = [0u8; 2];
        rd.read_exact(&mut b2).context("index truncated")?;
        let klen = u16::from_be_bytes(b2) as usize;
        key.resize(klen, 0);
        rd.read_exact(&mut key).context("index truncated")?;
        let mut b3 = [0u8; 3];
        rd.read_exact(&mut b3).context("index truncated")?;
        let typ = b3[0];
        let count = u16::from_be_bytes([b3[1], b3[2]]) as usize;
        blocks.clear();
        for _ in 0..count {
            rd.read_exact(&mut entry).context("index truncated")?;
            blocks.push(BlockEntry {
                min: i64::from_be_bytes(entry[0..8].try_into().unwrap()),
                max: i64::from_be_bytes(entry[8..16].try_into().unwrap()),
                offset: u64::from_be_bytes(entry[16..24].try_into().unwrap()),
                size: u32::from_be_bytes(entry[24..28].try_into().unwrap()),
            });
        }
        let used = (2 + klen + 3 + count * BLOCK_ENTRY) as u64;
        remaining = remaining.checked_sub(used).context("index truncated")?;
        f(&key, typ, &blocks)?;
    }
    Ok(true)
}

/// Time range and keys of one TSM file.
pub struct FileRange {
    pub min_ns: i64,
    pub max_ns: i64,
    pub keys: HashSet<Vec<u8>>,
}

/// Time range and keys of one `.tsm` file. `Ok(None)` for an empty file/index.
///
/// The blocks of one key are sorted by time, so the first block's min and the last block's
/// max give the key's range without decoding any data.
pub fn file_range(path: &Path) -> Result<Option<FileRange>> {
    let (mut lo, mut hi): (Option<i64>, Option<i64>) = (None, None);
    let mut keys = HashSet::new();
    read_index(path, |key, _typ, blocks| {
        keys.insert(key.to_vec());
        if let (Some(first), Some(last)) = (blocks.first(), blocks.last()) {
            lo = Some(lo.map_or(first.min, |v| v.min(first.min)));
            hi = Some(hi.map_or(last.max, |v| v.max(last.max)));
        }
        Ok(())
    })?;
    Ok(match (lo, hi) {
        (Some(min_ns), Some(max_ns)) => Some(FileRange {
            min_ns,
            max_ns,
            keys,
        }),
        _ => None,
    })
}

/// Total size of all files below `path` (0 if it does not exist).
pub fn dir_size(path: &Path) -> u64 {
    let Ok(rd) = fs::read_dir(path) else { return 0 };
    rd.filter_map(|e| e.ok())
        .map(|e| match e.file_type() {
            Ok(t) if t.is_dir() => dir_size(&e.path()),
            Ok(_) => e.metadata().map(|m| m.len()).unwrap_or(0),
            Err(_) => 0,
        })
        .sum()
}

/// All `.tsm` files below `path`, recursively.
fn tsm_files(path: &Path, out: &mut Vec<std::path::PathBuf>) {
    let Ok(rd) = fs::read_dir(path) else { return };
    for e in rd.filter_map(|e| e.ok()) {
        let p = e.path();
        match e.file_type() {
            Ok(t) if t.is_dir() => tsm_files(&p, out),
            Ok(_) if p.extension().is_some_and(|x| x == "tsm") => out.push(p),
            _ => {}
        }
    }
}

/// Summary of one bucket, from all its TSM files.
pub struct BucketScan {
    pub id: String,
    pub min_ns: Option<i64>,
    pub max_ns: Option<i64>,
    /// Distinct TSM keys = series x fields.
    pub keys: usize,
    pub data_bytes: u64,
    pub wal_bytes: u64,
    /// Measurements with their number of series x fields.
    pub measurements: std::collections::BTreeMap<String, usize>,
}

/// The measurement of a TSM key (`measurement,tag=value#!~#field`), without its escapes.
fn measurement_of(key: &[u8]) -> String {
    let mut out = Vec::new();
    let mut i = 0;
    while i < key.len() {
        match key[i] {
            b'\\' if matches!(key.get(i + 1), Some(b',' | b' ' | b'=')) => {
                out.push(key[i + 1]);
                i += 1;
            }
            b',' => break,
            _ if key[i..].starts_with(b"#!~#") => break,
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Scan all TSM files of one bucket (2.x) or retention policy (1.x): time range, number of
/// keys, sizes. `data` / `wal`: its data and WAL folders, `id`: the name shown.
pub fn bucket_scan(data: &Path, wal: &Path, id: &str) -> BucketScan {
    let data = data.to_path_buf();
    let mut files = Vec::new();
    tsm_files(&data, &mut files);
    let (mut lo, mut hi): (Option<i64>, Option<i64>) = (None, None);
    let mut keys: HashSet<Vec<u8>> = HashSet::new();
    for f in &files {
        match file_range(f) {
            Ok(Some(r)) => {
                lo = Some(lo.map_or(r.min_ns, |v| v.min(r.min_ns)));
                hi = Some(hi.map_or(r.max_ns, |v| v.max(r.max_ns)));
                keys.extend(r.keys);
            }
            Ok(None) => {}
            Err(e) => log!("  WARN cannot read {}: {e:#}", f.display()),
        }
    }
    let mut measurements = std::collections::BTreeMap::new();
    for k in &keys {
        *measurements.entry(measurement_of(k)).or_insert(0) += 1;
    }
    BucketScan {
        id: id.to_owned(),
        min_ns: lo,
        max_ns: hi,
        keys: keys.len(),
        data_bytes: dir_size(&data),
        wal_bytes: dir_size(wal),
        measurements,
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;

    /// Build a minimal TSM file: header, dummy blocks, index, footer.
    /// `entries`: (key, [(min_ns, max_ns), ...]) - must be sorted by key like real files.
    /// (key, blocks as (min_ns, max_ns))
    pub type Entry<'a> = (&'a [u8], &'a [(i64, i64)]);

    pub fn build_tsm(entries: &[Entry]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&TSM_MAGIC.to_be_bytes());
        out.push(1);
        out.extend_from_slice(&[0u8; 100]); // fake data blocks
        let index_start = out.len() as u64;
        for (key, blocks) in entries {
            out.extend_from_slice(&(key.len() as u16).to_be_bytes());
            out.extend_from_slice(key);
            out.push(0); // block type: float
            out.extend_from_slice(&(blocks.len() as u16).to_be_bytes());
            for (mn, mx) in *blocks {
                out.extend_from_slice(&mn.to_be_bytes());
                out.extend_from_slice(&mx.to_be_bytes());
                out.extend_from_slice(&5i64.to_be_bytes());
                out.extend_from_slice(&10u32.to_be_bytes());
            }
        }
        out.extend_from_slice(&index_start.to_be_bytes());
        out
    }

    fn tmp_file(name: &str, bytes: &[u8]) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!("i2vm-{}-{name}", std::process::id()));
        fs::write(&p, bytes).unwrap();
        p
    }

    #[test]
    fn index_range_and_keys() {
        let p = tmp_file(
            "range.tsm",
            &build_tsm(&[
                (b"a#!~#value", &[(10, 20), (30, 40)]),
                (b"b#!~#value", &[(5, 15)]),
            ]),
        );
        let r = file_range(&p).unwrap().unwrap();
        assert_eq!((r.min_ns, r.max_ns, r.keys.len()), (5, 40, 2));
        let mut seen = Vec::new();
        read_index(&p, |k, _, b| {
            seen.push((k.to_vec(), b.len()));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            seen,
            vec![(b"a#!~#value".to_vec(), 2), (b"b#!~#value".to_vec(), 1)]
        );
        fs::remove_file(p).unwrap();
    }

    #[test]
    fn truncated_index_is_an_error_not_a_panic() {
        let mut f = build_tsm(&[(b"a#!~#value", &[(10, 20)])]);
        // drop the last 4 index bytes but keep a valid footer
        let footer = f.split_off(f.len() - 8);
        f.truncate(f.len() - 4);
        f.extend_from_slice(&footer);
        let p = tmp_file("trunc.tsm", &f);
        assert!(file_range(&p).is_err());
        fs::remove_file(p).unwrap();
    }

    #[test]
    fn scan_bucket_directory() {
        let root = std::env::temp_dir().join(format!("i2vm-tsm-{}", std::process::id()));
        let shard = root.join("data/b1/autogen/1");
        fs::create_dir_all(&shard).unwrap();
        fs::write(
            shard.join("000000001-000000001.tsm"),
            build_tsm(&[(b"k1", &[(100, 200)])]),
        )
        .unwrap();
        let shard2 = root.join("data/b1/autogen/2");
        fs::create_dir_all(&shard2).unwrap();
        fs::write(
            shard2.join("000000001-000000001.tsm"),
            build_tsm(&[(b"k1", &[(300, 400)]), (b"k2", &[(50, 60)])]),
        )
        .unwrap();
        fs::write(shard2.join("bad.tsm"), b"not a tsm file at all").unwrap();
        let s = bucket_scan(&root.join("data/b1"), &root.join("wal/b1"), "b1");
        // the unreadable file is skipped with a warning
        assert_eq!(
            (s.min_ns, s.max_ns, s.keys, s.id.as_str()),
            (Some(50), Some(400), 2, "b1")
        );
        fs::remove_dir_all(&root).unwrap();
    }
}
