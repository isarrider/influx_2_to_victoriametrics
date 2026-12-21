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

/// Time range and keys of one TSM file.
pub struct FileRange {
    pub min_ns: i64,
    pub max_ns: i64,
    pub keys: HashSet<Vec<u8>>,
}

/// Read the index of one `.tsm` file. `Ok(None)` for an empty file/index.
pub fn file_range(path: &Path) -> Result<Option<FileRange>> {
    let mut f = File::open(path)?;
    let size = f.metadata()?.len();
    if size < MIN_FILE {
        return Ok(None);
    }
    let mut b4 = [0u8; 4];
    f.read_exact(&mut b4)?;
    let magic = u32::from_be_bytes(b4);
    if magic != TSM_MAGIC {
        bail!("not a TSM file (magic {magic:#x})");
    }
    let mut b8 = [0u8; 8];
    f.seek(SeekFrom::Start(size - 8))?;
    f.read_exact(&mut b8)?;
    let index_start = u64::from_be_bytes(b8);
    if index_start < 5 || index_start >= size - 8 {
        return Ok(None);
    }
    let mut idx = vec![0u8; (size - 8 - index_start) as usize];
    f.seek(SeekFrom::Start(index_start))?;
    f.read_exact(&mut idx)?;
    parse_index(&idx)
}

/// Parse an index block (see module docs). Separate from file I/O so it can be unit tested.
fn parse_index(idx: &[u8]) -> Result<Option<FileRange>> {
    // Bounds-checked big-endian readers; a truncated index is an error, not a panic.
    fn take(idx: &[u8], pos: usize, n: usize) -> Result<&[u8]> {
        idx.get(pos..pos + n)
            .with_context(|| format!("index truncated at byte {pos}"))
    }
    let (mut lo, mut hi): (Option<i64>, Option<i64>) = (None, None);
    let mut keys = HashSet::new();
    let mut pos = 0usize;
    while pos < idx.len() {
        let klen = u16::from_be_bytes(take(idx, pos, 2)?.try_into()?) as usize;
        pos += 2;
        keys.insert(take(idx, pos, klen)?.to_vec());
        pos += klen;
        let _block_type = take(idx, pos, 1)?[0];
        let count = u16::from_be_bytes(take(idx, pos + 1, 2)?.try_into()?) as usize;
        pos += 3;
        // the whole block list must be inside the index (detects a truncated file)
        take(idx, pos, count * BLOCK_ENTRY)?;
        if count > 0 {
            // first block: min time; last block: max time (blocks are sorted by time)
            let first_min = i64::from_be_bytes(take(idx, pos, 8)?.try_into()?);
            let last_max =
                i64::from_be_bytes(take(idx, pos + (count - 1) * BLOCK_ENTRY + 8, 8)?.try_into()?);
            lo = Some(lo.map_or(first_min, |v| v.min(first_min)));
            hi = Some(hi.map_or(last_max, |v| v.max(last_max)));
        }
        pos += count * BLOCK_ENTRY;
    }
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
    pub tsm_files: usize,
    pub min_ns: Option<i64>,
    pub max_ns: Option<i64>,
    /// Distinct TSM keys = series x fields.
    pub keys: usize,
    pub data_bytes: u64,
    pub wal_bytes: u64,
}

/// Scan all TSM files of one bucket: time range, number of keys, sizes.
pub fn bucket_scan(engine: &Path, bucket_id: &str) -> BucketScan {
    let data = engine.join("data").join(bucket_id);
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
    BucketScan {
        id: bucket_id.to_owned(),
        tsm_files: files.len(),
        min_ns: lo,
        max_ns: hi,
        keys: keys.len(),
        data_bytes: dir_size(&data),
        wal_bytes: dir_size(&engine.join("wal").join(bucket_id)),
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

    #[test]
    fn index_range_and_keys() {
        let f = build_tsm(&[
            (b"a#!~#value", &[(10, 20), (30, 40)]),
            (b"b#!~#value", &[(5, 15)]),
        ]);
        let idx_start = u64::from_be_bytes(f[f.len() - 8..].try_into().unwrap()) as usize;
        let r = parse_index(&f[idx_start..f.len() - 8]).unwrap().unwrap();
        assert_eq!((r.min_ns, r.max_ns, r.keys.len()), (5, 40, 2));
    }

    #[test]
    fn truncated_index_is_an_error_not_a_panic() {
        let f = build_tsm(&[(b"a#!~#value", &[(10, 20)])]);
        let idx_start = u64::from_be_bytes(f[f.len() - 8..].try_into().unwrap()) as usize;
        assert!(parse_index(&f[idx_start..f.len() - 12]).is_err());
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
        let s = bucket_scan(&root, "b1");
        assert_eq!(
            (s.min_ns, s.max_ns, s.keys, s.tsm_files),
            (Some(50), Some(400), 2, 3)
        );
        fs::remove_dir_all(&root).unwrap();
    }
}
