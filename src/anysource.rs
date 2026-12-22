//! `SOURCE`: one mount for whatever InfluxDB data there is.
//!
//! [`detect`] looks at the folder (default `/source`) and tells what it is:
//!
//! | content | found by | what happens |
//! |---------|----------|--------------|
//! | InfluxDB 2.x data | `engine/data`, or `data/` with bucket IDs | read in place |
//! | InfluxDB 1.x data | `data/` with database folders | read in place |
//! | `influx backup` (2.x) | `*.manifest` with `buckets` | unpacked |
//! | `influxd backup -portable` (1.x) | `*.manifest` with `files` | unpacked |
//! | `influxd backup` (1.x, legacy) | `<db>.<rp>.<shard>.00` | unpacked |
//! | loose `.tsm` (`.tombstone`) files | any depth | linked |
//! | any other file with data, whatever its name | its content, see `files.rs` | linked, repaired or converted |
//!
//! The last five become an ordinary InfluxDB engine folder below `WORK_DIR`
//! (`data/<id>/autogen/<shard>/*.tsm`), so everything else - the decoder, InfluxDB's own
//! exporter for the check, one chunk per shard - works on them unchanged. The 2.x layout is
//! used for 1.x files too: the TSM format is the same.
//!
//! * Loose files are symlinked: no copy, no extra space.
//! * Shard archives have to be unpacked: TSM files are read at random positions, which a gzip
//!   stream cannot do. Finished shards are kept, so an interrupted run does not start over;
//!   after a successful run the folder is deleted ([`cleanup`]).
//!
//! The source itself is only read.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::Deserialize;

use crate::cli::{SourceArgs, DEFAULT_SOURCE};
use crate::files::{self, Covered, Found, What};
use crate::inspect::human_bytes;
use crate::location::{dir_names, Location, Origin};
use crate::progress::Throttle;
use crate::{ramdir, status, stop, timeutil, tsm};

/// What `SOURCE` contains.
#[derive(Debug)]
pub enum Kind {
    /// 2.x engine folder
    V2(PathBuf),
    /// 1.x data and WAL folder
    V1 { data: PathBuf, wal: PathBuf },
    /// a backup: one entry per bucket (2.x) or database / retention policy (1.x)
    Backup(Vec<Unit>),
    /// loose files below this path
    Loose(PathBuf),
}

/// One bucket or database / retention policy of a backup.
#[derive(Debug, Clone, PartialEq)]
pub struct Unit {
    /// 1 or 2
    pub version: u8,
    /// bucket ID (2.x), or an ID made from the names (1.x) - the folder name when unpacked
    pub id: String,
    /// bucket name / database
    pub name: String,
    /// organisation (2.x) / retention policy (1.x)
    pub sub: String,
    /// which backup it is from (its time stamp), part of the work folder's name
    pub set: String,
    pub shards: Vec<Shard>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Shard {
    pub id: u64,
    pub file: PathBuf,
    /// time range of the shard (2.x manifests only), RFC3339
    pub range: Option<(String, String)>,
}

impl Unit {
    pub fn describe(&self) -> String {
        if self.version == 2 {
            format!("bucket {} ({}), backup {}", self.id, self.name, self.set)
        } else {
            format!(
                "database {}, retention policy {}, backup {}",
                self.name, self.sub, self.set
            )
        }
    }

    /// InfluxDB's own monitoring data, not what anyone wants to migrate by default.
    pub fn is_system(&self) -> bool {
        self.name.starts_with('_')
    }

    /// Size of the archives.
    pub fn archive_bytes(&self) -> u64 {
        self.shards.iter().map(|s| file_len(&s.file)).sum()
    }
}

fn file_len(p: &Path) -> u64 {
    fs::metadata(p).map(|m| m.len()).unwrap_or(0)
}

// ---------------------------------------------------------------------------------------------
// detection
// ---------------------------------------------------------------------------------------------

/// What is in `SOURCE`; `None` if it is not used (the default folder does not exist or holds
/// nothing known), so ENGINE_PATH / DATA_PATH apply.
pub fn detect(src: &SourceArgs) -> Result<Option<Kind>> {
    let p = &src.source;
    let is_default = p == Path::new(DEFAULT_SOURCE);
    if !p.exists() {
        if is_default {
            return Ok(None);
        }
        bail!(
            "SOURCE {} not found - mount it, e.g. -v /path/to/files:{DEFAULT_SOURCE}:ro",
            p.display()
        );
    }
    let kind = detect_path(p)?;
    if kind.is_none() && !is_default {
        bail!(
            "nothing to migrate found in SOURCE {}: expected InfluxDB data (engine/ or data/), a backup \
             (*.manifest, or <db>.<rp>.<shard>.00), .tsm files, line protocol or annotated CSV",
            p.display()
        );
    }
    Ok(kind)
}

fn detect_path(p: &Path) -> Result<Option<Kind>> {
    if p.is_file() {
        let data = is_ext(p, "tsm") || files::sniff(p).is_some_and(|w| w.0 != What::Other);
        return Ok(data.then(|| Kind::Loose(p.to_path_buf())));
    }
    if p.join("engine/data").is_dir() {
        return Ok(Some(Kind::V2(p.join("engine"))));
    }
    let data = p.join("data");
    if data.is_dir() {
        let names = dir_names(&data);
        // bucket folders are 16 hex digits, database folders are named by the user
        if !names.is_empty() && names.iter().all(|n| is_id(n)) {
            return Ok(Some(Kind::V2(p.to_path_buf())));
        }
        if !names.is_empty() {
            return Ok(Some(Kind::V1 {
                data,
                wal: p.join("wal"),
            }));
        }
    }
    let units = backup_units(p)?;
    if !units.is_empty() {
        return Ok(Some(Kind::Backup(units)));
    }
    let mut all = Vec::new();
    files::all_files(p, &mut all);
    let data =
        |f: &PathBuf| is_ext(f, "tsm") || files::sniff(f).is_some_and(|w| w.0 != What::Other);
    Ok(all.iter().any(data).then(|| Kind::Loose(p.to_path_buf())))
}

fn is_ext(p: &Path, ext: &str) -> bool {
    p.extension().is_some_and(|e| e == ext)
}

fn is_id(n: &str) -> bool {
    n.len() == 16 && n.bytes().all(|b| b.is_ascii_hexdigit())
}

/// All files with extension `ext` below `dir`, sorted.
fn find_files(dir: &Path, ext: &str, out: &mut Vec<PathBuf>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    let mut entries: Vec<PathBuf> = rd.filter_map(|e| e.ok()).map(|e| e.path()).collect();
    entries.sort();
    for p in entries {
        // a real folder, not a link to one: no endless loops
        if fs::symlink_metadata(&p).is_ok_and(|m| m.is_dir()) {
            find_files(&p, ext, out);
        } else if is_ext(&p, ext) && p.is_file() {
            out.push(p);
        }
    }
}

// ---------------------------------------------------------------------------------------------
// backups
// ---------------------------------------------------------------------------------------------

/// Both manifest formats: 2.x has `buckets`, 1.x has `files`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    buckets: Option<Vec<MBucket>>,
    files: Option<Vec<MFile>>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MBucket {
    #[serde(rename = "bucketID")]
    bucket_id: String,
    bucket_name: String,
    #[serde(default)]
    organization_name: String,
    #[serde(default)]
    retention_policies: Option<Vec<MPolicy>>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MPolicy {
    #[serde(default)]
    shard_groups: Option<Vec<MGroup>>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MGroup {
    start_time: String,
    end_time: String,
    #[serde(default)]
    shards: Option<Vec<MShard>>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MShard {
    id: u64,
    #[serde(default)]
    file_name: String,
}
#[derive(Deserialize)]
struct MFile {
    database: Option<String>,
    policy: Option<String>,
    #[serde(rename = "shardID")]
    shard_id: u64,
    #[serde(rename = "fileName")]
    file_name: String,
}

/// File name from a manifest, inside the backup folder - never a path that leads out of it.
fn inside(dir: &Path, name: &str) -> Result<PathBuf> {
    let base = Path::new(name)
        .file_name()
        .with_context(|| format!("bad file name '{name}' in the manifest"))?;
    let p = dir.join(base);
    if !p.is_file() {
        bail!(
            "the backup is incomplete: {} is in the manifest, but the file is missing",
            p.display()
        );
    }
    Ok(p)
}

/// A stable 16-digit ID for a 1.x database / retention policy (the folder name when unpacked).
fn made_up_id(db: &str, rp: &str) -> String {
    let crc = |s: &[u8]| crc32fast::hash(s);
    let key = format!("{db}\0{rp}");
    format!("{:08x}{:08x}", crc(b"i2vm") | 1, crc(key.as_bytes()))
}

/// Every bucket / database of the backup in `dir`. With several backup sets in one folder, the
/// newest one that has it wins.
fn backup_units(dir: &Path) -> Result<Vec<Unit>> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    names.sort(); // names start with the time stamp: oldest first
    let mut units: BTreeMap<String, Unit> = BTreeMap::new();
    let manifests: Vec<&String> = names.iter().filter(|n| n.ends_with(".manifest")).collect();
    for m in &manifests {
        let set = m.trim_end_matches(".manifest").to_owned();
        let body = fs::read(dir.join(m))
            .with_context(|| format!("cannot read {}", dir.join(m).display()))?;
        let man: Manifest = serde_json::from_slice(&body)
            .with_context(|| format!("{m} is not a backup manifest i2vm knows"))?;
        for u in manifest_units(dir, &set, man).with_context(|| format!("backup {set}"))? {
            units.insert(u.id.clone(), u);
        }
    }
    if manifests.is_empty() {
        for u in legacy_units(dir, &names)? {
            units.insert(u.id.clone(), u);
        }
    }
    Ok(units.into_values().collect())
}

fn manifest_units(dir: &Path, set: &str, man: Manifest) -> Result<Vec<Unit>> {
    let mut out: Vec<Unit> = Vec::new();
    for b in man.buckets.unwrap_or_default() {
        if !is_id(&b.bucket_id) {
            bail!("bad bucket ID '{}' in the manifest", b.bucket_id);
        }
        let mut shards = Vec::new();
        for g in b
            .retention_policies
            .unwrap_or_default()
            .into_iter()
            .flat_map(|p| p.shard_groups.unwrap_or_default())
        {
            for s in g.shards.unwrap_or_default() {
                // no file: the shard expired while the backup was running
                if !s.file_name.is_empty() {
                    shards.push(Shard {
                        id: s.id,
                        file: inside(dir, &s.file_name)?,
                        range: Some((g.start_time.clone(), g.end_time.clone())),
                    });
                }
            }
        }
        out.push(Unit {
            version: 2,
            id: b.bucket_id,
            name: b.bucket_name,
            sub: b.organization_name,
            set: set.into(),
            shards,
        });
    }
    for f in man.files.unwrap_or_default() {
        let (Some(db), Some(rp)) = (f.database, f.policy) else {
            bail!("this manifest format (InfluxDB 2.0?) is not supported - restore the backup into an InfluxDB, or make a new one");
        };
        let shard = Shard {
            id: f.shard_id,
            file: inside(dir, &f.file_name)?,
            range: None,
        };
        add_v1(&mut out, set, &db, &rp, shard);
    }
    Ok(out)
}

fn add_v1(out: &mut Vec<Unit>, set: &str, db: &str, rp: &str, shard: Shard) {
    let id = made_up_id(db, rp);
    match out.iter_mut().find(|u| u.id == id) {
        Some(u) => u.shards.push(shard),
        None => out.push(Unit {
            version: 1,
            id,
            name: db.into(),
            sub: rp.into(),
            set: set.into(),
            shards: vec![shard],
        }),
    }
}

/// `<db>.<rp>.<shard, 5+ digits>.<nn>` -> (`<db>.<rp>`, shard, nn)
fn legacy_name(n: &str) -> Option<(&str, u64, u32)> {
    let (rest, inc) = n.rsplit_once('.')?;
    let (dbrp, shard) = rest.rsplit_once('.')?;
    let digits = |s: &str, min: usize| s.len() >= min && s.bytes().all(|b| b.is_ascii_digit());
    (digits(inc, 2) && digits(shard, 5) && dbrp.contains('.')).then_some(())?;
    Some((dbrp, shard.parse().ok()?, inc.parse().ok()?))
}

/// The 1.x backup format before `-portable`: plain tar files, no manifest.
fn legacy_units(dir: &Path, names: &[String]) -> Result<Vec<Unit>> {
    let mut out = Vec::new();
    for n in names {
        let Some((_, shard, inc)) = legacy_name(n) else {
            continue;
        };
        if inc > 0 {
            // a later increment holds files compacted from the ones in .00: reading both would
            // give those points twice
            bail!(
                "{n}: this folder holds an incremental backup (more than one file per shard), which i2vm cannot \
                 combine. Make a full backup into an empty folder: influxd backup -portable <folder>"
            );
        }
        let file = dir.join(n);
        // names may contain dots, so database and retention policy come from inside the archive
        let Some((db, rp)) = tar_db_rp(&file)? else {
            continue;
        };
        add_v1(
            &mut out,
            "legacy",
            &db,
            &rp,
            Shard {
                id: shard,
                file,
                range: None,
            },
        );
    }
    Ok(out)
}

/// Database and retention policy from the first path (`db/rp/shard/file`) in a shard archive.
fn tar_db_rp(file: &Path) -> Result<Option<(String, String)>> {
    let mut ar = tar::Archive::new(open_archive(file)?);
    for e in ar.entries()? {
        let e = e.with_context(|| format!("{} is not a shard archive", file.display()))?;
        let path = e.path()?.to_string_lossy().replace('\\', "/");
        let parts: Vec<&str> = path.split('/').collect();
        if parts.len() >= 4 {
            return Ok(Some((parts[0].to_owned(), parts[1].to_owned())));
        }
    }
    Ok(None) // an empty shard
}

/// Open a shard archive, gzip-compressed or not (told by the content, not the name).
fn open_archive(file: &Path) -> Result<Box<dyn Read>> {
    let mut f = fs::File::open(file).with_context(|| format!("cannot open {}", file.display()))?;
    let mut magic = [0u8; 2];
    let n = f.read(&mut magic)?;
    f.seek(SeekFrom::Start(0))?;
    let f = std::io::BufReader::with_capacity(1 << 20, f);
    Ok(if n == 2 && magic == [0x1f, 0x8b] {
        Box::new(flate2::bufread::MultiGzDecoder::new(f))
    } else {
        Box::new(f)
    })
}

/// Unpacked size of an archive: gzip stores it (modulo 4 GiB) in the last 4 bytes.
fn unpacked_len(file: &Path) -> u64 {
    let len = file_len(file);
    let read = || -> std::io::Result<Option<u64>> {
        let mut f = fs::File::open(file)?;
        let mut magic = [0u8; 2];
        f.read_exact(&mut magic)?;
        if magic != [0x1f, 0x8b] {
            return Ok(None);
        }
        f.seek(SeekFrom::End(-4))?;
        let mut b = [0u8; 4];
        f.read_exact(&mut b)?;
        Ok(Some(u32::from_le_bytes(b) as u64))
    };
    // never below the compressed size (more than 4 GiB, or several gzip members)
    read().ok().flatten().map_or(len, |n| n.max(len))
}

/// Pick the bucket (BUCKET_ID, BUCKET) or database (DATABASE, RETENTION_POLICY) of a backup.
pub fn select(units: &[Unit], src: &SourceArgs) -> Result<Unit> {
    let hits: Vec<&Unit> = units
        .iter()
        .filter(|u| {
            if u.version == 2 {
                src.bucket_id().map_or(true, |i| i == u.id)
                    && src.bucket().map_or(true, |b| b == u.name)
                    && src.influx_org().map_or(true, |o| o == u.sub)
            } else {
                src.database().map_or(true, |d| d == u.name)
                    && src.retention_policy().map_or(true, |r| r == u.sub)
            }
        })
        .collect();
    let v2 = units.iter().any(|u| u.version == 2);
    let named = if v2 {
        src.bucket_id().or(src.bucket()).is_some()
    } else {
        src.database().is_some()
    };
    // without a name, InfluxDB's own monitoring data does not count as a candidate
    let hits: Vec<&Unit> = hits
        .into_iter()
        .filter(|u| named || !u.is_system())
        .collect();
    if let [one] = hits[..] {
        return Ok(one.clone());
    }
    let list: Vec<String> = units
        .iter()
        .map(|u| {
            if u.version == 2 {
                format!("{} ({})", u.id, u.name)
            } else {
                format!("{}/{}", u.name, u.sub)
            }
        })
        .collect();
    bail!(
        "{}: set {}. In this backup: {}",
        if hits.is_empty() {
            "not found in the backup"
        } else {
            "the backup holds more than one"
        },
        if v2 {
            "BUCKET_ID or BUCKET (name)"
        } else {
            "DATABASE and, if it has several, RETENTION_POLICY"
        },
        list.join(", ")
    )
}

/// Unpack the shards of `u` into an engine folder and return that folder.
fn unpack(u: &Unit, work: &Path) -> Result<PathBuf> {
    let base = work.join(format!("{}-{}", u.set, u.id));
    let shards_dir = base.join("data").join(&u.id).join("autogen");
    fs::create_dir_all(&shards_dir)
        .with_context(|| format!("cannot create {}", shards_dir.display()))?;
    let todo: Vec<&Shard> = u
        .shards
        .iter()
        .filter(|s| !shards_dir.join(s.id.to_string()).is_dir())
        .collect();
    if todo.is_empty() {
        log!("backup is already unpacked in {}", base.display());
        return Ok(base);
    }
    let need: u64 = todo.iter().map(|s| unpacked_len(&s.file)).sum();
    let free = ramdir::free_bytes(work);
    log!(
        "unpacking {} of {} shards ({}) to {} ({} free)",
        todo.len(),
        u.shards.len(),
        human_bytes(need),
        base.display(),
        human_bytes(free)
    );
    if free > 0 && free < need + (64 << 20) {
        bail!(
            "not enough space to unpack the backup: {} needed, {} free in {}. Mount a folder with more space and \
             set WORK_DIR to it, e.g. -v /mnt/disk/tmp:/work -e WORK_DIR=/work",
            human_bytes(need),
            human_bytes(free),
            work.display()
        );
    }
    let mut thr = Throttle::new(Duration::from_secs(10));
    let mut done = 0u64;
    for (i, s) in todo.iter().enumerate() {
        // unpack next to the final folder, rename when complete: a shard folder is never partial
        let part = shards_dir.with_file_name(format!("{}.part", s.id));
        let _ = fs::remove_dir_all(&part);
        fs::create_dir_all(&part)?;
        unpack_shard(&s.file, &part, &mut |n| {
            done += n;
            if thr.ready() {
                let line = format!(
                    "unpacking shard {} ({}/{}) · {} of ~{} ({:.0}%)",
                    s.id,
                    i + 1,
                    todo.len(),
                    human_bytes(done),
                    human_bytes(need),
                    (done as f64 / need.max(1) as f64 * 100.0).min(100.0)
                );
                log!("  {line}");
                status::set_activity(&line);
            }
        })
        .with_context(|| format!("unpacking {}", s.file.display()))?;
        fs::rename(&part, shards_dir.join(s.id.to_string()))?;
    }
    log!("unpacked {}", human_bytes(done));
    Ok(base)
}

/// Unpack the TSM files and tombstones of one shard archive into `dir` (flat; the index folder
/// and the fields file are not needed). `on_bytes(n)`: progress.
fn unpack_shard(file: &Path, dir: &Path, on_bytes: &mut dyn FnMut(u64)) -> Result<()> {
    let mut ar = tar::Archive::new(open_archive(file)?);
    let mut buf = vec![0u8; 1 << 20];
    for e in ar.entries()? {
        let mut e = e.context("damaged or incomplete archive")?;
        let path = e.path()?.into_owned();
        // only the file name counts, so an archive cannot write outside of `dir`
        let Some(name) = path.file_name() else {
            continue;
        };
        if !e.header().entry_type().is_file()
            || !(is_ext(&path, "tsm") || is_ext(&path, "tombstone"))
        {
            continue;
        }
        let mut out = fs::File::create(dir.join(name))?;
        loop {
            stop::check()?;
            let n = e.read(&mut buf).context("damaged or incomplete archive")?;
            if n == 0 {
                break;
            }
            out.write_all(&buf[..n])?;
            on_bytes(n as u64);
        }
    }
    // read to the end: gzip checks its checksum there
    std::io::copy(&mut ar.into_inner(), &mut std::io::sink()).context("damaged archive")?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// loose files
// ---------------------------------------------------------------------------------------------

const LOOSE_ID: &str = "00000000000100fe";

/// A group of loose TSM files that belong to one time span: becomes one shard folder.
#[derive(Debug)]
pub struct Group {
    pub min: i64,
    pub max: i64,
    pub files: Vec<PathBuf>,
}

/// Is the index of this TSM file readable? Without it nothing in the file has a name: a copy
/// that was cut off, for example. One such file must not stop the import of all others.
fn has_index(f: &Path) -> bool {
    tsm::file_range(f).is_ok()
}

/// The files in `p` that InfluxDB would read by their name, without exact copies.
fn plain_files(p: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    if p.is_file() {
        if is_ext(p, "tsm") && has_index(p) {
            files.push(p.to_path_buf());
        }
        return files;
    }
    find_files(p, "tsm", &mut files);
    let mut seen = std::collections::HashSet::new();
    files.retain(|f| {
        if !has_index(f) {
            return false; // named by odd_files
        }
        let new = fingerprint(f).map_or(true, |k| seen.insert(k));
        if !new {
            log!(
                "NOTE: {} is a copy of another file and left out",
                f.display()
            );
        }
        new
    });
    files
}

/// Size and checksum of the end of a file: for a TSM file that is its index, with the time and
/// place of every block.
fn fingerprint(f: &Path) -> Option<(u64, u32)> {
    let mut h = fs::File::open(f).ok()?;
    let len = h.metadata().ok()?.len();
    h.seek(SeekFrom::Start(len.saturating_sub(1 << 20))).ok()?;
    let mut b = Vec::new();
    h.read_to_end(&mut b).ok()?;
    Some((len, crc32fast::hash(&b)))
}

/// All other files with data in `p`, compared with the plain ones.
pub fn odd_files(p: &Path) -> Vec<Found> {
    let mut all = Vec::new();
    if p.is_file() {
        all.push(p.to_path_buf());
    } else {
        files::all_files(p, &mut all);
    }
    let (plain, odd): (Vec<PathBuf>, Vec<PathBuf>) = all
        .into_iter()
        .partition(|f| is_ext(f, "tsm") && has_index(f));
    let mut odd: Vec<Found> = odd.iter().filter_map(|f| files::look(f, p)).collect();
    let mut covered = covered_by(&plain, &odd);
    files::compare_with(&mut odd, &mut covered);
    odd
}

/// What `plain` files have in the time of the others.
pub fn covered_by(plain: &[PathBuf], odd: &[Found]) -> Covered {
    let mut c = Covered::default();
    for f in plain {
        let r = tsm::file_range(f).ok().flatten();
        let near = |o: &Found| matches!((&r, o.range), (Some(r), Some((a, b))) if r.min_ns <= b && r.max_ns >= a);
        if odd.iter().any(near) {
            let _ = c.add(f);
        }
    }
    c
}

/// The files a run with single files has used, or the set-aside ones of ASIDE=only.
pub fn loose_read(root: &Path, src: &SourceArgs) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = Vec::new();
    if src.aside == crate::cli::Aside::Only {
        return v;
    }
    for f in plain_files(root) {
        v.extend(tombstone(&f));
        v.push(f);
    }
    for f in odd_files(root).into_iter().filter(|f| f.used) {
        v.extend(tombstone(&f.path));
        v.push(f.path);
    }
    v
}

/// The loose files of `p` by time span (= chunk).
pub fn loose_groups(p: &Path) -> Result<Vec<Group>> {
    groups_of(plain_files(p), p)
}

/// Sort files into shards.
///
/// Files from the same (numbered) shard folder stay together. Others are grouped by time:
/// files whose ranges overlap go into one group, so the groups do not overlap - what one chunk
/// per shard needs.
fn groups_of(files: Vec<PathBuf>, p: &Path) -> Result<Vec<Group>> {
    // the shard folder of a file, if it is in one (InfluxDB names them by number)
    let shard_dir = |f: &Path| -> Option<PathBuf> {
        let d = f.parent()?;
        let n = d.file_name()?.to_str()?;
        (d != p && !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())).then(|| d.to_path_buf())
    };
    // shard folders of different buckets / retention policies must not be mixed: the same
    // series could be in both
    let units: BTreeSet<PathBuf> = files
        .iter()
        .filter_map(|f| shard_dir(f))
        .filter_map(|d| d.parent().map(Path::to_path_buf))
        .collect();
    if units.len() > 1 {
        let l: Vec<String> = units.iter().map(|u| u.display().to_string()).collect();
        bail!("the shard folders belong to different buckets or retention policies: set SOURCE to one of {}", l.join(", "));
    }
    let mut by_dir: BTreeMap<PathBuf, Group> = BTreeMap::new();
    for f in files {
        let r = tsm::file_range(&f).with_context(|| format!("cannot read {}", f.display()))?;
        let Some(r) = r else { continue }; // no data
        let g = by_dir
            .entry(shard_dir(&f).unwrap_or_else(|| f.clone()))
            .or_insert(Group {
                min: r.min_ns,
                max: r.max_ns,
                files: vec![],
            });
        g.min = g.min.min(r.min_ns);
        g.max = g.max.max(r.max_ns);
        g.files.push(f);
    }
    let mut groups: Vec<Group> = by_dir.into_values().collect();
    groups.sort_by_key(|g| g.min);
    let mut out: Vec<Group> = Vec::new();
    for g in groups {
        match out.last_mut() {
            Some(l) if g.min <= l.max => {
                l.max = l.max.max(g.max);
                l.files.extend(g.files);
            }
            _ => out.push(g),
        }
    }
    Ok(out)
}

/// Make an engine folder of the files: links, and new files for what has to be repaired or
/// converted. Returns the folder and the number of files used. It is made once per set of files,
/// so looking at a source again does not disturb a run that reads it.
///
/// `with_plain`: use the `plain` files, too, or only as what is there already (ASIDE).
fn link(
    plain: &[PathBuf],
    with_plain: bool,
    odd: &[Found],
    root: &Path,
    work: &Path,
) -> Result<(PathBuf, usize)> {
    let used: Vec<&Found> = odd.iter().filter(|f| f.used).collect();
    let count = used.len() + if with_plain { plain.len() } else { 0 };
    if count == 0 {
        bail!("no usable data in {}", root.display());
    }
    // the same files give the same folder
    let mut sign = with_plain.to_string();
    for p in plain.iter().chain(used.iter().map(|f| &f.path)) {
        let m = fs::metadata(p).with_context(|| format!("cannot read {}", p.display()))?;
        sign += &format!("{}\0{}\0{:?}\n", p.display(), m.len(), m.modified().ok());
    }
    let base = work.join(format!("files-{:08x}", crc32fast::hash(sign.as_bytes())));
    let done = base.join("complete");
    if done.is_file() {
        return Ok((base, count));
    }
    let _ = fs::remove_dir_all(&base);
    let made = base.join("made");
    fs::create_dir_all(&made).with_context(|| format!("cannot create {}", made.display()))?;

    // converting needs space: about a third of plain text, up to three times a compressed file
    let need: u64 = used
        .iter()
        .filter(|f| f.what != What::Tsm)
        .map(|f| f.bytes * 3)
        .sum();
    let free = ramdir::free_bytes(work);
    if need > 0 && free > 0 && free < need {
        bail!(
            "not enough space to convert the files: up to {} needed, {} free in {}. Mount a folder with more space \
             and set WORK_DIR to it, e.g. -v /mnt/disk/tmp:/work -e WORK_DIR=/work",
            human_bytes(need),
            human_bytes(free),
            work.display()
        );
    }
    let mut files = if with_plain {
        plain.to_vec()
    } else {
        Vec::new()
    };
    let mut covered = covered_by(plain, odd);
    for (n, f) in used.iter().enumerate() {
        for new in files::make_readable(f, &made, n, &mut covered)? {
            // deletions belong to the file
            if let Some(t) = tombstone(&f.path).filter(|_| new != f.path) {
                symlink(&t.canonicalize()?, &new.with_extension("tombstone"))?;
            }
            files.push(new);
        }
    }
    for (i, g) in groups_of(files, root)?.iter().enumerate() {
        let dir = base
            .join("data")
            .join(LOOSE_ID)
            .join("autogen")
            .join((i + 1).to_string());
        fs::create_dir_all(&dir).with_context(|| format!("cannot create {}", dir.display()))?;
        for (k, f) in g.files.iter().enumerate() {
            // numbered, because files from different folders often have the same name
            let stem = format!(
                "{k:06}-{}",
                f.file_stem().unwrap_or_default().to_string_lossy()
            );
            // the links have to work from another folder
            symlink(&f.canonicalize()?, &dir.join(format!("{stem}.tsm")))?;
            if let Some(tomb) = tombstone(f) {
                symlink(
                    &tomb.canonicalize()?,
                    &dir.join(format!("{stem}.tombstone")),
                )?;
            }
        }
    }
    fs::write(&done, "")?;
    Ok((base, count))
}

/// ASIDE: only the files InfluxDB has set aside in the bucket or retention policy `loc`.
pub fn aside(loc: &Location, src: &SourceArgs) -> Result<Location> {
    let dirs = rp_dirs(loc);
    let found = files::set_aside(&dirs);
    let used = found.iter().filter(|f| f.used).count();
    if used == 0 {
        bail!(
            "{}: InfluxDB has set aside no files that could be used",
            loc.describe()
        );
    }
    let work = src
        .work_dir
        .clone()
        .unwrap_or_else(|| std::env::temp_dir().join("i2vm-work"));
    // compared with what InfluxDB reads: only what is missing there
    let plain: Vec<PathBuf> = {
        let mut v = Vec::new();
        for d in &dirs {
            find_files(d, "tsm", &mut v);
        }
        v
    };
    let (base, _) = link(&plain, false, &found, &dirs[0], &work)?;
    if let Ok(mut g) = MADE.lock() {
        g.insert(base.clone());
    }
    Ok(Location {
        version: 2,
        data_root: base.join("data"),
        wal_root: base.join("wal"),
        db: LOOSE_ID.into(),
        rp: None,
        read_ahead: loc.read_ahead,
        origin: Some(Origin {
            label: format!("{used} files set aside in {}", loc.describe()),
            bucket: false,
            database: None,
        }),
        view: None,
    })
}

/// The deletions for a TSM file: `x.tombstone` for `x.tsm`, also if that is called `x.tsm.bad`.
pub fn tombstone(f: &Path) -> Option<PathBuf> {
    let name = f.file_name()?.to_str()?;
    let stem = name.split_once(".tsm").map_or(name, |(s, _)| s);
    let t = f.with_file_name(format!("{stem}.tombstone"));
    t.is_file().then_some(t)
}

/// The folders with the shards of a bucket or retention policy.
pub fn rp_dirs(loc: &Location) -> Vec<PathBuf> {
    match &loc.rp {
        Some(rp) => vec![loc.own_data_dir().join(rp)],
        None => dir_names(&loc.own_data_dir())
            .iter()
            .map(|n| loc.own_data_dir().join(n))
            .collect(),
    }
}

#[cfg(unix)]
pub fn symlink(target: &Path, link: &Path) -> Result<()> {
    std::os::unix::fs::symlink(target, link)
        .with_context(|| format!("cannot link {}", link.display()))
}
#[cfg(not(unix))]
pub fn symlink(target: &Path, link: &Path) -> Result<()> {
    fs::copy(target, link)
        .map(|_| ())
        .with_context(|| format!("cannot copy to {}", link.display()))
}

// ---------------------------------------------------------------------------------------------

/// The folders made by this process, for [`cleanup`].
static MADE: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

/// Resolve `SOURCE`. 1.x / 2.x data folders only set the paths in `src` (`None`: go on with
/// those); backups and loose files are made readable and returned.
pub fn resolve(src: &mut SourceArgs) -> Result<Option<Location>> {
    let Some(kind) = detect(src)? else {
        return Ok(None);
    };
    let work = src
        .work_dir
        .clone()
        .unwrap_or_else(|| std::env::temp_dir().join("i2vm-work"));
    let (base, id, origin) = match kind {
        Kind::V2(engine) => {
            src.engine_path = engine;
            src.influx_version = crate::cli::InfluxVersion::V2;
            return Ok(None);
        }
        Kind::V1 { data, wal } => {
            src.data_path = data;
            src.wal_path = wal;
            src.influx_version = crate::cli::InfluxVersion::V1;
            return Ok(None);
        }
        Kind::Backup(units) => {
            let u = select(&units, src)?;
            log!("source: {}", u.describe());
            if u.shards.is_empty() {
                bail!("this backup has no data for {}", u.describe());
            }
            fs::create_dir_all(&work)
                .with_context(|| format!("cannot create {}", work.display()))?;
            let base = unpack(&u, &work)?;
            let names = (u.version == 1).then(|| (u.name.clone(), u.sub.clone()));
            (
                base,
                u.id.clone(),
                Origin {
                    label: u.describe(),
                    bucket: u.version == 2,
                    database: names,
                },
            )
        }
        Kind::Loose(p) => {
            let odd = odd_files(&p);
            for f in odd.iter().filter(|f| !f.used) {
                log!("NOTE: {} is not used: {}", f.name, f.note);
            }
            // a file whose data is there anyway is no loss; the others may be one
            let lost: Vec<&str> = odd
                .iter()
                .filter(|f| !f.used && f.there == 0 && f.what != What::Other)
                .map(|f| f.name.as_str())
                .collect();
            if !lost.is_empty() {
                crate::status::warn(&format!(
                    "{} file(s) of {} cannot be read and are not part of this import or its check: {}",
                    lost.len(),
                    p.display(),
                    lost.join(", ")
                ));
            }
            let (base, n) = link(&plain_files(&p), true, &odd, &p, &work)?;
            let label = format!("{n} files in {}", p.display());
            log!("source: {label}");
            (
                base,
                LOOSE_ID.to_owned(),
                Origin {
                    label,
                    bucket: false,
                    database: None,
                },
            )
        }
    };
    if let Ok(mut g) = MADE.lock() {
        g.insert(base.clone());
    }
    Ok(Some(Location {
        version: 2,
        data_root: base.join("data"),
        wal_root: base.join("wal"),
        db: id,
        rp: None,
        read_ahead: src.read_ahead * 1024 * 1024,
        origin: Some(origin),
        view: None,
    }))
}

/// Delete the unpacked / linked files after a successful run (never the source).
pub fn made(dir: &Path) {
    if let Ok(mut g) = MADE.lock() {
        g.insert(dir.to_path_buf());
    }
}

pub fn cleanup() {
    let made = MADE.lock().map(|mut g| std::mem::take(&mut *g));
    for d in made.unwrap_or_default() {
        let _ = fs::remove_dir_all(&d);
        // the work folder too, if nothing else is in it
        if let Some(p) = d.parent() {
            let _ = fs::remove_dir(p);
        }
    }
}

/// First and last shard boundary of a backup unit (2.x), for `inspect`.
pub fn unit_range(u: &Unit) -> (String, String) {
    let t = |s: &String| timeutil::parse_time(s).ok();
    let min = u
        .shards
        .iter()
        .filter_map(|s| s.range.as_ref())
        .filter_map(|r| t(&r.0))
        .min();
    let max = u
        .shards
        .iter()
        .filter_map(|s| s.range.as_ref())
        .filter_map(|r| t(&r.1))
        .max();
    let f = |v: Option<timeutil::Time>| v.map(timeutil::rfc3339).unwrap_or_else(|| "-".into());
    (f(min), f(max))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tsm::tests::build_tsm;

    fn tmp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("i2vm-any-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    /// A shard archive like InfluxDB writes it, with an index file that must be ignored.
    fn shard_tar(prefix: &str, gz: bool) -> Vec<u8> {
        let mut b = tar::Builder::new(Vec::new());
        for (n, body) in [
            ("000000001-000000001.tsm", &b"tsm-data"[..]),
            ("000000001-000000001.tombstone", b"tomb"),
            ("index/0/L0.tsl", b"idx"),
        ] {
            let mut h = tar::Header::new_gnu();
            h.set_size(body.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            b.append_data(&mut h, format!("{prefix}/{n}"), body)
                .unwrap();
        }
        let t = b.into_inner().unwrap();
        if !gz {
            return t;
        }
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        e.write_all(&t).unwrap();
        e.finish().unwrap()
    }

    #[test]
    fn v2_backup() {
        let d = tmp("v2");
        fs::write(
            d.join("20260101T000000Z.7.tar.gz"),
            shard_tar("6613aae8b26feb5a/autogen/7", true),
        )
        .unwrap();
        fs::write(
            d.join("20260101T000000Z.manifest"),
            r#"{"manifestVersion":2,"kv":{"fileName":"x.bolt.gz","size":1,"compression":1},"buckets":[
              {"organizationID":"1","organizationName":"home","bucketID":"6613aae8b26feb5a","bucketName":"vbus","defaultRetentionPolicy":"autogen",
               "retentionPolicies":[{"name":"autogen","shardGroups":[{"id":7,"startTime":"2025-12-29T00:00:00Z","endTime":"2026-01-05T00:00:00Z",
                 "shards":[{"id":7,"shardOwners":[],"fileName":"20260101T000000Z.7.tar.gz","size":1,"compression":1}]}],"subscriptions":[]}]},
              {"organizationID":"1","organizationName":"home","bucketID":"00000000000000aa","bucketName":"_monitoring","retentionPolicies":null}]}"#,
        )
        .unwrap();
        let Some(Kind::Backup(units)) = detect_path(&d).unwrap() else {
            panic!()
        };
        assert_eq!(units.len(), 2);
        let u = units.iter().find(|u| u.name == "vbus").unwrap();
        assert_eq!(
            unit_range(u),
            ("2025-12-29T00:00:00Z".into(), "2026-01-05T00:00:00Z".into())
        );
        let base = unpack(u, &d.join("work")).unwrap();
        let shard = base.join("data/6613aae8b26feb5a/autogen/7");
        assert_eq!(
            fs::read(shard.join("000000001-000000001.tsm")).unwrap(),
            b"tsm-data"
        );
        assert_eq!(fs::read_dir(&shard).unwrap().count(), 2); // no index file
                                                              // a file from the manifest is missing: refused, not skipped
        fs::remove_file(d.join("20260101T000000Z.7.tar.gz")).unwrap();
        assert!(format!("{:#}", detect_path(&d).unwrap_err()).contains("incomplete"));
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn v1_backups_portable_and_legacy() {
        let d = tmp("v1");
        fs::write(
            d.join("20260101T000000Z.s3.tar.gz"),
            shard_tar("home/autogen/3", true),
        )
        .unwrap();
        fs::write(
            d.join("20260101T000000Z.manifest"),
            r#"{"meta":{"fileName":"x.meta","size":1},"limited":false,"files":[{"database":"home","policy":"autogen","shardID":3,"fileName":"20260101T000000Z.s3.tar.gz","size":1,"lastModified":0}]}"#,
        )
        .unwrap();
        let Some(Kind::Backup(u)) = detect_path(&d).unwrap() else {
            panic!()
        };
        assert_eq!(
            (
                u[0].version,
                u[0].name.as_str(),
                u[0].sub.as_str(),
                u[0].shards[0].id
            ),
            (1, "home", "autogen", 3)
        );
        assert!(is_id(&u[0].id));

        // legacy: names with dots, uncompressed, increments refused
        let l = tmp("v1l");
        fs::write(l.join("meta.00"), "m").unwrap();
        fs::write(
            l.join("my.db.auto.gen.00003.00"),
            shard_tar("my.db/auto.gen/3", false),
        )
        .unwrap();
        let Some(Kind::Backup(u)) = detect_path(&l).unwrap() else {
            panic!()
        };
        assert_eq!(
            (u[0].name.as_str(), u[0].sub.as_str()),
            ("my.db", "auto.gen")
        );
        fs::write(l.join("my.db.auto.gen.00003.01"), "x").unwrap();
        assert!(format!("{:#}", detect_path(&l).unwrap_err()).contains("incremental"));
        fs::remove_dir_all(&d).unwrap();
        fs::remove_dir_all(&l).unwrap();
    }

    #[test]
    fn damaged_archive_is_an_error() {
        let d = tmp("bad");
        let mut b = shard_tar("home/autogen/3", true);
        b.truncate(b.len() - 9);
        fs::write(d.join("a.tar.gz"), &b).unwrap();
        fs::create_dir(d.join("out")).unwrap();
        assert!(unpack_shard(&d.join("a.tar.gz"), &d.join("out"), &mut |_| {}).is_err());
        fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn loose_files_are_grouped_by_time_and_linked() {
        let d = tmp("loose");
        let f = |p: &str, lo, hi| {
            let p = d.join(p);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            fs::write(p, build_tsm(&[(b"m#!~#f", &[(lo, hi)])])).unwrap();
        };
        // the same file name in two folders; a and b overlap, c is later
        f("x/000000001-000000001.tsm", 100, 200);
        f("y/000000001-000000001.tsm", 150, 300);
        f("c.tsm", 400, 500);
        fs::write(d.join("c.tombstone"), "t").unwrap();
        assert!(matches!(detect_path(&d).unwrap(), Some(Kind::Loose(_))));
        let work = tmp("loosework");
        let (base, n) = link(&plain_files(&d), true, &[], &d, &work).unwrap();
        assert_eq!(n, 3);
        let shards = base.join("data").join(LOOSE_ID).join("autogen");
        assert_eq!(dir_names(&shards), ["1", "2"]);
        assert_eq!(fs::read_dir(shards.join("1")).unwrap().count(), 2);
        assert_eq!(
            fs::read_to_string(shards.join("2/000000-c.tombstone")).unwrap(),
            "t"
        );
        // shard folders of two buckets: refused
        f("b1/autogen/1/a.tsm", 1, 2);
        f("b2/autogen/2/a.tsm", 3, 4);
        assert!(format!("{:#}", loose_groups(&d).unwrap_err()).contains("different buckets"));
        fs::remove_dir_all(&d).unwrap();
        fs::remove_dir_all(&work).unwrap();
    }

    #[test]
    fn data_folders() {
        let d = tmp("dirs");
        fs::create_dir_all(d.join("a/engine/data/6613aae8b26feb5a")).unwrap();
        fs::create_dir_all(d.join("b/data/6613aae8b26feb5a")).unwrap();
        fs::create_dir_all(d.join("c/data/home/autogen")).unwrap();
        fs::create_dir_all(d.join("e")).unwrap();
        assert!(
            matches!(detect_path(&d.join("a")).unwrap(), Some(Kind::V2(p)) if p.ends_with("engine"))
        );
        assert!(
            matches!(detect_path(&d.join("b")).unwrap(), Some(Kind::V2(p)) if p.ends_with("b"))
        );
        assert!(matches!(
            detect_path(&d.join("c")).unwrap(),
            Some(Kind::V1 { .. })
        ));
        assert!(detect_path(&d.join("e")).unwrap().is_none());
        fs::remove_dir_all(&d).unwrap();
    }
}
