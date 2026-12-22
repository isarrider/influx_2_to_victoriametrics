//! Where the data to migrate lives on disk - InfluxDB 1.x or 2.x.
//!
//! Both versions use the same storage engine (TSM files + WAL), only the directory layout and
//! the naming differ:
//!
//! | version | data                                              | WAL                                  | unit            |
//! |---------|---------------------------------------------------|--------------------------------------|-----------------|
//! | 2.x     | `<ENGINE_PATH>/data/<bucket-id>/autogen/<shard>`  | `<ENGINE_PATH>/wal/<bucket-id>/...`  | bucket          |
//! | 1.x     | `<DATA_PATH>/<database>/<retention-policy>/<shard>` | `<WAL_PATH>/<database>/<rp>/...`   | database + RP   |
//!
//! `SOURCE` (see `anysource`) comes first: it also covers backups and loose TSM files, which are
//! turned into a 2.x layout.
//!
//! `INFLUX_VERSION=auto` (default) picks 2.x if `<ENGINE_PATH>/data` exists, else 1.x if
//! `DATA_PATH` exists.

use std::path::PathBuf;

use anyhow::{bail, Result};

use crate::cli::{InfluxVersion, SourceArgs};
use crate::influx;

/// A resolved source: one bucket (2.x) or one database / retention policy (1.x).
#[derive(Clone, Debug)]
pub struct Location {
    /// 1 or 2
    pub version: u8,
    /// directory that contains one folder per bucket / database
    pub data_root: PathBuf,
    /// same for the WAL
    pub wal_root: PathBuf,
    /// bucket ID (2.x) or database name (1.x)
    pub db: String,
    /// retention policy folder to read; `None` = all (2.x: there is only `autogen`)
    pub rp: Option<String>,
    /// read-ahead window of the native decoder in bytes (READ_AHEAD, 0 = off)
    pub read_ahead: u64,
    /// backup or loose files: where the data really came from (`None`: InfluxDB's own folder)
    pub origin: Option<Origin>,
}

/// The original source of an unpacked backup or of linked loose files.
#[derive(Clone, Debug)]
pub struct Origin {
    /// for the log and the status page
    pub label: String,
    /// the folder name is a real bucket ID (2.x backup)
    pub bucket: bool,
    /// database and retention policy (1.x backup)
    pub database: Option<(String, String)>,
}

impl Location {
    /// For the log, e.g. `bucket 6613aae8b26feb5a` or `database ha, retention policy autogen`.
    pub fn describe(&self) -> String {
        if let Some(o) = &self.origin {
            return o.label.clone();
        }
        match (self.version, &self.rp) {
            (2, _) => format!("bucket {}", self.db),
            (_, Some(rp)) => format!("database {}, retention policy {rp}", self.db),
            (_, None) => format!("database {}", self.db),
        }
    }

    /// `<data_root>/<db>`
    pub fn data_dir(&self) -> PathBuf {
        self.data_root.join(&self.db)
    }

    /// `<wal_root>/<db>`
    pub fn wal_dir(&self) -> PathBuf {
        self.wal_root.join(&self.db)
    }

    /// The 2.x engine directory (parent of `data`), for `influxd inspect export-lp`.
    pub fn engine_path(&self) -> PathBuf {
        self.data_root
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| self.data_root.clone())
    }
}

/// Sorted names of the subdirectories of `dir`.
pub fn dir_names(dir: &std::path::Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

/// Retention-policy folders of a 1.x database folder (without the `_series` index folder).
pub fn rp_names(db_dir: &std::path::Path) -> Vec<String> {
    dir_names(db_dir)
        .into_iter()
        .filter(|n| !n.starts_with('_'))
        .collect()
}

/// Which InfluxDB version the mounted data is.
pub fn version(src: &SourceArgs) -> Result<u8> {
    match src.influx_version {
        InfluxVersion::V1 => Ok(1),
        InfluxVersion::V2 => Ok(2),
        InfluxVersion::Auto => {
            if src.engine_path.join("data").is_dir() {
                Ok(2)
            } else if src.data_path.is_dir() {
                Ok(1)
            } else {
                bail!(
                    "no InfluxDB data found: neither {}/data (2.x, ENGINE_PATH) nor {} (1.x, DATA_PATH). \
                     Mount the data read-only, e.g. -v influxdb2-data:/var/lib/influxdb2:ro (2.x), \
                     -v influxdb-data:/var/lib/influxdb:ro (1.x), or anything (data folder, backup, \
                     .tsm files) with -v /path:/source:ro",
                    src.engine_path.display(),
                    src.data_path.display()
                )
            }
        }
    }
}

/// Resolve the source from the options (2.x: BUCKET_ID / BUCKET; 1.x: DATABASE / RETENTION_POLICY).
pub fn resolve(src: &mut SourceArgs) -> Result<Location> {
    let loc = resolve_folder(src)?;
    if src.aside {
        if loc.origin.is_some() {
            bail!("ASIDE is for the data folder of an InfluxDB; loose files are looked at in any case");
        }
        return crate::anysource::aside(&loc, src);
    }
    Ok(loc)
}

/// How many files InfluxDB keeps for this bucket between `lo` and `hi` (ns): everything in the
/// folders of its shards (data, index, WAL) and its series file.
pub fn count_files(loc: &Location, lo: i64, hi: i64) -> u64 {
    let count = |dir: &std::path::Path| {
        let mut v = Vec::new();
        crate::files::all_files(dir, &mut v);
        v.len() as u64
    };
    let mut n = count(&loc.data_dir().join("_series"));
    for rp in crate::anysource::rp_dirs(loc) {
        let name = rp.file_name().unwrap_or_default().to_owned();
        if name == "_series" {
            continue;
        }
        for shard in dir_names(&rp) {
            let mut files = Vec::new();
            crate::files::all_files(&rp.join(&shard), &mut files);
            let tsm = |f: &&std::path::PathBuf| f.extension().is_some_and(|e| e == "tsm");
            let ranges: Vec<_> = files
                .iter()
                .filter(tsm)
                .filter_map(|f| crate::tsm::file_range(f).ok().flatten())
                .collect();
            // a shard without TSM files has its data in the WAL
            if ranges.is_empty() || ranges.iter().any(|r| r.min_ns < hi && r.max_ns >= lo) {
                n += files.len() as u64 + count(&loc.wal_dir().join(&name).join(&shard));
            }
        }
    }
    n
}

/// Tell the user about files of this bucket that InfluxDB does not read.
pub fn note_aside(loc: &Location) {
    // nobody should have to find out by a gap in a chart, years later
    if loc.origin.is_none() {
        let found = crate::files::set_aside(&crate::anysource::rp_dirs(loc));
        for f in &found {
            log!(
                "NOTE: InfluxDB does not read {} ({}): {}",
                f.name,
                crate::inspect::human_bytes(f.bytes),
                f.note
            );
        }
        let n = found.iter().filter(|f| f.used).count();
        if n > 0 {
            let w = format!(
                "InfluxDB has set aside {n} file(s) of {} with data that is missing in the others. They can be imported on \
                 their own: choose them in the page, or run again with ASIDE=true.",
                loc.describe()
            );
            log!("NOTE: {w}");
            crate::status::warn(&w);
        }
    }
}

fn resolve_folder(src: &mut SourceArgs) -> Result<Location> {
    if let Some(loc) = crate::anysource::resolve(src)? {
        return Ok(loc);
    }
    if version(src)? == 2 {
        let id = influx::resolve_bucket(src)?;
        return Ok(Location {
            version: 2,
            data_root: src.engine_path.join("data"),
            wal_root: src.engine_path.join("wal"),
            db: id,
            rp: None,
            read_ahead: src.read_ahead * 1024 * 1024,
            origin: None,
        });
    }
    let dbs = dir_names(&src.data_path);
    let Some(db) = src.database().map(str::to_owned) else {
        bail!(
            "InfluxDB 1.x: set DATABASE. Databases in {}: {} (run `i2vm inspect` for details)",
            src.data_path.display(),
            if dbs.is_empty() {
                "none".into()
            } else {
                dbs.join(", ")
            }
        );
    };
    if !dbs.contains(&db) {
        bail!(
            "database '{db}' not found in {} (there: {})",
            src.data_path.display(),
            dbs.join(", ")
        );
    }
    let rps = rp_names(&src.data_path.join(&db));
    let rp = match src.retention_policy() {
        Some(rp) if rps.iter().any(|r| r == rp) => rp.to_owned(),
        Some(rp) => bail!(
            "retention policy '{rp}' not found in database '{db}' (there: {})",
            rps.join(", ")
        ),
        // one RP: take it; several: points of the same series in different RPs would end up in
        // the same VictoriaMetrics series, so the user has to choose
        None if rps.len() == 1 => rps[0].clone(),
        None => bail!(
            "database '{db}' has several retention policies ({}): set RETENTION_POLICY",
            rps.join(", ")
        ),
    };
    Ok(Location {
        version: 1,
        data_root: src.data_path.clone(),
        wal_root: src.wal_path.clone(),
        db,
        rp: Some(rp),
        read_ahead: src.read_ahead * 1024 * 1024,
        origin: None,
    })
}
