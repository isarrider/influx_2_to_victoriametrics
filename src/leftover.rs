//! At the end of a run: account for every file in the mounted folder.
//!
//! "All series match" says that what was read has arrived. It cannot say anything about a file
//! nobody looked at: a shard copied to the wrong place, an old export next to the data. So each
//! file is counted as one of these, and what is left and has data is named:
//!
//! * read (TSM, tombstone and WAL files of the bucket, set-aside files that were imported)
//! * InfluxDB's index and settings, which hold no points
//! * files of other buckets / databases, by name
//! * anything else, told by its content

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use crate::anysource;
use crate::cli::SourceArgs;
use crate::files::{self, Covered, Found, What};
use crate::inspect::human_bytes;
use crate::location::Location;
use crate::{status, tsm};

/// What was found.
#[derive(Default)]
struct Account {
    all: usize,
    read: usize,
    index: usize,
    /// bucket ID / database -> files
    others: BTreeMap<String, usize>,
    /// files with data that were not used
    data: Vec<Found>,
    /// files of unknown content
    unknown: Vec<String>,
}

/// The folder to go through: what is mounted.
fn root(loc: &Location, src: &SourceArgs) -> Option<PathBuf> {
    let source = src.source.canonicalize().ok();
    let data = loc.own_data_dir().canonicalize().ok();
    match (source, data) {
        // backups and single files
        (Some(s), _) if loc.origin.is_some() => Some(s),
        (Some(s), Some(d)) if d.starts_with(&s) => Some(s),
        // …/engine/data/<bucket> or …/data/<database>
        (_, Some(d)) => {
            let up = if loc.version == 2 { 3 } else { 2 };
            d.ancestors()
                .nth(up)
                .filter(|p| p.parent().is_some())
                .map(Path::to_path_buf)
        }
        _ => None,
    }
}

/// Files InfluxDB keeps next to its data, without points in them.
fn is_index(rel: &Path) -> bool {
    let name = rel.file_name().unwrap_or_default().to_string_lossy();
    let below = |d: &str| rel.components().any(|c| c.as_os_str() == d);
    below("_series")
        || below("index")
        || name.starts_with("fields.idx")
        || [
            "influxd.bolt",
            "influxd.sqlite",
            "influxd.pid",
            "meta.db",
            "influx-configs",
        ]
        .iter()
        .any(|n| name.starts_with(n))
}

/// Go through `root`. `read`: files that were imported although their name or place is unusual.
fn account(root: &Path, loc: &Location, read: &HashSet<PathBuf>) -> Account {
    let mut a = Account::default();
    let mut all = Vec::new();
    files::all_files(root, &mut all);
    a.all = all.len();
    let real = |p: PathBuf| p.canonicalize().unwrap_or(p);
    let (own, own_wal) = (real(loc.own_data_dir()), real(loc.own_wal_dir()));
    let (data, wal) = (own.parent(), own_wal.parent());
    let mut mine = Vec::new(); // TSM files that were read, to compare the others with
    for p in all {
        let rel = p.strip_prefix(root).unwrap_or(&p).to_path_buf();
        let ext = p.extension().unwrap_or_default();
        let of_rp = |base: &Path| {
            p.strip_prefix(base).is_ok_and(|r| {
                let rp = r.components().next().map(|c| c.as_os_str().to_owned());
                loc.rp
                    .as_ref()
                    .map_or(true, |want| rp.is_some_and(|rp| *rp == **want))
            })
        };
        let tsm = ext == "tsm" || ext == "tombstone";
        if read.contains(&p) || (tsm && of_rp(&own)) || (ext == "wal" && of_rp(&own_wal)) {
            // (whatever it is called: files that are no TSM files are passed over below)
            if ext != "tombstone" && ext != "wal" {
                mine.push(p.clone());
            }
            a.read += 1;
            continue;
        }
        if is_index(&rel) {
            a.index += 1;
            continue;
        }
        // <data>/<other bucket>/…, or another retention policy of this database
        let other = [data, wal].into_iter().flatten().find_map(|d| {
            let mut c = p.strip_prefix(d).ok()?.components();
            let (db, rp) = (c.next()?, c.next()?);
            c.next()?;
            let db = db.as_os_str().to_string_lossy().into_owned();
            Some(match loc.version {
                2 => db,
                _ => format!("{db}/{}", rp.as_os_str().to_string_lossy()),
            })
        });
        if let Some(o) = other.filter(|_| tsm || ext == "wal") {
            *a.others.entry(o).or_default() += 1;
            continue;
        }
        match files::look(&p, root) {
            Some(f) if f.what != What::Other => a.data.push(f),
            _ => a.unknown.push(rel.display().to_string()),
        }
    }
    // is it something that was imported from another file?
    let mut covered = Covered::default();
    for p in &mine {
        let r = tsm::file_range(p).ok().flatten();
        let near = |f: &Found| matches!((&r, f.range), (Some(r), Some((lo, hi))) if r.min_ns <= hi && r.max_ns >= lo);
        if a.data.iter().any(near) {
            let _ = covered.add(p);
        }
    }
    files::compare_with(&mut a.data, &mut covered);
    a
}

/// The line for the summary; also logs every file with data that was not used. `aside`: the
/// set-aside files that were imported.
pub fn report(loc: &Location, src: &SourceArgs, aside: &[Found]) -> Option<String> {
    let root = root(loc, src)?;
    let mut read: HashSet<PathBuf> = aside
        .iter()
        .filter_map(|f| f.path.canonicalize().ok())
        .collect();
    match &loc.origin {
        None => {}
        // single files: the page and the log named them at the start
        Some(o) if !o.bucket && o.database.is_none() => {
            read.extend(anysource::loose_read(&root, src))
        }
        Some(_) => return None, // a backup has a list of its files, and is checked against it
    }
    let a = account(&root, loc, &read);
    let of = |v: &[String]| {
        let more = v.len().saturating_sub(5);
        v.iter().take(5).cloned().collect::<Vec<_>>().join(", ")
            + &if more > 0 {
                format!(" and {more} more")
            } else {
                String::new()
            }
    };
    let mut parts = vec![format!("{} files: {} read", a.all, a.read)];
    if a.index > 0 {
        parts.push(format!("{} index and settings of InfluxDB", a.index));
    }
    if !a.others.is_empty() {
        let names: Vec<String> = a.others.keys().cloned().collect();
        parts.push(format!(
            "{} of others ({})",
            a.others.values().sum::<usize>(),
            of(&names)
        ));
    }
    let (new, known): (Vec<&Found>, Vec<&Found>) = a
        .data
        .iter()
        .partition(|f| f.there == 0 || f.there < f.blocks);
    if !known.is_empty() {
        parts.push(format!("{} copies of what was imported", known.len()));
    }
    if !a.unknown.is_empty() {
        parts.push(format!(
            "{} without InfluxDB data ({})",
            a.unknown.len(),
            of(&a.unknown)
        ));
    }
    for f in &a.data {
        let when = match (&f.first, &f.last) {
            (Some(x), Some(y)) => format!(", {x} .. {y}"),
            _ => String::new(),
        };
        log!(
            "not used: {} ({}{when}): {}",
            f.name,
            human_bytes(f.bytes),
            f.note
        );
    }
    if new.is_empty() {
        parts.push("no other data found".into());
    } else {
        let names: Vec<String> = new.iter().map(|f| f.name.clone()).collect();
        parts.push(format!("NOT USED, but with data: {}", of(&names)));
        status::warn(&format!(
            "{} file(s) in {} have data and were not used: {}. The log says what they are. To import them, mount them \
             alone as /source.",
            new.len(),
            root.display(),
            of(&names)
        ));
    }
    Some(parts.join(" · "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tsmdec::Value;
    use crate::tsmenc::Writer;
    use std::fs;

    #[test]
    fn every_file_is_accounted_for() {
        let d = std::env::temp_dir().join(format!("i2vm-left-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        let d = d.canonicalize().unwrap();
        let put = |p: &str, lo, hi| {
            let p = d.join(p);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            let mut w = Writer::new(&d, "new");
            for t in [lo, hi] {
                w.add(b"m#!~#f", t, Value::Float(1.0)).unwrap();
            }
            fs::rename(w.finish().unwrap().remove(0), p).unwrap();
        };
        put("data/db/rp/1/a.tsm", 100, 200);
        put("data/db/other/7/a.tsm", 100, 200);
        put("data/db2/rp/8/a.tsm", 100, 200);
        put("data/db/rp/1/b.tsm.bad", 300, 400); // imported
        put("copied by hand/a.tsm", 100, 200); // the same data again
        put("copied by hand/c.tsm", 500, 600); // nobody has this
        for f in [
            "data/db/rp/1/fields.idx",
            "data/db/_series/00/0000",
            "meta/meta.db",
            "readme.txt",
        ] {
            fs::create_dir_all(d.join(f).parent().unwrap()).unwrap();
            fs::write(d.join(f), "hello").unwrap();
        }
        let loc = Location {
            version: 1,
            data_root: d.join("data"),
            wal_root: d.join("wal"),
            db: "db".into(),
            rp: Some("rp".into()),
            read_ahead: 0,
            origin: None,
            view: None,
        };
        let read = HashSet::from([d.join("data/db/rp/1/b.tsm.bad")]);
        let a = account(&d, &loc, &read);
        assert_eq!((a.all, a.read, a.index), (10, 2, 3));
        assert_eq!(a.others.keys().collect::<Vec<_>>(), ["db/other", "db2/rp"]);
        assert_eq!(a.unknown, ["readme.txt"]);
        let left: Vec<(&str, bool)> = a.data.iter().map(|f| (f.name.as_str(), f.used)).collect();
        assert_eq!(
            left,
            [
                ("copied by hand/a.tsm", false),
                ("copied by hand/c.tsm", true)
            ]
        );
        fs::remove_dir_all(&d).unwrap();
    }
}
