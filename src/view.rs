//! A bucket together with the files InfluxDB has set aside in it (`*.tsm.bad`).
//!
//! InfluxDB's folder is only read, and its own exporter (our check) takes a folder, not a list of
//! files. So if there is something to add, both read a second folder made of links, with the same
//! names as the first, below WORK_DIR:
//!
//! ```text
//! aside-<crc>/data/<bucket>/autogen/355/000000001-000000001.tsm   -> the file InfluxDB reads
//! aside-<crc>/data/<bucket>/autogen/360/aside0000.tsm             -> …/360/000000004-000000002.tsm.bad
//! aside-<crc>/made/                                               intact blocks of damaged files
//! aside-<crc>/wal/<bucket>/autogen/355/_00001.wal                 -> …
//! ```
//!
//! A missing week has only the set-aside file in its shard folder: it becomes a chunk of its own,
//! at its place in time, with the check of every chunk. InfluxDB may be running and compacting, so
//! the links are compared with its folder before and after the files of a chunk are opened.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::anysource::{covered_by, made, rp_dirs, symlink, tombstone};
use crate::cli::{Aside, SourceArgs};
use crate::files::{self, Found};
use crate::inspect::human_bytes;
use crate::location::{dir_names, Location};
use crate::state::{ChunkState, State};
use crate::{status, timeutil};

/// A link to add: folder below `<bucket>` (`autogen/360`), name, target.
type Extra = (PathBuf, String, PathBuf);

#[derive(Debug, Serialize, Deserialize)]
pub struct View {
    /// InfluxDB's own folders
    pub data: PathBuf,
    pub wal: PathBuf,
    extra: Vec<Extra>,
}

/// Import and check may look at the same time.
static SYNC: Mutex<()> = Mutex::new(());

impl View {
    /// Make the links of `loc` match InfluxDB's folder. `true` if something was different.
    pub fn sync(&self, loc: &Location) -> Result<bool> {
        let _one = SYNC.lock();
        let mut changed = false;
        for (from, to, ext) in [
            (
                self.data.join(&loc.db),
                loc.data_dir(),
                ["tsm", "tombstone"],
            ),
            (self.wal.join(&loc.db), loc.wal_dir(), ["wal", "wal"]),
        ] {
            let is_wal = ext[0] == "wal";
            let mut want: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();
            for rp in dir_names(&from) {
                if rp == "_series" || loc.rp.as_ref().is_some_and(|r| *r != rp) {
                    continue;
                }
                for shard in dir_names(&from.join(&rp)) {
                    let rel = Path::new(&rp).join(&shard);
                    for f in fs::read_dir(from.join(&rel))
                        .into_iter()
                        .flatten()
                        .flatten()
                    {
                        let p = f.path();
                        if ext.iter().any(|x| p.extension().is_some_and(|e| e == *x)) {
                            want.insert(rel.join(f.file_name()), p);
                        }
                    }
                }
            }
            if !is_wal {
                for (dir, name, target) in &self.extra {
                    want.insert(dir.join(name), target.clone());
                }
            }
            let mut have = HashSet::new();
            for rp in dir_names(&to) {
                for shard in dir_names(&to.join(&rp)) {
                    let rel = Path::new(&rp).join(&shard);
                    for f in fs::read_dir(to.join(&rel))?.flatten() {
                        have.insert(rel.join(f.file_name()));
                    }
                }
            }
            for old in have.iter().filter(|h| !want.contains_key(*h)) {
                fs::remove_file(to.join(old))?;
                changed = true;
            }
            for (rel, target) in want.iter().filter(|(w, _)| !have.contains(*w)) {
                let link = to.join(rel);
                if let Some(d) = link.parent() {
                    fs::create_dir_all(d)?;
                }
                symlink(target, &link)?;
                changed = true;
            }
        }
        Ok(changed)
    }
}

/// Shard folder of a set-aside file: `360` for `360/000000004-000000002.tsm.bad`.
fn shard_of(f: &Found) -> Option<&str> {
    f.name.split_once('/').map(|(s, _)| s)
}

/// Does this chunk have the place in time of the file?
fn same_place(label: &str, c: &ChunkState, f: &Found) -> bool {
    // one chunk per shard: 2021-05-03_s360
    if let Some((_, shard)) = label.rsplit_once("_s") {
        return shard_of(f) == Some(shard);
    }
    let t = |s: &Option<String>| timeutil::parse_time(s.as_deref()?).ok().map(timeutil::ns);
    match (t(&c.start), t(&c.end), f.range) {
        (Some(a), Some(b), Some((lo, hi))) => lo < b && hi >= a,
        _ => true, // not known: be careful
    }
}

/// `loc` plus the usable files InfluxDB has set aside in it, and which these are.
///
/// What was imported already stays as it is: a file that belongs into a finished chunk cannot be
/// added to it any more, unless it was part of it (`State::aside`).
pub fn with_aside(loc: Location, src: &SourceArgs, st: &State) -> Result<(Location, Vec<Found>)> {
    if loc.origin.is_some() || src.aside == Aside::Only {
        return Ok((loc, Vec::new()));
    }
    let dirs = rp_dirs(&loc);
    let (mut take, mut late) = (Vec::new(), Vec::new());
    for dir in &dirs {
        for f in files::set_aside(std::slice::from_ref(dir)) {
            if !f.used {
                if src.aside == Aside::With {
                    log!("NOTE: {} is not used: {}", f.name, f.note);
                }
                continue;
            }
            let started = st.chunks.iter().any(|(label, c)| {
                (c.imported || c.exported || c.partial_lines.is_some()) && same_place(label, c, &f)
            });
            match (started, st.aside.contains(&f.name), src.aside) {
                (true, true, _) | (false, _, Aside::With) => take.push((dir.clone(), f)),
                (true, false, Aside::With) => late.push(f.name),
                _ => {}
            }
        }
    }
    if !late.is_empty() {
        let w = format!(
            "InfluxDB has set aside {}, but the time around it was imported before without it. To add only what is \
             missing, run with ASIDE=only and another export folder, or choose \"only these\" in the page.",
            late.join(", ")
        );
        log!("NOTE: {w}");
        status::warn(&w);
    }
    if take.is_empty() {
        return Ok((loc, Vec::new()));
    }

    let work = src
        .work_dir
        .clone()
        .unwrap_or_else(|| std::env::temp_dir().join("i2vm-work"));
    let sign: String = take
        .iter()
        .map(|(_, f)| format!("{}\0{}\n", f.path.display(), f.bytes))
        .collect();
    let base = work.join(format!("aside-{:08x}", crc32fast::hash(sign.as_bytes())));
    let ready = base.join("complete");
    let mut extra: Vec<Extra> = fs::read(&ready)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default();
    if extra.is_empty() {
        let _ = fs::remove_dir_all(&base);
        let own = base.join("made");
        fs::create_dir_all(&own).with_context(|| format!("cannot create {}", own.display()))?;
        for dir in &dirs {
            let mine: Vec<Found> = take
                .iter()
                .filter(|(d, _)| d == dir)
                .map(|(_, f)| f.clone())
                .collect();
            if mine.is_empty() {
                continue;
            }
            let mut plain = Vec::new();
            files::all_files(dir, &mut plain);
            plain.retain(|p| p.extension().is_some_and(|e| e == "tsm"));
            let mut covered = covered_by(&plain, &mine);
            let rp = Path::new(dir.file_name().unwrap_or_default());
            for f in &mine {
                let n = extra.len();
                let shard = rp.join(shard_of(f).unwrap_or("0"));
                for new in files::make_readable(f, &own, n, &mut covered)? {
                    let name = format!("aside{n:04}");
                    if let Some(t) = tombstone(&f.path) {
                        // only if it belongs to this file alone; InfluxDB's own is linked anyway
                        extra.push((
                            shard.clone(),
                            format!("{name}.tombstone"),
                            t.canonicalize()?,
                        ));
                    }
                    extra.push((shard.clone(), format!("{name}.tsm"), new.canonicalize()?));
                }
            }
        }
        fs::write(&ready, serde_json::to_vec(&extra)?)?;
    }
    made(&base);
    let loc = Location {
        view: Some(Arc::new(View {
            data: loc.data_root.canonicalize()?,
            wal: loc.wal_root.canonicalize().unwrap_or(loc.wal_root),
            extra,
        })),
        data_root: base.join("data"),
        wal_root: base.join("wal"),
        ..loc
    };
    loc.sync()?;
    Ok((loc, take.into_iter().map(|(_, f)| f).collect()))
}

/// `2021-05-03 … 2021-05-09`
fn days(f: &Found) -> String {
    let d = |t: &Option<String>| {
        t.as_deref()
            .unwrap_or("?")
            .chars()
            .take(10)
            .collect::<String>()
    };
    format!("{} … {}", d(&f.first), d(&f.last))
}

/// Say at the start what is added.
pub fn report(aside: &[Found]) {
    for f in aside {
        log!(
            "InfluxDB does not read {} ({}, {}), but it can be used: {} - imported with the rest",
            f.name,
            human_bytes(f.bytes),
            days(f),
            f.note
        );
    }
    if !aside.is_empty() {
        let list: Vec<String> = aside
            .iter()
            .map(|f| format!("{} ({})", f.name, days(f)))
            .collect();
        status::warn(&format!(
            "InfluxDB has set aside {} file(s) with data that is missing in the others. They are imported with the rest, \
             at their place in time: {}",
            aside.len(),
            list.join(", ")
        ));
    }
}

/// Say at the end what became of a file.
pub fn outcome(f: &Found, st: &State, unchecked: bool) -> String {
    let mine: Vec<(&String, &ChunkState)> = st
        .chunks
        .iter()
        .filter(|(label, c)| same_place(label, c, f))
        .collect();
    let lines: u64 = mine.iter().filter_map(|(_, c)| c.imported_lines).sum();
    let series = |ok: bool| -> u64 {
        let all = mine
            .iter()
            .filter_map(|(_, c)| c.compare.as_ref())
            .flatten();
        all.filter(|(k, _)| (*k == "OK") == ok)
            .map(|(_, n)| n)
            .sum()
    };
    let (good, bad) = (series(true), series(false));
    let head = format!("{} ({})", f.name, days(f));
    let labels: Vec<&str> = mine.iter().map(|(l, _)| l.as_str()).collect();
    let chunks = labels.join(", ");
    if mine.is_empty() || !mine.iter().all(|(_, c)| c.imported) {
        return format!("{head}: not imported (yet)");
    }
    if bad > 0 {
        return format!("{head}: imported, but {bad} series of {chunks} differ, see the report");
    }
    let usable = f.blocks - f.damaged - f.there;
    let there = match f.there {
        0 => String::new(),
        n => format!(" ({n} were in other files already)"),
    };
    let what = if f.damaged == 0 {
        "recovered completely".to_owned()
    } else {
        format!("recovered in part, {} damaged blocks are lost", f.damaged)
    };
    let check = if unchecked || good == 0 {
        "not checked".to_owned()
    } else {
        format!("all {good} series match")
    };
    format!(
        "{head}: {what}: {usable} of {} blocks{there}, {lines} points in {chunks}, {check}",
        f.blocks
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tsmdec::Value;
    use crate::tsmenc::Writer;

    fn args(work: &Path, aside: Aside) -> SourceArgs {
        use clap::Parser;
        #[derive(Parser)]
        struct P {
            #[command(flatten)]
            src: SourceArgs,
        }
        let mut a = P::parse_from(["x"]).src;
        a.work_dir = Some(work.to_path_buf());
        a.aside = aside;
        a
    }

    #[test]
    fn set_aside_files_join_their_shard() {
        let d = std::env::temp_dir().join(format!("i2vm-view-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        let put = |p: &str, lo, hi| {
            let p = d.join("data/db/rp").join(p);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            let mut w = Writer::new(&d, "new");
            for t in [lo, hi] {
                w.add(b"m#!~#f", t, Value::Float(1.0)).unwrap();
            }
            fs::rename(w.finish().unwrap().remove(0), p).unwrap();
        };
        put("1/a.tsm", 100, 200);
        put("2/b.tsm.bad", 300, 400);
        put("3/c.tsm", 500, 600);
        put("3/c.tsm.tmp", 500, 600); // a copy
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
        let work = d.join("work");
        let (v, used) =
            with_aside(loc.clone(), &args(&work, Aside::With), &State::default()).unwrap();
        assert_eq!(used.len(), 1);
        let dir = v.data_dir().join("rp");
        assert_eq!(dir_names(&dir), ["1", "2", "3"]);
        assert!(dir.join("2/aside0000.tsm").is_file() && !dir.join("3/c.tsm.tmp").exists());
        assert_eq!(v.own_data_dir(), d.canonicalize().unwrap().join("data/db"));

        // InfluxDB compacts: the links follow
        assert!(!v.sync().unwrap());
        fs::remove_file(d.join("data/db/rp/1/a.tsm")).unwrap();
        put("1/a2.tsm", 100, 200);
        assert!(v.sync().unwrap() && !v.sync().unwrap());
        assert!(dir.join("1/a2.tsm").is_file() && !dir.join("1/a.tsm").exists());

        // off; and a shard that was imported without the file
        let off = with_aside(loc.clone(), &args(&work, Aside::Off), &State::default()).unwrap();
        assert!(off.1.is_empty() && off.0.view.is_none());
        let mut st = State::default();
        st.chunk("1970-01-01_s1").imported = true;
        assert_eq!(
            with_aside(loc.clone(), &args(&work, Aside::With), &st)
                .unwrap()
                .1
                .len(),
            1
        );
        st.chunk("1970-01-01_s2").imported = true;
        assert!(with_aside(loc.clone(), &args(&work, Aside::With), &st)
            .unwrap()
            .1
            .is_empty());
        // … or with it: then it stays part of the data, whatever ASIDE says
        st.aside = vec!["2/b.tsm.bad".into()];
        assert_eq!(
            with_aside(loc, &args(&work, Aside::Off), &st)
                .unwrap()
                .1
                .len(),
            1
        );
        fs::remove_dir_all(&d).unwrap();
    }
}
