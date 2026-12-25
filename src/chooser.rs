//! Choose what to migrate in the status page.
//!
//! Without BUCKET_ID / BUCKET / DATABASE there is nothing to start with. Instead of ending with
//! an error, `migrate` then opens the page, looks at everything in the source ([`analyse`]) and
//! waits. The page lists the buckets (2.x) or databases / retention policies (1.x) with name,
//! size, time range and measurements; the user ticks some and starts them.
//!
//! * They run one after the other ([`run`]), in the order of the list; more can be added while
//!   one is running. The Stop button stops the current one and removes the waiting ones.
//! * Each has its own folder below the export folder (`<EXPORT_DIR>/<bucket id>`), with its
//!   own state.json, report and status.json - so each can be resumed and viewed by itself.
//! * A start request can only name entries of the list. The target (VM_URL) and all paths
//!   come from the start command: whoever can open the page can start the migration that was
//!   prepared, but cannot send the data anywhere else.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::anysource::{self, Kind};
use crate::cli::{Aside, CommonArgs, CompareArgs, InfluxVersion, SourceArgs, VmArgs, WindowArgs};
use crate::files::{self, Found, What};
use crate::mapping::Rules;
use crate::native::{Bucket, Metric};
use crate::timeutil::{ns_to_time, rfc3339};
use crate::vmsource::VmSource;
use crate::{existing, export, import, influx, location, state, stop, timeutil, tsm};

/// `Item::version` of data in another VictoriaMetrics.
const VM: u8 = 3;

/// Measurements shown per entry.
const MEASUREMENTS: usize = 12;

/// One entry of the list.
#[derive(Serialize, Clone, Default)]
pub struct Item {
    /// folder name and ID in requests
    pub key: String,
    /// bucket name / database
    pub name: String,
    /// bucket ID, or retention policy
    pub sub: String,
    pub version: u8,
    pub bytes: u64,
    pub wal_bytes: u64,
    /// series x fields (`None`: a backup, not known before it is unpacked)
    pub keys: Option<usize>,
    pub first: Option<String>,
    pub last: Option<String>,
    /// the largest measurements, with their series x fields
    pub measurements: Vec<(String, usize)>,
    pub measurements_total: usize,
    /// InfluxDB's own monitoring data
    pub system: bool,
    /// only the files InfluxDB has set aside in it (ASIDE)
    pub aside: bool,
    /// single files that were looked at: these, or those in the folder of an ordinary source
    pub files: Vec<Found>,
}

/// What the user entered for one entry.
#[derive(Deserialize, Clone, Default)]
pub struct Job {
    pub key: String,
    #[serde(default)]
    pub vm_db: String,
    #[serde(default)]
    pub start: String,
    #[serde(default)]
    pub end: String,
    /// leave out the files InfluxDB has set aside ("only these" is an entry of its own)
    #[serde(default)]
    pub without_aside: bool,
    /// what to leave out and rename (see `mapping.rs`)
    #[serde(flatten)]
    pub rules: Rules,
    /// import although VictoriaMetrics already holds this data (the user confirmed it)
    #[serde(skip)]
    pub anyway: bool,
}

/// Answer to a start request.
#[derive(Debug, PartialEq)]
pub enum Started {
    Queued(usize),
    /// nothing was started: VictoriaMetrics already holds data of these (name, what was found)
    Exists(Vec<(String, String)>),
}

#[derive(Serialize, Clone)]
struct Run {
    key: String,
    name: String,
    /// queued / running / finished / differences / failed / stopped
    phase: String,
}

#[derive(Default)]
struct Inner {
    dir: PathBuf,
    /// analysing / ready / error
    state: String,
    error: Option<String>,
    source: String,
    items: Vec<Item>,
    vm: Value,
    defaults: Value,
    queue: VecDeque<Job>,
    runs: Vec<Run>,
    /// settings of the start command
    args: Option<Args>,
    /// what is in the buckets looked at closely (`/api/names`)
    inventory: HashMap<String, Arc<Vec<Metric>>>,
}

/// The settings a run starts from.
#[derive(Clone)]
struct Args {
    src: SourceArgs,
    win: WindowArgs,
    vm: VmArgs,
    cmp: CompareArgs,
}

/// The settings for one entry: those of the start command plus what was entered in the page.
fn job_args(a: &Args, it: &Item, job: &Job) -> Result<Args> {
    let mut a = a.clone();
    a.cmp.report = None; // one report per run, in its folder
    if it.aside {
        a.src.aside = Aside::Only;
    } else if a.src.aside == Aside::Only || job.without_aside {
        a.src.aside = if job.without_aside {
            Aside::Off
        } else {
            Aside::With
        };
    }
    if it.version == VM {
        a.src.source_match = Some(it.sub.clone());
    } else if it.version == 0 {
        // the files in SOURCE, no bucket or database
    } else if it.version == 2 {
        a.src.influx_version = InfluxVersion::V2;
        a.src.bucket_id = Some(it.sub.clone());
    } else {
        a.src.influx_version = InfluxVersion::V1;
        a.src.database = Some(it.name.clone());
        a.src.retention_policy = Some(it.sub.clone());
    }
    let some = |s: &str| (!s.is_empty()).then(|| s.to_owned());
    a.vm.vm_db = some(&job.vm_db);
    (a.win.start, a.win.end) = (some(&job.start), some(&job.end));
    a.win.allow_existing |= job.anyway;
    a.cmp.set_rules(job.rules.clone())?;
    Ok(a)
}

/// What VictoriaMetrics already holds of an entry, for the question in the page. Only for
/// entries that were not started before (their folder knows what is there) and whose files can
/// be read right away (a backup is unpacked first; the run itself then checks).
fn existing_data(a: &Args, it: &Item, dir: &Path) -> Result<Option<existing::Found>> {
    let st = state::State::load(dir).unwrap_or_default();
    let started = !st.chunks.is_empty();
    // (from another VictoriaMetrics: the run compares both sides and copies what is missing)
    if it.version == VM || it.keys.is_none() || started || a.win.force || a.win.allow_existing {
        return Ok(None);
    }
    let mut src = a.src.clone();
    let loc = crate::view::with_aside(location::resolve(&mut src)?, &src, &st)?.0;
    let bucket = Bucket::open(&loc)?;
    let (start, end) = export::window(&src, &a.win, &bucket)?;
    let all = export::plan_chunks(start, end, a.win.chunk, &bucket)?;
    for (from, to) in export::periods(&all.iter().collect::<Vec<_>>()) {
        if let Some(f) = existing::find(&a.vm, &a.cmp, &bucket, from, to)? {
            return Ok(Some(f));
        }
    }
    Ok(None)
}

static Q: Mutex<Option<Inner>> = Mutex::new(None);

fn with<R>(f: impl FnOnce(&mut Inner) -> R) -> Option<R> {
    Q.lock().ok().and_then(|mut g| g.as_mut().map(f))
}

/// Is the choice left to the page? Only where `migrate` would otherwise end with "set
/// BUCKET_ID / DATABASE": loose files, or a backup with a single bucket, still start directly.
pub fn wanted(src: &SourceArgs) -> Result<bool> {
    let named = src
        .bucket_id()
        .or(src.bucket())
        .or(src.database())
        .is_some();
    if named {
        return Ok(false);
    }
    if src.source_vm_url().is_some() {
        return Ok(src.source_match().is_none());
    }
    Ok(match anysource::detect(src)? {
        // InfluxDB's own files start directly, whatever they are called; if something has to be
        // converted, show first what it is
        Some(Kind::Loose(p)) => anysource::odd_files(&p).iter().any(|f| f.what != What::Tsm),
        Some(Kind::Backup(units)) => anysource::select(&units, src).is_err(),
        Some(_) => true,
        None => location::version(src).is_ok(),
    })
}

/// A folder name for a database / retention policy, or for a part of another VictoriaMetrics
/// (these may contain anything).
fn folder_name(db: &str, rp: &str) -> String {
    let raw = if rp.starts_with("http") {
        db.to_owned()
    } else {
        format!("{db}_{rp}")
    };
    let ok = |c: char| c.is_ascii_alphanumeric() || "_-".contains(c);
    let clean: String = raw
        .chars()
        .map(|c| if ok(c) { c } else { '_' })
        .take(60)
        .collect();
    // two different names must never share a folder ("a_b"/"c" and "a"/"b_c")
    format!(
        "{clean}-{:08x}",
        crc32fast::hash(format!("{db}\0{rp}").as_bytes())
    )
}

/// Key of the entry the options name, to find its folder when it was chosen in the page before.
fn key_of(src: &SourceArgs) -> Option<String> {
    match (src.bucket_id(), src.database(), src.retention_policy()) {
        (Some(id), ..) => Some(id.to_owned()),
        (None, Some(db), Some(rp)) => Some(folder_name(db, rp)),
        _ => None,
    }
}

/// Does the state.json directly in `top` belong to this bucket / database?
fn top_is(top: &Path, bucket_id: Option<&str>, db: Option<(&str, &str)>) -> bool {
    if !top.join("state.json").is_file() {
        return false;
    }
    state::State::load(top).is_ok_and(|s| match (bucket_id, db) {
        (Some(id), _) => s.bucket_id.as_deref() == Some(id),
        (None, Some((d, r))) => {
            s.database.as_deref() == Some(d) && s.retention_policy.as_deref() == Some(r)
        }
        _ => false,
    })
}

/// A run with BUCKET_ID / DATABASE in an export folder where this bucket was migrated from the
/// page before: use that folder, or everything would be imported a second time.
pub fn existing_folder(top: &Path, src: &SourceArgs) -> Option<PathBuf> {
    if top.join("state.json").is_file() {
        return None;
    }
    let sub = top.join(key_of(src)?);
    sub.join("state.json").is_file().then_some(sub)
}

/// Folder of an entry: its own, or `top` if it was migrated there before (without the page).
fn item_dir(top: &Path, it: &Item) -> PathBuf {
    let mine = if it.aside || it.version == 0 || it.version == VM {
        false
    } else if it.version == 2 {
        top_is(top, Some(&it.key), None)
    } else {
        top_is(top, None, Some((&it.name, &it.sub)))
    };
    if mine {
        top.to_path_buf()
    } else {
        top.join(&it.key)
    }
}

/// List everything in the source. Reads the index of every TSM file (no data blocks).
fn analyse(src: &SourceArgs, vm: &VmArgs, db_label: &str) -> Result<(String, Vec<Item>)> {
    if let Some(v) = VmSource::open(src, vm)? {
        return analyse_vm(&v, db_label);
    }
    let mut src = src.clone();
    let mut items = Vec::new();
    let label;
    match anysource::detect(&src)? {
        Some(Kind::Backup(units)) => {
            label = format!("backup in {}", src.source.display());
            for u in &units {
                let (from, to) = anysource::unit_range(u);
                let known = |s: String| (s != "-").then_some(s);
                items.push(Item {
                    key: if u.version == 2 {
                        u.id.clone()
                    } else {
                        folder_name(&u.name, &u.sub)
                    },
                    name: u.name.clone(),
                    sub: if u.version == 2 {
                        u.id.clone()
                    } else {
                        u.sub.clone()
                    },
                    version: u.version,
                    bytes: u.archive_bytes(),
                    first: known(from),
                    last: known(to),
                    system: u.is_system(),
                    ..Default::default()
                });
            }
        }
        Some(Kind::Loose(p)) => {
            label = format!("files in {}", p.display());
            items.push(loose_item(&src, &p)?);
        }
        found => {
            if found.is_some() {
                anysource::resolve(&mut src)?; // a data folder: only sets the paths
            }
            if location::version(&src)? == 2 {
                label = format!("InfluxDB 2.x, {}", src.engine_path.display());
                let mut names = influx::offline_names(&src.engine_path);
                names.extend(influx::bucket_names(&src));
                let (data, wal) = (src.engine_path.join("data"), src.engine_path.join("wal"));
                for id in location::dir_names(&data) {
                    stop::check()?;
                    let name = names.get(&id).cloned().unwrap_or_default();
                    let scan = tsm::bucket_scan(&data.join(&id), &wal.join(&id), &id);
                    items.push(from_scan(
                        scan,
                        Item {
                            key: id.clone(),
                            system: name.starts_with('_'),
                            name,
                            sub: id,
                            version: 2,
                            ..Default::default()
                        },
                    ));
                    let dirs = location::dir_names(&data.join(&items.last().unwrap().sub));
                    let id = items.last().unwrap().sub.clone();
                    let dirs = dirs.iter().map(|n| data.join(&id).join(n)).collect();
                    add_aside(&mut items, dirs);
                    with(|q| q.items = items.clone()); // show them as they are found
                }
            } else {
                label = format!("InfluxDB 1.x, {}", src.data_path.display());
                for db in location::dir_names(&src.data_path) {
                    for rp in location::rp_names(&src.data_path.join(&db)) {
                        stop::check()?;
                        let scan = tsm::bucket_scan(
                            &src.data_path.join(&db).join(&rp),
                            &src.wal_path.join(&db).join(&rp),
                            &db,
                        );
                        items.push(from_scan(
                            scan,
                            Item {
                                key: folder_name(&db, &rp),
                                name: db.clone(),
                                sub: rp,
                                version: 1,
                                system: db.starts_with('_'),
                                ..Default::default()
                            },
                        ));
                        let it = items.last().unwrap().clone();
                        let dir = src.data_path.join(&it.name).join(&it.sub);
                        add_aside(&mut items, vec![dir]);
                        with(|q| q.items = items.clone());
                    }
                }
            }
        }
    }
    items.sort_by_key(|i| (i.system, std::cmp::Reverse(i.bytes)));
    Ok((label, items))
}

/// The parts of another VictoriaMetrics, see [`VmSource::groups`].
fn analyse_vm(v: &VmSource, db_label: &str) -> Result<(String, Vec<Item>)> {
    v.flush();
    let mut items = Vec::new();
    for g in v.groups(db_label)? {
        stop::check()?;
        let part = v.part(&g.selector)?;
        let Some((first, last)) = part.range()? else {
            continue;
        };
        let inventory = part.inventory()?;
        let mut m: Vec<(String, usize)> = inventory
            .iter()
            .map(|m| (m.name.clone(), m.series.len()))
            .collect();
        m.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        let t = |ms: i64| Some(rfc3339(ns_to_time(ms * 1_000_000)));
        items.push(Item {
            // (the URL is part of it: another source needs another folder)
            key: folder_name(&g.name, &format!("{} {}", v.url(), g.selector)),
            name: g.name,
            sub: g.selector,
            version: VM,
            keys: Some(m.iter().map(|m| m.1).sum()),
            first: t(first),
            last: t(last),
            measurements_total: m.len(),
            measurements: m.into_iter().take(MEASUREMENTS).collect(),
            system: g.system,
            ..Default::default()
        });
        with(|q| q.items = items.clone()); // show them as they are found
    }
    items.sort_by_key(|i| (i.system, std::cmp::Reverse(i.keys)));
    let held = v
        .holds()
        .map(|h| format!(", {} in total", crate::inspect::human_bytes(h.size)))
        .unwrap_or_default();
    Ok((format!("VictoriaMetrics {}{held}", v.url()), items))
}

/// The files InfluxDB has set aside in the last entry (`dirs`: its retention policies). They belong
/// to it, so it shows them and its size and time range include them. A second entry, which the
/// page only uses for "only these", is for a bucket that was imported before without them.
fn add_aside(items: &mut Vec<Item>, dirs: Vec<PathBuf>) {
    let found = files::set_aside(&dirs);
    let Some(it) = items.last_mut().filter(|_| !found.is_empty()) else {
        return;
    };
    it.files = found;
    let used: Vec<&Found> = it.files.iter().filter(|f| f.used).collect();
    if used.is_empty() {
        return;
    }
    let first = used.iter().filter_map(|f| f.first.clone()).min();
    let last = used.iter().filter_map(|f| f.last.clone()).max();
    let bytes = used.iter().map(|f| f.bytes).sum();
    let series = used.iter().map(|f| f.series).max();
    let only = Item {
        key: format!("{}-aside", it.key),
        bytes,
        wal_bytes: 0,
        keys: series,
        first: first.clone(),
        last: last.clone(),
        aside: true,
        ..it.clone()
    };
    it.bytes += bytes;
    // (all are RFC 3339 in UTC, so they sort as text)
    it.first = [it.first.take(), first].into_iter().flatten().min();
    it.last = [it.last.take(), last].into_iter().flatten().max();
    items.push(only);
}

/// The entry for a folder with single files of any kind.
fn loose_item(src: &SourceArgs, p: &Path) -> Result<Item> {
    let odd = anysource::odd_files(p);
    let groups = anysource::loose_groups(p)?;
    let convert = odd.iter().any(|f| f.used && f.what != What::Tsm);
    let plain: Vec<&PathBuf> = groups.iter().flat_map(|g| &g.files).collect();
    let used = odd.iter().filter(|f| f.used);
    let times: Vec<(i64, i64)> = groups
        .iter()
        .map(|g| (g.min, g.max))
        .chain(used.clone().filter_map(|f| f.range))
        .collect();
    let t = |ns: Option<i64>| ns.map(|v| rfc3339(ns_to_time(v)));
    let size = |p: &&PathBuf| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
    let series = used.clone().map(|f| f.series).max().unwrap_or(0);
    Ok(Item {
        key: "files".into(),
        name: if plain.is_empty() {
            format!("{} files", used.clone().count())
        } else {
            format!("{} files", plain.len() + used.clone().count())
        },
        sub: src.source.display().to_string(),
        version: 0,
        bytes: plain.iter().map(size).sum::<u64>() + used.map(|f| f.bytes).sum::<u64>(),
        // the content of what has to be converted is only known after that
        keys: (!convert).then_some(series),
        first: t(times.iter().map(|r| r.0).min()).filter(|_| !convert),
        last: t(times.iter().map(|r| r.1).max()).filter(|_| !convert),
        files: odd,
        ..Default::default()
    })
}

fn from_scan(s: tsm::BucketScan, base: Item) -> Item {
    let mut m: Vec<(String, usize)> = s.measurements.into_iter().collect();
    m.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    let total = m.len();
    m.truncate(MEASUREMENTS);
    let t = |ns: Option<i64>| ns.map(|v| rfc3339(ns_to_time(v)));
    Item {
        bytes: s.data_bytes,
        wal_bytes: s.wal_bytes,
        keys: Some(s.keys),
        first: t(s.min_ns),
        last: t(s.max_ns),
        measurements: m,
        measurements_total: total,
        ..base
    }
}

/// How far an entry got before, from its folder: phase, chunks and the settings used - so the
/// page can offer to resume with the same ones.
fn progress(dir: &Path) -> Option<Value> {
    let v: Value = serde_json::from_slice(&std::fs::read(dir.join("status.json")).ok()?).ok()?;
    let chunks = v["chunks"].as_array()?;
    let done = chunks.iter().filter(|c| c["state"] == "ok").count();
    Some(json!({
        "phase": v["phase"], "done": done, "total": chunks.len(),
        "vm_db": v["config"]["target"]["vm_db"],
        "rules": v["config"]["rules"],
        "start": v["config"]["window"]["start"], "end": v["config"]["window"]["end"],
    }))
}

/// `/api/choose`: the list, or `null` if this process does not offer a choice.
pub fn snapshot() -> Value {
    with(|q| {
        let items: Vec<Value> = q
            .items
            .iter()
            .map(|i| {
                let mut v = serde_json::to_value(i).unwrap_or_default();
                v["before"] = progress(&item_dir(&q.dir, i)).unwrap_or(Value::Null);
                v
            })
            .collect();
        json!({
            "state": q.state, "error": q.error, "source": q.source, "vm": q.vm, "defaults": q.defaults,
            "items": items, "runs": q.runs, "no_volume": crate::ramdir::no_volume(),
        })
    })
    .unwrap_or(Value::Null)
}

/// The runs of this process (for the tabs of the page), or `null` without a choice.
pub fn runs() -> Value {
    with(|q| json!(q.runs)).unwrap_or(Value::Null)
}

/// Folder of an entry by its key; only keys from the list are known.
pub fn dir_of(key: &str) -> Option<PathBuf> {
    with(|q| {
        q.items
            .iter()
            .find(|i| i.key == key)
            .map(|i| item_dir(&q.dir, i))
    })
    .flatten()
}

/// `POST /api/start`: check the request and queue it. An error is shown in the page.
///
/// Before anything is queued, VictoriaMetrics is searched for data of these entries. If it has
/// some, nothing starts and the page asks; with `"anyway": true` it is imported regardless.
pub fn start(body: &[u8]) -> Result<Started> {
    #[derive(Deserialize)]
    struct Req {
        items: Vec<Job>,
        #[serde(default)]
        anyway: bool,
    }
    let mut req: Req =
        serde_json::from_slice(body).map_err(|e| anyhow::anyhow!("bad request: {e}"))?;
    if req.items.is_empty() {
        bail!("nothing selected");
    }
    for j in &req.items {
        let start = (!j.start.is_empty())
            .then(|| timeutil::parse_time(&j.start))
            .transpose()?;
        let end = (!j.end.is_empty())
            .then(|| timeutil::parse_time(&j.end))
            .transpose()?;
        if let (Some(s), Some(e)) = (start, end) {
            if e <= s {
                bail!("END must be after START");
            }
        }
        if j.vm_db.len() > 200 || j.vm_db.chars().any(|c| c.is_control()) {
            bail!("bad db label");
        }
    }
    for j in req.items.iter_mut() {
        j.anyway = req.anyway;
    }
    let valid = |q: &Inner| -> Result<()> {
        if q.state != "ready" {
            bail!("the source is still being analysed");
        }
        for (n, j) in req.items.iter().enumerate() {
            if !q.items.iter().any(|i| i.key == j.key) {
                bail!("unknown entry '{}'", j.key);
            }
            if req.items[..n].iter().any(|o| o.key == j.key)
                || q.runs
                    .iter()
                    .any(|r| r.key == j.key && matches!(r.phase.as_str(), "queued" | "running"))
            {
                bail!("'{}' is already queued or running", j.key);
            }
        }
        Ok(())
    };
    let nothing = || anyhow::anyhow!("nothing to choose in this run");
    let todo = with(|q| {
        valid(q)?;
        let args = q.args.clone();
        let list = req.items.iter().filter_map(|j| {
            let it = q.items.iter().find(|i| i.key == j.key)?;
            let a = job_args(args.as_ref()?, it, j);
            Some(a.map(|a| (a, it.clone(), item_dir(&q.dir, it))))
        });
        list.collect::<Result<Vec<_>>>()
    })
    .ok_or_else(nothing)??;
    // without the lock: this reads the index of the TSM files and asks VictoriaMetrics
    let mut found = Vec::new();
    for (a, it, dir) in &todo {
        match existing_data(a, it, dir) {
            Ok(Some(f)) => {
                let name = if it.name.is_empty() {
                    &it.sub
                } else {
                    &it.name
                };
                log!("not started: {name}: {}", f.text());
                found.push((name.clone(), f.text()));
            }
            Ok(None) => {}
            // the run checks again and reports what is wrong
            Err(e) => log!("NOTE: {}: cannot look for existing data: {e:#}", it.key),
        }
    }
    if !found.is_empty() {
        return Ok(Started::Exists(found));
    }
    with(|q| {
        valid(q)?; // again: another request may have been faster
        for j in &req.items {
            let it = q.items.iter().find(|i| i.key == j.key).unwrap();
            let mut name = if it.name.is_empty() {
                it.sub.clone()
            } else {
                it.name.clone()
            };
            if it.aside {
                name += " (set-aside files)";
            }
            q.runs.retain(|r| r.key != j.key); // started again: one tab per entry
            q.runs.push(Run {
                key: j.key.clone(),
                name,
                phase: "queued".into(),
            });
            q.queue.push_back(j.clone());
        }
        Ok(Started::Queued(req.items.len()))
    })
    .unwrap_or_else(|| Err(nothing()))
}

/// `POST /api/names`: what is in an entry, and its names with the given settings.
pub fn names(body: &[u8]) -> Result<Value> {
    let job: Job = serde_json::from_slice(body).map_err(|e| anyhow::anyhow!("bad request: {e}"))?;
    let (a, have) = with(|q| {
        let it = q.items.iter().find(|i| i.key == job.key)?;
        let a = job_args(q.args.as_ref()?, it, &job);
        let have = q.inventory.get(&job.key).cloned();
        Some(a.and_then(|a| {
            if it.keys.is_none() {
                bail!("the content is only known after unpacking or converting; use EXCLUDE and RENAME in the docker command");
            }
            Ok((a, have))
        }))
    })
    .flatten()
    .unwrap_or_else(|| bail!("unknown entry '{}'", job.key))?;
    let metrics = match have {
        Some(m) => m,
        None => {
            // without the lock: reads the index of every TSM file
            let m = Arc::new(match VmSource::open(&a.src, &a.vm)? {
                Some(v) => v.inventory()?,
                None => {
                    let mut src = a.src.clone();
                    let loc = location::resolve(&mut src)?;
                    let loc = crate::view::with_aside(loc, &src, &Default::default())?.0;
                    Bucket::open(&loc)?.inventory(&a.cmp)?
                }
            });
            with(|q| q.inventory.insert(job.key.clone(), Arc::clone(&m)));
            m
        }
    };
    let from_vm = a.src.source_vm_url().is_some();
    crate::names::table(&metrics, job.rules, &a.vm, &a.cmp, from_vm)
}

/// Everything a run needs, as given on the command line.
pub struct Base<'a> {
    pub common: &'a CommonArgs,
    pub src: &'a SourceArgs,
    pub win: &'a WindowArgs,
    pub vm: &'a VmArgs,
    pub cmp: &'a CompareArgs,
}

/// Offer the choice. Call before the page starts, so its first request already finds it.
pub fn init(b: &Base) {
    let text = |v: Option<&str>| v.unwrap_or("").to_owned();
    if let Ok(mut g) = Q.lock() {
        *g = Some(Inner {
            dir: b.common.export_dir.clone(),
            state: "analysing".into(),
            vm: json!({ "url": crate::migrate::without_userinfo(&b.vm.vm_url) }),
            args: Some(Args {
                src: b.src.clone(),
                win: b.win.clone(),
                vm: b.vm.clone(),
                cmp: b.cmp.clone(),
            }),
            defaults: json!({ "vm_db": text(b.vm.vm_db()), "rules": b.cmp.rules(), "db_label": b.cmp.db_label, "start": text(b.win.start()), "end": text(b.win.end()) }),
            ..Default::default()
        });
    }
    let (src, vm, db_label) = (b.src.clone(), b.vm.clone(), b.cmp.db_label.clone());
    std::thread::spawn(move || {
        // the target first: it is quick, and a wrong VM_URL should show at once
        let info = import::target_info(&vm);
        with(|q| {
            q.vm["reachable"] = info.is_some().into();
            if let Some((held, dbs)) = info {
                q.vm["bytes"] = held.map(|t| t.size).into();
                q.vm["points"] = held.and_then(|t| t.points).into();
                q.vm["free"] = held.and_then(|t| t.free).into();
                q.vm["dbs"] = dbs.into();
            }
        });
        let t = std::time::Instant::now();
        match analyse(&src, &vm, &db_label) {
            Ok((label, items)) => {
                log!(
                    "found {} entries in {:.1}s ({label})",
                    items.len(),
                    t.elapsed().as_secs_f64()
                );
                with(|q| (q.source, q.items, q.state) = (label, items, "ready".into()));
            }
            Err(e) => {
                log!("ERROR: cannot analyse the source: {e:#}");
                with(|q| (q.error, q.state) = (Some(format!("{e:#}")), "error".into()));
            }
        }
    });
}

/// Run what is chosen in the page until Ctrl+C / docker stop. `one`: a complete run with the
/// given settings. Returns the worst exit code of all entries.
pub fn run(
    b: &Base,
    one: &mut dyn FnMut(CommonArgs, SourceArgs, WindowArgs, VmArgs, CompareArgs) -> Result<u8>,
) -> Result<u8> {
    // exit code of the last run of each entry: a stopped one that was finished later is fine
    let mut codes: HashMap<String, u8> = Default::default();
    loop {
        if stop::exit_requested() {
            return Ok(codes.values().copied().max().unwrap_or(0));
        }
        let next = with(|q| {
            let j = q.queue.pop_front()?;
            let it = q.items.iter().find(|i| i.key == j.key)?.clone();
            set_phase(q, &j.key, "running");
            Some((j, it, q.queue.len()))
        });
        let Some((job, it, waiting)) = next.flatten() else {
            std::thread::sleep(Duration::from_millis(200));
            continue;
        };
        log!("");
        log!(
            "===== {} {} - chosen in the page{}",
            it.name,
            it.sub,
            if waiting > 0 {
                format!(", {waiting} more waiting")
            } else {
                String::new()
            }
        );
        let mut common = b.common.clone();
        // one log for all runs, in the top folder
        common.log_file = Some(
            b.common
                .log_path()
                .map_or("off".into(), |p| p.to_string_lossy().into_owned()),
        );
        common.export_dir = item_dir(&b.common.export_dir, &it);
        let base = Args {
            src: b.src.clone(),
            win: b.win.clone(),
            vm: b.vm.clone(),
            cmp: b.cmp.clone(),
        };
        // (the rules were checked when the request came in)
        let Args { src, win, vm, cmp } = job_args(&base, &it, &job)?;
        let res = one(common, src, win, vm, cmp);
        crate::names::forget(); // VictoriaMetrics has more series now
        let (phase, code) = match &res {
            Ok(0) => ("finished", 0),
            Ok(_) => ("differences", 1),
            Err(e) if e.downcast_ref::<stop::Stopped>().is_some() => ("stopped", 130),
            Err(e) => {
                log!("ERROR: {e:#}");
                ("failed", 1)
            }
        };
        with(|q| set_phase(q, &job.key, phase));
        if code == 130 {
            if stop::exit_requested() {
                return res;
            }
            // Stop button: nothing else may start by itself either. Everything stays in the
            // list and can be started again; this one then continues where it stopped.
            with(|q| {
                q.queue.clear();
                q.runs.retain(|r| r.phase != "queued");
            });
            log!("stopped in the page - start it again there to continue");
            codes.insert(job.key.clone(), 1);
            continue;
        }
        // the others do not depend on this one: go on with them
        codes.insert(job.key.clone(), code);
    }
}

fn set_phase(q: &mut Inner, key: &str, phase: &str) {
    if let Some(r) = q.runs.iter_mut().find(|r| r.key == key) {
        r.phase = phase.to_owned();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folder_names_are_safe_and_unique() {
        assert!(folder_name("home", "autogen").starts_with("home_autogen-"));
        assert_ne!(folder_name("a_b", "c"), folder_name("a", "b_c"));
        let evil = folder_name("../../etc", "x/y");
        assert!(!evil.contains('/') && !evil.contains('.'));
    }

    #[test]
    fn start_requests_are_checked() {
        let item = |k: &str| Item {
            key: k.into(),
            name: k.into(),
            version: 2,
            ..Default::default()
        };
        *Q.lock().unwrap() = Some(Inner {
            state: "ready".into(),
            items: vec![item("a"), item("b")],
            ..Default::default()
        });
        let err = |b: &str| start(b.as_bytes()).unwrap_err().to_string();
        assert!(err("{}").contains("bad request"));
        assert!(err(r#"{"items":[]}"#).contains("nothing selected"));
        assert!(err(r#"{"items":[{"key":"../x"}]}"#).contains("unknown"));
        assert!(err(
            r#"{"items":[{"key":"a","start":"2024-01-02T00:00:00Z","end":"2024-01-01T00:00:00Z"}]}"#
        )
        .contains("after START"));
        assert!(start(br#"{"items":[{"key":"a","start":"yesterday"}]}"#).is_err());
        assert!(err(r#"{"items":[{"key":"a"},{"key":"a"}]}"#).contains("already"));
        assert_eq!(
            start(br#"{"items":[{"key":"a","vm_db":"ha"}]}"#).unwrap(),
            Started::Queued(1)
        );
        assert!(err(r#"{"items":[{"key":"a"}]}"#).contains("already"));
        assert_eq!(runs()[0]["phase"], "queued");
        assert!(dir_of("nope").is_none());
        *Q.lock().unwrap() = None;
    }
}
