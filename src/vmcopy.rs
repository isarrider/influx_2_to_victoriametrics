//! `i2vm migrate` with `SOURCE_VM_URL`: from one VictoriaMetrics to another, chunk by chunk.
//!
//! ```text
//!   for each week with data (CHUNK):
//!     1. compare:  only if the target has some of it already: which series are missing there?
//!     2. copy:     source /api/v1/export/native  ->  batches  ->  target /api/v1/import/native
//!     3. check:    source /api/v1/export (read while copying)   vs.   target /api/v1/export
//!     4. a chunk with differences stops the run (exit 1), as with InfluxDB
//! ```
//!
//! **Repeating is always safe.** With InfluxDB as the source, state.json has to remember how far
//! a run got. Here both sides can simply be compared: series that are complete in the target are
//! not copied again, series that are missing are. So a run that was stopped, or that crashed, or
//! that lost its folder, continues by itself. Only a series that is there *in part* (somebody
//! else writes it, or a copy broke in the middle of it) cannot be completed, because
//! VictoriaMetrics would store the rest of a block twice: then nothing is copied and the message
//! says which one it is.
//!
//! A chunk is copied in steps of a few metric names each ([`vmsource::steps`]). A stop waits for
//! the current step (seconds), so no series is left half copied.
//!
//! **A source that is still being written** is copied up to a minute ago. A later run with the
//! same folder adds what came since then: copy the history first, then let the writers go to the
//! new VictoriaMetrics, then run again for the rest.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use serde_json::json;

use crate::agg::verdict;
use crate::cli::{Check, CommonArgs, CompareArgs, SourceArgs, VmArgs, WindowArgs};
use crate::compare::{self, target_series, Report, Truth};
use crate::existing;
use crate::import::{self, Batcher};
use crate::inspect::human_bytes;
use crate::live::{self, Page};
use crate::mapping::Decision;
use crate::migrate::{
    all_ok, enum_name, holds, per_point, secs, settled_vm_size, space_warning, without_userinfo,
    PROGRESS_EVERY, VM_SIZE_LAG,
};
use crate::progress::{count, dur, now_wall, opt_dur, Throttle};
use crate::speed::Pace;
use crate::state::State;
use crate::timeutil::{self, ms, ns_to_time, rfc3339, ChunkSpan, Time};
use crate::vmsource::{self, Series, Step, VmSource};
use crate::{ramdir, status, stop};

/// A live source is copied up to this long ago: points on their way would otherwise be in one of
/// the two readings (copy, check) and not in the other.
const LIVE_MARGIN_S: i64 = 60;
/// Attempts per step while nothing of it was sent.
const ATTEMPTS: u32 = 3;

/// Totals of this run.
#[derive(Default)]
struct Totals {
    done: u64,
    skipped: u64,
    points: u64,
    read: u64,
    wire: u64,
    /// what the copied points take in the source, by its average
    size_source: u64,
    copy: Duration,
    check: Duration,
}

/// `[start, end)` from the options and the data. The second value: the source is being written.
pub fn window(v: &VmSource, win: &WindowArgs) -> Result<Option<((Time, Time), bool)>> {
    let given = |t: Option<&str>| t.map(timeutil::parse_time).transpose();
    let (start, end) = (given(win.start())?, given(win.end())?);
    let Some((first, last)) = v.range()? else {
        return Ok(None);
    };
    let at = |ms: i64| ns_to_time(ms * 1_000_000);
    // whole seconds: these times are kept in state.json
    let second = |t: Time| at(ms(t).div_euclid(1000) * 1000);
    let now = second(timeutil::now());
    let mut live = false;
    // (START may be long before the first point: no reason to ask for every week in between)
    let oldest = timeutil::floor_day(at(first));
    let start = start.map_or(oldest, |s| s.max(oldest));
    let after = second(at(last)) + chrono::Duration::seconds(1);
    let mut to = end.map_or(after, |e| e.min(after));
    let safe = now - chrono::Duration::seconds(LIVE_MARGIN_S);
    if to > safe {
        // (points in the future are left to a later run, too)
        live = true;
        to = safe;
    }
    if to <= start {
        if end.is_some_and(|e| e <= start) {
            bail!("END must be after START");
        }
        return Ok(None);
    }
    Ok(Some(((start, to), live)))
}

/// The chunks an earlier run copied or began.
fn known(st: &State) -> Vec<ChunkSpan> {
    let t = |s: &Option<String>| s.as_deref().and_then(|s| timeutil::parse_time(s).ok());
    st.chunks
        .iter()
        .filter(|(_, c)| c.imported || c.partial_lines.is_some())
        .filter_map(|(label, c)| {
            Some(ChunkSpan {
                label: label.clone(),
                start: t(&c.start)?,
                end: t(&c.end)?,
            })
        })
        .collect()
}

/// Names that are not excluded as a whole.
fn wanted(names: &[String], cmp: &CompareArgs) -> Vec<String> {
    let keep = |n: &&String| match &cmp.map {
        None => true,
        Some(m) => m.decide(n, &[]) != Decision::Exclude,
    };
    names.iter().filter(keep).cloned().collect()
}

/// The names with their series as the target will have them (for the question whether it has any).
fn target_keys(
    all: Vec<Series>,
    vm: &VmArgs,
    cmp: &CompareArgs,
) -> (
    HashSet<String>,
    std::collections::BTreeSet<String>,
    bool,
    vmsource::Labels,
) {
    let (mut keys, mut names, mut own_db) = (HashSet::new(), Default::default(), false);
    let mut labels = Vec::new();
    for s in all {
        if let Some(t) = target_series(cmp, vm.vm_db(), true, s.name, s.labels) {
            own_db |= t.own_db;
            std::collections::BTreeSet::insert(&mut names, t.name);
            keys.insert(t.key);
            labels.push(t.labels);
        }
    }
    let common = vmsource::common_labels(labels.iter());
    (keys, names, own_db, common)
}

/// Does the target hold any point of these names of the source in `[start, end)`?
///
/// `Err` if VictoriaMetrics cannot list the series, e.g. because one name has more than 30000
/// (`-search.maxSeries`). Copying and checking have no such limit.
fn in_target(
    v: &VmSource,
    names: &[String],
    vm: &VmArgs,
    cmp: &CompareArgs,
    (start, end): (Time, Time),
) -> Result<Option<existing::Found>> {
    let all = v.series(names, ms(start).max(1), ms(end) - 1)?;
    let (keys, names, own_db, common) = target_keys(all, vm, cmp);
    existing::look(vm, cmp, &keys, &names, own_db, &common, (start, end))
}

/// [`in_target`], where "cannot say" counts as `otherwise`.
fn maybe_in_target(
    v: &VmSource,
    names: &[String],
    vm: &VmArgs,
    cmp: &CompareArgs,
    c: &ChunkSpan,
    otherwise: bool,
) -> Result<bool> {
    match in_target(v, names, vm, cmp, (c.start, c.end)) {
        Ok(f) => Ok(f.is_some()),
        Err(e) if e.downcast_ref::<stop::Stopped>().is_some() => Err(e),
        Err(_) => Ok(otherwise),
    }
}

/// Does the target hold the last chunk that was copied?
fn still_there(v: &VmSource, vm: &VmArgs, cmp: &CompareArgs, st: &State) -> Result<bool> {
    let done = known(st);
    let last = done
        .iter()
        .rev()
        .find(|c| st.chunks.get(&c.label).is_some_and(|s| s.imported));
    let Some(c) = last else {
        return Ok(true);
    };
    let names = wanted(&v.names(ms(c.start).max(1), ms(c.end) - 1)?, cmp);
    if names.is_empty() {
        return Ok(true); // gone from the source meanwhile
    }
    import::make_visible(vm);
    // cannot say: comparing everything again is always safe
    maybe_in_target(v, &names, vm, cmp, c, false)
}

/// What the target needs of a chunk it already has a part of.
struct Have {
    /// what the check expects (the source was read for this anyway)
    expected: compare::Expected,
    /// series that are complete there
    complete: HashSet<String>,
    /// series that are there in another form: the first one, and how many
    conflict: Option<(String, usize)>,
}

fn compare_first(v: &VmSource, vm: &VmArgs, cmp: &CompareArgs, c: &ChunkSpan) -> Result<Have> {
    let expected = compare::expected(&Truth::Vm(v), cmp, vm.vm_db(), c.start, c.end, &mut |n| {
        status::C.check_lines.store(n, Ordering::Relaxed)
    })?;
    let there = compare::aggregate_vm(
        vm,
        cmp,
        &expected.names,
        expected.own_db,
        expected.common.as_deref(),
        ms(c.start),
        ms(c.end) - 1,
        &HashSet::new(),
    )?;
    let (mut complete, mut conflicts) = (HashSet::new(), Vec::new());
    for (k, a) in &expected.aggs {
        let Some(b) = there.get(k) else { continue };
        if verdict(cmp, Some(a), Some(b)).status == "OK" {
            complete.insert(k.clone());
        } else {
            conflicts.push(format!(
                "{k}: {} points in the source, {} in the target",
                a.count, b.count
            ));
        }
    }
    conflicts.sort();
    Ok(Have {
        expected,
        complete,
        conflict: conflicts.first().map(|f| (f.clone(), conflicts.len())),
    })
}

/// Gives every series its name in the target.
struct Names<'a> {
    vm: &'a VmArgs,
    cmp: &'a CompareArgs,
    /// series that are not needed (by their key in the target)
    complete: &'a HashSet<String>,
    /// without rules and without anything to leave out, names pass unchanged
    trivial: bool,
    known: HashMap<Vec<u8>, Option<Vec<u8>>>,
}

impl<'a> Names<'a> {
    fn new(vm: &'a VmArgs, cmp: &'a CompareArgs, complete: &'a HashSet<String>) -> Names<'a> {
        Names {
            vm,
            cmp,
            complete,
            trivial: cmp.map.is_none() && vm.vm_db().is_none() && complete.is_empty(),
            known: HashMap::new(),
        }
    }

    /// `None`: leave this series out.
    fn of<'b>(&'b mut self, name: &'b [u8]) -> Result<Option<&'b [u8]>> {
        if self.trivial {
            return Ok(Some(name));
        }
        if !self.known.contains_key(name) {
            let s = Series::from_native(name)?;
            let to = target_series(self.cmp, self.vm.vm_db(), true, s.name, s.labels)
                .filter(|t| !self.complete.contains(&t.key))
                .map(|t| {
                    Series {
                        name: t.name,
                        labels: t.labels,
                    }
                    .to_native()
                });
            self.known.insert(name.to_vec(), to);
        }
        Ok(self.known[name].as_deref())
    }
}

/// Copy one step. Returns points and bytes sent.
///
/// If the source fails before anything was sent, the step starts again.
#[allow(clippy::too_many_arguments)]
fn copy_step(
    v: &VmSource,
    vm: &VmArgs,
    names: &Step,
    to: &mut Names,
    (lo, hi): (i64, i64),
    pace: &mut Pace,
    tot: &Totals,
    failed: &AtomicBool,
) -> Result<(u64, u64)> {
    let mut attempt = 1;
    loop {
        let mut b = Batcher::native(vm, lo, hi);
        let (chunk0, sent0) = (status::C.chunk_lines.load(Ordering::Relaxed), tot.points);
        let read0 = status::C.run_read.load(Ordering::Relaxed);
        let res = v.copy(
            names,
            lo,
            hi,
            &mut |n| {
                status::C.run_read.fetch_add(n, Ordering::Relaxed);
            },
            &mut |name, block, points| {
                // the check cannot run: do not go on
                if failed.load(Ordering::Relaxed) {
                    return Err(stop::Stopped.into());
                }
                if points == 0 {
                    return Ok(()); // the block only touches the time range
                }
                if let Some(name) = to.of(name)? {
                    b.push_block(name, block, points)?;
                }
                let n = b.sent_or_pending();
                status::C.chunk_lines.store(chunk0 + n, Ordering::Relaxed);
                status::C.run_sent.store(sent0 + n, Ordering::Relaxed);
                status::C
                    .run_wire
                    .store(tot.wire + b.wire_bytes(), Ordering::Relaxed);
                stop::test_tick(sent0 + n);
                pace.keep();
                Ok(())
            },
        );
        match res {
            Ok(()) => {
                b.flush()?;
                return Ok((b.sent(), b.wire_bytes()));
            }
            Err(e)
                if attempt < ATTEMPTS
                    && !b.anything_sent()
                    && e.downcast_ref::<stop::Stopped>().is_none() =>
            {
                log!("  {e:#} - nothing was sent yet, trying again");
                status::C.run_read.store(read0, Ordering::Relaxed);
                status::C.chunk_lines.store(chunk0, Ordering::Relaxed);
                attempt += 1;
                std::thread::sleep(Duration::from_secs(2));
            }
            Err(e) => return Err(e),
        }
    }
}

/// `source ~480.0 MB → target 95.0 MB · 5.1x smaller`
fn size_line(source: u64, target: u64) -> Option<String> {
    if source == 0 || target == 0 {
        return None;
    }
    let (s, t) = (source as f64, target as f64);
    let word = if (0.95..=1.05).contains(&(s / t)) {
        "about the same".to_owned()
    } else if t < s {
        format!("{:.1}x smaller", s / t)
    } else {
        format!("{:.1}x larger", t / s)
    };
    Some(format!(
        "source ~{} → target {} · {word}",
        human_bytes(source),
        human_bytes(target)
    ))
}

/// Size of `points` points in the source, by its average.
fn size_of(points: u64, holds: Option<&import::Target>) -> u64 {
    match holds.and_then(|h| Some((h.size, h.points.filter(|p| *p > 0)?))) {
        Some((size, all)) => (size as f64 * points as f64 / all as f64) as u64,
        None => 0,
    }
}

pub fn run(
    common: &CommonArgs,
    src: &SourceArgs,
    win: &WindowArgs,
    vm: &VmArgs,
    cmp: &CompareArgs,
    st: &mut State,
) -> Result<u8> {
    let run_t0 = Instant::now();
    let run_wall0 = now_wall();
    let v = VmSource::open(src, vm)?.context("SOURCE_VM_URL is not set")?;
    // the same folder must not be used for another source: its chunks would count as done
    let this = (v.url(), v.selector.clone());
    let started = !known(st).is_empty();
    if started
        && (st.source_vm_url.as_ref(), st.source_match.as_ref()) != (Some(&this.0), Some(&this.1))
    {
        bail!(
            "this export folder belongs to another source ({} {}). Use a new one",
            st.source_vm_url.as_deref().unwrap_or("InfluxDB"),
            st.source_match.as_deref().unwrap_or("")
        );
    }
    (st.source_vm_url, st.source_match) = (Some(this.0), Some(this.1));
    let mut cmp = cmp.clone();
    st.agree_on_rules(&mut cmp)?;
    let cmp = &cmp;
    for (k, t) in crate::mapping::describe(&cmp.rules()) {
        log!("{k}: {t}");
    }
    let what = v.describe();
    log!("source: {what}");
    v.flush();
    let from = v.holds();
    if let Some(h) = &from {
        log!("the source holds {} in total", holds(h));
    }
    if v.has_nameless() {
        let w = "The source has series without a metric name. They cannot be chosen by name and are not copied.";
        log!("NOTE: {w}");
        status::warn(w);
    }
    status::set_phase(
        "running",
        "looking for the first and last point in the source",
    );
    let Some(((start, end), live)) = window(&v, win)? else {
        log!("NOTE: the source has no points of this selection in this time range");
        return Ok(0);
    };
    if live {
        let w = format!(
            "The source is still being written: it is copied up to {}. Later run again with the same export folder, \
             then only what came since then is added.",
            rfc3339(end)
        );
        log!("NOTE: {w}");
        status::warn(&w);
    }
    log!(
        "{} .. {}; check: {}; copy -> {}",
        rfc3339(start),
        rfc3339(end),
        if cmp.check == Check::Off {
            "off"
        } else {
            "both sides point by point"
        },
        Batcher::native(vm, 0, 0).target()
    );
    // settings of the target that would make the check fail later on: say so now
    let (theirs, ours) = (v.flags(), vmsource::Flags::of(vm));
    ours.keeps(start)?;
    if ours.dedup != theirs.dedup {
        let w = format!(
            "The two VictoriaMetrics deduplicate differently (-dedup.minScrapeInterval: source {}, target {}), so they \
             return different points for the same data and the check may stop the run. Use the same value for the copy.",
            theirs.dedup.as_deref().unwrap_or("off"),
            ours.dedup.as_deref().unwrap_or("off")
        );
        log!("WARNING: {w}");
        status::warn(&w);
    }
    status::set_config(json!({
        "source": { "kind": "vm", "describe": what, "vm_url": v.url(), "match": v.selector,
            "basic_auth": src.source_vm_user.as_deref().is_some_and(|u| !u.is_empty()),
            "size": from.map(|h| h.size), "points": from.and_then(|h| h.points) },
        "target": { "vm_url": without_userinfo(&vm.vm_url), "vm_db": vm.vm_db(),
            "basic_auth": vm.vm_user.is_some(), "compression": "native blocks",
            "pipeline": vm.pipeline, "batch_bytes": vm.batch_bytes },
        "window": { "start": rfc3339(start), "end": rfc3339(end), "chunk": enum_name(&win.chunk), "force": win.force },
        "check": { "mode": if cmp.check == Check::Off { "off" } else { "source" }, "parallel": cmp.parallel_check,
            "db_label": cmp.db_label, "rel_tol": cmp.rel_tol },
        "names": crate::mapping::describe(&cmp.rules()),
        "rules": cmp.rules(),
        "export_dir": ramdir::describe(&common.export_dir),
    }));

    // Is this the target the folder is about? If not, or if it was emptied, "done" means nothing.
    // Then everything is compared again, which is always safe.
    let target = without_userinfo(&vm.vm_url);
    let other = st.target_vm_url.as_ref().is_some_and(|t| *t != target);
    if started && !win.force && (other || !still_there(&v, vm, cmp, st)?) {
        log!(
            "NOTE: the target does not hold what this export folder says was copied (another or an emptied \
             VictoriaMetrics?): comparing everything again"
        );
        for c in st.chunks.values_mut().filter(|c| c.imported) {
            (c.imported, c.compare) = (false, None);
            c.partial_lines = Some(0); // keeps its start and end
        }
    }
    st.target_vm_url = Some(target);

    // plan: the weeks with data, weighted by their length and number of names (for the ETA)
    status::set_phase("running", "planning the chunks");
    let plan = v.plan(start, end, win.chunk, &known(st))?;
    let all: Vec<ChunkSpan> = plan.iter().map(|(c, _)| c.clone()).collect();
    crate::export::check_same_chunking(st, &all, start, end, win.chunk)?;
    let is_done = |st: &State, c: &ChunkSpan| {
        !win.force
            && st
                .chunks
                .get(&c.label)
                .is_some_and(|s| s.imported && (cmp.check == Check::Off || all_ok(&s.compare)))
    };
    let weight: Vec<u64> = plan
        .iter()
        .map(|(c, names)| match is_done(st, c) {
            true => 0,
            false => ((c.end - c.start).num_seconds().max(1) as u64) * names.len().max(1) as u64,
        })
        .collect();
    let total: u64 = weight.iter().sum();
    status::set_plan(&all, &weight, total);
    let vm0 = import::target(vm);
    if let Some(t) = vm0 {
        status::vm_held(t);
        log!("the target holds {}", holds(&t));
    }
    // One question for everything: usually the target has nothing of it, and then no chunk has
    // to be looked at.
    let mut some_there = win.allow_existing;
    if total > 0 && !win.force && !some_there {
        status::set_activity("looking for this data in the target");
        import::make_visible(vm);
        let names: std::collections::BTreeSet<&String> = plan
            .iter()
            .filter(|(c, _)| !is_done(st, c))
            .flat_map(|p| &p.1)
            .collect();
        let names = wanted(&names.into_iter().cloned().collect::<Vec<_>>(), cmp);
        match in_target(&v, &names, vm, cmp, (start, end)) {
            Ok(None) => log!("the target has nothing of this in this time range yet"),
            Ok(Some(f)) => {
                some_there = true;
                log!(
                    "the target already holds some of it, e.g. {}: comparing first, only what is missing is copied",
                    f.example
                );
            }
            Err(e) if e.downcast_ref::<stop::Stopped>().is_some() => return Err(e),
            Err(e) => {
                some_there = true;
                log!(
                    "NOTE: cannot ask the target what it has, comparing every chunk first ({e:#})"
                );
            }
        }
    }

    let title = format!("{what} · {} .. {}", rfc3339(start), rfc3339(end));
    let dir = common.export_dir.clone();
    let page = |activity: &str| Page {
        title: &title,
        phase: "running",
        running: true,
        activity: activity.to_owned(),
        summary: None,
    };
    live::write(&dir, st, &all, None, &page("starting"));

    let mut tot = Totals::default();
    let (mut weight_done, mut work) = (0u64, Duration::ZERO);
    let mut report: Option<Report> = None;
    let mut stopped_at: Option<String> = None;
    let mut space_warned = false;
    let mut pace = Pace::new(true);
    let truth = Truth::Vm(&v);

    for ((c, names), w) in plan.iter().zip(&weight) {
        if is_done(st, c) {
            log!("{}: already copied, skipping", c.label);
            tot.skipped += 1;
            status::chunk_skipped();
            continue;
        }
        stop::check()?;
        let cs = st.chunk(&c.label).clone();
        let (t0, wall0) = (Instant::now(), now_wall());
        let names = wanted(names, cmp);
        let need_copy = !cs.imported || win.force;
        let share = if cmp.check == Check::Off { 1.0 } else { 0.5 };
        status::chunk_started(&c.label, *w, 0, cmp.parallel_check, share);
        status::C.part.store(1, Ordering::Relaxed);

        // 1. what is there already?
        let mut have: Option<Have> = None;
        if need_copy && some_there && !win.force && maybe_in_target(&v, &names, vm, cmp, c, true)? {
            status::step("comparing");
            log!(
                "{}: the target has or may have some of it, comparing first",
                c.label
            );
            let h = compare_first(&v, vm, cmp, c)?;
            if let (Some((first, n)), false) = (&h.conflict, win.allow_existing) {
                bail!(
                    "{}: {n} series in the target already have other data in this time, e.g. {first}. Nothing of this chunk \
                     was copied. If something else writes to the target, set END to the moment it began. If a copy \
                     broke off here, delete these series in the target, or ALLOW_EXISTING=true to copy them again \
                     (points that are there are then stored twice).",
                    c.label
                );
            }
            log!(
                "{}: {} of {} series are complete in the target",
                c.label,
                h.complete.len(),
                h.expected.aggs.len()
            );
            have = Some(h);
        }

        // 2. copy, and read the source for the check at the same time
        let nothing = HashSet::new();
        let (complete, mut expected) = match have {
            Some(h) => (h.complete, Some(h.expected)),
            None => (nothing, None),
        };
        let all_there = expected
            .as_ref()
            .is_some_and(|e| e.aggs.len() == complete.len());
        let (mut copy_s, mut check_s) = (None, None);
        let mut copied = cs.imported_lines.unwrap_or(0);
        if need_copy && !all_there {
            status::step("import");
            let (seen, failed) = (AtomicU64::new(0), AtomicBool::new(false));
            let parallel = cmp.check != Check::Off && cmp.parallel_check && expected.is_none();
            std::thread::scope(|scope| -> Result<()> {
                let checker = parallel.then(|| {
                    let (truth, seen, failed) = (&truth, &seen, &failed);
                    scope.spawn(move || {
                        let r =
                            compare::expected(truth, cmp, vm.vm_db(), c.start, c.end, &mut |n| {
                                seen.store(n, Ordering::Relaxed);
                                status::C.check_lines.store(n, Ordering::Relaxed);
                            });
                        failed.store(r.is_err(), Ordering::Relaxed);
                        r
                    })
                });
                let t = Instant::now();
                pace.begin();
                let steps = vmsource::steps(&names);
                let mut thr = Throttle::new(PROGRESS_EVERY);
                let mut to = Names::new(vm, cmp, &complete);
                let (lo, hi) = (ms(c.start).max(1), ms(c.end) - 1);
                let mut n = 0;
                {
                    // from here on the chunk counts as begun
                    let e = st.chunk(&c.label);
                    e.start = Some(rfc3339(c.start));
                    e.end = Some(rfc3339(c.end));
                    e.partial_lines = Some(0);
                    e.compare = None;
                    st.save()?;
                }
                let mut res = Ok(());
                for (i, s) in steps.iter().enumerate() {
                    if stop::requested() {
                        res = Err(stop::Stopped.into());
                        break;
                    }
                    match copy_step(&v, vm, s, &mut to, (lo, hi), &mut pace, &tot, &failed) {
                        Ok((points, wire)) => {
                            n += points;
                            tot.points += points;
                            tot.wire += wire;
                        }
                        Err(e) => {
                            res = Err(e);
                            break;
                        }
                    }
                    let part = (i + 1) as f64 / steps.len() as f64;
                    status::C
                        .part
                        .store((part * 0.99e6) as u64 + 1, Ordering::Relaxed);
                    if thr.ready() {
                        let el = t.elapsed().as_secs_f64().max(0.001);
                        let line = format!(
                            "  {} copy {:>3.0}% · {} points · {}/s",
                            c.label,
                            part * 100.0,
                            count(n as f64),
                            count(n as f64 / el)
                        );
                        log!("{line}");
                        live::write(&dir, st, &all, Some(&c.label), &page(line.trim()));
                    }
                }
                tot.copy += t.elapsed();
                if let Err(e) = res {
                    st.chunk(&c.label).partial_lines = Some(n);
                    st.save()?;
                    if let Some(h) = checker {
                        // the copy only ended because of the check: that is the error to show
                        let broken = failed.load(Ordering::Relaxed) && !stop::requested();
                        if let (true, Ok(Err(why))) = (broken, h.join()) {
                            return Err(why.context(
                                "the check cannot read the source, so the copy was stopped",
                            ));
                        }
                    }
                    if e.downcast_ref::<stop::Stopped>().is_some() {
                        log!("{}: stopped after {n} points; the next run compares and copies the rest", c.label);
                    }
                    return Err(e);
                }
                copied = n;
                copy_s = Some(t.elapsed().as_secs_f64());
                let e = st.chunk(&c.label);
                e.imported = true;
                e.partial_lines = None;
                e.imported_lines = Some(n);
                e.import_s = copy_s;
                st.save()?;
                log!(
                    "{}: {n} points copied in {} ({}/s)",
                    c.label,
                    dur(t.elapsed()),
                    count(n as f64 / t.elapsed().as_secs_f64().max(0.001))
                );
                if let Some(h) = checker {
                    status::expected_lines(n);
                    status::step("waiting for check");
                    let t = Instant::now();
                    let r = h
                        .join()
                        .map_err(|_| anyhow::anyhow!("check thread panicked"))?;
                    expected = Some(r?);
                    check_s = Some(t.elapsed().as_secs_f64());
                }
                Ok(())
            })?;
        } else if need_copy {
            log!("{}: everything is there already", c.label);
            let e = st.chunk(&c.label);
            e.start = Some(rfc3339(c.start));
            e.end = Some(rfc3339(c.end));
            e.imported = true;
            e.partial_lines = None;
            e.imported_lines = Some(0);
        }

        // 3. check
        let mut ok = true;
        if cmp.check != Check::Off {
            import::flush(vm);
            let rep = match report.as_mut() {
                Some(r) => r,
                None => report.insert(Report::create(common, cmp, win.force)?),
            };
            let t = Instant::now();
            let exp = match expected.take() {
                Some(e) => e,
                None => {
                    status::expected_lines(copied);
                    status::step("check");
                    compare::expected(&truth, cmp, vm.vm_db(), c.start, c.end, &mut |n| {
                        status::C.check_lines.store(n, Ordering::Relaxed)
                    })?
                }
            };
            status::step("compare");
            // (the copy counts points in blocks at the edges of the chunk only roughly)
            let exact: u64 = exp.aggs.values().map(|a| a.count).sum();
            if complete.is_empty() && copied > 0 {
                tot.points = tot.points + exact - copied.min(tot.points + exact);
                status::C.run_sent.store(tot.points, Ordering::Relaxed);
                copied = exact;
                st.chunk(&c.label).imported_lines = Some(exact);
            }
            let took = check_s.unwrap_or(0.0) + t.elapsed().as_secs_f64();
            let stats = rep.compare(vm, cmp, &c.label, c.start, c.end, exp, copy_s, took)?;
            ok = all_ok(&Some(stats.clone()));
            if !ok {
                rep.points(vm, cmp, &c.label, c.start, c.end, &truth)?;
            }
            let took = check_s.unwrap_or(0.0) + t.elapsed().as_secs_f64();
            tot.check += Duration::from_secs_f64(took);
            check_s = Some(took);
            let e = st.chunk(&c.label);
            e.compare = Some(stats);
            e.check_s = check_s;
        }

        // done: times and size so far
        let took = t0.elapsed();
        let part = size_of(if copy_s.is_some() { copied } else { 0 }, from.as_ref());
        tot.size_source += part;
        let mut grown = None;
        if let (Some(before), true) = (vm0, part > 0) {
            import::flush(vm);
            if part.saturating_mul(10) >= tot.size_source {
                std::thread::sleep(VM_SIZE_LAG);
            }
            if let Some(now) = import::target(vm) {
                status::vm_holds(now);
                let g = now.size.saturating_sub(before.size);
                grown = Some(g);
                let rest =
                    total.saturating_sub(weight_done + w) as f64 / (weight_done + w).max(1) as f64;
                let left = (tot.size_source as f64 * rest) as u64;
                if !space_warned {
                    if let Some(warn) = space_warning(left, tot.size_source, g, now.free) {
                        log!("WARNING: {warn}");
                        status::warn(&warn);
                        space_warned = true;
                    }
                }
            }
        }
        {
            let e = st.chunk(&c.label);
            (e.started, e.finished) = (Some(wall0.clone()), Some(now_wall()));
            if let Some(g) = grown {
                (e.size_influx, e.size_vm) = (Some(tot.size_source), Some(g));
            }
        }
        st.save()?;
        weight_done += w;
        work += took;
        tot.done += 1;
        tot.read = status::C.run_read.load(Ordering::Relaxed);
        status::chunk_finished(*w, took.as_secs_f64(), copy_s, check_s);
        let left = match total.saturating_sub(weight_done) {
            0 => "done".to_owned(),
            l => opt_dur(Some(work.mul_f64(l as f64 / weight_done.max(1) as f64))),
        };
        log!(
            "{}: done in {} (copy {}, check {}) · {wall0} → {} · total ETA {left}",
            c.label,
            dur(took),
            secs(copy_s),
            secs(check_s),
            now_wall()
        );
        if let Some(s) = grown.and_then(|g| size_line(tot.size_source, g)) {
            log!("{}: size so far: {s}", c.label);
        }
        live::write(
            &dir,
            st,
            &all,
            None,
            &page(&format!("{} done in {}", c.label, dur(took))),
        );
        if ramdir::relocate_if_low()? {
            if let Some(p) = common.log_path() {
                crate::logfile::reopen(&p);
            }
            if let Some(r) = report.as_mut() {
                r.reopen()?;
            }
        }
        if !ok {
            log!("stopping at {} - see the report", c.label);
            stopped_at = Some(c.label.clone());
            break;
        }
    }

    // summary
    import::flush(vm);
    let vm1 = if tot.points > 0 {
        settled_vm_size(vm, vm0.map(|t| t.size))
    } else {
        vm0
    };
    if let Some(t) = vm1 {
        status::vm_holds(t);
    }
    let mut rows: Vec<(String, String)> = Vec::new();
    let mut add = |k: &str, v: String| rows.push((k.to_owned(), v));
    add("Source", what.clone());
    add("Target", without_userinfo(&vm.vm_url));
    add("Window", format!("{} .. {}", rfc3339(start), rfc3339(end)));
    add(
        "Chunks",
        format!("{} done, {} skipped (already done)", tot.done, tot.skipped),
    );
    add(
        "Points copied",
        format!("{} ({})", tot.points, count(tot.points as f64)),
    );
    add(
        "Sent",
        format!(
            "{} as native blocks · {}",
            human_bytes(tot.wire),
            per_point(tot.wire, tot.points)
        ),
    );
    if let Some(h) = &from {
        add("Source holds", holds(h));
    }
    if let (Some(a), Some(b)) = (vm0, vm1) {
        add("Target before", holds(&a));
        add("Target now", holds(&b));
        let g = b.size.saturating_sub(a.size);
        add(
            "Target growth",
            format!(
                "{} · {} (before background merges, incl. anything else written meanwhile)",
                human_bytes(g),
                per_point(g, tot.points)
            ),
        );
        if let Some(s) = size_line(tot.size_source, g) {
            add(
                "Size compared",
                format!("{s} (source: average of all its points)"),
            );
        }
    }
    add(
        "Time",
        format!(
            "{} total · copy {} · check {} · {run_wall0} → {}",
            dur(run_t0.elapsed()),
            dur(tot.copy),
            dur(tot.check),
            now_wall()
        ),
    );
    add(
        "Throughput",
        format!(
            "{}/s copy · {}/s overall",
            count(tot.points as f64 / tot.copy.as_secs_f64().max(0.001)),
            count(tot.points as f64 / run_t0.elapsed().as_secs_f64().max(0.001))
        ),
    );
    if live {
        add(
            "Still open",
            format!("everything after {}: run again to add it", rfc3339(end)),
        );
    }
    status::set_summary(&rows);
    log!("");
    log!("summary of this run:");
    let width = rows
        .iter()
        .map(|(k, _)| k.chars().count())
        .max()
        .unwrap_or(0);
    for (k, t) in &rows {
        log!("  {k:<width$}  {t}");
    }
    let phase = match &stopped_at {
        Some(l) => format!("stopped: differences in {l}"),
        None => "finished".to_owned(),
    };
    live::write(
        &dir,
        st,
        &all,
        None,
        &Page {
            title: &title,
            phase: &phase,
            running: false,
            activity: "see the summary below".into(),
            summary: Some(&rows),
        },
    );
    match report {
        Some(r) => {
            let code = r.finish(Some(&rows))?;
            if let Some(l) = &stopped_at {
                log!("NOT finished: stopped at {l}, the chunks after it were not copied");
                return Ok(1);
            }
            Ok(code)
        }
        None => {
            log!("nothing to check in this run (all chunks already done or CHECK=off)");
            Ok(0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        let h = import::Target {
            size: 1000,
            points: Some(500),
            free: None,
            files: None,
        };
        assert_eq!(size_of(100, Some(&h)), 200);
        assert_eq!(size_of(100, None), 0);
        assert!(size_line(100, 99).unwrap().ends_with("about the same"));
        assert!(size_line(300 << 20, 100 << 20)
            .unwrap()
            .ends_with("3.0x smaller"));
        assert!(size_line(0, 1).is_none());
    }
}
