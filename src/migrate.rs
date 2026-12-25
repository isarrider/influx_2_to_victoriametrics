//! `i2vm migrate` with the native decoder: chunk by chunk, import then check.
//!
//! ```text
//!   for each chunk (month by default):
//!     1. import:  our decoder reads TSM + WAL  ->  batches  ->  VictoriaMetrics /write
//!     2. check:   VictoriaMetrics /api/v1/export   vs.   CHECK source (default: influxd export-lp,
//!                 streamed - independent code, so decoder bugs and import losses both show up)
//!     3. a chunk with differences stops the run (exit 1); the report says what differs
//!   at the end: a summary (points, sizes, bytes per point, times, throughput)
//! ```
//!
//! No temporary files: neither the import nor the check writes line protocol to disk.
//!
//! While it runs, a progress line appears every 15 s with the share done, lines/s and two ETAs
//! (see [`crate::progress`] for how they are computed). Each chunk ends with a line showing its
//! wall-clock start and end and how long import and check took; these also go to state.json
//! and the HTML report.
//!
//! Resume: a chunk that is imported and was checked OK is skipped. A chunk that is imported but
//! not (successfully) checked is only checked again, not imported again - so fixing e.g. a
//! naming flag and re-running does not create duplicates. `FORCE=true` imports again.
//!
//! The 1.0 flow (export files, import, compare) is still available with `DECODER=influxd`.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use clap::ValueEnum;
use serde_json::json;

use crate::cli::{Aside, Check, CommonArgs, CompareArgs, SourceArgs, VmArgs, WindowArgs};
use crate::compare::{self, Report, Truth};
use crate::existing;
use crate::export::window;
use crate::import::{self, Batcher};
use crate::inspect::human_bytes;
use crate::live::{self, Page};
use crate::location;
use crate::mapping::Rewriter;
use crate::native::Bucket;
use crate::progress::{count, dur, eta, now_wall, opt_dur, Throttle};
use crate::ramdir;
use crate::speed::Pace;
use crate::state::State;
use crate::status;
use crate::stop;
use crate::timeutil::{ns, rfc3339, ChunkSpan, Time};
use crate::{timeutil, view};

/// How often a progress line is written.
pub(crate) const PROGRESS_EVERY: Duration = Duration::from_secs(15);

/// If the newest WAL segment changed less than this ago, InfluxDB is probably running.
const RUNNING_IF_WAL_YOUNGER_S: u64 = 300;

/// True if every series of a stored compare result was OK. An empty result is OK too: the chunk
/// has no points in InfluxDB and none in VictoriaMetrics (a gap in the data). A point on only
/// one side would be listed as MISSING_IN_VM / EXTRA_IN_VM.
pub(crate) fn all_ok(stats: &Option<std::collections::BTreeMap<String, u64>>) -> bool {
    stats.as_ref().is_some_and(|s| s.keys().all(|k| k == "OK"))
}

/// `http://user:pw@host:8428` -> `http://host:8428` (for the status page).
pub fn without_userinfo(url: &str) -> String {
    match url.split_once("://") {
        Some((scheme, rest)) => match rest
            .split('/')
            .next()
            .and_then(|auth| auth.rfind('@').map(|i| (auth, i)))
        {
            Some((_, i)) => format!("{scheme}://{}", &rest[i + 1..]),
            None => url.to_owned(),
        },
        None => url.to_owned(),
    }
}

pub(crate) fn enum_name<T: ValueEnum>(v: &T) -> String {
    v.to_possible_value()
        .map(|p| p.get_name().to_owned())
        .unwrap_or_default()
}

/// Name of the check source in parallel mode, for the log.
fn parallel_name(t: &Truth) -> &'static str {
    match t {
        Truth::Influxd(l) if l.version == 1 => "influx_inspect (parallel)",
        Truth::Influxd(_) => "influxd (parallel)",
        Truth::Native(_) => "native decoder (parallel)",
        Truth::File(_) => "export file",
        Truth::Vm(_) => "source VictoriaMetrics (parallel)",
    }
}

pub(crate) fn secs(v: Option<f64>) -> String {
    v.map(|s| dur(Duration::from_secs_f64(s)))
        .unwrap_or_else(|| "-".into())
}

/// How long `vm_data_size_bytes` can lag behind a flush (measured: up to 1.1 s).
pub(crate) const VM_SIZE_LAG: Duration = Duration::from_millis(1200);

/// Totals of this run, for the summary.
#[derive(Default)]
struct Totals {
    chunks_done: u64,
    chunks_skipped: u64,
    lines: u64,
    est_tsm_bytes: u64,
    /// Like `est_tsm_bytes`, but only for the lines this run really sent (a resumed chunk counts
    /// in part, a chunk that was only checked not at all): the InfluxDB side of the size
    /// comparison with VictoriaMetrics' growth.
    size_influx: u64,
    read_bytes: u64,
    raw_bytes: u64,
    wire_bytes: u64,
    import: Duration,
    check: Duration,
}

pub fn run(
    common: &CommonArgs,
    src: &mut SourceArgs,
    win: &WindowArgs,
    vm: &VmArgs,
    cmp: &CompareArgs,
    st: &mut State,
) -> Result<u8> {
    let run_t0 = Instant::now();
    let run_wall0 = now_wall();
    // InfluxDB 1.x (database/retention policy) or 2.x (bucket)
    let (loc, aside) = view::with_aside(location::resolve(src)?, src, st)?;
    st.aside = aside.iter().map(|f| f.name.clone()).collect();
    view::report(&aside);
    st.set_location(&loc);
    let t0 = Instant::now();
    let mut cmp = cmp.clone();
    st.agree_on_rules(&mut cmp)?;
    let cmp = &cmp;
    let mut bucket = Bucket::open(&loc)?;
    bucket.choose(cmp)?;
    for (k, v) in crate::mapping::describe(&cmp.rules()) {
        log!("{k}: {v}");
    }
    if let Some(m) = cmp.map.as_ref().filter(|m| !m.rules.rename.is_empty()) {
        for (new, old) in crate::mapping::merged(m, &bucket.inventory(cmp)?) {
            let w = format!("{} series become one, {new}: {}", old.len(), old.join(", "));
            log!("NOTE: {w}");
            status::warn(&format!(
                "{w}. Fine if they follow each other in time, otherwise their points are mixed."
            ));
        }
    }
    let (start, end) = window(src, win, &bucket)?;
    let bucket_id = loc.describe();
    let (ntsm, nwal) = bucket.counts();
    log!(
        "{bucket_id}: {ntsm} TSM files, {nwal} WAL segments ({}); {} .. {} per {}; check: {}; upload: {}{}; read-ahead: {}",
        dur(t0.elapsed()),
        rfc3339(start),
        rfc3339(end),
        enum_name(&win.chunk),
        match cmp.check {
            Check::Influxd if loc.version == 1 => "influx_inspect".to_owned(),
            _ => enum_name(&cmp.check),
        },
        enum_name(&vm.upload_compression),
        if vm.pipeline { ", while decoding" } else { ", after each batch" },
        if loc.read_ahead > 0 { format!("{} MiB", loc.read_ahead / (1024 * 1024)) } else { "off".into() },
    );
    // Only the files are read - InfluxDB does not need to run, and it is better if it does not.
    if let Some(age) = bucket
        .wal_age_secs()
        .filter(|a| *a < RUNNING_IF_WAL_YOUNGER_S)
    {
        log!(
            "NOTE: the InfluxDB WAL changed {age} s ago - InfluxDB may still be running. i2vm only reads the \
             files, so stopping InfluxDB is recommended: no compactions while reading, nothing changes \
             between import and check, and more RAM/IO for the migration."
        );
        status::warn(&format!(
            "The InfluxDB WAL changed {age} s before the start - InfluxDB may still be running. Stopping it is \
             recommended: nothing changes between import and check, and the board has more RAM and IO."
        ));
    }
    log!("import -> {}", Batcher::new(vm).target());
    // the status page's "Configuration" section (no passwords, no tokens)
    status::set_config(json!({
        "source": {
            "influx_version": loc.version,
            "describe": bucket_id,
            "data": loc.own_data_dir(),
            "wal": loc.own_wal_dir(),
            "tsm_files": ntsm,
            "wal_segments": nwal,
            "read_ahead_mib": loc.read_ahead / (1024 * 1024),
        },
        "target": {
            "vm_url": without_userinfo(&vm.vm_url),
            "vm_db": vm.vm_db(),
            "basic_auth": vm.vm_user.is_some(),
            "compression": enum_name(&vm.upload_compression),
            "pipeline": vm.pipeline,
            "batch_bytes": vm.batch_bytes,
        },
        "window": {
            "start": rfc3339(start),
            "end": rfc3339(end),
            "chunk": enum_name(&win.chunk),
            "force": win.force,
        },
        "check": {
            "mode": enum_name(&cmp.check),
            "parallel": cmp.parallel_check,
            "string_fields": enum_name(&cmp.string_fields),
            "db_label": cmp.db_label,
            "separator": cmp.separator,
            "skip_measurement": cmp.skip_measurement,
            "skip_single_field": cmp.skip_single_field,
            "rel_tol": cmp.rel_tol,
            "match": cmp.match_selector(),
        },
        "names": crate::mapping::describe(&cmp.rules()),
        "rules": cmp.rules(),
        "export_dir": ramdir::describe(&common.export_dir),
    }));
    status::set_phase("running", "planning the chunks");
    if !win.allow_existing {
        crate::vmsource::Flags::of(vm).keeps(start)?;
    }

    // Plan: the chunks still to do in this run, with their estimated TSM bytes (for the ETA).
    let all = crate::export::plan_chunks(start, end, win.chunk, &bucket)?;
    crate::export::check_same_chunking(st, &all, start, end, win.chunk)?;
    let todo_est: Vec<u64> =
        all.iter()
            .map(|c| {
                let done = st.chunks.get(&c.label).is_some_and(|cs| {
                    cs.imported && (cmp.check == Check::Off || all_ok(&cs.compare))
                });
                if done && !win.force {
                    0
                } else {
                    bucket.estimate_bytes(ns(c.start), ns(c.end) - 1).max(1)
                }
            })
            .collect();
    let total_est: u64 = todo_est.iter().sum();
    status::set_plan(&all, &todo_est, total_est);
    // The same data must not be imported twice. Chunks this folder knows about are fine (done, or
    // stopped with an exact resume point); the others must not have points in VictoriaMetrics.
    let untouched = |c: &&ChunkSpan| {
        st.chunks
            .get(&c.label)
            .map_or(true, |s| !s.imported && s.partial_lines.is_none())
    };
    // And the other way round: what the folder says was imported must be there. Otherwise it was
    // for another (or a since emptied) VictoriaMetrics, and skipping it would leave holes.
    if !win.force && !win.allow_existing {
        let time = |t: &Option<String>| timeutil::parse_time(t.as_deref().unwrap_or("")).ok();
        let last = st.chunks.iter().rev().find_map(|(label, s)| {
            let lines = s.partial_lines.or(s.imported_lines).unwrap_or(0);
            let known = (s.imported || s.partial_lines.is_some()) && lines > 0;
            known.then_some((label, time(&s.start)?, time(&s.end)?))
        });
        if let Some((label, from, to)) = last {
            status::set_activity("looking for the last imported chunk in VictoriaMetrics");
            if let Ok(None) = existing::find(vm, cmp, &bucket, from, to) {
                bail!(
                    "this export folder says that {label} was imported, but VictoriaMetrics has nothing of it. Is it \
                     another one, or was it emptied? Then use a new export folder. Nothing was imported. \
                     (ALLOW_EXISTING=true continues anyway.)"
                );
            }
        }
    }
    let new: Vec<&ChunkSpan> = all.iter().filter(untouched).collect();
    if !new.is_empty() && !win.force && !win.allow_existing {
        status::set_activity("looking for this data in VictoriaMetrics");
        let mut found = Ok(None);
        for (from, to) in crate::export::periods(&new) {
            found = existing::find(vm, cmp, &bucket, from, to);
            if !matches!(found, Ok(None)) {
                break;
            }
        }
        match found {
            Ok(None) => log!("VictoriaMetrics has no data of this bucket in this time range yet"),
            Ok(Some(f)) => bail!(
                "{} Nothing was imported. Empty VictoriaMetrics, or set END to where its data starts, or \
                 ALLOW_EXISTING=true to import anyway.",
                f.text()
            ),
            Err(e) if e.downcast_ref::<crate::stop::Stopped>().is_some() => return Err(e),
            // e.g. /api/v1/series not allowed by a proxy: the check after the first chunk
            // would find duplicates, too
            Err(e) => log!("NOTE: cannot look for existing data in VictoriaMetrics: {e:#}"),
        }
    }
    let vm0 = import::target(vm);
    let vm_size0 = vm0.map(|t| t.size);
    if let Some(t) = vm0 {
        status::vm_held(t);
        log!("VictoriaMetrics holds {}", holds(&t));
        // The size in InfluxDB is only an upper limit, VictoriaMetrics usually needs a fraction
        // of it: no warning before that was measured (see `space_warning`)
        if let Some(free) = t.free.filter(|f| *f < total_est) {
            log!(
                "NOTE: {} are free there, and the data takes ~{} in InfluxDB. VictoriaMetrics usually needs much less; \
                 how much is measured with the first chunks",
                human_bytes(free),
                human_bytes(total_est)
            );
        }
    }
    let mut space_warned = false;

    let title = format!("{bucket_id} · {} .. {}", rfc3339(start), rfc3339(end));
    let dir = common.export_dir.clone();
    let page = |activity: &str| -> Page {
        Page {
            title: &title,
            phase: "running",
            running: true,
            activity: activity.to_owned(),
            summary: None,
        }
    };
    live::write(&dir, st, &all, None, &page("starting"));

    let mut tot = Totals::default();
    let mut est_done = 0u64; // estimated TSM bytes of the chunks finished in this run
    let mut work_time = Duration::ZERO; // time spent on those chunks (import + check)
    let mut report: Option<Report> = None;
    let mut stopped_at: Option<String> = None;
    let mut pace = Pace::new(true); // one for all chunks: what one owes, the next one rests

    for (i, c) in all.iter().enumerate() {
        let cs = st.chunk(&c.label).clone();
        let checked_ok = cmp.check == Check::Off || all_ok(&cs.compare);
        if cs.imported && checked_ok && !win.force {
            log!(
                "{}: already imported{}, skipping",
                c.label,
                if cmp.check == Check::Off {
                    ""
                } else {
                    " and checked"
                }
            );
            tot.chunks_skipped += 1;
            status::chunk_skipped();
            continue;
        }
        let chunk_est = todo_est[i];
        let chunk_t0 = Instant::now();
        let chunk_wall0 = now_wall();
        // the check usually takes about as long as the import; until measured, assume that
        let check_ratio = if cmp.check == Check::Off {
            0.0
        } else if tot.import.is_zero() {
            1.0
        } else {
            tot.check.as_secs_f64() / tot.import.as_secs_f64()
        };
        // total ETA: throughput of the run so far (or of this chunk, for the first one) applied to
        // what is left; `part` = share of the current chunk done (import and check together)
        let (est_done_c, work_time_c) = (est_done, work_time);
        let total_eta = move |part: f64, chunk_elapsed: Duration| -> Option<Duration> {
            let done = est_done_c as f64 + part * chunk_est as f64;
            eta(work_time_c + chunk_elapsed, done, total_est as f64)
        };
        let import_share = 1.0 / (1.0 + check_ratio);

        // What the check reads: InfluxDB's own exporter (independent) or our decoder.
        let truth = match cmp.check {
            Check::Influxd => Some(Truth::Influxd(&loc)),
            Check::Native => Some(Truth::Native(&bucket)),
            Check::Off => None,
        };
        let need_import = !cs.imported || win.force;
        // Parallel check: aggregate the expected data in a second thread while importing. Both
        // read the same TSM blocks at about the same time, so the second read usually comes
        // from the page cache instead of the (slow) disk.
        let parallel = need_import && cmp.parallel_check && truth.is_some();
        let resume_skip = if need_import && !win.force {
            cs.partial_lines.unwrap_or(0)
        } else {
            0
        };
        status::chunk_started(&c.label, chunk_est, resume_skip, parallel, import_share);
        status::step(if need_import { "import" } else { "check" });

        let lines0 = tot.lines; // sent before this chunk
        let mut import_s = None;
        let mut imported_lines = cs.imported_lines.unwrap_or(0);
        let mut check_s = None;
        let mut check_via = "";
        let mut expected: Option<compare::Expected> = None;
        let check_seen = AtomicU64::new(0); // lines seen by the check (progress)
                                            // the check cannot run (e.g. the exporter ended with an error): do not go on importing
        let check_failed = AtomicBool::new(false);

        std::thread::scope(|scope| -> Result<()> {
            // 1a. start the check reader (parallel mode)
            let checker = if parallel {
                let truth = truth.as_ref().unwrap();
                let (seen, failed) = (&check_seen, &check_failed);
                let (lo, hi) = (c.start, c.end);
                let vm_db = vm.vm_db();
                Some(scope.spawn(move || {
                    let t = Instant::now();
                    let r = compare::expected(truth, cmp, vm_db, lo, hi, &mut |n| {
                        seen.store(n, Ordering::Relaxed);
                        status::C.check_lines.store(n, Ordering::Relaxed);
                    });
                    failed.store(r.is_err(), Ordering::Relaxed);
                    (r, t.elapsed())
                }))
            } else {
                None
            };

            // 1b. import (unless it already happened and only the check is missing)
            let import_result: Result<()> = (|| {
                if !need_import {
                    return Ok(());
                }
                // resume after a stop: the first `skip` lines of this chunk are already in VM
                let skip = if win.force {
                    0
                } else {
                    cs.partial_lines.unwrap_or(0)
                };
                if skip > 0 {
                    log!(
                        "{}: resuming - the first {} lines were imported before the stop, continuing with line {}",
                        c.label,
                        skip,
                        skip + 1
                    );
                }
                let t = Instant::now();
                let read0 = bucket.read_bytes();
                let mut b = Batcher::new(vm);
                let mut thr = Throttle::new(PROGRESS_EVERY);
                pace.begin();
                let mut n = 0u64; // lines of the chunk seen (incl. skipped ones)
                let mut rewrite = cmp.map.as_ref().map(|m| Rewriter::new(m, cmp));
                let res = bucket.stream(ns(c.start), ns(c.end) - 1, &mut |l| {
                    // left out or renamed; only lines that are sent count (resume point)
                    let l = match rewrite.as_mut() {
                        None => l,
                        Some(r) => match r.line(l)? {
                            Some(l) => l,
                            None => return Ok(()),
                        },
                    };
                    n += 1;
                    if n <= skip {
                        return Ok(());
                    }
                    b.push(l)?;
                    stop::test_tick(tot.lines + b.sent_or_pending());
                    stop::check()?;
                    if n % 4096 == 0 {
                        pace.keep();
                        // ends like a stop: with an exact resume point
                        if check_failed.load(Ordering::Relaxed) {
                            return Err(stop::Stopped.into());
                        }
                        // live counters for the status page (relaxed stores, every 4096 lines)
                        let sc = &status::C;
                        sc.chunk_lines.store(n, Ordering::Relaxed);
                        sc.run_sent.store(tot.lines + b.sent_or_pending(), Ordering::Relaxed);
                        sc.run_read.store(tot.read_bytes + bucket.read_bytes() - read0, Ordering::Relaxed);
                        sc.run_wire.store(tot.wire_bytes + b.wire_bytes(), Ordering::Relaxed);
                        sc.run_raw.store(tot.raw_bytes + b.raw_bytes(), Ordering::Relaxed);
                    }
                    if n % 4096 == 0 && thr.ready() {
                        let part = ((bucket.read_bytes() - read0) as f64 / chunk_est as f64).min(0.99);
                        let el = t.elapsed();
                        // rest of the import, plus the check (estimated from the ratio so far)
                        let chunk_left = eta(el, part, 1.0).map(|d| d + el.mul_f64(check_ratio / part.max(0.01)));
                        let chk = if parallel {
                            format!(" · check {} lines", count(check_seen.load(Ordering::Relaxed) as f64))
                        } else {
                            String::new()
                        };
                        let line = format!(
                            "  {} import {:>3.0}% · {} lines · {}/s{chk} · chunk ETA {} · total ETA {}",
                            c.label,
                            part * 100.0,
                            count(n as f64),
                            count(n as f64 / el.as_secs_f64().max(0.001)),
                            opt_dur(chunk_left),
                            opt_dur(total_eta(part * import_share, chunk_t0.elapsed())),
                        );
                        log!("{line}");
                        live::write(&dir, st, &all, Some(&c.label), &page(line.trim()));
                    }
                    Ok(())
                });
                // Whatever happened: send what is batched, so VM holds exactly the first
                // `skip + pushed` lines of the chunk - that is the resume point.
                let flushed = b.flush();
                tot.lines += b.sent();
                tot.read_bytes += bucket.read_bytes() - read0;
                tot.raw_bytes += b.raw_bytes();
                tot.wire_bytes += b.wire_bytes();
                tot.import += t.elapsed();
                status::C.chunk_lines.store(n, Ordering::Relaxed);
                status::C.run_sent.store(tot.lines, Ordering::Relaxed);
                status::C.run_read.store(tot.read_bytes, Ordering::Relaxed);
                status::C.run_wire.store(tot.wire_bytes, Ordering::Relaxed);
                status::C.run_raw.store(tot.raw_bytes, Ordering::Relaxed);
                let e = st.chunk(&c.label);
                e.start = Some(rfc3339(c.start));
                e.end = Some(rfc3339(c.end));
                e.exported = false; // no file: the native flow streams
                e.compare = None;
                match res {
                    Err(err) if err.downcast_ref::<stop::Stopped>().is_some() => {
                        // resume point: the lines VM confirmed. If the last batch failed, VM
                        // may or may not have stored it - then at most that one batch can end
                        // up twice (the check would show it; VictoriaMetrics only drops
                        // duplicates with -dedup.minScrapeInterval)
                        e.partial_lines = Some(skip + b.sent());
                        st.save()?;
                        log!(
                            "{}: stopped after {} lines of the chunk (resume point: line {}){}",
                            c.label,
                            skip + b.sent(),
                            skip + b.sent() + 1,
                            if flushed.is_err() {
                                " (the last batch could not be sent)"
                            } else {
                                ""
                            }
                        );
                        return Err(err);
                    }
                    Err(err) => return Err(err),
                    Ok(lines) => {
                        flushed?;
                        let took = t.elapsed();
                        import_s = Some(took.as_secs_f64());
                        imported_lines = skip + b.sent();
                        e.imported = true;
                        e.lines = Some(lines);
                        e.imported_lines = Some(imported_lines);
                        e.partial_lines = None;
                        e.import_s = import_s;
                        st.save()?;
                        log!(
                            "{}: {} lines imported in {} ({}/s, {} sent)",
                            c.label,
                            b.sent(),
                            dur(took),
                            count(b.sent() as f64 / took.as_secs_f64().max(0.001)),
                            human_bytes(b.wire_bytes())
                        );
                    }
                }
                Ok(())
            })();

            // 1c. collect the parallel check (also when the import failed: the thread must end)
            if let Some(h) = checker {
                // nothing to compare after a failed import: the scope still waits for the
                // reader (after a stop it ends within 4096 lines; after an error it reads to
                // the end)
                if let Err(e) = import_result {
                    // the import only stopped because of the check: that error is the one to show
                    if check_failed.load(Ordering::Relaxed) && !stop::requested() {
                        if let Ok((Err(why), _)) = h.join() {
                            return Err(
                                why.context("the check cannot run, so the import was stopped")
                            );
                        }
                    }
                    return Err(e);
                }
                status::expected_lines(imported_lines);
                status::step("waiting for check");
                let t_wait = Instant::now();
                let mut thr = Throttle::new(PROGRESS_EVERY);
                while !h.is_finished() {
                    std::thread::sleep(Duration::from_millis(200));
                    if thr.ready() {
                        let seen = check_seen.load(Ordering::Relaxed);
                        let part = (seen as f64 / imported_lines.max(1) as f64).min(0.99);
                        let line = format!(
                            "  {} check  {:>3.0}% · {} lines (still reading after the import)",
                            c.label,
                            part * 100.0,
                            count(seen as f64)
                        );
                        log!("{line}");
                        live::write(&dir, st, &all, Some(&c.label), &page(line.trim()));
                    }
                }
                let (r, _read_time) = h
                    .join()
                    .map_err(|_| anyhow::anyhow!("check thread panicked"))?;
                expected = Some(r?);
                // time the check added on top of the import
                check_s = Some(t_wait.elapsed().as_secs_f64());
                return Ok(());
            }
            import_result
        })?;

        // 2. check
        let mut ok = true;
        if let Some(truth) = &truth {
            import::flush(vm);
            let rep = match report.as_mut() {
                Some(r) => r,
                None => report.insert(Report::create(common, cmp, win.force)?),
            };
            let t = Instant::now();
            let exp = match expected.take() {
                Some(e) => e,
                // sequential: read the check data now
                None => {
                    status::expected_lines(imported_lines);
                    status::step("check");
                    let mut thr = Throttle::new(PROGRESS_EVERY);
                    compare::expected(truth, cmp, vm.vm_db(), c.start, c.end, &mut |seen| {
                        status::C.check_lines.store(seen, Ordering::Relaxed);
                        if thr.ready() {
                            let part = (seen as f64 / imported_lines.max(1) as f64).min(0.99);
                            let el = t.elapsed();
                            let line = format!(
                                "  {} check  {:>3.0}% · {} lines · {}/s · chunk ETA {} · total ETA {}",
                                c.label,
                                part * 100.0,
                                count(seen as f64),
                                count(seen as f64 / el.as_secs_f64().max(0.001)),
                                opt_dur(eta(el, part, 1.0)),
                                opt_dur(total_eta(import_share + (1.0 - import_share) * part, chunk_t0.elapsed())),
                            );
                            log!("{line}");
                            live::write(&dir, st, &all, Some(&c.label), &page(line.trim()));
                        }
                    })?
                }
            };
            let took = t.elapsed().as_secs_f64() + check_s.unwrap_or(0.0);
            status::step("compare");
            let stats = rep.compare(vm, cmp, &c.label, c.start, c.end, exp, import_s, took)?;
            if !all_ok(&Some(stats.clone())) {
                rep.points(vm, cmp, &c.label, c.start, c.end, truth)?;
            }
            check_s = Some(took);
            check_via = if parallel {
                parallel_name(truth)
            } else {
                truth.name()
            };
            tot.check += Duration::from_secs_f64(took);
            ok = all_ok(&Some(stats.clone()));
            let e = st.chunk(&c.label);
            e.compare = Some(stats);
            e.check_s = check_s;
        }

        // chunk done: exact times
        let chunk_took = chunk_t0.elapsed();

        // size so far, InfluxDB vs. VictoriaMetrics. Running totals on purpose: VictoriaMetrics
        // merges in the background, so the growth during a single chunk says little.
        let sent = tot.lines - lines0;
        let part = share_of(chunk_est, sent, imported_lines);
        tot.size_influx += part;
        let growth = match vm_size0 {
            Some(before) if sent > 0 => {
                import::flush(vm); // so the last lines are counted, too
                                   // VictoriaMetrics refreshes this metric about once a second. Waiting for it is only
                                   // worth it while a chunk is a large part of the total (about the first ten);
                                   // later the missing bit does not change the ratio.
                if part.saturating_mul(10) >= tot.size_influx {
                    std::thread::sleep(VM_SIZE_LAG);
                }
                import::target(vm).map(|now| {
                    status::vm_holds(now);
                    now.size.saturating_sub(before)
                })
            }
            _ => None,
        };
        let sizes = growth.and_then(|g| size_line(tot.size_influx, g));
        let wall1 = now_wall();
        {
            let e = st.chunk(&c.label);
            e.started = Some(chunk_wall0.clone());
            e.finished = Some(wall1.clone());
            if let Some(g) = growth {
                e.size_influx = Some(tot.size_influx);
                e.size_vm = Some(g);
            }
        }
        st.save()?;
        est_done += chunk_est;
        work_time += chunk_took;
        status::chunk_finished(chunk_est, chunk_took.as_secs_f64(), import_s, check_s);
        tot.chunks_done += 1;
        tot.est_tsm_bytes += chunk_est;
        let left = if est_done >= total_est {
            "done".to_owned()
        } else {
            opt_dur(eta(work_time, est_done as f64, total_est as f64))
        };
        log!(
            "{}: done in {} (import {}, check {}{}) · {chunk_wall0} → {wall1} · total ETA {left}",
            c.label,
            dur(chunk_took),
            secs(import_s),
            secs(check_s),
            if check_via.is_empty() {
                String::new()
            } else {
                format!(" via {check_via}")
            },
        );
        if let Some(s) = &sizes {
            log!("{}: size so far: {s}", c.label);
        }
        if let (Some(g), false) = (growth, space_warned) {
            let free = import::target(vm).and_then(|t| t.free);
            let left = total_est.saturating_sub(est_done);
            if let Some(w) = space_warning(left, tot.size_influx, g, free) {
                log!("WARNING: {w}");
                status::warn(&w);
                space_warned = true;
            }
        }
        live::write(
            &dir,
            st,
            &all,
            None,
            &page(&format!("{} done in {}", c.label, dur(chunk_took))),
        );

        // no volume: if the RAM disk gets full, the files move to the container's folder
        if ramdir::relocate_if_low()? {
            if let Some(p) = common.log_path() {
                crate::logfile::reopen(&p);
            }
            if let Some(r) = report.as_mut() {
                r.reopen()?;
            }
        }

        // 3. stop at the first chunk with differences
        if !ok {
            stopped_at = Some(c.label.clone());
            if ramdir::no_volume() {
                log!(
                    "stopping at {} - see the report; {}",
                    c.label,
                    ramdir::resume_hint()
                );
            } else {
                log!("stopping at {} - see the report; fix the cause and run again (imported chunks are not imported twice)", c.label);
            }
            break;
        }
    }

    // summary
    import::flush(vm);
    let vm1 = if tot.lines > 0 {
        settled_vm_size(vm, vm_size0)
    } else {
        vm0 // nothing sent: no growth to wait for
    };
    if let Some(t) = vm1 {
        status::vm_holds(t);
    }
    // Only a complete run can be compared: files cannot be split by points as the size can
    let files = if tot.chunks_skipped == 0 && tot.chunks_done as usize == all.len() {
        vm0.zip(vm1).and_then(|(a, b)| {
            files_line(
                location::count_files(&loc, ns(start), ns(end)),
                a.files?,
                b.files?,
            )
        })
    } else {
        None
    };
    if let Some(f) = &files {
        status::files_compared(f);
    }
    let mut rows = summary_rows(
        &bucket_id,
        start,
        end,
        vm,
        cmp,
        &tot,
        (vm0, vm1),
        run_t0.elapsed(),
        &run_wall0,
    );
    if let Some(f) = files {
        let at = rows
            .iter()
            .position(|r| r.0 == "Time")
            .unwrap_or(rows.len());
        rows.insert(at, ("Files compared".into(), f));
    }
    for f in &aside {
        let text = view::outcome(f, st, cmp.check == Check::Off);
        rows.push(("Set-aside file".into(), text));
    }
    if let Some(r) = &report {
        rows.push(("Gaps in InfluxDB".into(), r.gaps.summary()));
    }
    if stopped_at.is_none() && src.aside != Aside::Only {
        status::set_activity("looking at the files that were not used");
        if let Some(t) = crate::leftover::report(&loc, src, &aside) {
            rows.push(("Files in the folder".into(), t));
        }
    }
    status::set_summary(&rows);
    log!("");
    log!("summary of this run:");
    let w = rows
        .iter()
        .map(|(k, _)| k.chars().count())
        .max()
        .unwrap_or(0);
    for (k, v) in &rows {
        log!("  {k:<w$}  {v}");
    }

    // final page: no reload any more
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
            // a run that stopped early is never a success, whatever the report says
            if let Some(l) = &stopped_at {
                log!("NOT finished: stopped at {l}, the chunks after it were not imported");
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

/// VictoriaMetrics keeps fresh data in in-memory parts and writes them to disk every few
/// seconds (`-inmemoryDataFlushInterval`, 5 s by default); only then does `vm_data_size_bytes`
/// grow. So poll for up to 30 s until the size changed and then stayed stable for one round.
pub(crate) fn settled_vm_size(vm: &VmArgs, before: Option<u64>) -> Option<import::Target> {
    let mut last = import::target(vm)?;
    for _ in 0..6 {
        std::thread::sleep(Duration::from_secs(5));
        let now = import::target(vm)?;
        if now.size == last.size && Some(now.size) != before {
            return Some(now);
        }
        last = now;
    }
    Some(last)
}

/// `1.2 GB · 345.00 M points · 25.1 GB disk space free`
pub(crate) fn holds(t: &import::Target) -> String {
    let mut s = human_bytes(t.size);
    if let Some(p) = t.points {
        s += &format!(" · {} points", count(p as f64));
    }
    if let Some(f) = t.free {
        s += &format!(" · {} disk space free", human_bytes(f));
    }
    s
}

/// Will the rest fit? `left`: its size in InfluxDB; `influx` / `vm`: what was imported so far, in
/// InfluxDB and in VictoriaMetrics. 10 % reserve; nothing to say as long as it is unknown.
pub(crate) fn space_warning(left: u64, influx: u64, vm: u64, free: Option<u64>) -> Option<String> {
    let free = free?;
    if influx == 0 || vm == 0 || left == 0 {
        return None;
    }
    let need = (left as f64 * vm as f64 / influx as f64) as u64;
    (need as f64 > free as f64 * 0.9).then(|| {
        format!(
            "The rest needs about {} in VictoriaMetrics (going by the chunks so far), but only {} are free on its disk: \
             it may not fit.",
            human_bytes(need),
            human_bytes(free)
        )
    })
}

/// The part of `bytes` that `lines` of `all` lines stand for.
fn share_of(bytes: u64, lines: u64, all: u64) -> u64 {
    (bytes as f64 * (lines as f64 / all.max(1) as f64).min(1.0)) as u64
}

/// `InfluxDB ~480.0 MB → VictoriaMetrics 95.0 MB · 5.1x smaller`; `None` without data.
fn size_line(influx: u64, vm: u64) -> Option<String> {
    if influx == 0 || vm == 0 {
        return None;
    }
    let (i, v) = (influx as f64, vm as f64);
    let word = if v <= i {
        format!("{:.1}x smaller", i / v)
    } else {
        format!("{:.1}x larger", v / i)
    };
    Some(format!(
        "InfluxDB ~{} → VictoriaMetrics {} · {word}",
        human_bytes(influx),
        human_bytes(vm)
    ))
}

/// `InfluxDB 812 files → VictoriaMetrics 110 files · 7.4x fewer`. `before` / `now`: files of
/// VictoriaMetrics around the run; it merges old and new data, so there can even be fewer after it.
fn files_line(influx: u64, before: u64, now: u64) -> Option<String> {
    if influx == 0 || now == 0 {
        return None;
    }
    let (i, v) = (influx as f64, now.saturating_sub(before) as f64);
    if v == 0.0 {
        return Some(format!(
            "InfluxDB {influx} files → VictoriaMetrics no more than before ({before} → {now})"
        ));
    }
    let word = if v <= i {
        format!("{:.1}x fewer", i / v)
    } else {
        format!("{:.1}x more", v / i)
    };
    Some(format!(
        "InfluxDB {influx} files → VictoriaMetrics {v} files · {word}"
    ))
}

/// Bytes per point, e.g. `2.31 B/point`.
pub(crate) fn per_point(bytes: u64, points: u64) -> String {
    if points == 0 {
        "-".into()
    } else {
        format!("{:.2} B/point", bytes as f64 / points as f64)
    }
}

/// The summary table (label, value) for the log and the HTML report.
#[allow(clippy::too_many_arguments)]
fn summary_rows(
    bucket_id: &str,
    start: Time,
    end: Time,
    vm: &VmArgs,
    cmp: &CompareArgs,
    t: &Totals,
    target: (Option<import::Target>, Option<import::Target>),
    wall: Duration,
    wall0: &str,
) -> Vec<(String, String)> {
    let mut r: Vec<(String, String)> = Vec::new();
    let mut add = |k: &str, v: String| r.push((k.to_owned(), v));
    add("Source", bucket_id.to_owned());
    add("Window", format!("{} .. {}", rfc3339(start), rfc3339(end)));
    add(
        "Chunks",
        format!(
            "{} done, {} skipped (already done)",
            t.chunks_done, t.chunks_skipped
        ),
    );
    add(
        "Points imported",
        format!("{} ({})", t.lines, count(t.lines as f64)),
    );
    add(
        "InfluxDB TSM size (window)",
        format!(
            "~{} (estimate) · {}",
            human_bytes(t.est_tsm_bytes),
            per_point(t.est_tsm_bytes, t.lines)
        ),
    );
    add(
        "TSM blocks read",
        format!(
            "{} · {}",
            human_bytes(t.read_bytes),
            per_point(t.read_bytes, t.lines)
        ),
    );
    add(
        "Line protocol sent",
        format!(
            "{} raw -> {} on the wire ({}, {:.1}x) · {}",
            human_bytes(t.raw_bytes),
            human_bytes(t.wire_bytes),
            enum_name(&import::effective_compression(vm.upload_compression)),
            t.raw_bytes as f64 / t.wire_bytes.max(1) as f64,
            per_point(t.wire_bytes, t.lines)
        ),
    );
    if let (Some(a), Some(b)) = target {
        add("VictoriaMetrics before", holds(&a));
        add("VictoriaMetrics now", holds(&b));
    }
    let vm_size = (target.0.map(|t| t.size), target.1.map(|t| t.size));
    match vm_size {
        (Some(a), Some(b)) => add(
            "VictoriaMetrics growth",
            format!(
                "{} · {} (before background merges, incl. anything else written meanwhile; merged data is usually smaller)",
                human_bytes(b.saturating_sub(a)),
                per_point(b.saturating_sub(a), t.lines)
            ),
        ),
        _ => add("VictoriaMetrics growth", "n/a (/metrics not reachable, e.g. behind vmauth)".into()),
    }
    if let (Some(a), Some(b)) = vm_size {
        if let Some(s) = size_line(t.size_influx, b.saturating_sub(a)) {
            add("Size compared", s);
        }
    }
    add(
        "Time",
        format!(
            "{} total · import {} · check {} ({}) · {wall0} → {}",
            dur(wall),
            dur(t.import),
            dur(t.check),
            enum_name(&cmp.check),
            now_wall()
        ),
    );
    add(
        "Throughput",
        format!(
            "{}/s import · {}/s overall",
            count(t.lines as f64 / t.import.as_secs_f64().max(0.001)),
            count(t.lines as f64 / wall.as_secs_f64().max(0.001))
        ),
    );
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn space_is_judged_by_what_was_measured() {
        const G: u64 = 1 << 30;
        // 3 GB left in InfluxDB, 2 GB free: fits, because VictoriaMetrics needs a seventh
        assert_eq!(space_warning(3 * G, 7 * G, G, Some(2 * G)), None);
        assert!(space_warning(3 * G, G, G, Some(2 * G)).is_some());
        assert_eq!(space_warning(3 * G, 0, 0, Some(1)), None);
        assert_eq!(space_warning(3 * G, G, G, None), None);
    }

    #[test]
    fn size_comparison() {
        assert_eq!(share_of(1000, 250, 1000), 250);
        assert_eq!(share_of(1000, 0, 0), 0);
        let s = size_line(480 << 20, 96 << 20).unwrap();
        assert!(s.contains("5.0x smaller"), "{s}");
        assert!(size_line(100, 200).unwrap().contains("2.0x larger"));
        assert!(size_line(0, 5).is_none() && size_line(5, 0).is_none());
    }

    #[test]
    fn files_comparison() {
        assert!(files_line(800, 0, 100)
            .unwrap()
            .ends_with("VictoriaMetrics 100 files · 8.0x fewer"));
        assert!(files_line(10, 50, 70).unwrap().contains("2.0x more"));
        assert!(files_line(10, 70, 60)
            .unwrap()
            .contains("no more than before (70 → 60)"));
        assert!(files_line(0, 0, 5).is_none());
    }
}
