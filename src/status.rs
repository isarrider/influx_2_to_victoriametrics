//! Live status of a `migrate` run: what the status page (`server.rs`) and `status.json` show.
//!
//! Three kinds of data, kept apart so the hot import loop stays cheap:
//!
//! | kind | how it is updated | examples |
//! |------|-------------------|----------|
//! | counters ([`C`]) | atomics, stored every 4096 lines by the import / check loops | lines sent, lines seen by the check, TSM bytes read |
//! | structured state | a mutex, at the few points where something changes | phase, current chunk and step, chunk table (via `State::save`), check results, warnings |
//! | samples | the sampler thread, every [`SAMPLE_EVERY`] | rates, CPU and memory of i2vm and the exporter, disk vs logical reads, system memory |
//!
//! [`snapshot`] combines them into one JSON document. Nothing here can stop a migration: every
//! function is a no-op until [`init`] ran (only `migrate` calls it), and I/O errors are ignored.
//!
//! Secrets never enter the snapshot: no VM password, no InfluxDB token, no command line.

use crate::import::Target;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use serde_json::{json, Value};

use crate::state::{ChunkState, State};
use crate::timeutil::{rfc3339, ChunkSpan};

/// How often the sampler takes a sample (rates, CPU, memory).
pub const SAMPLE_EVERY: Duration = Duration::from_secs(1);
/// How often `status.json` is written (for `i2vm serve` and after the run).
const FILE_EVERY: Duration = Duration::from_secs(10);
/// How often the VictoriaMetrics storage size is polled.
const VM_SIZE_EVERY: Duration = Duration::from_secs(30);
/// Samples kept; when full, every second one is dropped and the interval doubles, so the whole
/// run always fits (1 s resolution for the first 2 hours, then 2 s, 4 s, ...).
const HISTORY_MAX: usize = 7200;
/// Samples sent per snapshot (downsampled from the history).
const HISTORY_SENT: usize = 600;
/// Non-OK series kept for the page (the CSV report has all of them).
const PROBLEMS_MAX: usize = 500;

/// Counters updated from the hot loops (relaxed atomics: a few ns per store).
pub struct Counters {
    /// lines of the current chunk read by the import (skipped resume lines included)
    pub chunk_lines: AtomicU64,
    /// lines sent to VictoriaMetrics in this run (all chunks)
    pub run_sent: AtomicU64,
    /// lines seen by the check of the current chunk
    pub check_lines: AtomicU64,
    /// lines seen by the checks of the earlier chunks of this run
    pub check_before: AtomicU64,
    /// TSM/WAL bytes read by the import in this run
    pub run_read: AtomicU64,
    /// bytes sent on the wire (compressed) in this run
    pub run_wire: AtomicU64,
    /// line-protocol bytes before compression in this run
    pub run_raw: AtomicU64,
    /// share of the current chunk's import that is done, in millionths plus one; 0 = go by
    /// the bytes read and the estimate
    pub part: AtomicU64,
}

pub static C: Counters = Counters {
    chunk_lines: AtomicU64::new(0),
    run_sent: AtomicU64::new(0),
    check_lines: AtomicU64::new(0),
    check_before: AtomicU64::new(0),
    run_read: AtomicU64::new(0),
    run_wire: AtomicU64::new(0),
    run_raw: AtomicU64::new(0),
    part: AtomicU64::new(0),
};

/// The chunk being worked on.
#[derive(Serialize, Clone, Default)]
pub struct Current {
    pub label: String,
    /// import / check / waiting for check / compare / ...
    pub step: String,
    pub started_unix: f64,
    pub step_started_unix: f64,
    /// estimated TSM bytes of the chunk (progress of the import)
    pub est_bytes: u64,
    /// `C.run_read` when the chunk's import started
    pub read0: u64,
    /// `C.run_sent` when the chunk's import started
    pub sent0: u64,
    /// resume: lines of the chunk already in VM before this run
    pub skip: u64,
    /// lines the check is expected to see (known after the import)
    pub expected_lines: Option<u64>,
    pub parallel: bool,
    /// share of the chunk's time the import takes (ETA weighting of import vs check)
    pub import_share: f64,
}

/// Result of a chunk's check.
#[derive(Serialize, Clone)]
pub struct ChunkResult {
    pub source: String,
    pub ok: u64,
    pub n: u64,
    pub points_expected: u64,
    pub points_vm: u64,
    pub unparsable: u64,
    pub statuses: BTreeMap<String, u64>,
}

/// One series that did not match (first [`PROBLEMS_MAX`]).
#[derive(Serialize, Clone)]
pub struct Problem {
    pub chunk: String,
    pub status: String,
    pub series: String,
    pub count_expected: String,
    pub count_vm: String,
    pub sum_expected: String,
    pub sum_vm: String,
    pub first_expected: String,
    pub first_vm: String,
    pub last_expected: String,
    pub last_vm: String,
    /// first hour that differs, and how many more
    pub differs_in: String,
    /// the points that differ in that hour: time, InfluxDB, VictoriaMetrics (the first ones)
    pub points: Vec<[String; 3]>,
    pub points_total: usize,
}

/// One sample of the sampler thread. Counters are cumulative; the page computes rates.
#[derive(Serialize, Clone, Default)]
pub struct Sample {
    /// unix seconds
    pub t: f64,
    pub sent: u64,
    pub check: u64,
    /// TSM bytes read by the import (logical, i2vm's own counter)
    pub read: u64,
    pub wire: u64,
    /// bytes i2vm + its children read from storage (`/proc/<pid>/io` read_bytes)
    pub disk_read: u64,
    /// bytes i2vm + its children read through read() calls, page cache included (rchar)
    pub logical_read: u64,
    /// CPU in % of one core, since the previous sample
    pub cpu_self: f64,
    pub cpu_children: f64,
    pub rss_self: u64,
    pub rss_children: u64,
    pub mem_available: u64,
    pub cached: u64,
}

#[derive(Default)]
struct Inner {
    meta: Value,
    config: Value,
    phase: String,
    activity: String,
    error: Option<String>,
    started_unix: f64,
    finished_unix: Option<f64>,
    export_dir: Option<PathBuf>,
    spans: Vec<(ChunkSpan, u64)>,
    chunks: BTreeMap<String, ChunkState>,
    current: Option<Current>,
    total_est: u64,
    est_done: u64,
    chunks_done: u64,
    chunks_skipped: u64,
    work_s: f64,
    import_s: f64,
    check_s: f64,
    results: BTreeMap<String, ChunkResult>,
    problems: Vec<Problem>,
    problems_more: u64,
    summary: Vec<(String, String)>,
    gaps: Value,
    warnings: Vec<(String, String)>,
    history: VecDeque<Sample>,
    history_step: f64,
    resources: Value,
    /// what VictoriaMetrics held at the start of the run, and what it holds now
    vm_start: Option<Target>,
    vm_now: Option<Target>,
    vm_size_at: Option<f64>,
    /// files of both databases, after a complete run
    files: Option<String>,
}

static S: Mutex<Option<Inner>> = Mutex::new(None);

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Run `f` on the state if [`init`] ran (otherwise do nothing).
fn with<R>(f: impl FnOnce(&mut Inner) -> R) -> Option<R> {
    S.lock().ok().and_then(|mut g| g.as_mut().map(f))
}

fn hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_owned())
        .ok()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_default()
}

/// Start collecting (called by `migrate` only). `export_dir`: where `status.json` goes.
pub fn init(command: &str, export_dir: Option<&Path>) {
    let inner = Inner {
        meta: json!({
            "version": crate::VERSION,
            "command": command,
            "host": hostname(),
            "pid": std::process::id(),
            "cpus": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1),
        }),
        phase: "starting".into(),
        started_unix: now(),
        export_dir: export_dir.map(Path::to_path_buf),
        history_step: sample_every().as_secs_f64(),
        ..Default::default()
    };
    // a second run in the same process (buckets chosen in the page) counts from zero
    for c in [
        &C.chunk_lines,
        &C.run_sent,
        &C.check_lines,
        &C.check_before,
        &C.run_read,
        &C.run_wire,
        &C.run_raw,
    ] {
        c.store(0, Relaxed);
    }
    if let Ok(mut g) = S.lock() {
        *g = Some(inner);
    }
}

/// The export folder of the current run.
pub fn run_dir() -> Option<PathBuf> {
    with(|s| s.export_dir.clone()).flatten()
}

/// The run's settings (without secrets), shown in the "Configuration" section.
pub fn set_config(config: Value) {
    with(|s| s.config = config);
}

/// running / finished / differences / stopped / failed, plus a one-line description.
pub fn set_phase(phase: &str, activity: &str) {
    with(|s| {
        s.phase = phase.to_owned();
        if !activity.is_empty() {
            s.activity = activity.to_owned();
        }
        if matches!(phase, "finished" | "differences" | "stopped" | "failed") {
            s.finished_unix = Some(now());
            s.current = None;
        }
    });
}

/// The latest progress line.
pub fn set_activity(activity: &str) {
    with(|s| s.activity = activity.to_owned());
}

pub fn set_error(e: &str) {
    with(|s| s.error = Some(e.to_owned()));
}

/// The chunks of the window with their estimated TSM bytes, and what is left to do.
pub fn set_plan(spans: &[ChunkSpan], est: &[u64], total_est: u64) {
    with(|s| {
        s.spans = spans
            .iter()
            .zip(est.iter().copied().chain(std::iter::repeat(0)))
            .map(|(c, e)| (c.clone(), e))
            .collect();
        s.total_est = total_est;
    });
}

/// A chunk was skipped (already done).
pub fn chunk_skipped() {
    with(|s| s.chunks_skipped += 1);
}

/// A chunk starts.
pub fn chunk_started(label: &str, est_bytes: u64, skip: u64, parallel: bool, import_share: f64) {
    C.chunk_lines.store(0, Relaxed);
    C.part.store(0, Relaxed);
    // the previous chunk's check is complete: add it to the run total
    C.check_before
        .fetch_add(C.check_lines.swap(0, Relaxed), Relaxed);
    let t = now();
    with(|s| {
        s.current = Some(Current {
            label: label.to_owned(),
            step: "starting".into(),
            started_unix: t,
            step_started_unix: t,
            est_bytes,
            read0: C.run_read.load(Relaxed),
            sent0: C.run_sent.load(Relaxed),
            skip,
            expected_lines: None,
            parallel,
            import_share,
        })
    });
}

/// The current chunk moves to another step.
pub fn step(step: &str) {
    with(|s| {
        if let Some(c) = s.current.as_mut() {
            c.step = step.to_owned();
            c.step_started_unix = now();
        }
    });
}

/// The number of lines the check will see (known once the import finished).
pub fn expected_lines(n: u64) {
    with(|s| {
        if let Some(c) = s.current.as_mut() {
            c.expected_lines = Some(n);
        }
    });
}

/// A chunk is finished: its estimated bytes count as done (overall progress / ETA).
pub fn chunk_finished(est_bytes: u64, took_s: f64, import_s: Option<f64>, check_s: Option<f64>) {
    C.check_before
        .fetch_add(C.check_lines.swap(0, Relaxed), Relaxed);
    with(|s| {
        s.est_done += est_bytes;
        s.work_s += took_s;
        s.import_s += import_s.unwrap_or(0.0);
        s.check_s += check_s.unwrap_or(0.0);
        s.chunks_done += 1;
        s.current = None;
    });
}

/// What VictoriaMetrics holds before the first import (the sampler asks only every 30 s).
pub fn vm_held(t: Target) {
    with(|s| s.vm_start = Some(t));
    vm_holds(t);
}

/// What VictoriaMetrics holds, measured by the run itself (after a chunk, at the end), so the
/// page does not show an older polled value next to it.
pub fn vm_holds(t: Target) {
    with(|s| {
        s.vm_now = Some(t);
        s.vm_size_at = Some(now());
    });
}

pub fn files_compared(text: &str) {
    with(|s| s.files = Some(text.to_owned()));
}

/// Called by `State::save`: the chunk table follows `state.json`.
pub fn sync_state(st: &State) {
    with(|s| s.chunks = st.chunks.clone());
}

/// Result of a chunk's check (from `Report::compare`).
pub fn chunk_result(label: &str, r: ChunkResult) {
    with(|s| {
        s.results.insert(label.to_owned(), r);
    });
}

/// A series that did not match.
pub fn problem(p: Problem) {
    with(|s| {
        if s.problems.len() < PROBLEMS_MAX {
            s.problems.push(p);
        } else {
            s.problems_more += 1;
        }
    });
}

/// The points of a problem series that differ (from `Report::points`).
pub fn problem_points(chunk: &str, series: &str, points: Vec<[String; 3]>, total: usize) {
    with(|s| {
        let p = s
            .problems
            .iter_mut()
            .find(|p| p.chunk == chunk && p.series == series);
        if let Some(p) = p {
            (p.points, p.points_total) = (points, total);
        }
    });
}

/// Gaps in the InfluxDB data so far (`Gaps::for_page`).
pub fn set_gaps(v: Value) {
    with(|s| s.gaps = v);
}

/// Something the user should know (shown on top of the page).
pub fn warn(text: &str) {
    with(|s| {
        s.warnings
            .push((crate::progress::now_wall(), text.to_owned()))
    });
}

/// The summary table of the finished run.
pub fn set_summary(rows: &[(String, String)]) {
    with(|s| s.summary = rows.to_vec());
}

// ---------------------------------------------------------------------------------------------
// resources from /proc (Linux; elsewhere the fields stay empty)
// ---------------------------------------------------------------------------------------------

/// What one process uses, read from /proc.
#[derive(Default, Clone, Debug, PartialEq)]
pub struct ProcInfo {
    pub pid: u32,
    pub ppid: u32,
    pub name: String,
    /// utime + stime in clock ticks
    pub cpu_ticks: u64,
    pub threads: u64,
    pub rss: u64,
    pub read_bytes: u64,
    pub rchar: u64,
}

/// Parse `/proc/<pid>/stat`: the command name is in parentheses and may contain spaces, so
/// the fields are counted from the last ')'.
pub fn parse_stat(s: &str) -> Option<(String, u32, u64, u64)> {
    let open = s.find('(')?;
    let close = s.rfind(')')?;
    let name = s.get(open + 1..close)?.to_owned();
    let rest: Vec<&str> = s.get(close + 2..)?.split_whitespace().collect();
    // rest[0] = state (field 3); ppid = field 4, utime 14, stime 15, num_threads 20
    let ppid = rest.get(1)?.parse().ok()?;
    let utime: u64 = rest.get(11)?.parse().ok()?;
    let stime: u64 = rest.get(12)?.parse().ok()?;
    let threads = rest.get(17)?.parse().ok()?;
    Some((name, ppid, utime + stime, threads))
}

/// Value of a `Key:   123 kB` line (meminfo, status), in bytes.
pub fn kb_field(text: &str, key: &str) -> Option<u64> {
    text.lines()
        .find(|l| l.starts_with(key) && l[key.len()..].starts_with(':'))
        .and_then(|l| l[key.len() + 1..].split_whitespace().next())
        .and_then(|v| v.parse::<u64>().ok())
        .map(|kb| kb * 1024)
}

/// Value of a `key: 123` line (/proc/<pid>/io).
fn io_field(text: &str, key: &str) -> u64 {
    text.lines()
        .find_map(|l| l.strip_prefix(key).and_then(|r| r.strip_prefix(':')))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0)
}

fn proc_info(pid: u32) -> Option<ProcInfo> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (name, ppid, cpu_ticks, threads) = parse_stat(&stat)?;
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let io = std::fs::read_to_string(format!("/proc/{pid}/io")).unwrap_or_default();
    Some(ProcInfo {
        pid,
        ppid,
        name,
        cpu_ticks,
        threads,
        rss: kb_field(&status, "VmRSS").unwrap_or(0),
        read_bytes: io_field(&io, "read_bytes"),
        rchar: io_field(&io, "rchar"),
    })
}

/// Direct children of `pid` (the influxd / influx_inspect exporter).
fn children(pid: u32) -> Vec<ProcInfo> {
    let Ok(rd) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    rd.filter_map(|e| e.ok())
        .filter_map(|e| e.file_name().to_str().and_then(|n| n.parse::<u32>().ok()))
        .filter(|p| *p != pid)
        .filter_map(proc_info)
        .filter(|p| p.ppid == pid)
        .collect()
}

/// Clock ticks per second of /proc CPU times (USER_HZ, 100 on every Linux architecture i2vm
/// is built for).
const CLK_TCK: f64 = 100.0;

/// Sampler state between two samples: CPU ticks per pid and the time of the last sample.
#[derive(Default)]
struct CpuPrev {
    ticks: HashMap<u32, u64>,
    t: f64,
}

fn cpu_pct(prev: &CpuPrev, p: &ProcInfo, t: f64) -> f64 {
    let dt = t - prev.t;
    match prev.ticks.get(&p.pid) {
        Some(before) if dt > 0.0 => {
            (p.cpu_ticks.saturating_sub(*before) as f64 / CLK_TCK / dt * 100.0).max(0.0)
        }
        _ => 0.0,
    }
}

/// Take one sample: process tree + system, as a [`Sample`] and the detailed resources JSON.
fn take_sample(prev: &mut CpuPrev) -> (Sample, Value) {
    let t = now();
    let me = std::process::id();
    let selfp = proc_info(me).unwrap_or_default();
    let kids = children(me);
    let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let load = std::fs::read_to_string("/proc/loadavg").unwrap_or_default();
    let uptime = std::fs::read_to_string("/proc/uptime").ok().and_then(|u| {
        u.split_whitespace()
            .next()
            .and_then(|v| v.parse::<f64>().ok())
    });

    let cpu_self = cpu_pct(prev, &selfp, t);
    let kid_cpu: Vec<f64> = kids.iter().map(|k| cpu_pct(prev, k, t)).collect();
    let proc_json = |p: &ProcInfo, cpu: f64, role: &str| {
        let cmd = std::fs::read(format!("/proc/{}/cmdline", p.pid))
            .map(|b| {
                b.split(|c| *c == 0)
                    .filter(|a| !a.is_empty())
                    .map(|a| String::from_utf8_lossy(a).into_owned())
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .unwrap_or_default();
        json!({
            "role": role, "pid": p.pid, "name": p.name,
            // i2vm's own command line may carry --vm-password: only children are shown in full
            "cmd": if role == "i2vm" { String::new() } else { cmd },
            "cpu_pct": cpu, "rss": p.rss, "threads": p.threads,
            "disk_read": p.read_bytes, "logical_read": p.rchar,
        })
    };
    let mut procs = vec![proc_json(&selfp, cpu_self, "i2vm")];
    for (k, c) in kids.iter().zip(&kid_cpu) {
        procs.push(proc_json(k, *c, "exporter"));
    }
    let la: Vec<f64> = load
        .split_whitespace()
        .take(3)
        .filter_map(|v| v.parse().ok())
        .collect();
    let resources = json!({
        "processes": procs,
        "system": {
            "load": la,
            "mem_total": kb_field(&meminfo, "MemTotal"),
            "mem_available": kb_field(&meminfo, "MemAvailable"),
            "cached": kb_field(&meminfo, "Cached"),
            "swap_total": kb_field(&meminfo, "SwapTotal"),
            "swap_free": kb_field(&meminfo, "SwapFree"),
            "uptime_s": uptime,
        },
    });

    // children that ended between two samples take their counters with them; the totals
    // are therefore "while running", which is what the rates on the page need
    let sample = Sample {
        t,
        sent: C.run_sent.load(Relaxed),
        check: 0, // filled by the sampler loop
        read: C.run_read.load(Relaxed),
        wire: C.run_wire.load(Relaxed),
        disk_read: selfp.read_bytes + kids.iter().map(|k| k.read_bytes).sum::<u64>(),
        logical_read: selfp.rchar + kids.iter().map(|k| k.rchar).sum::<u64>(),
        cpu_self,
        cpu_children: kid_cpu.iter().sum(),
        rss_self: selfp.rss,
        rss_children: kids.iter().map(|k| k.rss).sum(),
        mem_available: kb_field(&meminfo, "MemAvailable").unwrap_or(0),
        cached: kb_field(&meminfo, "Cached").unwrap_or(0),
    };
    prev.ticks = std::iter::once((selfp.pid, selfp.cpu_ticks))
        .chain(kids.iter().map(|k| (k.pid, k.cpu_ticks)))
        .collect();
    prev.t = t;
    (sample, resources)
}

/// Push a sample, halving the resolution when the history is full.
fn push_sample(h: &mut VecDeque<Sample>, step: &mut f64, s: Sample) {
    if let Some(last) = h.back() {
        if s.t - last.t < *step * 0.9 {
            return; // coarser resolution after halving: skip in-between samples
        }
    }
    h.push_back(s);
    if h.len() > HISTORY_MAX {
        let kept: VecDeque<Sample> = h.iter().step_by(2).cloned().collect();
        *h = kept;
        *step *= 2.0;
    }
}

/// [`SAMPLE_EVERY`]; tests use `I2VM_TEST_SAMPLE_MS` to see hours of running time in a minute.
fn sample_every() -> Duration {
    std::env::var("I2VM_TEST_SAMPLE_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .map_or(SAMPLE_EVERY, Duration::from_millis)
}

/// Start the sampler thread. `target`: polls what VictoriaMetrics holds (optional).
pub fn start_sampler(target: Option<Box<dyn Fn() -> Option<Target> + Send>>) {
    std::thread::Builder::new()
        .name("status-sampler".into())
        .spawn(move || {
            let mut prev = CpuPrev::default();
            let mut last_file = std::time::Instant::now() - FILE_EVERY;
            let mut last_vm = std::time::Instant::now() - VM_SIZE_EVERY;
            let every = sample_every();
            loop {
                let (mut sample, resources) = take_sample(&mut prev);
                if let Some(f) = target.as_ref() {
                    if last_vm.elapsed() >= VM_SIZE_EVERY {
                        last_vm = std::time::Instant::now();
                        let v = f();
                        with(|s| {
                            if s.vm_start.is_none() {
                                s.vm_start = v;
                            }
                            if v.is_some() {
                                s.vm_now = v;
                                s.vm_size_at = Some(now());
                            }
                        });
                    }
                }
                let running = with(|s| {
                    if s.finished_unix.is_some() {
                        return false; // keep the numbers of the finished run as they are
                    }
                    // cumulative check lines over all chunks of the run
                    sample.check = C.check_before.load(Relaxed) + C.check_lines.load(Relaxed);
                    s.resources = resources;
                    let mut step = s.history_step;
                    push_sample(&mut s.history, &mut step, sample);
                    s.history_step = step;
                    true
                });
                // written a last time at the end of the run; after that nothing changes
                if running == Some(true) && last_file.elapsed() >= FILE_EVERY {
                    last_file = std::time::Instant::now();
                    write_file();
                }
                std::thread::sleep(every);
            }
        })
        .ok();
}

/// Write `status.json` now (atomically). Called by the sampler and at the end of the run.
pub fn write_file() {
    let Some(dir) = with(|s| s.export_dir.clone()).flatten() else {
        return;
    };
    let mut v = snapshot();
    v["history"] = downsample(&v["history"], 400);
    let path = dir.join("status.json");
    let tmp = dir.join("status.json.tmp");
    if let Ok(body) = serde_json::to_vec(&v) {
        let _ = std::fs::write(&tmp, body).and_then(|_| std::fs::rename(&tmp, &path));
    }
}

/// Positions of at most `max` evenly spaced entries out of `len` (always the last one).
fn spaced_at(len: usize, max: usize) -> impl Iterator<Item = usize> {
    let all = len <= max || max < 2;
    let step = if all {
        1.0
    } else {
        (len - 1) as f64 / (max - 1) as f64
    };
    (0..if all { len } else { max }).map(move |i| ((i as f64 * step).round() as usize).min(len - 1))
}

/// The samples to send. They are chosen *before* anything is converted: a sample is about 100
/// bytes here, but a few KB as a JSON value. Converting all of them (up to 7200) for every
/// refresh of the page made the memory of i2vm grow with the running time.
fn spaced(h: &VecDeque<Sample>, max: usize) -> Vec<&Sample> {
    spaced_at(h.len(), max).map(|i| &h[i]).collect()
}

/// Keep at most `max` evenly spaced entries of a JSON array (always the last one).
pub fn downsample(v: &Value, max: usize) -> Value {
    let Some(a) = v.as_array() else {
        return v.clone();
    };
    if a.len() <= max || max < 2 {
        return v.clone();
    }
    Value::Array(spaced_at(a.len(), max).map(|i| a[i].clone()).collect())
}

// ---------------------------------------------------------------------------------------------
// snapshot
// ---------------------------------------------------------------------------------------------

/// Rate per second of a cumulative counter over the last `window` seconds of the history.
fn rate(h: &VecDeque<Sample>, window: f64, f: impl Fn(&Sample) -> u64) -> Option<f64> {
    let last = h.back()?;
    let first = h
        .iter()
        .rev()
        .find(|s| last.t - s.t >= window)
        .or_else(|| h.front())?;
    let dt = last.t - first.t;
    (dt > 0.0).then(|| f(last).saturating_sub(f(first)) as f64 / dt)
}

/// Everything the page shows, as one JSON document.
pub fn snapshot() -> Value {
    let Some(v) = with(build) else {
        return json!({ "phase": "idle", "meta": { "version": crate::VERSION } });
    };
    v
}

/// Share of the current chunk's import that is done.
fn import_part(read: u64, est: u64) -> f64 {
    match C.part.load(Relaxed) {
        0 => (read as f64 / est.max(1) as f64).min(0.99),
        p => (p - 1) as f64 / 1e6,
    }
}

fn build(s: &mut Inner) -> Value {
    let t = now();
    let end_t = s.finished_unix.unwrap_or(t);
    let sent = C.run_sent.load(Relaxed);
    let read = C.run_read.load(Relaxed);

    // current chunk: progress of import and check
    let current = s.current.as_ref().map(|c| {
        let read_c = read.saturating_sub(c.read0);
        let import_part = if c.step == "import" || c.step == "starting" {
            import_part(read_c, c.est_bytes)
        } else {
            1.0
        };
        let check_lines = C.check_lines.load(Relaxed);
        let check_part = c.expected_lines.map(|e| (check_lines as f64 / e.max(1) as f64).min(1.0));
        json!({
            "label": c.label, "step": c.step, "parallel": c.parallel,
            "started_unix": c.started_unix, "step_started_unix": c.step_started_unix,
            "elapsed_s": t - c.started_unix,
            "est_bytes": c.est_bytes, "read_bytes": read_c,
            "lines": C.chunk_lines.load(Relaxed), "sent": sent.saturating_sub(c.sent0), "skip": c.skip,
            "check_lines": check_lines, "expected_lines": c.expected_lines,
            "import_part": import_part, "check_part": check_part, "import_share": c.import_share,
        })
    });

    // overall progress: finished chunks plus the share of the current one, by estimated bytes
    let cur_done = s.current.as_ref().map_or(0.0, |c| {
        let imp = if c.step == "import" || c.step == "starting" {
            import_part(read.saturating_sub(c.read0), c.est_bytes)
        } else {
            1.0
        };
        let chk = c.expected_lines.map_or(0.0, |e| {
            (C.check_lines.load(Relaxed) as f64 / e.max(1) as f64).min(1.0)
        });
        let chk = if c.step == "compare" { 1.0 } else { chk };
        c.est_bytes as f64 * (imp * c.import_share + chk * (1.0 - c.import_share))
    });
    let done = s.est_done as f64 + cur_done;
    let fraction = if s.total_est > 0 {
        (done / s.total_est as f64).min(1.0)
    } else if s.finished_unix.is_some() {
        1.0
    } else {
        0.0
    };
    let work_elapsed = s.work_s + s.current.as_ref().map_or(0.0, |c| t - c.started_unix);
    let eta_s = (fraction > 0.001 && fraction < 1.0 && s.finished_unix.is_none())
        .then_some(work_elapsed * (1.0 - fraction) / fraction)
        // measured at the speed so far, wanted at the speed the slider has now
        .and_then(|e| Some(e * crate::speed::eta_factor(work_elapsed)?));

    // chunk table: every chunk of the window, with state.json, check result and estimate
    let chunks: Vec<Value> = s
        .spans
        .iter()
        .map(|(c, est)| {
            let st = s.chunks.get(&c.label);
            let res = s.results.get(&c.label);
            let running = s.current.as_ref().is_some_and(|cur| cur.label == c.label);
            let ok = st
                .and_then(|x| x.compare.as_ref())
                .map(|m| m.keys().all(|k| k == "OK"));
            let state = match (
                running,
                st.map(|x| x.imported).unwrap_or(false),
                ok,
                st.and_then(|x| x.partial_lines),
            ) {
                (true, ..) => "running",
                (_, true, Some(true), _) => "ok",
                (_, true, Some(false), _) => "diff",
                (_, true, None, _) => "imported",
                (_, false, _, Some(_)) => "partial",
                _ => "pending",
            };
            json!({
                "label": c.label, "start": rfc3339(c.start), "end": rfc3339(c.end),
                "state": state, "est_bytes": est, "detail": st, "result": res,
            })
        })
        .collect();

    let h = &s.history;
    let rates = json!({
        "sent": rate(h, 10.0, |x| x.sent), "check": rate(h, 10.0, |x| x.check),
        "read": rate(h, 10.0, |x| x.read), "wire": rate(h, 10.0, |x| x.wire),
        "disk_read": rate(h, 10.0, |x| x.disk_read), "logical_read": rate(h, 10.0, |x| x.logical_read),
        "sent_run": (end_t > s.started_unix).then_some(sent as f64 / (end_t - s.started_unix)),
    });
    let (disk0, logical0) = h.front().map_or((0, 0), |x| (x.disk_read, x.logical_read));
    let (disk1, logical1) = h.back().map_or((0, 0), |x| (x.disk_read, x.logical_read));

    let check_total: BTreeMap<String, u64> = s
        .results
        .values()
        .flat_map(|r| r.statuses.iter())
        .fold(BTreeMap::new(), |mut m, (k, v)| {
            *m.entry(k.clone()).or_default() += v;
            m
        });
    let files: Vec<&str> = s
        .export_dir
        .as_ref()
        .map(|d| {
            crate::server::FILES
                .iter()
                .copied()
                .filter(|f| d.join(f).is_file())
                .collect()
        })
        .unwrap_or_default();

    json!({
        "schema": 1,
        "meta": s.meta,
        "now_unix": t,
        "phase": s.phase,
        "activity": s.activity,
        "error": s.error,
        "started_unix": s.started_unix,
        "finished_unix": s.finished_unix,
        "elapsed_s": end_t - s.started_unix,
        "config": s.config,
        "progress": {
            "fraction": fraction, "eta_s": eta_s,
            "est_bytes_total": s.total_est, "est_bytes_done": done,
            "chunks_total": s.spans.len(), "chunks_done": s.chunks_done, "chunks_skipped": s.chunks_skipped,
            "work_s": work_elapsed, "import_s": s.import_s, "check_s": s.check_s,
        },
        "current": current,
        "totals": {
            "sent": sent, "read": read,
            "wire": C.run_wire.load(Relaxed), "raw": C.run_raw.load(Relaxed),
            "disk_read": disk1.saturating_sub(disk0), "logical_read": logical1.saturating_sub(logical0),
            "vm_size_start": s.vm_start.map(|t| t.size), "vm_size_now": s.vm_now.map(|t| t.size),
            "vm_start": s.vm_start, "vm_now": s.vm_now, "vm_size_at": s.vm_size_at,
            "files": s.files,
        },
        "rates": rates,
        "chunks": chunks,
        "check": { "total": check_total, "problems": s.problems, "problems_more": s.problems_more },
        "summary": s.summary,
        "gaps": s.gaps,
        "warnings": s.warnings,
        "resources": s.resources,
        "history_step_s": s.history_step,
        "history": spaced(&s.history, HISTORY_SENT),
        "log": crate::logfile::tail(),
        "files": files,
    })
}

/// For `i2vm serve` without `status.json` (runs of older versions, or other commands): the
/// chunk table from `state.json`.
pub fn from_state(dir: &Path) -> Value {
    let st = match State::load(dir) {
        Ok(st) => st,
        Err(e) => {
            return json!({ "phase": "unknown", "error": format!("{e:#}"), "meta": { "version": crate::VERSION } })
        }
    };
    let chunks: Vec<Value> = st
        .chunks
        .iter()
        .map(|(label, c)| {
            let ok = c.compare.as_ref().map(|m| m.keys().all(|k| k == "OK"));
            let state = match (c.imported, ok, c.partial_lines) {
                (true, Some(true), _) => "ok",
                (true, Some(false), _) => "diff",
                (true, None, _) => "imported",
                (false, _, Some(_)) => "partial",
                _ => "pending",
            };
            json!({ "label": label, "start": c.start, "end": c.end, "state": state, "detail": c })
        })
        .collect();
    let files: Vec<&str> = crate::server::FILES
        .iter()
        .copied()
        .filter(|f| dir.join(f).is_file())
        .collect();
    json!({
        "schema": 1,
        "meta": { "version": st.version, "command": "state.json only" },
        "phase": "unknown",
        "activity": "no status.json in this folder (older i2vm version or not a migrate run): showing state.json",
        "config": { "source": { "bucket_id": st.bucket_id, "database": st.database, "retention_policy": st.retention_policy } },
        "chunks": chunks,
        "files": files,
        "log": [],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stat_with_spaces_in_name() {
        let s = "1234 (influx inspect) S 1 1234 1234 0 -1 4194304 100 0 0 0 250 50 0 0 20 0 7 0 100 1000 300 18446744073709551615";
        assert_eq!(parse_stat(s), Some(("influx inspect".into(), 1, 300, 7)));
    }

    #[test]
    fn kb_fields() {
        let m = "MemTotal:        3884316 kB\nMemAvailable:    1000 kB\nCached:  2 kB\n";
        assert_eq!(kb_field(m, "MemAvailable"), Some(1_024_000));
        assert_eq!(kb_field(m, "Cached"), Some(2048));
        assert_eq!(kb_field(m, "Mem"), None);
        assert_eq!(
            io_field("rchar: 10\nread_bytes: 4096\n", "read_bytes"),
            4096
        );
    }

    #[test]
    fn downsample_keeps_ends() {
        let v = Value::Array((0..1000).map(Value::from).collect());
        let d = downsample(&v, 10);
        let a = d.as_array().unwrap();
        assert_eq!(a.len(), 10);
        assert_eq!((a[0].as_u64(), a[9].as_u64()), (Some(0), Some(999)));
        assert_eq!(downsample(&json!([1, 2]), 10), json!([1, 2]));
    }

    #[test]
    fn evenly_spaced_samples() {
        assert_eq!(spaced_at(3, 600).collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!(spaced_at(0, 600).count(), 0);
        let v: Vec<usize> = spaced_at(7200, 600).collect();
        assert_eq!((v.len(), v[0], v[599]), (600, 0, 7199));
        assert!(v.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn history_halves_when_full() {
        let mut h = VecDeque::new();
        let mut step = 2.0;
        for i in 0..=HISTORY_MAX {
            push_sample(
                &mut h,
                &mut step,
                Sample {
                    t: i as f64 * 2.0,
                    ..Default::default()
                },
            );
        }
        assert_eq!(step, 4.0);
        assert_eq!(h.len(), HISTORY_MAX / 2 + 1);
        // a sample 2 s after the last one is skipped at the coarser resolution
        let last = h.back().unwrap().t;
        push_sample(
            &mut h,
            &mut step,
            Sample {
                t: last + 2.0,
                ..Default::default()
            },
        );
        assert_eq!(h.back().unwrap().t, last);
    }

    #[test]
    fn rate_over_window() {
        let h: VecDeque<Sample> = (0..10)
            .map(|i| Sample {
                t: i as f64,
                sent: i * 100,
                ..Default::default()
            })
            .collect();
        assert_eq!(rate(&h, 4.0, |s| s.sent), Some(100.0));
    }
}
