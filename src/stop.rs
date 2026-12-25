//! Clean stop on Ctrl+C / `docker stop` (SIGINT / SIGTERM).
//!
//! Without a handler, a program running as PID 1 in a container ignores both signals, and
//! a hard kill could leave a chunk half imported without anyone knowing how far it got. With
//! the handler installed, a stop request only sets a flag; the import loop then
//!
//! 1. stops reading,
//! 2. sends the lines it has already batched (so VictoriaMetrics has exactly the first N lines
//!    of the chunk),
//! 3. records N in state.json (`partial_lines`) and exits with code 130.
//!
//! The next run skips those N lines of the chunk and continues with line N+1 - no duplicates,
//! as long as the InfluxDB files did not change in between (stop InfluxDB for the migration).
//! The check of the chunk then confirms the result.
//!
//! A second Ctrl+C ends the program immediately.
//!
//! The **Stop button** of the status page ([`stop_run`]) does the same for the current run only:
//! the program and its page go on, so the results stay visible and a run chosen in the page can
//! be started again.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// The program is to end (signal).
static REQUESTED: AtomicBool = AtomicBool::new(false);
/// The current run is to end (Stop button).
static STOP_RUN: AtomicBool = AtomicBool::new(false);
/// A run is going on that can be stopped.
static RUNNING: AtomicBool = AtomicBool::new(false);

/// Test-only: request a stop after this many imported lines (0 = off). Set via the
/// environment variable `I2VM_TEST_STOP_AFTER_LINES`; used by the CI test of stop/resume.
static TEST_STOP_AFTER: AtomicU64 = AtomicU64::new(0);

/// Error returned when a stop was requested (main turns it into exit code 130).
#[derive(Debug)]
pub struct Stopped;

impl std::fmt::Display for Stopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "stopped on request")
    }
}

impl std::error::Error for Stopped {}

/// Install the SIGINT/SIGTERM handler (once, at start-up).
pub fn install() {
    let res = ctrlc::set_handler(|| {
        if REQUESTED.swap(true, Ordering::SeqCst) {
            // second request: give up immediately
            eprintln!("[i2vm] second stop request - exiting now");
            std::process::exit(130);
        }
        eprintln!("[i2vm] stop requested - ending cleanly (Ctrl+C again to exit at once)");
    });
    if let Err(e) = res {
        eprintln!("[i2vm] note: cannot install the stop handler: {e}");
    }
    if let Some(n) = std::env::var("I2VM_TEST_STOP_AFTER_LINES")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        TEST_STOP_AFTER.store(n, Ordering::SeqCst);
    }
}

/// True once the current run is to stop, for whatever reason.
pub fn requested() -> bool {
    exit_requested() || STOP_RUN.load(Ordering::Relaxed)
}

/// True once the whole program is to end (Ctrl+C / `docker stop`).
pub fn exit_requested() -> bool {
    REQUESTED.load(Ordering::Relaxed)
}

/// Marks a run as stoppable while it exists; an old Stop request does not affect it.
pub struct RunGuard;

impl RunGuard {
    pub fn begin() -> RunGuard {
        STOP_RUN.store(false, Ordering::SeqCst);
        RUNNING.store(true, Ordering::SeqCst);
        RunGuard
    }
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        RUNNING.store(false, Ordering::SeqCst);
        STOP_RUN.store(false, Ordering::SeqCst);
    }
}

/// Is there a run the Stop button can stop?
pub fn running() -> bool {
    RUNNING.load(Ordering::Relaxed)
}

/// Stop the current run (Stop button). False if none is running.
pub fn stop_run() -> bool {
    if !running() {
        return false;
    }
    if !STOP_RUN.swap(true, Ordering::SeqCst) {
        log!("stop requested in the page - ending this run cleanly");
    }
    true
}

/// Test hook: called with the number of lines imported so far in this run.
pub fn test_tick(lines_this_run: u64) {
    let n = TEST_STOP_AFTER.load(Ordering::Relaxed);
    if n > 0 && lines_this_run >= n && !REQUESTED.swap(true, Ordering::SeqCst) {
        eprintln!("[i2vm] test: stop requested after {lines_this_run} lines");
    }
}

/// Sleep, but not longer than until a stop is requested.
pub fn sleep(d: std::time::Duration) -> anyhow::Result<()> {
    let end = std::time::Instant::now() + d;
    while std::time::Instant::now() < end {
        check()?;
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    check()
}

/// `Err(Stopped)` if a stop was requested - for use inside line callbacks.
pub fn check() -> anyhow::Result<()> {
    if requested() {
        Err(Stopped.into())
    } else {
        Ok(())
    }
}
