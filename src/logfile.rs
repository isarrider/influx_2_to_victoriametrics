//! Copy of the log in a file (`<export dir>/i2vm.log` by default).
//!
//! Everything i2vm logs goes to stderr *and*, once [`init`] ran, is appended to the log file
//! with a timestamp. Each run starts with a separator line, so the file is the full history of
//! all runs that used this export directory - also after `docker run --rm` removed the
//! container and its `docker logs`.
//!
//! `LOG_FILE=off` disables the file, `LOG_FILE=/path/x.log` puts it elsewhere.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;

static FILE: Mutex<Option<File>> = Mutex::new(None);

/// The last log lines, for progress.html and the status page (kept even with LOG_FILE=off).
static TAIL: Mutex<VecDeque<String>> = Mutex::new(VecDeque::new());
const TAIL_LINES: usize = 300;

/// The last log lines (oldest first), with timestamps.
pub fn tail() -> Vec<String> {
    TAIL.lock()
        .map(|t| t.iter().cloned().collect())
        .unwrap_or_default()
}

/// Open (append) the log file and write the run separator.
pub fn init(path: &Path, header: &str) -> std::io::Result<()> {
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    writeln!(f)?;
    writeln!(f, "===== {} · {header} =====", crate::progress::now_wall())?;
    if let Ok(mut g) = FILE.lock() {
        *g = Some(f);
    }
    Ok(())
}

/// Open the log file again after its folder moved (see `ramdir`); a no-op with `LOG_FILE=off`.
pub fn reopen(path: &Path) {
    if let Ok(mut g) = FILE.lock() {
        if g.is_some() {
            if let Ok(f) = OpenOptions::new().create(true).append(true).open(path) {
                *g = Some(f);
            }
        }
    }
}

/// Append one log line (no-op before `init` or with `LOG_FILE=off`).
pub fn write(line: &str) {
    if let Ok(mut t) = TAIL.lock() {
        if t.len() >= TAIL_LINES {
            t.pop_front();
        }
        t.push_back(format!("{} {line}", crate::progress::now_wall()));
    }
    if let Ok(mut g) = FILE.lock() {
        if let Some(f) = g.as_mut() {
            // a full disk must not stop the migration: errors are ignored here
            let _ = writeln!(f, "{} {line}", crate::progress::now_wall());
        }
    }
}
