//! Line sources: where line protocol comes from.
//!
//! | source            | used for                                                     |
//! |-------------------|--------------------------------------------------------------|
//! | [`influxd_stream`]| the independent check: `influxd inspect export-lp` to stdout |
//! | [`gz_file`]       | export files written by `i2vm export` (1.0 flow)             |
//! | `native::Bucket`  | the migration itself (our own decoder)                       |
//!
//! All of them call `f(line)` with one line (without trailing newline handling: lines are
//! passed as read, comments and blank lines are skipped).

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use anyhow::{bail, Context, Result};
use flate2::read::MultiGzDecoder;

use crate::timeutil::{rfc3339_nano, Time};

/// Find `influxd` in PATH.
pub fn find_influxd() -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|d| d.join("influxd"))
        .find(|p| p.is_file())
}

/// Feed every line-protocol line of a reader to `f` (skips blank lines and `#` comments).
pub fn lines(rd: impl Read, f: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<u64> {
    let mut rd = BufReader::with_capacity(1 << 16, rd);
    let mut buf = Vec::with_capacity(4096);
    let mut n = 0u64;
    loop {
        buf.clear();
        if rd.read_until(b'\n', &mut buf)? == 0 {
            break;
        }
        let t = buf.trim_ascii();
        if t.is_empty() || t[0] == b'#' {
            continue;
        }
        f(&buf)?;
        n += 1;
    }
    Ok(n)
}

/// Lines of a gzip export file.
pub fn gz_file(path: &Path, f: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<u64> {
    let file =
        std::fs::File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
    lines(MultiGzDecoder::new(file), f)
}

/// Stream `[start, end)` of a bucket through `influxd inspect export-lp --output-path -`,
/// without any temp file.
///
/// stderr is drained by a thread (export-lp may log a lot), and its tail is shown if
/// influxd fails.
pub fn influxd_stream(
    engine: &Path,
    bucket_id: &str,
    start: Time,
    end: Time,
    f: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<u64> {
    let influxd = find_influxd().context(
        "influxd not found in PATH - it is needed for CHECK=influxd (use the Docker image, \
         install InfluxDB 2.x, or set CHECK=native / CHECK=off)",
    )?;
    let mut child = Command::new(&influxd)
        .args(["inspect", "export-lp", "--bucket-id", bucket_id])
        .arg("--engine-path")
        .arg(engine)
        .args(["--start", &rfc3339_nano(start, 0)])
        // inclusive end, just before the next chunk (see timeutil::rfc3339_nano)
        .args(["--end", &rfc3339_nano(end, 1)])
        .args(["--output-path", "-"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("cannot run {}", influxd.display()))?;
    let stderr = child.stderr.take().unwrap();
    let err_thread = std::thread::spawn(move || {
        // keep only the last 4 KB
        let mut tail: Vec<u8> = Vec::new();
        let mut rd = BufReader::new(stderr);
        let mut buf = [0u8; 8192];
        while let Ok(k) = rd.read(&mut buf) {
            if k == 0 {
                break;
            }
            tail.extend_from_slice(&buf[..k]);
            if tail.len() > 4096 {
                tail.drain(..tail.len() - 4096);
            }
        }
        tail
    });
    let res = lines(child.stdout.take().unwrap(), f);
    if res.is_err() {
        let _ = child.kill();
    }
    let status = child.wait()?;
    let tail = err_thread.join().unwrap_or_default();
    let n = res?;
    if !status.success() {
        bail!(
            "influxd export-lp failed ({status}):\n{}",
            String::from_utf8_lossy(&tail).trim()
        );
    }
    Ok(n)
}
