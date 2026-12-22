//! Line sources: where line protocol comes from.
//!
//! | source            | used for                                                     |
//! |-------------------|--------------------------------------------------------------|
//! | [`influxd_stream`]| the independent check: `influxd inspect export-lp` (2.x) or `influx_inspect export` (1.x) to stdout |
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

use crate::location::Location;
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

/// Find a program in PATH.
fn find_in_path(name: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|d| d.join(name))
        .find(|p| p.is_file())
}

/// The WAL folder for `influx_inspect`, which gives up if it does not exist ("lstat …/wal: no
/// such file or directory"). A copy of only the data folder, or an old volume with the WAL
/// elsewhere, has none: then an empty folder stands in for it. (`influxd inspect export-lp` of
/// 2.x does not mind.)
fn wal_or_empty(wal: &Path) -> Result<PathBuf> {
    if wal.is_dir() {
        return Ok(wal.to_path_buf());
    }
    let empty = std::env::temp_dir().join("i2vm-empty-wal");
    std::fs::create_dir_all(&empty)
        .with_context(|| format!("cannot create {}", empty.display()))?;
    Ok(empty)
}

/// InfluxDB's own exporter for `[start, end)` of `loc`, without the output options:
///
/// | version | command                                                                         |
/// |---------|---------------------------------------------------------------------------------|
/// | 2.x     | `influxd inspect export-lp --bucket-id … --engine-path … --start … --end …`     |
/// | 1.x     | `influx_inspect export -datadir … -waldir … -database … -retention … -start … -end … -lponly` |
///
/// Both ends are inclusive, so the end is given as "1 ns before the next chunk".
pub fn exporter(loc: &Location, start: Time, end: Time) -> Result<Command> {
    loc.sync()?;
    let (s, e) = (rfc3339_nano(start, 0), rfc3339_nano(end, 1));
    if loc.version == 2 {
        let bin = find_influxd().context(
            "influxd not found in PATH - it is needed for CHECK=influxd / DECODER=influxd \
             (use the Docker image, install InfluxDB 2.x, or set CHECK=native / CHECK=off)",
        )?;
        let mut c = Command::new(bin);
        c.args(["inspect", "export-lp", "--bucket-id", &loc.db])
            .arg("--engine-path")
            .arg(loc.engine_path())
            .args(["--start", &s, "--end", &e]);
        Ok(c)
    } else {
        let bin = find_in_path("influx_inspect").context(
            "influx_inspect not found in PATH - it is needed for CHECK=influxd / DECODER=influxd with \
             InfluxDB 1.x (use the Docker image, install InfluxDB 1.x, or set CHECK=native / CHECK=off)",
        )?;
        let mut c = Command::new(bin);
        c.args(["export", "-datadir"])
            .arg(&loc.data_root)
            .arg("-waldir")
            .arg(wal_or_empty(&loc.wal_root)?)
            .args(["-database", &loc.db]);
        if let Some(rp) = &loc.rp {
            c.args(["-retention", rp]);
        }
        c.args(["-start", &s, "-end", &e, "-lponly"]);
        Ok(c)
    }
}

/// Stream `[start, end)` of `loc` through InfluxDB's own exporter (see [`exporter`]) to stdout,
/// without any temp file.
///
/// stderr is drained by a thread (the exporters may log a lot), and its tail is shown if the
/// exporter fails. If `f` returns an error (e.g. stop requested), the exporter is killed.
pub fn influxd_stream(
    loc: &Location,
    start: Time,
    end: Time,
    f: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<u64> {
    let mut cmd = exporter(loc, start, end)?;
    if loc.version == 2 {
        cmd.args(["--output-path", "-"]);
    } else {
        // "-out -": data to stdout, its status messages ("writing out tsm file data for
        // ...complete.") to stderr. With "-out /dev/stdout" both would land in the data stream.
        cmd.args(["-out", "-"]);
    }
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("cannot start the InfluxDB exporter")?;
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
            "InfluxDB exporter failed ({status}):\n{}",
            String::from_utf8_lossy(&tail).trim()
        );
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_wal_folder_is_replaced_by_an_empty_one() {
        let there = std::env::temp_dir();
        assert_eq!(wal_or_empty(&there).unwrap(), there);
        let w = wal_or_empty(&there.join("i2vm-does-not-exist/wal")).unwrap();
        assert!(w.is_dir() && w.read_dir().unwrap().next().is_none());
    }
}
