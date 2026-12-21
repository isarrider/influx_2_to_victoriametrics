//! `i2vm export` - one gzip line-protocol file per time chunk.
//!
//! | DECODER  | how the file is written                                                  |
//! |----------|--------------------------------------------------------------------------|
//! | native   | i2vm's own TSM/WAL decoder (no influxd needed)                           |
//! | influxd  | InfluxDB's own exporter with gzip: `influxd inspect export-lp` (2.x) or  |
//! |          | `influx_inspect export` (1.x)                                            |
//!
//! Both produce the same lines (CI compares them). The files are needed for the 1.0 flow
//! (`DECODER=influxd` migrate) and for inspecting data; the native `migrate` streams instead.
//!
//! Each chunk is written to `<label>.lp.gz.part` first and renamed when complete, so a crash
//! never leaves a truncated file that looks finished.

use std::io::{BufRead, BufReader, Write};
use std::time::Instant;

use anyhow::{bail, Context, Result};
use clap::ValueEnum;
use flate2::read::MultiGzDecoder;

use crate::cli::{CommonArgs, Decoder, SourceArgs, WindowArgs};
use crate::influx;
use crate::location;
use crate::native::Bucket;
use crate::source;
use crate::state::{chunk_file, State};
use crate::stop;
use crate::timeutil::{self, chunks, floor_day, ns, ns_to_time, rfc3339, Time};

/// The migration window `[start, end)`.
///
/// START, if not given: 1st the TSM files (offline, works on a plain directory copy),
/// 2nd the InfluxDB 2.x API (also sees data that is still only in the WAL).
pub fn window(src: &SourceArgs, win: &WindowArgs, bucket: &Bucket) -> Result<(Time, Time)> {
    let mut start = win.start().map(timeutil::parse_time).transpose()?;
    if start.is_none() {
        if let Some((min, _)) = bucket.time_range() {
            let oldest = ns_to_time(min);
            log!(
                "oldest point in TSM files: {} ({} files)",
                rfc3339(oldest),
                bucket.counts().0
            );
            start = Some(floor_day(oldest));
        }
    }
    let start = match start {
        Some(s) => s,
        None => {
            if !(src.bucket().is_some() && src.has_api()) {
                bail!(
                    "START is not set and the TSM files contain no data yet (still only in the WAL?): \
                     set START (or, for 2.x, BUCKET + INFLUX_URL + INFLUX_TOKEN)"
                );
            }
            influx::find_oldest(src)?
        }
    };
    let end = match win.end() {
        Some(e) => timeutil::parse_time(e)?,
        None => timeutil::now(),
    };
    if end <= start {
        bail!(
            "END ({}) must be after START ({})",
            rfc3339(end),
            rfc3339(start)
        );
    }
    Ok((start, end))
}

/// Count line-protocol lines (non-empty, not a `#` comment) in a gzip file.
pub fn count_lines(path: &std::path::Path) -> Result<u64> {
    let f = std::fs::File::open(path)?;
    let mut rd = BufReader::with_capacity(1 << 16, MultiGzDecoder::new(f));
    let mut buf = Vec::with_capacity(4096);
    let mut n = 0u64;
    loop {
        buf.clear();
        if rd.read_until(b'\n', &mut buf)? == 0 {
            break;
        }
        let line = buf.trim_ascii();
        if !line.is_empty() && line[0] != b'#' {
            n += 1;
        }
    }
    Ok(n)
}

pub fn run(
    common: &CommonArgs,
    src: &mut SourceArgs,
    win: &WindowArgs,
    st: &mut State,
) -> Result<()> {
    let loc = location::resolve(src)?;
    st.set_location(&loc);
    let bucket = Bucket::open(&loc)?;
    let (start, end) = window(src, win, &bucket)?;
    let native = src.decoder == Decoder::Native;
    log!(
        "export {} ({}), {} .. {} per {}",
        loc.describe(),
        if native {
            "native decoder"
        } else {
            "InfluxDB exporter"
        },
        rfc3339(start),
        rfc3339(end),
        win.chunk
            .to_possible_value()
            .map(|v| v.get_name().to_owned())
            .unwrap_or_default()
    );
    for c in chunks(start, end, win.chunk) {
        let path = chunk_file(&common.export_dir, &c.label);
        if st.chunk(&c.label).exported && path.exists() && !win.force {
            log!("{}: already exported, skipping", c.label);
            continue;
        }
        let part = path.with_extension("gz.part");
        let t0 = Instant::now();
        if native {
            // our decoder -> gzip file
            let f = std::fs::File::create(&part)?;
            let mut gz = flate2::write::GzEncoder::new(
                std::io::BufWriter::new(f),
                flate2::Compression::fast(),
            );
            let r = bucket.stream(ns(c.start), ns(c.end) - 1, &mut |l| {
                stop::check()?;
                Ok(gz.write_all(l)?)
            });
            if let Err(e) = r {
                // stop or error: the half-written chunk is dropped, the next run writes it again
                drop(gz);
                let _ = std::fs::remove_file(&part);
                return Err(e);
            }
            gz.finish()?.flush()?;
        } else {
            // InfluxDB's own exporter, gzip-compressed, straight into the file
            let mut cmd = source::exporter(&loc, c.start, c.end)?;
            if loc.version == 2 {
                cmd.arg("--compress").arg("--output-path").arg(&part);
            } else {
                cmd.arg("-compress").arg("-out").arg(&part);
            }
            // run it, but end it on a stop request (docker stop only signals i2vm itself)
            let mut child = cmd
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .context("cannot run the InfluxDB exporter")?;
            let mut stderr = child.stderr.take().unwrap();
            let err_reader = std::thread::spawn(move || {
                let mut s = String::new();
                let _ = std::io::Read::read_to_string(&mut stderr, &mut s);
                s
            });
            let status = loop {
                if let Some(st) = child.try_wait()? {
                    break st;
                }
                if stop::requested() {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = std::fs::remove_file(&part);
                    return Err(stop::Stopped.into());
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            };
            let err_text = err_reader.join().unwrap_or_default();
            if !status.success() {
                bail!("export failed for {}:\n{}", c.label, err_text.trim());
            }
        }
        std::fs::rename(&part, &path)?;
        let lines = count_lines(&path)?;
        let bytes = std::fs::metadata(&path)?.len();
        let cs = st.chunk(&c.label);
        cs.exported = true;
        cs.imported = false; // a fresh export has to be imported (again)
        cs.partial_lines = None;
        cs.start = Some(rfc3339(c.start));
        cs.end = Some(rfc3339(c.end));
        cs.lines = Some(lines);
        cs.bytes = Some(bytes);
        st.save()?;
        log!(
            "{}: {lines} lines, {:.1} MB gz ({:.1}s)",
            c.label,
            bytes as f64 / 1e6,
            t0.elapsed().as_secs_f64()
        );
    }
    Ok(())
}
