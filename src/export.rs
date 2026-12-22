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
///
/// The end is END (default: now), but not later than the last point.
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
    // Not further than the data: what VictoriaMetrics has after the last point of InfluxDB comes
    // from somebody else. With an old database whose series are continued by live data, the check
    // would otherwise count the live points as surplus.
    if let Some(last) = bucket.last_point(ns(start), ns(end) - 1)? {
        let after = ns_to_time(last) + chrono::Duration::seconds(1);
        if after < end {
            log!("last point: {}", rfc3339(ns_to_time(last)));
            return Ok((start, after));
        }
    }
    Ok((start, end))
}

/// The chunks of `[start, end)`: calendar units, or one per InfluxDB shard (`CHUNK=shard`).
pub fn plan_chunks(
    start: Time,
    end: Time,
    chunk: crate::cli::Chunk,
    bucket: &Bucket,
) -> Result<Vec<timeutil::ChunkSpan>> {
    let mut all = match chunk {
        crate::cli::Chunk::Shard => {
            let shards: Vec<(Time, String)> = bucket
                .shard_starts()?
                .into_iter()
                .map(|(t, id)| (ns_to_time(t), id))
                .collect();
            timeutil::shard_chunks(start, end, &shards)
        }
        c => chunks(start, end, c),
    };
    // A chunk before a hole of a day or more ends with its data, not with the start of the next
    // chunk: what VictoriaMetrics has in the hole is from somebody else, e.g. a run that filled
    // it before, or the database around two weeks that are added later.
    for c in all.iter_mut() {
        if let Some(last) = bucket.last_point(ns(c.start), ns(c.end) - 1)? {
            let after = ns_to_time(last) + chrono::Duration::seconds(1);
            if c.end - after >= chrono::Duration::days(1) {
                c.end = after;
            }
        }
    }
    Ok(all)
}

/// The chunks as periods without a hole of a day or more, for questions about all of them.
pub fn periods(chunks: &[&timeutil::ChunkSpan]) -> Vec<(Time, Time)> {
    let mut out: Vec<(Time, Time)> = Vec::new();
    for c in chunks {
        match out.last_mut() {
            Some((_, end)) if c.start - *end < chrono::Duration::days(1) => *end = c.end,
            _ => out.push((c.start, c.end)),
        }
    }
    out
}

/// Refuse an export folder that was filled with another `CHUNK`: its chunks have other labels,
/// so they would not be recognised as done and their data would be imported a second time.
pub fn check_same_chunking(
    st: &State,
    planned: &[timeutil::ChunkSpan],
    start: Time,
    end: Time,
    chunk: crate::cli::Chunk,
) -> Result<()> {
    let labels: std::collections::HashSet<&str> =
        planned.iter().map(|c| c.label.as_str()).collect();
    let foreign: Vec<&String> = st
        .chunks
        .iter()
        .filter(|(l, c)| {
            (c.imported || c.exported || c.partial_lines.is_some()) && !labels.contains(l.as_str())
        })
        // imported, but empty (the empty first chunk of 1.8 / 1.9): nothing to import twice
        .filter(|(_, c)| c.imported_lines != Some(0) || c.exported)
        .filter(|(_, c)| {
            // only chunks that overlap this window matter
            let s = c
                .start
                .as_deref()
                .and_then(|v| timeutil::parse_time(v).ok());
            let e = c.end.as_deref().and_then(|v| timeutil::parse_time(v).ok());
            matches!((s, e), (Some(s), Some(e)) if s < end && e > start)
        })
        .map(|(l, _)| l)
        .collect();
    if let Some(first) = foreign.first() {
        let name = chunk
            .to_possible_value()
            .map(|v| v.get_name().to_owned())
            .unwrap_or_default();
        bail!(
            "this export folder already holds chunks of another CHUNK setting (e.g. '{first}', {} in total) - \
             CHUNK={name} would import their data a second time. Use the CHUNK of that run (labels like \
             2026-01 = month, 2026-01-05_s123 = shard, 2026 = year, 2026-01-05 = week/day), or a new export folder.",
            foreign.len()
        );
    }
    Ok(())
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
    let (loc, aside) = crate::view::with_aside(location::resolve(src)?, src, st)?;
    st.aside = aside.iter().map(|f| f.name.clone()).collect();
    crate::view::report(&aside);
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
    let planned = plan_chunks(start, end, win.chunk, &bucket)?;
    check_same_chunking(st, &planned, start, end, win.chunk)?;
    for c in planned {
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
