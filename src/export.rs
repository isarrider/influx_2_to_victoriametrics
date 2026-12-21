//! `i2vm export` - one gzip line-protocol file per time chunk.
//!
//! | DECODER  | how the file is written                                                  |
//! |----------|--------------------------------------------------------------------------|
//! | native   | i2vm's own TSM/WAL decoder (no influxd needed)                           |
//! | influxd  | `influxd inspect export-lp --compress` (InfluxDB's own exporter)         |
//!
//! Both produce the same lines (CI compares them). The files are needed for the 1.0 flow
//! (`DECODER=influxd` migrate) and for inspecting data; the native `migrate` streams instead.
//!
//! Each chunk is written to `<label>.lp.gz.part` first and renamed when complete, so a crash
//! never leaves a truncated file that looks finished.

use std::io::{BufRead, BufReader, Write};
use std::process::Command;
use std::time::Instant;

use anyhow::{bail, Context, Result};
use clap::ValueEnum;
use flate2::read::MultiGzDecoder;

use crate::cli::{CommonArgs, Decoder, SourceArgs, WindowArgs};
use crate::influx;
use crate::native::Bucket;
use crate::source;
use crate::state::{chunk_file, State};
use crate::timeutil::{self, chunks, floor_day, ns, ns_to_time, rfc3339, rfc3339_nano, Time};
use crate::tsm;

/// The migration window `[start, end)`.
///
/// START, if not given: 1st the TSM files (offline, works on a plain directory copy),
/// 2nd the InfluxDB API (also sees data that is still only in the WAL).
pub fn window(src: &SourceArgs, win: &WindowArgs, bucket_id: &str) -> Result<(Time, Time)> {
    let mut start = win.start().map(timeutil::parse_time).transpose()?;
    if start.is_none() {
        let scan = tsm::bucket_scan(&src.engine_path, bucket_id);
        if let Some(min) = scan.min_ns {
            let oldest = ns_to_time(min);
            log!(
                "oldest point in TSM files: {} ({} files)",
                rfc3339(oldest),
                scan.tsm_files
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
                     set START, or BUCKET + INFLUX_URL + INFLUX_TOKEN"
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
    let bucket_id = influx::resolve_bucket(src)?;
    st.bucket_id = Some(bucket_id.clone());
    let (start, end) = window(src, win, &bucket_id)?;
    let influxd = match src.decoder {
        Decoder::Influxd => Some(source::find_influxd().context(
            "influxd not found in PATH (use the Docker image, install InfluxDB 2.x, or DECODER=native)",
        )?),
        Decoder::Native => None,
    };
    let native = match src.decoder {
        Decoder::Native => Some(Bucket::open(&src.engine_path, &bucket_id)?),
        Decoder::Influxd => None,
    };
    log!(
        "export bucket {bucket_id} from {} ({}), {} .. {} per {}",
        src.engine_path.display(),
        if native.is_some() {
            "native decoder"
        } else {
            "influxd"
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
        if let Some(b) = &native {
            // our decoder -> gzip file
            let f = std::fs::File::create(&part)?;
            let mut gz = flate2::write::GzEncoder::new(
                std::io::BufWriter::new(f),
                flate2::Compression::fast(),
            );
            b.stream(ns(c.start), ns(c.end) - 1, &mut |l| Ok(gz.write_all(l)?))?;
            gz.finish()?.flush()?;
        } else {
            let influxd = influxd.as_ref().unwrap();
            let out = Command::new(influxd)
                .args(["inspect", "export-lp", "--bucket-id", &bucket_id])
                .arg("--engine-path")
                .arg(&src.engine_path)
                .args(["--start", &rfc3339_nano(c.start, 0)])
                // inclusive end, just before the next chunk (see timeutil::rfc3339_nano)
                .args(["--end", &rfc3339_nano(c.end, 1)])
                .arg("--compress")
                .arg("--output-path")
                .arg(&part)
                .output()
                .with_context(|| format!("cannot run {}", influxd.display()))?;
            if !out.status.success() {
                bail!(
                    "export-lp failed for {}:\n{}",
                    c.label,
                    String::from_utf8_lossy(&out.stderr).trim()
                );
            }
        }
        std::fs::rename(&part, &path)?;
        let lines = count_lines(&path)?;
        let bytes = std::fs::metadata(&path)?.len();
        let cs = st.chunk(&c.label);
        cs.exported = true;
        cs.imported = false; // a fresh export has to be imported (again)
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
