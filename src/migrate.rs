//! `i2vm migrate` with the native decoder: chunk by chunk, import then check.
//!
//! ```text
//!   for each chunk (month by default):
//!     1. import:  our decoder reads TSM + WAL  ->  batches  ->  VictoriaMetrics /write
//!     2. check:   VictoriaMetrics /api/v1/export   vs.   CHECK source (default: influxd export-lp,
//!                 streamed - independent code, so decoder bugs and import losses both show up)
//!     3. a chunk with differences stops the run (exit 1); the report says what differs
//! ```
//!
//! No temporary files: neither the import nor the check writes line protocol to disk.
//!
//! Resume: a chunk that is imported and was checked OK is skipped. A chunk that is imported but
//! not (successfully) checked is only checked again, not imported again - so fixing e.g. a
//! naming flag and re-running does not create duplicates. `FORCE=true` imports again.
//!
//! The 1.0 flow (export files, import, compare) is still available with `DECODER=influxd`.

use std::time::Instant;

use anyhow::Result;
use clap::ValueEnum;

use crate::cli::{Check, CommonArgs, CompareArgs, SourceArgs, VmArgs, WindowArgs};
use crate::compare::{Report, Truth};
use crate::export::window;
use crate::import::{self, Batcher};
use crate::influx;
use crate::native::Bucket;
use crate::state::State;
use crate::timeutil::{chunks, ns, rfc3339};

/// True if every series of a stored compare result was OK.
fn all_ok(stats: &Option<std::collections::BTreeMap<String, u64>>) -> bool {
    stats
        .as_ref()
        .is_some_and(|s| !s.is_empty() && s.keys().all(|k| k == "OK"))
}

pub fn run(
    common: &CommonArgs,
    src: &mut SourceArgs,
    win: &WindowArgs,
    vm: &VmArgs,
    cmp: &CompareArgs,
    st: &mut State,
) -> Result<u8> {
    let bucket_id = influx::resolve_bucket(src)?;
    st.bucket_id = Some(bucket_id.clone());
    let (start, end) = window(src, win, &bucket_id)?;

    let t0 = Instant::now();
    let bucket = Bucket::open(&src.engine_path, &bucket_id)?;
    let (ntsm, nwal) = bucket.counts();
    log!(
        "bucket {bucket_id}: {ntsm} TSM files, {nwal} WAL segments ({:.1}s); {} .. {} per {}; check: {}",
        t0.elapsed().as_secs_f64(),
        rfc3339(start),
        rfc3339(end),
        win.chunk.to_possible_value().map(|v| v.get_name().to_owned()).unwrap_or_default(),
        cmp.check.to_possible_value().map(|v| v.get_name().to_owned()).unwrap_or_default(),
    );
    log!("import -> {}", Batcher::new(vm).target());

    let mut report: Option<Report> = None;
    for c in chunks(start, end, win.chunk) {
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
            continue;
        }

        // 1. import (unless it already happened and only the check is missing)
        if !cs.imported || win.force {
            let t = Instant::now();
            let mut b = Batcher::new(vm);
            let lines = bucket.stream(ns(c.start), ns(c.end) - 1, &mut |l| b.push(l))?;
            b.flush()?;
            let e = st.chunk(&c.label);
            e.imported = true;
            e.exported = false; // no file: the native flow streams
            e.start = Some(rfc3339(c.start));
            e.end = Some(rfc3339(c.end));
            e.lines = Some(lines);
            e.imported_lines = Some(b.sent);
            e.compare = None;
            st.save()?;
            log!(
                "{}: {} lines imported ({:.1}s)",
                c.label,
                b.sent,
                t.elapsed().as_secs_f64()
            );
        }

        // 2. check
        if cmp.check == Check::Off {
            continue;
        }
        import::flush(vm);
        let rep = match report.as_mut() {
            Some(r) => r,
            None => report.insert(Report::create(common, cmp)?),
        };
        let t = Instant::now();
        let truth = match cmp.check {
            Check::Influxd => Truth::Influxd {
                engine: &src.engine_path,
                bucket_id: &bucket_id,
            },
            _ => Truth::Native(&bucket),
        };
        let stats = rep.chunk(vm, cmp, &c.label, c.start, c.end, &truth)?;
        log!(
            "{}: checked against {} ({:.1}s)",
            c.label,
            truth.name(),
            t.elapsed().as_secs_f64()
        );
        let ok = all_ok(&Some(stats.clone()));
        st.chunk(&c.label).compare = Some(stats);
        st.save()?;

        // 3. stop at the first chunk with differences
        if !ok {
            log!("stopping at {} - see the report; fix the cause and run again (imported chunks are not imported twice)", c.label);
            break;
        }
    }

    match report {
        Some(r) => r.finish(),
        None => {
            log!("nothing to check in this run (all chunks already done or CHECK=off)");
            Ok(0)
        }
    }
}
