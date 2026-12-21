//! `i2vm import` - send the exported chunks to VictoriaMetrics' `/write` endpoint.
//!
//! Deliberately single-threaded: one chunk after the other, one request at a time. That keeps
//! the extra load on a VictoriaMetrics that already serves live data low and predictable, the
//! chunks arrive in time order, and resuming stays simple.
//!
//! Memory stays flat: the export file is streamed line by line, and only one batch
//! (`BATCH_BYTES`, default 8 MiB uncompressed) plus its gzip copy are held at a time.

use std::io::{BufRead, BufReader, Write};
use std::time::Instant;

use anyhow::{bail, Result};
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;

use crate::cli::{CommonArgs, VmArgs, WindowArgs};
use crate::http::{self, Req};
use crate::state::{chunk_file, State};

/// POST one batch of line protocol (gzip-compressed) to `/write`.
fn post_batch(
    agent: &ureq::Agent,
    vm: &VmArgs,
    url: &str,
    query: &[(&str, &str)],
    batch: &[u8],
) -> Result<()> {
    // Fast compression: the CPU of a small SBC matters more than a few extra bytes on the LAN.
    let mut enc = GzEncoder::new(Vec::with_capacity(batch.len() / 4), Compression::fast());
    enc.write_all(batch)?;
    let body = enc.finish()?;
    let auth = vm.auth();
    let resp = http::send(
        agent,
        &Req {
            method: "POST",
            url,
            query,
            headers: &[("Content-Encoding", "gzip"), ("Content-Type", "text/plain")],
            body: Some(&body),
            auth: Some(&auth),
            attempts: 5,
        },
    )?;
    if !matches!(resp.status(), 200 | 204) {
        bail!("unexpected HTTP {} from VictoriaMetrics", resp.status());
    }
    Ok(())
}

pub fn run(common: &CommonArgs, vm: &VmArgs, win: &WindowArgs, st: &mut State) -> Result<()> {
    let labels = st.exported_labels();
    if labels.is_empty() {
        bail!("nothing exported in {} yet", common.export_dir.display());
    }
    let url = vm.url("/write");
    let db = vm.vm_db().map(str::to_owned);
    let query: Vec<(&str, &str)> = db.as_deref().map(|d| vec![("db", d)]).unwrap_or_default();
    log!(
        "import {} chunks -> {url}{}",
        labels.len(),
        db.as_deref()
            .map(|d| format!("?db={d}"))
            .unwrap_or_default()
    );
    let agent = http::agent(vm.timeout);

    for label in labels {
        if st.chunk(&label).imported && !win.force {
            log!("{label}: already imported, skipping");
            continue;
        }
        let path = chunk_file(&common.export_dir, &label);
        let t0 = Instant::now();
        let mut rd =
            BufReader::with_capacity(1 << 16, MultiGzDecoder::new(std::fs::File::open(&path)?));
        let mut batch: Vec<u8> = Vec::with_capacity(vm.batch_bytes + 4096);
        let (mut in_batch, mut sent) = (0u64, 0u64);
        let mut line = Vec::with_capacity(4096);
        loop {
            line.clear();
            if rd.read_until(b'\n', &mut line)? == 0 {
                break;
            }
            let trimmed = line.trim_ascii();
            if trimmed.is_empty() || trimmed[0] == b'#' {
                continue;
            }
            batch.extend_from_slice(&line);
            if !line.ends_with(b"\n") {
                batch.push(b'\n');
            }
            in_batch += 1;
            if batch.len() >= vm.batch_bytes {
                post_batch(&agent, vm, &url, &query, &batch)?;
                sent += in_batch;
                batch.clear();
                in_batch = 0;
            }
        }
        if !batch.is_empty() {
            post_batch(&agent, vm, &url, &query, &batch)?;
            sent += in_batch;
        }
        let cs = st.chunk(&label);
        cs.imported = true;
        cs.imported_lines = Some(sent);
        st.save()?;
        log!(
            "{label}: {sent} lines imported ({:.1}s)",
            t0.elapsed().as_secs_f64()
        );
    }
    flush(vm);
    Ok(())
}

/// Make freshly written data searchable and drop cached query results (backfill!).
///
/// POST, not GET: recent VictoriaMetrics releases answer GET on these state-changing endpoints
/// with HTTP 405; older releases accept any method, so POST works everywhere. Without the flush,
/// data written seconds ago may not be searchable yet, and a compare right after the import
/// would report everything as MISSING_IN_VM.
pub fn flush(vm: &VmArgs) {
    let agent = http::agent(120);
    let auth = vm.auth();
    for path in ["/internal/force_flush", "/internal/resetRollupResultCache"] {
        let url = vm.url(path);
        let r = http::send(
            &agent,
            &Req {
                method: "POST",
                url: &url,
                query: &[],
                headers: &[],
                body: Some(b""),
                auth: Some(&auth),
                attempts: 2,
            },
        );
        if let Err(e) = r {
            log!("note: {path} not available ({e:#}); with vmcluster/vmauth call it on vmselect/vminsert yourself");
        }
    }
}
