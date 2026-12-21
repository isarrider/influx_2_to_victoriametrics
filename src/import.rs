//! Sending line protocol to VictoriaMetrics' `/write` endpoint.
//!
//! Deliberately single-threaded: one chunk after the other, one request at a time. That keeps
//! the extra load on a VictoriaMetrics that already serves live data low and predictable, the
//! chunks arrive in time order, and resuming stays simple.
//!
//! Memory stays flat: lines are collected into one batch (`BATCH_BYTES`, default 8 MiB
//! uncompressed) which is sent and cleared when full. With `UPLOAD_COMPRESSION=gzip` (default)
//! each batch is gzipped before sending; `none` skips that and saves CPU on small boards when
//! VictoriaMetrics is on the LAN.

use std::io::Write;
use std::time::Instant;

use anyhow::{bail, Result};
use flate2::write::GzEncoder;
use flate2::Compression;

use crate::cli::{CommonArgs, UploadCompression, VmArgs, WindowArgs};
use crate::http::{self, Req};
use crate::source;
use crate::state::{chunk_file, State};
use crate::stop;

/// Collects lines and POSTs them in batches.
pub struct Batcher<'a> {
    vm: &'a VmArgs,
    agent: ureq::Agent,
    url: String,
    db: Option<String>,
    buf: Vec<u8>,
    in_buf: u64,
    /// lines accepted by VictoriaMetrics so far
    pub sent: u64,
    /// line-protocol bytes before compression
    pub raw_bytes: u64,
    /// bytes actually sent (after compression)
    pub wire_bytes: u64,
}

impl<'a> Batcher<'a> {
    pub fn new(vm: &'a VmArgs) -> Batcher<'a> {
        Batcher {
            vm,
            agent: http::agent(vm.timeout),
            url: vm.url("/write"),
            db: vm.vm_db().map(str::to_owned),
            buf: Vec::with_capacity(vm.batch_bytes + 4096),
            in_buf: 0,
            sent: 0,
            raw_bytes: 0,
            wire_bytes: 0,
        }
    }

    /// Where the lines go, for the log.
    pub fn target(&self) -> String {
        format!(
            "{}{}",
            self.url,
            self.db
                .as_deref()
                .map(|d| format!("?db={d}"))
                .unwrap_or_default()
        )
    }

    /// Add one line (a missing trailing newline is added).
    pub fn push(&mut self, line: &[u8]) -> Result<()> {
        self.buf.extend_from_slice(line);
        if !line.ends_with(b"\n") {
            self.buf.push(b'\n');
        }
        self.in_buf += 1;
        if self.buf.len() >= self.vm.batch_bytes {
            self.flush()?;
        }
        Ok(())
    }

    /// Lines sent plus lines waiting in the current batch.
    pub fn sent_or_pending(&self) -> u64 {
        self.sent + self.in_buf
    }

    /// Send what is collected.
    pub fn flush(&mut self) -> Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let packed;
        let (body, headers): (&[u8], &[(&str, &str)]) = match self.vm.upload_compression {
            UploadCompression::Gzip => {
                // fastest level: the CPU of a small SBC matters more than a few bytes on the LAN
                let mut enc =
                    GzEncoder::new(Vec::with_capacity(self.buf.len() / 4), Compression::fast());
                enc.write_all(&self.buf)?;
                packed = enc.finish()?;
                (
                    &packed,
                    &[("Content-Encoding", "gzip"), ("Content-Type", "text/plain")],
                )
            }
            UploadCompression::Zstd => {
                // level 1: fast, still smaller than gzip; VictoriaMetrics decodes it on ingestion
                packed = zstd::bulk::compress(&self.buf, 1)?;
                (
                    &packed,
                    &[("Content-Encoding", "zstd"), ("Content-Type", "text/plain")],
                )
            }
            UploadCompression::None => (&self.buf, &[("Content-Type", "text/plain")]),
        };
        let query: Vec<(&str, &str)> = self
            .db
            .as_deref()
            .map(|d| vec![("db", d)])
            .unwrap_or_default();
        let auth = self.vm.auth();
        let resp = http::send(
            &self.agent,
            &Req {
                method: "POST",
                url: &self.url,
                query: &query,
                headers,
                body: Some(body),
                auth: Some(&auth),
                attempts: 5,
            },
        )?;
        if !matches!(resp.status(), 200 | 204) {
            bail!("unexpected HTTP {} from VictoriaMetrics", resp.status());
        }
        self.sent += self.in_buf;
        self.raw_bytes += self.buf.len() as u64;
        self.wire_bytes += body.len() as u64;
        self.buf.clear();
        self.in_buf = 0;
        Ok(())
    }
}

/// `i2vm import`: send the exported `.lp.gz` chunk files.
pub fn run(common: &CommonArgs, vm: &VmArgs, win: &WindowArgs, st: &mut State) -> Result<()> {
    let labels = st.exported_labels();
    if labels.is_empty() {
        bail!("nothing exported in {} yet", common.export_dir.display());
    }
    log!(
        "import {} chunks -> {}",
        labels.len(),
        Batcher::new(vm).target()
    );
    for label in labels {
        if st.chunk(&label).imported && !win.force {
            log!("{label}: already imported, skipping");
            continue;
        }
        let t0 = Instant::now();
        let mut b = Batcher::new(vm);
        // resume after a stop: skip the lines that are already in VictoriaMetrics
        let skip = if win.force {
            0
        } else {
            st.chunk(&label).partial_lines.unwrap_or(0)
        };
        if skip > 0 {
            log!("{label}: resuming after line {skip}");
        }
        let mut n = 0u64;
        let res = source::gz_file(&chunk_file(&common.export_dir, &label), &mut |l| {
            n += 1;
            if n <= skip {
                return Ok(());
            }
            b.push(l)?;
            stop::test_tick(b.sent_or_pending());
            stop::check()
        });
        let flushed = b.flush();
        if let Err(e) = res {
            if e.downcast_ref::<stop::Stopped>().is_some() {
                // resume point: the lines VM confirmed (see migrate for the failed-batch case)
                st.chunk(&label).partial_lines = Some(skip + b.sent);
                st.save()?;
                log!("{label}: stopped after {} lines", skip + b.sent);
            }
            return Err(e);
        }
        flushed?;
        let cs = st.chunk(&label);
        cs.imported = true;
        cs.imported_lines = Some(skip + b.sent);
        cs.partial_lines = None;
        st.save()?;
        log!(
            "{label}: {} lines imported ({:.1}s)",
            b.sent,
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

/// Total on-disk size VictoriaMetrics reports (`vm_data_size_bytes` from `/metrics`: data parts
/// and index). `None` if /metrics is not reachable (e.g. behind vmauth). Used for the summary:
/// the difference before/after the run is the storage the migrated data needs - before
/// VictoriaMetrics' background merges, and including anything else written meanwhile.
pub fn vm_storage_bytes(vm: &VmArgs) -> Option<u64> {
    use std::io::Read;
    let agent = http::agent(60);
    let url = vm.url("/metrics");
    let auth = vm.auth();
    let resp = http::send(
        &agent,
        &Req {
            method: "GET",
            url: &url,
            query: &[],
            headers: &[],
            body: None,
            auth: Some(&auth),
            attempts: 1,
        },
    )
    .ok()?;
    let mut text = String::new();
    resp.into_reader().read_to_string(&mut text).ok()?;
    let mut sum = 0f64;
    let mut found = false;
    for line in text.lines().filter(|l| l.starts_with("vm_data_size_bytes")) {
        if let Some(v) = line.rsplit(' ').next().and_then(|v| v.parse::<f64>().ok()) {
            sum += v;
            found = true;
        }
    }
    found.then_some(sum as u64)
}
