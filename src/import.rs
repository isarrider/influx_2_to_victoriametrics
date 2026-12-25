//! Sending line protocol to VictoriaMetrics' `/write` endpoint.
//!
//! One request at a time, in order: that keeps the extra load on a VictoriaMetrics that
//! already serves live data low and predictable, the chunks arrive in time order, and
//! resuming stays simple.
//!
//! Lines are collected into a batch (`BATCH_BYTES`, default 8 MiB uncompressed). A full batch
//! is compressed (`UPLOAD_COMPRESSION`) and POSTed.
//!
//! **Send while decoding** (`PIPELINE=true`, default): a full batch is handed to a sender
//! thread, and the decoder fills the next batch while the previous one is compressed and
//! sent. There is still exactly one request in flight; at most two batches exist (one being
//! sent, one being filled - the sender takes the next only when it is done), and the buffers
//! are reused. Per batch the time is the slower of decoding and sending instead of their sum.
//! With `PIPELINE=false` the decoder waits for every request, as before 1.7.
//!
//! Exact resume: [`Batcher::sent`] counts only lines VictoriaMetrics confirmed. On a stop,
//! [`Batcher::flush`] waits for the batch in flight and sends the rest, so the confirmed
//! count is the resume point in both modes.

use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Instant;

use anyhow::{anyhow, bail, Result};
use flate2::write::GzEncoder;
use flate2::Compression;

use crate::cli::{CommonArgs, UploadCompression, VmArgs, WindowArgs};
use crate::http::{self, Req};
use crate::source;
use crate::state::{chunk_file, State};
use crate::stop;

/// Set once VictoriaMetrics rejected a zstd upload: from then on this run sends gzip.
/// (zstd ingestion came with recent VictoriaMetrics releases; older ones answer HTTP 400.)
static ZSTD_REJECTED: AtomicBool = AtomicBool::new(false);

/// The compression actually used (`zstd` becomes `gzip` after a rejection), for logs and summary.
pub fn effective_compression(c: UploadCompression) -> UploadCompression {
    if c == UploadCompression::Zstd && ZSTD_REJECTED.load(Ordering::Relaxed) {
        UploadCompression::Gzip
    } else {
        c
    }
}

/// Everything needed to POST a batch (owned, so it can move to the sender thread).
#[derive(Clone)]
struct Poster {
    agent: ureq::Agent,
    url: String,
    db: Option<String>,
    auth: http::Auth,
    compression: UploadCompression,
}

/// A time in the native format: big endian, zigzag (the sign is the lowest bit).
fn native_time(v: i64) -> [u8; 8] {
    ((v << 1) ^ (v >> 63)).to_be_bytes()
}

impl Poster {
    /// Compress and POST one batch; returns the bytes sent on the wire.
    ///
    /// zstd that VictoriaMetrics rejects (an older release: HTTP 400 / 415) is retried once
    /// with gzip; if that works, the rest of the run uses gzip.
    fn post(&self, buf: &[u8]) -> Result<u64> {
        let t = std::time::Instant::now();
        let r = self.post_any(buf);
        crate::speed::sent(t.elapsed());
        r
    }

    fn post_any(&self, buf: &[u8]) -> Result<u64> {
        let comp = effective_compression(self.compression);
        match self.post_with(buf, comp) {
            Err(e)
                if comp == UploadCompression::Zstd && {
                    let m = format!("{e:#}");
                    m.contains("HTTP 400") || m.contains("HTTP 415")
                } =>
            {
                let wire = self
                    .post_with(buf, UploadCompression::Gzip)
                    .map_err(|_| e)?;
                if !ZSTD_REJECTED.swap(true, Ordering::Relaxed) {
                    log!("NOTE: VictoriaMetrics does not accept zstd uploads (older release) - using gzip for the rest of the run");
                    crate::status::warn("VictoriaMetrics rejected zstd uploads (older release): this run uses gzip instead.");
                }
                Ok(wire)
            }
            r => r,
        }
    }

    fn post_with(&self, buf: &[u8], comp: UploadCompression) -> Result<u64> {
        let packed;
        let (body, headers): (&[u8], &[(&str, &str)]) = match comp {
            UploadCompression::Gzip => {
                // fastest level: the CPU of a small SBC matters more than a few bytes on the LAN
                let mut enc =
                    GzEncoder::new(Vec::with_capacity(buf.len() / 4), Compression::fast());
                enc.write_all(buf)?;
                packed = enc.finish()?;
                (
                    &packed,
                    &[("Content-Encoding", "gzip"), ("Content-Type", "text/plain")],
                )
            }
            UploadCompression::Zstd => {
                // level 1: fast, still smaller than gzip; VictoriaMetrics decodes it on ingestion
                packed = zstd::bulk::compress(buf, 1)?;
                (
                    &packed,
                    &[("Content-Encoding", "zstd"), ("Content-Type", "text/plain")],
                )
            }
            UploadCompression::None => (buf, &[("Content-Type", "text/plain")]),
        };
        let query: Vec<(&str, &str)> = self
            .db
            .as_deref()
            .map(|d| vec![("db", d)])
            .unwrap_or_default();
        let resp = http::send(
            &self.agent,
            &Req {
                method: "POST",
                url: &self.url,
                query: &query,
                headers,
                body: Some(body),
                auth: Some(&self.auth),
                attempts: 5,
            },
        )?;
        if !matches!(resp.status(), 200 | 204) {
            bail!("unexpected HTTP {} from VictoriaMetrics", resp.status());
        }
        Ok(body.len() as u64)
    }
}

/// Counters shared with the sender thread. Only confirmed batches are counted.
#[derive(Default)]
struct Shared {
    sent: AtomicU64,
    raw: AtomicU64,
    wire: AtomicU64,
    /// the first upload error of the sender thread
    error: Mutex<Option<anyhow::Error>>,
}

impl Shared {
    fn confirm(&self, lines: u64, raw: u64, wire: u64) {
        crate::ramdir::mark_imported();
        self.sent.fetch_add(lines, Ordering::Relaxed);
        self.raw.fetch_add(raw, Ordering::Relaxed);
        self.wire.fetch_add(wire, Ordering::Relaxed);
    }

    /// The sender's error, if it had one (handed out once; afterwards a generic one).
    fn take_error(&self) -> Option<anyhow::Error> {
        let mut g = self.error.lock().ok()?;
        g.take()
    }
}

/// The running sender thread.
struct Pipe {
    /// full batches to send (capacity 0: the hand-over waits until the sender is free)
    tx: SyncSender<(Vec<u8>, u64)>,
    /// emptied buffers coming back for reuse
    recycled: Receiver<Vec<u8>>,
    handle: JoinHandle<()>,
}

/// Collects lines and POSTs them in batches.
pub struct Batcher<'a> {
    /// native format: what every request starts with (time range)
    native: Option<[u8; 16]>,
    vm: &'a VmArgs,
    poster: Poster,
    buf: Vec<u8>,
    /// lines in `buf`
    in_buf: u64,
    /// lines handed to the sender (or sent, in the synchronous mode)
    handed: u64,
    shared: Arc<Shared>,
    pipe: Option<Pipe>,
}

impl<'a> Batcher<'a> {
    pub fn new(vm: &'a VmArgs) -> Batcher<'a> {
        Batcher::with_format(vm, None)
    }

    /// For blocks in VictoriaMetrics' native format (see `vmsource.rs`), with points in
    /// `[lo, hi]` ms. They are compressed already, and the db label is part of the names.
    pub fn native(vm: &'a VmArgs, lo: i64, hi: i64) -> Batcher<'a> {
        let mut head = [0u8; 16];
        head[..8].copy_from_slice(&native_time(lo));
        head[8..].copy_from_slice(&native_time(hi));
        Batcher::with_format(vm, Some(head))
    }

    fn with_format(vm: &'a VmArgs, native: Option<[u8; 16]>) -> Batcher<'a> {
        Batcher {
            vm,
            native,
            poster: Poster {
                agent: http::agent(vm.timeout),
                url: vm.url(if native.is_some() {
                    "/api/v1/import/native"
                } else {
                    "/write"
                }),
                db: vm.vm_db().filter(|_| native.is_none()).map(str::to_owned),
                auth: vm.auth(),
                compression: if native.is_some() {
                    UploadCompression::None
                } else {
                    vm.upload_compression
                },
            },
            buf: Vec::with_capacity(vm.batch_bytes + 4096),
            in_buf: 0,
            handed: 0,
            shared: Arc::new(Shared::default()),
            pipe: None,
        }
    }

    /// Where the lines go, for the log.
    pub fn target(&self) -> String {
        format!(
            "{}{}",
            self.poster.url,
            self.poster
                .db
                .as_deref()
                .map(|d| format!("?db={d}"))
                .unwrap_or_default()
        )
    }

    /// Lines VictoriaMetrics confirmed.
    pub fn sent(&self) -> u64 {
        self.shared.sent.load(Ordering::Relaxed)
    }

    /// Line-protocol bytes of the confirmed batches, before compression.
    pub fn raw_bytes(&self) -> u64 {
        self.shared.raw.load(Ordering::Relaxed)
    }

    /// Bytes of the confirmed batches on the wire (after compression).
    pub fn wire_bytes(&self) -> u64 {
        self.shared.wire.load(Ordering::Relaxed)
    }

    /// Add a block of the native format with its series name; `points` in it are only counted.
    pub fn push_block(&mut self, name: &[u8], block: &[u8], points: u64) -> Result<()> {
        if self.buf.is_empty() {
            self.buf.extend_from_slice(&self.native.unwrap_or_default());
        }
        for part in [name, block] {
            self.buf
                .extend_from_slice(&(part.len() as u32).to_be_bytes());
            self.buf.extend_from_slice(part);
        }
        self.in_buf += points;
        if self.buf.len() >= self.vm.batch_bytes {
            self.handed += 1; // from here on something may arrive, whatever happens
            self.hand_over()?;
            self.handed -= 1;
        }
        Ok(())
    }

    /// Add one line (a missing trailing newline is added).
    pub fn push(&mut self, line: &[u8]) -> Result<()> {
        self.buf.extend_from_slice(line);
        if !line.ends_with(b"\n") {
            self.buf.push(b'\n');
        }
        self.in_buf += 1;
        if self.buf.len() >= self.vm.batch_bytes {
            self.hand_over()?;
        }
        Ok(())
    }

    /// Was anything sent, even if VictoriaMetrics did not confirm it?
    pub fn anything_sent(&self) -> bool {
        self.handed > 0
    }

    /// Lines sent, being sent, or waiting in the current batch.
    pub fn sent_or_pending(&self) -> u64 {
        self.handed + self.in_buf
    }

    /// Start the sender thread (on the first full batch).
    fn pipe(&mut self) -> &Pipe {
        if self.pipe.is_none() {
            let (tx, rx) = sync_channel::<(Vec<u8>, u64)>(0);
            let (back_tx, recycled) = sync_channel::<Vec<u8>>(2);
            let poster = self.poster.clone();
            let shared = self.shared.clone();
            let handle = std::thread::Builder::new()
                .name("vm-sender".into())
                .spawn(move || {
                    for (mut buf, lines) in rx {
                        match poster.post(&buf) {
                            Ok(wire) => shared.confirm(lines, buf.len() as u64, wire),
                            Err(e) => {
                                if let Ok(mut g) = shared.error.lock() {
                                    *g = Some(e);
                                }
                                return; // dropping rx makes the next hand-over fail
                            }
                        }
                        buf.clear();
                        let _ = back_tx.try_send(buf);
                    }
                })
                .expect("cannot start the sender thread");
            self.pipe = Some(Pipe {
                tx,
                recycled,
                handle,
            });
        }
        self.pipe.as_ref().unwrap()
    }

    /// Send the current batch: to the sender thread (pipeline) or right here.
    fn hand_over(&mut self) -> Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        if !self.vm.pipeline {
            let wire = self.poster.post(&self.buf)?;
            self.shared
                .confirm(self.in_buf, self.buf.len() as u64, wire);
            self.handed += self.in_buf;
            self.buf.clear();
            self.in_buf = 0;
            return Ok(());
        }
        let cap = self.vm.batch_bytes + 4096;
        let pipe = self.pipe();
        let next = pipe
            .recycled
            .try_recv()
            .unwrap_or_else(|_| Vec::with_capacity(cap));
        let full = std::mem::replace(&mut self.buf, next);
        let lines = self.in_buf;
        // blocks while the previous batch is still being sent: one request in flight
        if self.pipe().tx.send((full, lines)).is_err() {
            // the sender stopped after an error; this batch was not sent
            return Err(self
                .close()
                .err()
                .unwrap_or_else(|| anyhow!("upload to VictoriaMetrics stopped")));
        }
        self.handed += lines;
        self.in_buf = 0;
        Ok(())
    }

    /// Stop the sender thread after the batch in flight; returns its error, if any.
    fn close(&mut self) -> Result<()> {
        if let Some(p) = self.pipe.take() {
            drop(p.tx);
            let _ = p.handle.join();
        }
        match self.shared.take_error() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Send what is collected and wait until VictoriaMetrics confirmed everything. Afterwards
    /// [`Batcher::sent`] is exact (the resume point after a stop).
    pub fn flush(&mut self) -> Result<()> {
        let r = self.hand_over();
        let c = self.close();
        r.and(c)
    }
}

impl Drop for Batcher<'_> {
    fn drop(&mut self) {
        // never leave a sender thread behind (an error here was already reported by flush)
        let _ = self.close();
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
                st.chunk(&label).partial_lines = Some(skip + b.sent());
                st.save()?;
                log!("{label}: stopped after {} lines", skip + b.sent());
            }
            return Err(e);
        }
        flushed?;
        let cs = st.chunk(&label);
        cs.imported = true;
        cs.imported_lines = Some(skip + b.sent());
        cs.partial_lines = None;
        st.save()?;
        log!(
            "{label}: {} lines imported ({:.1}s)",
            b.sent(),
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
pub fn flush(vm: &VmArgs) -> bool {
    let mut all = true;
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
            all = false;
            log!("note: {path} not available ({e:#}); with vmcluster/vmauth call it on vmselect/vminsert yourself");
        }
    }
    all
}

/// Before asking what VictoriaMetrics has: it takes a moment until new points can be found. A run
/// that starts right after another one would not see what that one wrote, and send it again.
pub fn make_visible(vm: &VmArgs) {
    // by itself after 1-2 s
    let wait = if flush(vm) { 2 } else { 5 };
    std::thread::sleep(std::time::Duration::from_secs(wait));
    // The first flush does not wait for what VictoriaMetrics was just storing by itself.
    flush(vm);
}

/// For the page: what it holds (if /metrics is reachable) and the values of the db label in
/// VictoriaMetrics; `None` if it does not answer.
pub fn target_info(vm: &VmArgs) -> Option<(Option<Target>, Vec<String>)> {
    #[derive(serde::Deserialize)]
    struct Values {
        data: Vec<String>,
    }
    let (url, auth) = (vm.url("/api/v1/label/db/values"), vm.auth());
    let resp = http::send(
        &http::agent(15),
        &Req {
            method: "GET",
            url: &url,
            query: &[("start", "1")], // all time; 0 counts as "not set" (recent data only)
            headers: &[],
            body: None,
            auth: Some(&auth),
            attempts: 1,
        },
    )
    .ok()?;
    let v: Values = serde_json::from_reader(resp.into_reader()).ok()?;
    Some((target(vm), v.data))
}

/// What VictoriaMetrics holds, from its `/metrics` page.
#[derive(serde::Serialize, Clone, Copy, Debug, PartialEq)]
pub struct Target {
    /// `vm_data_size_bytes`: data parts and index on disk (and in memory, not yet written)
    pub size: u64,
    /// `vm_rows`: stored points; deleted ones and duplicates count until they are merged away
    pub points: Option<u64>,
    /// `vm_free_disk_space_bytes` of its data folder
    pub free: Option<u64>,
    /// Files of its data and index: `vm_parts` on disk times 5, because each part is a folder with
    /// five files (timestamps/values/index/metaindex/metadata, or items/lens/index/metaindex/
    /// metadata). A few more per month for bookkeeping are not counted.
    pub files: Option<u64>,
}

impl Target {
    /// From the text of `/metrics`; `None` if it is not a VictoriaMetrics with storage.
    fn parse(text: &str) -> Option<Target> {
        let sum = |prefix: &str| {
            text.lines()
                .filter(|l| l.starts_with(prefix))
                .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
                .fold(None, |s: Option<f64>, v| Some(s.unwrap_or(0.0) + v))
                .map(|v| v as u64)
        };
        Some(Target {
            size: sum("vm_data_size_bytes{")?,
            // not the index rows (type="indexdb/…")
            points: sum("vm_rows{type=\"storage/"),
            free: sum("vm_free_disk_space_bytes{"),
            files: [
                "vm_parts{type=\"storage/small\"}",
                "vm_parts{type=\"storage/big\"}",
                "vm_parts{type=\"indexdb/file\"}",
            ]
            .iter()
            .filter_map(|t| sum(t))
            .fold(None, |s: Option<u64>, n| Some(s.unwrap_or(0) + 5 * n)),
        })
    }
}

/// What VictoriaMetrics holds now. `None` if /metrics is not reachable (e.g. behind vmauth).
/// The difference before/after the run is the storage the migrated data needs - before
/// VictoriaMetrics' background merges, and including anything else written meanwhile.
pub fn target(vm: &VmArgs) -> Option<Target> {
    use std::io::Read;
    let (url, auth) = (vm.url("/metrics"), vm.auth());
    let resp = http::send(
        &http::agent(60),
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
    Target::parse(&text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::io::{BufRead, BufReader, Read};
    use std::net::TcpListener;

    #[derive(Parser)]
    struct T {
        #[command(flatten)]
        vm: VmArgs,
    }

    /// A mock VictoriaMetrics /write: records every body; answers 400 from request `fail_at` on.
    fn mock_vm(fail_at: usize) -> (String, Arc<Mutex<Vec<Vec<u8>>>>) {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        let got: Arc<Mutex<Vec<Vec<u8>>>> = Arc::default();
        let g = got.clone();
        std::thread::spawn(move || {
            for s in l.incoming().flatten() {
                let g = g.clone();
                std::thread::spawn(move || {
                    let mut rd = BufReader::new(s.try_clone().unwrap());
                    loop {
                        // request line + headers (keep-alive: several requests per connection)
                        let mut len = 0usize;
                        let mut line = String::new();
                        if rd.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        loop {
                            line.clear();
                            rd.read_line(&mut line).unwrap();
                            if let Some(v) =
                                line.to_ascii_lowercase().strip_prefix("content-length:")
                            {
                                len = v.trim().parse().unwrap();
                            }
                            if line == "\r\n" {
                                break;
                            }
                        }
                        let mut body = vec![0u8; len];
                        rd.read_exact(&mut body).unwrap();
                        std::thread::sleep(std::time::Duration::from_millis(3)); // a slow VM
                        let n = {
                            let mut v = g.lock().unwrap();
                            v.push(body);
                            v.len()
                        };
                        let status = if n > fail_at {
                            "400 Bad Request"
                        } else {
                            "204 No Content"
                        };
                        let mut w = &s;
                        let _ = write!(w, "HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
                    }
                });
            }
        });
        (url, got)
    }

    fn vm(url: &str, pipeline: bool) -> VmArgs {
        T::parse_from([
            "t",
            "--vm-url",
            url,
            "--batch-bytes",
            "100",
            "--upload-compression",
            "none",
            "--pipeline",
            if pipeline { "true" } else { "false" },
        ])
        .vm
    }

    #[test]
    fn both_modes_send_everything_in_order() {
        for pipeline in [true, false] {
            let (url, got) = mock_vm(usize::MAX);
            let args = vm(&url, pipeline);
            let mut b = Batcher::new(&args);
            let lines: Vec<String> = (0..500).map(|i| format!("m v={i}i {i}")).collect();
            for l in &lines {
                b.push(l.as_bytes()).unwrap();
            }
            b.flush().unwrap();
            assert_eq!(b.sent(), 500, "pipeline={pipeline}");
            let all: Vec<u8> = got.lock().unwrap().concat();
            assert_eq!(String::from_utf8(all).unwrap(), lines.join("\n") + "\n");
            assert_eq!(b.raw_bytes(), b.wire_bytes()); // no compression
            assert!(got.lock().unwrap().len() > 10);
        }
    }

    #[test]
    fn upload_error_reaches_the_decoder_and_sent_stays_exact() {
        for pipeline in [true, false] {
            let (url, got) = mock_vm(3); // the 4th request fails
            let args = vm(&url, pipeline);
            let mut b = Batcher::new(&args);
            let mut failed = false;
            for i in 0..2000 {
                if b.push(format!("m v={i}i {i}").as_bytes()).is_err() {
                    failed = true;
                    break;
                }
            }
            let flushed = b.flush();
            assert!(
                failed || flushed.is_err(),
                "pipeline={pipeline}: error not reported"
            );
            // exactly the lines of the three confirmed requests count as sent
            let confirmed: usize = got.lock().unwrap()[..3]
                .iter()
                .map(|r| r.split(|c| *c == b'\n').filter(|l| !l.is_empty()).count())
                .sum();
            assert_eq!(b.sent() as usize, confirmed, "pipeline={pipeline}");
        }
    }

    #[test]
    fn target_from_metrics() {
        let t = "vm_free_disk_space_bytes{path=\"/d\"} 25094438912\n\
                 vm_free_disk_space_limit_bytes{path=\"/d\"} 10000000\n\
                 vm_data_size_bytes{type=\"storage/small\"} 15772\n\
                 vm_data_size_bytes{type=\"indexdb/file\"} 2928\n\
                 vm_rows_added_to_storage_total 5\n\
                 vm_parts{type=\"storage/inmemory\"} 4\n\
                 vm_parts{type=\"storage/small\"} 13\n\
                 vm_parts{type=\"storage/big\"} 0\n\
                 vm_parts{type=\"indexdb/file\"} 9\n\
                 vm_rows{type=\"storage/inmemory\"} 20\n\
                 vm_rows{type=\"storage/small\"} 1.79712e+06\n\
                 vm_rows{type=\"indexdb/file\"} 991\n";
        assert_eq!(
            Target::parse(t),
            Some(Target {
                size: 18_700,
                points: Some(1_797_140),
                free: Some(25_094_438_912),
                files: Some(110)
            })
        );
        assert_eq!(Target::parse("go_goroutines 5\n"), None);
    }
}
