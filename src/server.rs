//! Status web server.
//!
//! Started by `migrate` (port `STATUS_PORT`, default 4444, `0` = off) and by `i2vm serve`.
//! Plain HTTP/1.1 on std's `TcpListener`, one short-lived thread per request, no dependencies.
//! Only GET and HEAD, with three exceptions: `POST /api/start` starts entries of the list that
//! `migrate` offers when no bucket was set (see `chooser.rs`), and `POST /api/stop` stops the
//! current run cleanly (see `stop.rs`), and `POST /api/speed` slows it down or pauses it
//! (see `speed.rs`). `POST /api/names` changes nothing, its question is just too long for a URL.
//!
//! | path | content |
//! |------|---------|
//! | `/` | the status page (one self-contained HTML file, see `status.html`) |
//! | `/api/status` | everything the page shows, as JSON ([`crate::status::snapshot`]) |
//! | `/api/log?n=500` | the last n lines of `i2vm.log` (text) |
//! | `/files/<name>` | the reports and files of the export folder ([`FILES`]) |
//! | `/download/i2vm-export.tar.gz` | all of them in one archive (built on request, in memory) |
//! | `/api/choose` | the list of buckets / databases to choose from, `null` without a choice |
//! | `/healthz` | `ok` |
//!
//! `?run=<key>` selects one of several runs (`/api/status`, `/files`).
//!
//! Live mode (inside `migrate`) answers `/api/status` from memory; folder mode (`serve`) reads
//! `status.json` (written every 10 s by a running or finished `migrate`), or builds a minimal
//! status from `state.json`.

use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::chooser::Started;

/// The page, compiled into the binary.
const PAGE: &str = include_str!("status.html");

/// Files of the export folder that may be downloaded (nothing else is reachable).
pub const FILES: &[&str] = &[
    "compare_report.html",
    "compare_report.csv",
    "compare_points.csv",
    "gaps.csv",
    "plan.csv",
    "state.json",
    "status.json",
    "progress.html",
    "i2vm.log",
];

/// The only requests that change something ([`post_request`]).
const POSTS: &[&str] = &["/api/start", "/api/stop", "/api/speed", "/api/names"];

/// Longest body of such a request (rules for some thousand series).
const MAX_BODY: usize = 1024 * 1024;

/// Concurrent requests served at most (a browser needs 1-2; this keeps a scanner harmless).
const MAX_CONN: usize = 16;

/// Where `/api/status` comes from.
#[derive(Clone)]
pub enum Mode {
    /// from memory, inside a running `migrate`
    Live,
    /// from `status.json` / `state.json` in the folder (`i2vm serve`)
    Folder,
}

struct Ctx {
    mode: Mode,
    /// folder of the run
    dir: PathBuf,
    /// the export folder; other runs are in its subfolders
    top: PathBuf,
    /// path of the log file (may be outside the export folder: LOG_FILE)
    log: Option<PathBuf>,
    busy: AtomicUsize,
}

/// Bind and serve in a background thread. Returns the address on success; an error (port in
/// use, no permission) is returned for the caller to log - it never stops a migration.
pub fn start(
    bind: &str,
    port: u16,
    mode: Mode,
    dir: &Path,
    log: Option<PathBuf>,
) -> std::io::Result<String> {
    let listener = TcpListener::bind((bind, port))?;
    let addr = listener.local_addr()?.to_string();
    let ctx = Arc::new(Ctx {
        mode,
        dir: dir.to_path_buf(),
        top: dir.to_path_buf(),
        log,
        busy: AtomicUsize::new(0),
    });
    std::thread::Builder::new()
        .name("status-http".into())
        .spawn(move || {
            for stream in listener.incoming().flatten() {
                if ctx.busy.load(Ordering::Relaxed) >= MAX_CONN {
                    let _ = respond(
                        &stream,
                        "503 Service Unavailable",
                        "text/plain",
                        b"busy\n",
                        false,
                    );
                    continue;
                }
                ctx.busy.fetch_add(1, Ordering::Relaxed);
                let c = ctx.clone();
                let spawned =
                    std::thread::Builder::new()
                        .name("status-req".into())
                        .spawn(move || {
                            let _ = handle(&stream, &c);
                            c.busy.fetch_sub(1, Ordering::Relaxed);
                        });
                if spawned.is_err() {
                    ctx.busy.fetch_sub(1, Ordering::Relaxed);
                }
            }
        })?;
    Ok(addr)
}

/// A parsed request line.
#[derive(Debug, PartialEq)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub query: Vec<(String, String)>,
}

/// Parse `GET /path?a=1 HTTP/1.1`. Percent-decoding is not needed: every valid path is plain.
pub fn parse_request_line(line: &str) -> Option<Request> {
    let mut it = line.split_whitespace();
    let method = it.next()?.to_owned();
    let target = it.next()?;
    it.next().filter(|v| v.starts_with("HTTP/"))?;
    let (path, q) = target.split_once('?').unwrap_or((target, ""));
    let query = q
        .split('&')
        .filter(|kv| !kv.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (k.to_owned(), v.to_owned())
        })
        .collect();
    Some(Request {
        method,
        path: path.to_owned(),
        query,
    })
}

fn handle(stream: &TcpStream, ctx: &Ctx) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;
    let mut rd = BufReader::new(stream.take(MAX_BODY as u64 + 64 * 1024)); // the whole request, bounded
    let mut line = String::new();
    rd.read_line(&mut line)?;
    // of the headers, only two matter, and only for the POST requests
    let (mut body_len, mut ours) = (0usize, false);
    let mut h = String::new();
    while rd.read_line(&mut h)? > 2 {
        let l = h.to_ascii_lowercase();
        if let Some(v) = l.strip_prefix("content-length:") {
            body_len = v.trim().parse().unwrap_or(0);
        }
        ours |= l.starts_with("x-i2vm:");
        h.clear();
    }
    let Some(req) = parse_request_line(&line) else {
        return respond(
            stream,
            "400 Bad Request",
            "text/plain",
            b"bad request\n",
            false,
        );
    };
    let head = req.method == "HEAD";
    if req.method == "POST" && POSTS.contains(&req.path.as_str()) {
        return post_request(stream, &req.path, &mut rd, body_len, ours);
    }
    if req.method != "GET" && !head {
        return respond(
            stream,
            "405 Method Not Allowed",
            "text/plain",
            b"GET and HEAD only\n",
            false,
        );
    }
    // `?run=<key>`: another run than the current one (several buckets, see chooser.rs)
    let run = req
        .query
        .iter()
        .find(|(k, _)| k == "run")
        .map(|(_, v)| v.as_str());
    let (view, choosing) = match ctx.view(run) {
        Some(v) => v,
        None => {
            return respond(
                stream,
                "404 Not Found",
                "text/plain",
                b"no such run\n",
                head,
            )
        }
    };
    let ctx = &view;
    match req.path.as_str() {
        "/api/choose" => respond(
            stream,
            "200 OK",
            "application/json",
            &serde_json::to_vec(&crate::chooser::snapshot()).unwrap_or_default(),
            head,
        ),
        "/" | "/index.html" => respond(
            stream,
            "200 OK",
            "text/html; charset=utf-8",
            PAGE.as_bytes(),
            head,
        ),
        "/api/status" => {
            let v = status_json(ctx, choosing);
            respond(
                stream,
                "200 OK",
                "application/json",
                &serde_json::to_vec(&v).unwrap_or_default(),
                head,
            )
        }
        "/api/log" => {
            let n = req
                .query
                .iter()
                .find(|(k, _)| k == "n")
                .and_then(|(_, v)| v.parse::<usize>().ok())
                .unwrap_or(500)
                .clamp(1, 100_000);
            let text = ctx
                .log
                .as_deref()
                .map(|p| tail_lines(p, n))
                .unwrap_or_default();
            respond(
                stream,
                "200 OK",
                "text/plain; charset=utf-8",
                text.as_bytes(),
                head,
            )
        }
        "/healthz" => respond(stream, "200 OK", "text/plain", b"ok\n", head),
        "/download/i2vm-export.tar.gz" => {
            let body = bundle(ctx);
            respond_download(stream, &body, "i2vm-export.tar.gz", head)
        }
        p => match p.strip_prefix("/files/").filter(|f| FILES.contains(f)) {
            Some(name) => {
                let path = file_path(ctx, name);
                match std::fs::read(&path) {
                    Ok(body) => respond(stream, "200 OK", content_type(name), &body, head),
                    Err(_) => respond(
                        stream,
                        "404 Not Found",
                        "text/plain",
                        b"not there (yet)\n",
                        head,
                    ),
                }
            }
            None => respond(stream, "404 Not Found", "text/plain", b"not found\n", head),
        },
    }
}

/// `POST /api/start`: start the entries chosen in the page. `POST /api/stop`: stop the run.
///
/// The `X-I2VM` header is not a secret: a browser only lets the page itself send it, so another
/// web site open in the same browser cannot start or stop anything.
fn post_request(
    stream: &TcpStream,
    path: &str,
    rd: &mut dyn Read,
    len: usize,
    ours: bool,
) -> std::io::Result<()> {
    let json = "application/json";
    if !ours {
        return respond(
            stream,
            "403 Forbidden",
            json,
            br#"{"error":"only the page may do this"}"#,
            false,
        );
    }
    if len > MAX_BODY {
        return respond(
            stream,
            "413 Content Too Large",
            json,
            br#"{"error":"request too large"}"#,
            false,
        );
    }
    let mut body = vec![0u8; len];
    rd.read_exact(&mut body)?;
    if path == "/api/names" {
        let (code, v) = match crate::chooser::names(&body) {
            Ok(v) => ("200 OK", v),
            Err(e) => (
                "400 Bad Request",
                serde_json::json!({ "error": format!("{e:#}") }),
            ),
        };
        return respond(stream, code, json, v.to_string().as_bytes(), false);
    }
    if path == "/api/speed" {
        // `{"percent": 0..100}`, 0 = pause
        let v: Value = serde_json::from_slice(&body).unwrap_or_default();
        return match v["percent"].as_u64().filter(|p| *p <= 100) {
            Some(p) => {
                crate::speed::set(p as u32);
                let answer = format!("{{\"percent\":{p}}}");
                respond(stream, "200 OK", json, answer.as_bytes(), false)
            }
            None => respond(
                stream,
                "400 Bad Request",
                json,
                br#"{"error":"percent must be 0 to 100"}"#,
                false,
            ),
        };
    }
    if path == "/api/stop" {
        return if crate::stop::stop_run() {
            respond(stream, "200 OK", json, br#"{"stopping":true}"#, false)
        } else {
            respond(
                stream,
                "409 Conflict",
                json,
                br#"{"error":"nothing is running"}"#,
                false,
            )
        };
    }
    match crate::chooser::start(&body) {
        Ok(Started::Queued(n)) => respond(
            stream,
            "200 OK",
            json,
            format!("{{\"queued\":{n}}}").as_bytes(),
            false,
        ),
        // the page shows this and offers to import anyway
        Ok(Started::Exists(found)) => {
            let v = serde_json::json!({ "exists": found });
            respond(
                stream,
                "409 Conflict",
                json,
                v.to_string().as_bytes(),
                false,
            )
        }
        Err(e) => {
            let v = serde_json::json!({ "error": format!("{e:#}") });
            respond(
                stream,
                "400 Bad Request",
                json,
                v.to_string().as_bytes(),
                false,
            )
        }
    }
}

/// Subfolders of an export folder that hold a run of their own.
fn sub_runs(dir: &Path) -> Vec<String> {
    crate::location::dir_names(dir)
        .into_iter()
        .filter(|n| dir.join(n).join("state.json").is_file())
        .collect()
}

/// Tabs for `i2vm serve` on a folder with several runs.
fn folder_runs(dir: &Path) -> Value {
    let v: Vec<Value> = sub_runs(dir)
        .into_iter()
        .map(|key| {
            let s: Value = std::fs::read(dir.join(&key).join("status.json")).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default();
            let name = s["config"]["source"]["describe"].as_str().unwrap_or(&key).to_owned();
            serde_json::json!({ "key": key, "name": name, "phase": s["phase"].as_str().unwrap_or("unknown") })
        })
        .collect();
    if v.is_empty() {
        Value::Null
    } else {
        Value::Array(v)
    }
}

impl Ctx {
    /// The run a request is about, as its own context, and whether this process lets the
    /// user choose. `None`: no such run. Without `run`: the current one.
    fn view(&self, run: Option<&str>) -> Option<(Ctx, bool)> {
        let ctx = |mode: Mode, dir: PathBuf| Ctx {
            mode,
            dir,
            top: self.top.clone(),
            log: self.log.clone(),
            busy: AtomicUsize::new(0),
        };
        match self.mode {
            Mode::Live => {
                let choosing = !crate::chooser::runs().is_null();
                let current = crate::status::run_dir();
                Some(match run {
                    None => (
                        ctx(Mode::Live, current.unwrap_or_else(|| self.dir.clone())),
                        choosing,
                    ),
                    Some(key) => {
                        let dir = crate::chooser::dir_of(key)?;
                        let live = current.as_ref() == Some(&dir);
                        (
                            ctx(if live { Mode::Live } else { Mode::Folder }, dir),
                            choosing,
                        )
                    }
                })
            }
            Mode::Folder => {
                // only names from the listing, so nothing outside of the folder is reachable
                let subs = sub_runs(&self.dir);
                let dir = match run {
                    Some(key) => self.dir.join(subs.iter().find(|s| *s == key)?),
                    None if self.dir.join("state.json").is_file() => self.dir.clone(),
                    None => subs.first().map_or(self.dir.clone(), |s| self.dir.join(s)),
                };
                Some((ctx(Mode::Folder, dir), false))
            }
        }
    }
}

/// Path of one of the [`FILES`] (the log may live outside the export folder: LOG_FILE).
fn file_path(ctx: &Ctx, name: &str) -> PathBuf {
    if name == "i2vm.log" {
        ctx.log.clone().unwrap_or_else(|| ctx.dir.join(name))
    } else {
        ctx.dir.join(name)
    }
}

/// All existing [`FILES`] as a gzip-compressed tar archive (folder `i2vm-export/`), so the
/// results can be saved from the browser - also when the export folder is not a volume and
/// disappears with the container. The files are small (reports, state, log); the archive is
/// built in memory per request.
fn bundle(ctx: &Ctx) -> Vec<u8> {
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    let mtime = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    // the files of the export folder itself, then those of every run in a subfolder
    let mut files: Vec<(String, PathBuf)> = FILES
        .iter()
        .map(|n| {
            (
                (*n).to_owned(),
                if *n == "i2vm.log" {
                    file_path(ctx, n)
                } else {
                    ctx.top.join(n)
                },
            )
        })
        .collect();
    for sub in sub_runs(&ctx.top) {
        files.extend(
            FILES
                .iter()
                .map(|n| (format!("{sub}/{n}"), ctx.top.join(&sub).join(n))),
        );
    }
    for (name, path) in files {
        if let Ok(data) = std::fs::read(path) {
            let _ = gz.write_all(&tar_header(
                &format!("i2vm-export/{name}"),
                data.len() as u64,
                mtime,
            ));
            let _ = gz.write_all(&data);
            // data is padded to a multiple of 512 bytes
            let pad = (512 - data.len() % 512) % 512;
            let _ = gz.write_all(&vec![0u8; pad]);
        }
    }
    let _ = gz.write_all(&[0u8; 1024]); // end of archive: two empty blocks
    gz.finish().unwrap_or_default()
}

/// A POSIX ustar header for a regular file (names here are always < 100 bytes).
pub fn tar_header(name: &str, size: u64, mtime: u64) -> [u8; 512] {
    let mut h = [0u8; 512];
    let put = |h: &mut [u8; 512], off: usize, v: &[u8]| h[off..off + v.len()].copy_from_slice(v);
    put(&mut h, 0, &name.as_bytes()[..name.len().min(99)]);
    put(&mut h, 100, b"0000644\0"); // mode
    put(&mut h, 108, b"0000000\0"); // uid
    put(&mut h, 116, b"0000000\0"); // gid
    put(&mut h, 124, format!("{size:011o}\0").as_bytes());
    put(&mut h, 136, format!("{mtime:011o}\0").as_bytes());
    put(&mut h, 148, b"        "); // checksum field counts as spaces while summing
    h[156] = b'0'; // regular file
    put(&mut h, 257, b"ustar\0");
    put(&mut h, 263, b"00");
    put(&mut h, 265, b"i2vm");
    put(&mut h, 297, b"i2vm");
    let sum: u32 = h.iter().map(|b| *b as u32).sum();
    put(&mut h, 148, format!("{sum:06o}\0 ").as_bytes());
    h
}

fn respond_download(
    mut stream: &TcpStream,
    body: &[u8],
    filename: &str,
    head: bool,
) -> std::io::Result<()> {
    let hdr = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/gzip\r\nContent-Length: {}\r\n\
         Content-Disposition: attachment; filename=\"{filename}\"\r\nCache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(hdr.as_bytes())?;
    if !head {
        stream.write_all(body)?;
    }
    stream.flush()
}

fn content_type(name: &str) -> &'static str {
    match name.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("json") => "application/json",
        Some("csv") => "text/csv; charset=utf-8",
        _ => "text/plain; charset=utf-8",
    }
}

/// `/api/status` in either mode.
fn status_json(ctx: &Ctx, choosing: bool) -> Value {
    let mut v = run_json(ctx);
    v["choosing"] = choosing.into();
    // the Stop button: only for the run going on in this process
    let live = matches!(ctx.mode, Mode::Live) && crate::stop::running();
    v["can_stop"] = live.into();
    v["speed"] = crate::speed::percent().into();
    v["stopping"] = (live && crate::stop::requested()).into();
    v["runs"] = if choosing {
        crate::chooser::runs()
    } else {
        folder_runs(&ctx.top)
    };
    // which of them this is
    v["run"] = ctx
        .dir
        .file_name()
        .filter(|_| ctx.dir != ctx.top)
        .map(|n| n.to_string_lossy().into_owned())
        .into();
    v
}

/// The status of one run.
fn run_json(ctx: &Ctx) -> Value {
    match ctx.mode {
        Mode::Live => {
            let mut v = crate::status::snapshot();
            v["source"] = "live".into();
            v
        }
        Mode::Folder => {
            let path = ctx.dir.join("status.json");
            match std::fs::read(&path)
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            {
                Some(mut v) => {
                    let age = std::fs::metadata(&path)
                        .and_then(|m| m.modified())
                        .ok()
                        .and_then(|m| m.elapsed().ok())
                        .map(|d| d.as_secs_f64());
                    v["source"] = "status.json".into();
                    v["file_age_s"] = age.into();
                    // the log tail in the file is up to 10 s old: take the current one
                    // (a run in a subfolder shares the log with others: keep its own lines)
                    if let Some(p) = ctx.log.as_deref().filter(|_| ctx.dir == ctx.top) {
                        let t: Vec<Value> = tail_lines(p, 300).lines().map(Value::from).collect();
                        if !t.is_empty() {
                            v["log"] = Value::Array(t);
                        }
                    }
                    v
                }
                None => {
                    let mut v = crate::status::from_state(&ctx.dir);
                    v["source"] = "state.json".into();
                    v
                }
            }
        }
    }
}

/// The last `n` lines of a (possibly large) text file: reads at most the last 8 MiB.
pub fn tail_lines(path: &Path, n: usize) -> String {
    let Ok(mut f) = std::fs::File::open(path) else {
        return String::new();
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    let start = len.saturating_sub(8 * 1024 * 1024);
    if f.seek(SeekFrom::Start(start)).is_err() {
        return String::new();
    }
    let mut buf = Vec::new();
    let _ = f.read_to_end(&mut buf);
    let text = String::from_utf8_lossy(&buf);
    let lines: Vec<&str> = text.lines().collect();
    // a partial first line when not reading from the start
    let skip_first = usize::from(start > 0);
    let from = lines
        .len()
        .saturating_sub(n)
        .max(skip_first.min(lines.len()));
    let mut out = lines[from..].join("\n");
    out.push('\n');
    out
}

fn respond(
    mut stream: &TcpStream,
    status: &str,
    ctype: &str,
    body: &[u8],
    head: bool,
) -> std::io::Result<()> {
    let hdr = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nCache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\n\
         Content-Security-Policy: default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; img-src 'self' data:\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(hdr.as_bytes())?;
    if !head {
        stream.write_all(body)?;
    }
    stream.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tar_header_checksum() {
        let h = tar_header("i2vm-export/state.json", 1234, 0);
        // checksum = sum of all bytes with the checksum field as spaces
        let mut c = h;
        c[148..156].copy_from_slice(b"        ");
        let sum: u32 = c.iter().map(|b| *b as u32).sum();
        let stored = u32::from_str_radix(std::str::from_utf8(&h[148..154]).unwrap(), 8).unwrap();
        assert_eq!(sum, stored);
        assert_eq!(&h[124..136], b"00000002322\0");
    }

    #[test]
    fn request_line() {
        assert_eq!(
            parse_request_line("GET /api/log?n=20&x HTTP/1.1\r\n"),
            Some(Request {
                method: "GET".into(),
                path: "/api/log".into(),
                query: vec![("n".into(), "20".into()), ("x".into(), "".into())]
            })
        );
        assert_eq!(parse_request_line("GET /\r\n"), None);
        assert_eq!(parse_request_line(""), None);
    }

    #[test]
    fn tail_of_file() {
        let p = std::env::temp_dir().join(format!("i2vm-tail-{}", std::process::id()));
        std::fs::write(&p, "a\nb\nc\nd\n").unwrap();
        assert_eq!(tail_lines(&p, 2), "c\nd\n");
        assert_eq!(tail_lines(&p, 10), "a\nb\nc\nd\n");
        std::fs::remove_file(&p).unwrap();
        assert_eq!(tail_lines(&p, 2), "");
    }

    #[test]
    fn serves_page_api_and_refuses_other_files() {
        let dir = std::env::temp_dir().join(format!("i2vm-srv-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("compare_report.csv"), "x\n").unwrap();
        std::fs::write(dir.join("secret.txt"), "no\n").unwrap();
        let addr = start("127.0.0.1", 0, Mode::Folder, &dir, None).unwrap();
        let get = |req: &str| {
            let mut s = TcpStream::connect(&addr).unwrap();
            s.write_all(req.as_bytes()).unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).unwrap();
            out
        };
        assert!(get("GET / HTTP/1.1\r\nHost: x\r\n\r\n").contains("<!DOCTYPE html>"));
        let api = get("GET /api/status HTTP/1.1\r\n\r\n");
        assert!(
            api.starts_with("HTTP/1.1 200") && api.contains("\"source\":\"state.json\""),
            "{api}"
        );
        assert!(get("GET /files/compare_report.csv HTTP/1.1\r\n\r\n").ends_with("\r\n\r\nx\n"));
        assert!(get("GET /files/secret.txt HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 404"));
        assert!(get("GET /files/../secret.txt HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 404"));
        assert!(get("POST /api/status HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 405"));
        // the bundle: a valid gzip'd tar that contains the report
        let tgz = {
            let mut s = TcpStream::connect(&addr).unwrap();
            s.write_all(b"GET /download/i2vm-export.tar.gz HTTP/1.1\r\n\r\n")
                .unwrap();
            let mut out = Vec::new();
            s.read_to_end(&mut out).unwrap();
            let at = out.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
            out[at..].to_vec()
        };
        let mut tar = Vec::new();
        flate2::read::GzDecoder::new(&tgz[..])
            .read_to_end(&mut tar)
            .unwrap();
        assert_eq!(&tar[0..28], b"i2vm-export/compare_report.c");
        assert_eq!(&tar[512..514], b"x\n");
        assert!(!tar.windows(10).any(|w| w == b"secret.txt"));
        let head = get("HEAD / HTTP/1.1\r\n\r\n");
        assert!(head.starts_with("HTTP/1.1 200") && head.ends_with("\r\n\r\n"));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
