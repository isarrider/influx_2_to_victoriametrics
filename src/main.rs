//! i2vm - migrate InfluxDB 2.x data to VictoriaMetrics and verify it, series by series.
//!
//! Commands:
//!
//! | command   | what it does                                                                    |
//! |-----------|---------------------------------------------------------------------------------|
//! | `plan`    | compare with how the data is already stored in VictoriaMetrics; suggests VM_DB/END |
//! | `inspect` | list the buckets in an engine dir with size, series and time range (offline)    |
//! | `export`  | `influxd inspect export-lp`, one gzip file per time chunk                       |
//! | `import`  | POST the exported line protocol to VictoriaMetrics `/write` (batched, retries)  |
//! | `compare` | per chunk and series: point count, value sum, first/last timestamp              |
//! | `migrate` | per chunk: import (native decoder), then check against influxd (default)        |
//!
//! Every option can also be given as an environment variable (see `--help`).
//! Progress is kept in `<export-dir>/state.json`: an interrupted run resumes where it stopped
//! and a chunk is never imported twice (unless `--force`).
//!
//! Module map:
//!
//! * [`cli`]        - command line / environment variables (clap)
//! * [`timeutil`]   - RFC3339 parsing and formatting, time chunks
//! * [`state`]      - `state.json` (resume support)
//! * [`http`]       - HTTP with basic auth and retries (ureq)
//! * [`influx`]     - optional InfluxDB API calls (bucket name -> ID, oldest point, names)
//! * [`tsm`]        - offline reader for the index of InfluxDB's TSM files
//! * [`tsmdec`]     - TSM block codecs and export-lp compatible line output
//! * [`native`]     - native bucket reader (TSM + tombstones + WAL)
//! * [`source`]     - line sources: influxd stream, export files
//! * [`plan`]       - pre-check against data already in VictoriaMetrics
//! * [`migrate`]    - the native `migrate` flow (per chunk: import, then check)
//! * [`progress`]   - durations, rates and ETAs for the log
//! * [`logfile`]    - copy of the log in `<export dir>/i2vm.log`
//! * [`live`]       - live status page `<export dir>/progress.html`
//! * [`anysource`]  - SOURCE: data folder, backup or loose files - finds out and prepares it
//! * [`chooser`]    - choose buckets in the status page, run them one after the other
//! * [`location`]   - where the data lives: InfluxDB 1.x or 2.x layout
//! * [`stop`]       - clean stop on Ctrl+C / docker stop
//! * [`status`]     - live status of a migrate run (snapshot, samples from /proc, status.json)
//! * [`ramdir`]     - files in RAM when no volume is mounted
//! * [`server`]     - read-only status web server (STATUS_PORT, `i2vm serve`)
//! * [`inspect`]    - the `inspect` command
//! * [`export`]     - the `export` command
//! * [`import`]     - the `import` command and the VictoriaMetrics flush
//! * [`lineproto`]  - InfluxDB line protocol parser (for compare)
//! * [`compare`]    - the `compare` command
//! * [`report`]     - the static HTML report

// Log to stderr with a fixed prefix; stdout is reserved for command output (`inspect`).
// Defined before the module declarations so every module can use it.
// Also appended to the log file (see logfile.rs).
macro_rules! log {
    ($($t:tt)*) => {{
        let line = format!($($t)*);
        eprintln!("[i2vm] {}", line);
        crate::logfile::write(&line);
    }};
}

mod agg;
mod anysource;
mod chooser;
mod cli;
mod compare;
mod existing;
mod export;
mod files;
mod gaps;
mod http;
mod import;
mod influx;
mod inspect;
mod leftover;
mod lineproto;
mod live;
mod location;
mod logfile;
mod mapping;
mod migrate;
mod names;
mod native;
mod plan;
mod progress;
mod ramdir;
mod report;
mod server;
mod source;
mod speed;
mod state;
mod status;
mod stop;
mod timeutil;
mod tsm;
mod tsmdec;
mod tsmenc;
mod view;
mod vmcopy;
mod vmsource;

use std::process::ExitCode;

use clap::Parser;

use cli::{Cli, Command};

/// The version shown in logs, `--version` and the HTML report.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

fn main() -> ExitCode {
    let cli = Cli::parse();
    stop::install();
    let res = run(cli.command);
    ramdir::cleanup();
    match res {
        Ok(code) => ExitCode::from(code),
        // stop requested: state.json says how far it got; run the same command again to resume
        Err(e) if e.downcast_ref::<stop::Stopped>().is_some() => {
            log!("stopped - {}", ramdir::resume_hint());
            ExitCode::from(130)
        }
        Err(e) => {
            // `{:#}` prints the whole anyhow context chain on one line.
            log!("ERROR: {e:#}");
            ExitCode::from(1)
        }
    }
}

/// Dispatch one command. Returns the process exit code:
/// 0 = success, 1 = compare found differences (errors are returned as `Err`).
fn run(mut command: Command) -> anyhow::Result<u8> {
    let name = command.name();
    // migrate without a volume: keep the files in RAM (before the log file is opened). The
    // file-based 1.0 flow writes the whole data as files, so it stays on disk.
    if let Command::Migrate {
        common,
        src,
        win,
        status,
        ..
    } = &mut command
    {
        let native = src.decoder == cli::Decoder::Native;
        ramdir::choose(
            common,
            native && status.status_keep && status.status_port != 0,
            win.force,
        )?;
    }
    // backups are unpacked below the export folder (on disk, even if the reports are in RAM)
    if let Command::Migrate { common, src, .. }
    | Command::Plan { common, src, .. }
    | Command::Export { common, src, .. }
    | Command::Compare { common, src, .. } = &mut command
    {
        src.work_dir = src
            .work_dir
            .take()
            .filter(|w| !w.as_os_str().is_empty())
            .or_else(|| Some(ramdir::disk_dir(&common.export_dir).join("unpacked")));
    }
    // `serve` only reads the folder: it does not append to its log file
    let writes_log = !matches!(command, Command::Serve { .. });
    if let Some(common) = command.common().filter(|_| writes_log) {
        if let Some(path) = common.log_path() {
            common.ensure_export_dir()?;
            let args: Vec<String> = std::env::args().skip(1).collect();
            if let Err(e) = logfile::init(&path, &format!("i2vm {VERSION} {}", args.join(" "))) {
                eprintln!("[i2vm] note: cannot write log file {}: {e}", path.display());
            }
        }
    }
    log!("i2vm {VERSION}: {name}");
    match command {
        Command::Plan { src, .. } | Command::Export { src, .. }
            if src.source_vm_url().is_some() =>
        {
            anyhow::bail!("SOURCE_VM_URL works with migrate, compare and inspect, not with {name}")
        }
        Command::Inspect { src } => inspect::run(&src),
        Command::Plan {
            common,
            mut src,
            win,
            vm,
            cmp,
            sample_hours,
        } => plan::run(&common, &mut src, &win, &vm, &cmp, sample_hours),
        Command::Export {
            common,
            mut src,
            win,
        } => {
            common.ensure_export_dir()?;
            let mut st = state::State::load(&common.export_dir)?;
            export::run(&common, &mut src, &win, &mut st)?;
            anysource::cleanup();
            Ok(0)
        }
        Command::Import { common, vm, win } => {
            common.ensure_export_dir()?;
            let mut st = state::State::load(&common.export_dir)?;
            import::run(&common, &vm, &win, &mut st)?;
            Ok(0)
        }
        Command::Compare {
            common,
            mut src,
            vm,
            mut cmp,
            win: _,
        } => {
            cmp.read_rules()?;
            common.ensure_export_dir()?;
            let mut st = state::State::load(&common.export_dir)?;
            let res = compare::run(&common, &mut src, &vm, &cmp, &mut st);
            if matches!(res, Ok(0)) {
                anysource::cleanup();
            }
            res
        }
        Command::Serve { common, status } => serve(&common, &status),
        Command::Migrate {
            mut common,
            src,
            win,
            vm,
            mut cmp,
            no_compare,
            status,
        } => {
            cmp.read_rules()?;
            common.ensure_export_dir()?;
            let keep = status.status_keep && status.status_port != 0;
            // (0 only in the page: without it nobody could go on)
            speed::set(status.speed.clamp(1, 100));
            // nothing chosen: let the user choose in the page (needs a page that stays open)
            let choose = keep && src.decoder == cli::Decoder::Native && chooser::wanted(&src)?;
            if cmp.check != cli::Check::Off && no_compare {
                cmp.check = cli::Check::Off;
            }
            if choose {
                chooser::init(&chooser::Base {
                    common: &common,
                    src: &src,
                    win: &win,
                    vm: &vm,
                    cmp: &cmp,
                });
            } else if let Some(dir) = chooser::existing_folder(&common.export_dir, &src) {
                log!(
                    "this bucket was migrated from the page before - using its folder {}",
                    dir.display()
                );
                common.log_file = Some(
                    common
                        .log_path()
                        .map_or("off".into(), |p| p.to_string_lossy().into_owned()),
                );
                common.export_dir = dir;
            }
            if !choose {
                status::init("migrate", Some(&common.export_dir));
            }
            let page = start_page(&status, server::Mode::Live, &common);
            // samples CPU, memory, rates; what VM holds for the size tiles
            let vm2 = vm.clone();
            status::start_sampler(Some(Box::new(move || import::target(&vm2))));
            // one complete run
            let mut one = |common: cli::CommonArgs,
                           mut src: cli::SourceArgs,
                           win: cli::WindowArgs,
                           vm: cli::VmArgs,
                           mut cmp: cli::CompareArgs| {
                let _run = stop::RunGuard::begin();
                speed::new_run();
                common.ensure_export_dir()?;
                status::init("migrate", Some(&common.export_dir));
                ramdir::announce();
                let res = migrate_steps(&common, &mut src, &win, &vm, &mut cmp, no_compare);
                if matches!(res, Ok(0)) {
                    anysource::cleanup(); // unpacked backup; kept after a stop or error, to resume
                }
                finish_status(&res);
                res
            };
            if choose {
                let Some(url) = &page else {
                    anyhow::bail!("no bucket is set (BUCKET_ID, BUCKET or DATABASE), and the page to choose one in could not be started");
                };
                log!("no bucket is set: open {url} and choose what to migrate (Ctrl+C / docker stop to end)");
                let base = chooser::Base {
                    common: &common,
                    src: &src,
                    win: &win,
                    vm: &vm,
                    cmp: &cmp,
                };
                return chooser::run(&base, &mut one);
            }
            let res = one(common, src, win, vm, cmp);
            // after a stop request the page ends too
            if status.status_keep && page.is_some() && !stop::exit_requested() {
                // log the error now, not only after the page was closed (exit code 1 either way)
                let res = match res {
                    Err(e) if e.downcast_ref::<stop::Stopped>().is_none() => {
                        log!("ERROR: {e:#}");
                        Ok(1)
                    }
                    Err(e) => {
                        log!("stopped - {}", ramdir::resume_hint());
                        Err(e)
                    }
                    other => other,
                };
                if let Some(url) = page {
                    log!("run ended - the status page stays at {url} until Ctrl+C / docker stop (STATUS_KEEP)");
                    while !stop::exit_requested() {
                        std::thread::sleep(std::time::Duration::from_millis(300));
                    }
                }
                return res;
            }
            res
        }
    }
}

/// Start the status page; returns its URL for the log, or `None` (off, or the port is taken -
/// that never stops the migration).
fn start_page(
    args: &cli::StatusArgs,
    mode: server::Mode,
    common: &cli::CommonArgs,
) -> Option<String> {
    if args.status_port == 0 {
        return None;
    }
    match server::start(
        &args.status_bind,
        args.status_port,
        mode,
        &common.export_dir,
        common.log_path(),
    ) {
        Ok(addr) => {
            let port = addr.rsplit(':').next().unwrap_or("");
            let url = format!("http://<this machine>:{port}/");
            log!("status page: {url} (listening on {addr}; in Docker publish it with -p {port}:{port})");
            Some(url)
        }
        Err(e) => {
            log!(
                "NOTE: no status page - cannot listen on {}:{}: {e}",
                args.status_bind,
                args.status_port
            );
            None
        }
    }
}

/// Final phase of the run for the page and status.json.
fn finish_status(res: &anyhow::Result<u8>) {
    match res {
        Ok(0) => status::set_phase("finished", "run finished - all checked series match"),
        Ok(_) => status::set_phase(
            "differences",
            "run stopped at the first chunk with differences - see the check results",
        ),
        Err(e) if e.downcast_ref::<stop::Stopped>().is_some() => status::set_phase(
            "stopped",
            &format!("stopped on request - {}", ramdir::resume_hint()),
        ),
        Err(e) => {
            status::set_error(&format!("{e:#}"));
            status::set_phase("failed", "run failed - see the error above and the log");
        }
    }
    status::write_file();
}

/// `i2vm serve`: the status page for an export folder, until Ctrl+C / docker stop.
fn serve(common: &cli::CommonArgs, args: &cli::StatusArgs) -> anyhow::Result<u8> {
    if args.status_port == 0 {
        anyhow::bail!("STATUS_PORT=0: nothing to serve");
    }
    if !common.export_dir.is_dir() {
        anyhow::bail!(
            "export folder {} not found - mount it (e.g. -v i2vm-vbus-all:/export:ro)",
            common.export_dir.display()
        );
    }
    server::start(
        &args.status_bind,
        args.status_port,
        server::Mode::Folder,
        &common.export_dir,
        common.log_path(),
    )
    .map_err(|e| {
        anyhow::anyhow!(
            "cannot listen on {}:{}: {e}",
            args.status_bind,
            args.status_port
        )
    })?;
    log!(
        "serving the status page of {} on http://<this machine>:{}/ (read-only; Ctrl+C / docker stop to end)",
        common.export_dir.display(),
        args.status_port
    );
    while !stop::exit_requested() {
        std::thread::sleep(std::time::Duration::from_millis(300));
    }
    Ok(0)
}

/// The migrate command without the status page around it.
fn migrate_steps(
    common: &cli::CommonArgs,
    src: &mut cli::SourceArgs,
    win: &cli::WindowArgs,
    vm: &cli::VmArgs,
    cmp: &mut cli::CompareArgs,
    no_compare: bool,
) -> anyhow::Result<u8> {
    // One State for all steps, so they see each other's progress.
    let mut st = state::State::load(&common.export_dir)?;
    if src.source_vm_url().is_some() {
        if no_compare {
            cmp.check = cli::Check::Off;
        }
        return vmcopy::run(common, src, win, vm, cmp, &mut st);
    }
    match src.decoder {
        // stream chunk by chunk: import, then check (no temp files)
        cli::Decoder::Native => {
            if no_compare {
                cmp.check = cli::Check::Off;
            }
            migrate::run(common, src, win, vm, cmp, &mut st)
        }
        // the 1.0 flow: export all chunks to files, import them, compare
        cli::Decoder::Influxd => {
            if cmp.map.is_some() {
                anyhow::bail!("EXCLUDE and RENAME need DECODER=native (the default)");
            }
            export::run(common, src, win, &mut st)?;
            import::run(common, vm, win, &mut st)?;
            if no_compare {
                return Ok(0);
            }
            compare::run(common, src, vm, cmp, &mut st)
        }
    }
}
