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
//! * [`location`]   - where the data lives: InfluxDB 1.x or 2.x layout
//! * [`stop`]       - clean stop on Ctrl+C / docker stop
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

mod cli;
mod compare;
mod export;
mod http;
mod import;
mod influx;
mod inspect;
mod lineproto;
mod live;
mod location;
mod logfile;
mod migrate;
mod native;
mod plan;
mod progress;
mod report;
mod source;
mod state;
mod stop;
mod timeutil;
mod tsm;
mod tsmdec;

use std::process::ExitCode;

use clap::Parser;

use cli::{Cli, Command};

/// The version shown in logs, `--version` and the HTML report.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

fn main() -> ExitCode {
    let cli = Cli::parse();
    stop::install();
    match run(cli.command) {
        Ok(code) => ExitCode::from(code),
        // stop requested: state.json says how far it got; run the same command again to resume
        Err(e) if e.downcast_ref::<stop::Stopped>().is_some() => {
            log!("stopped - run the same command again to resume");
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
fn run(command: Command) -> anyhow::Result<u8> {
    let name = command.name();
    if let Some(common) = command.common() {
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
            cmp,
            win: _,
        } => {
            common.ensure_export_dir()?;
            let mut st = state::State::load(&common.export_dir)?;
            compare::run(&common, &mut src, &vm, &cmp, &mut st)
        }
        Command::Migrate {
            common,
            mut src,
            win,
            vm,
            mut cmp,
            no_compare,
        } => {
            common.ensure_export_dir()?;
            // One State for all steps, so they see each other's progress.
            let mut st = state::State::load(&common.export_dir)?;
            match src.decoder {
                // stream chunk by chunk: import, then check (no temp files)
                cli::Decoder::Native => {
                    if no_compare {
                        cmp.check = cli::Check::Off;
                    }
                    migrate::run(&common, &mut src, &win, &vm, &cmp, &mut st)
                }
                // the 1.0 flow: export all chunks to files, import them, compare
                cli::Decoder::Influxd => {
                    export::run(&common, &mut src, &win, &mut st)?;
                    import::run(&common, &vm, &win, &mut st)?;
                    if no_compare {
                        return Ok(0);
                    }
                    compare::run(&common, &mut src, &vm, &cmp, &mut st)
                }
            }
        }
    }
}
