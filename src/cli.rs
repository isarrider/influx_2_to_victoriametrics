//! Command line and environment variables.
//!
//! Every option has an environment variable of the same meaning (shown in `--help`), because the
//! tool mostly runs as a Docker container configured with `-e VAR=...`.
//!
//! Empty environment variables (`-e START=`, common in compose files) mean "not set": clap passes
//! them through as empty strings, so the getters below turn `""` into `None`.

use std::path::PathBuf;

use anyhow::Context;
use clap::{Args, Parser, Subcommand, ValueEnum};

/// Top-level command line.
#[derive(Parser, Debug)]
#[command(
    name = "i2vm",
    version,
    about = "Migrate InfluxDB 1.x / 2.x data to VictoriaMetrics and verify it, series by series",
    long_about = "Migrate InfluxDB 1.x / 2.x data to VictoriaMetrics and verify it, series by series.\n\n\
        inspect  list the buckets / databases with size, series and time range (offline)\n\
        plan     compare with how the data is already stored in VictoriaMetrics (read-only)\n\
        export   one gzip line-protocol file per time chunk\n\
        import   POST the exported line protocol to VictoriaMetrics /write (batched, retries)\n\
        compare  per chunk and series: point count, value sum, first/last timestamp\n\
        migrate  import + check chunk by chunk (default command of the Docker image),\n\
                 with a live status page on STATUS_PORT (default 4444)\n\
        serve    the status page for an export folder (another or a finished run)\n\n\
        Every option can also be given as an environment variable (shown as [env: ...]).\n\
        Progress is kept in <export-dir>/state.json, so an interrupted run resumes where it\n\
        stopped and chunks are never imported twice (unless --force)."
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

/// The five commands. Each one only takes the option groups it needs.
#[derive(Subcommand, Debug)]
pub enum Command {
    /// List buckets in the engine dir (size, series, first/last time) - offline
    Inspect {
        #[command(flatten)]
        src: SourceArgs,
    },
    /// Before migrating: compare with how the data is already stored in VictoriaMetrics (read-only)
    Plan {
        #[command(flatten)]
        common: CommonArgs,
        #[command(flatten)]
        src: SourceArgs,
        #[command(flatten)]
        win: WindowArgs,
        #[command(flatten)]
        vm: VmArgs,
        #[command(flatten)]
        cmp: CompareArgs,
        /// Hours of data (the newest in the window) to sample
        #[arg(long, env = "SAMPLE_HOURS", default_value_t = 24)]
        sample_hours: u64,
    },
    /// Export chunks to .lp.gz files (native decoder or influxd, see DECODER)
    Export {
        #[command(flatten)]
        common: CommonArgs,
        #[command(flatten)]
        src: SourceArgs,
        #[command(flatten)]
        win: WindowArgs,
    },
    /// Import exported chunks into VictoriaMetrics
    Import {
        #[command(flatten)]
        common: CommonArgs,
        #[command(flatten)]
        vm: VmArgs,
        #[command(flatten)]
        win: WindowArgs,
    },
    /// Compare imported chunks with VictoriaMetrics again
    Compare {
        #[command(flatten)]
        common: CommonArgs,
        #[command(flatten)]
        src: SourceArgs,
        #[command(flatten)]
        vm: VmArgs,
        #[command(flatten)]
        cmp: CompareArgs,
        #[command(flatten)]
        win: WindowArgs,
    },
    /// Export + import + compare
    Migrate {
        #[command(flatten)]
        common: CommonArgs,
        #[command(flatten)]
        src: SourceArgs,
        #[command(flatten)]
        win: WindowArgs,
        #[command(flatten)]
        vm: VmArgs,
        #[command(flatten)]
        cmp: CompareArgs,
        /// Skip the compare step
        #[arg(long, env = "NO_COMPARE")]
        no_compare: bool,
        #[command(flatten)]
        status: StatusArgs,
    },
    /// Serve the status page for an export folder (a run in another container, or a finished one)
    Serve {
        #[command(flatten)]
        common: CommonArgs,
        #[command(flatten)]
        status: StatusArgs,
    },
}

impl Command {
    /// Path options shared by the commands that use an export directory (not `inspect`).
    pub fn common(&self) -> Option<&CommonArgs> {
        match self {
            Command::Inspect { .. } => None,
            Command::Plan { common, .. }
            | Command::Export { common, .. }
            | Command::Import { common, .. }
            | Command::Compare { common, .. }
            | Command::Migrate { common, .. }
            | Command::Serve { common, .. } => Some(common),
        }
    }

    /// Name for the start-up log line.
    pub fn name(&self) -> &'static str {
        match self {
            Command::Inspect { .. } => "inspect",
            Command::Plan { .. } => "plan",
            Command::Export { .. } => "export",
            Command::Import { .. } => "import",
            Command::Compare { .. } => "compare",
            Command::Migrate { .. } => "migrate",
            Command::Serve { .. } => "serve",
        }
    }
}

/// Turn an empty string (from `-e VAR=`) into `None`.
fn nonempty(v: &Option<String>) -> Option<&str> {
    v.as_deref().filter(|s| !s.is_empty())
}

// ---------------------------------------------------------------------------------------------
// status page
// ---------------------------------------------------------------------------------------------

#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Status page")]
pub struct StatusArgs {
    /// Port of the read-only status page (migrate, serve); 0 = no page
    #[arg(long, env = "STATUS_PORT", default_value_t = 4444)]
    pub status_port: u16,
    /// Address the status page listens on (127.0.0.1 = this machine only)
    #[arg(long, env = "STATUS_BIND", default_value = "0.0.0.0")]
    pub status_bind: String,
    /// migrate: keep serving the page after the run ended, until Ctrl+C / docker stop
    /// (so the results can still be read and downloaded); false = exit right after the run
    #[arg(long, env = "STATUS_KEEP", default_value_t = true, action = clap::ArgAction::Set)]
    pub status_keep: bool,
    /// Speed in percent of the time (1-100): 50 = work half of the time, so the machine stays
    /// usable. Can be changed in the page, also to pause
    #[arg(long, env = "SPEED", default_value_t = 100)]
    pub speed: u32,
}

// ---------------------------------------------------------------------------------------------
// paths
// ---------------------------------------------------------------------------------------------

#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Paths")]
pub struct CommonArgs {
    /// Where chunk files, state.json and the reports go
    #[arg(long, env = "EXPORT_DIR", default_value = "/export")]
    pub export_dir: PathBuf,
    /// Copy of the log, appended per run; 'off' disables it [default: <export-dir>/i2vm.log]
    #[arg(long, env = "LOG_FILE")]
    pub log_file: Option<String>,
}

impl CommonArgs {
    /// Where the log file goes, or `None` for `LOG_FILE=off`.
    pub fn log_path(&self) -> Option<PathBuf> {
        match nonempty(&self.log_file) {
            Some(v) if v.eq_ignore_ascii_case("off") => None,
            Some(v) => Some(PathBuf::from(v)),
            None => Some(self.export_dir.join("i2vm.log")),
        }
    }

    pub fn ensure_export_dir(&self) -> anyhow::Result<()> {
        std::fs::create_dir_all(&self.export_dir)
            .with_context(|| format!("cannot create export dir {}", self.export_dir.display()))
    }
}

// ---------------------------------------------------------------------------------------------
// InfluxDB source
// ---------------------------------------------------------------------------------------------

/// How the InfluxDB data is read.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decoder {
    /// i2vm's own TSM/WAL decoder: streams straight to VictoriaMetrics, no temp files
    Native,
    /// `influxd inspect export-lp` into .lp.gz files, then import (the 1.0 flow)
    Influxd,
}

/// InfluxDB version of the mounted data.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum InfluxVersion {
    Auto,
    #[value(name = "1")]
    V1,
    #[value(name = "2")]
    V2,
}

#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "InfluxDB source (1.x or 2.x)")]
pub struct SourceArgs {
    /// One mount for any InfluxDB data: a 1.x or 2.x data folder, a backup (influx backup,
    /// influxd backup) or loose .tsm files; i2vm finds out which. Used if the folder exists,
    /// before ENGINE_PATH / DATA_PATH
    #[arg(long, env = "SOURCE", default_value = DEFAULT_SOURCE)]
    pub source: PathBuf,
    /// Copy from another VictoriaMetrics instead of InfluxDB: its URL, e.g. http://old:8428
    #[arg(long, env = "SOURCE_VM_URL")]
    pub source_vm_url: Option<String>,
    /// What to copy from SOURCE_VM_URL, as a selector: {db="PV"}, PV_power, {db="PV" or db="HA"}
    /// [default: choose in the page; without a page everything]
    #[arg(long, env = "SOURCE_MATCH")]
    pub source_match: Option<String>,
    /// Basic auth user for SOURCE_VM_URL
    #[arg(long, env = "SOURCE_VM_USER")]
    pub source_vm_user: Option<String>,
    /// Basic auth password for SOURCE_VM_URL
    #[arg(long, env = "SOURCE_VM_PASSWORD", hide_env_values = true)]
    pub source_vm_password: Option<String>,
    /// Files InfluxDB has set aside in the bucket or database (*.tsm.bad and other names it does
    /// not read), as far as their data is missing in the others
    #[arg(long, env = "ASIDE", value_enum, default_value_t = Aside::With)]
    pub aside: Aside,
    /// Where backups are unpacked (needs their full size; deleted after a successful run)
    /// [default: <EXPORT_DIR>/unpacked]
    #[arg(long, env = "WORK_DIR")]
    pub work_dir: Option<PathBuf>,
    /// How the data is read
    #[arg(long, env = "DECODER", value_enum, default_value = "native")]
    pub decoder: Decoder,
    /// InfluxDB version of the data; auto: 2.x if ENGINE_PATH/data exists, else 1.x
    #[arg(long, env = "INFLUX_VERSION", value_enum, default_value = "auto")]
    pub influx_version: InfluxVersion,
    /// InfluxDB 2.x engine dir (mount it read-only)
    #[arg(long, env = "ENGINE_PATH", default_value = "/var/lib/influxdb2/engine")]
    pub engine_path: PathBuf,
    /// Read-ahead in MiB: the decoder tells the kernel which TSM bytes it needs next, so the
    /// disk (SD card) reads them in the background while it decodes. 0 = off
    #[arg(long, env = "READ_AHEAD", default_value_t = 8)]
    pub read_ahead: u64,
    /// InfluxDB 1.x data dir (mount /var/lib/influxdb read-only)
    #[arg(long, env = "DATA_PATH", default_value = "/var/lib/influxdb/data")]
    pub data_path: PathBuf,
    /// InfluxDB 1.x WAL dir
    #[arg(long, env = "WAL_PATH", default_value = "/var/lib/influxdb/wal")]
    pub wal_path: PathBuf,
    /// InfluxDB 1.x database (find it with `i2vm inspect`)
    #[arg(long, env = "DATABASE")]
    pub database: Option<String>,
    /// InfluxDB 1.x retention policy; needed only if the database has several
    #[arg(long, env = "RETENTION_POLICY")]
    pub retention_policy: Option<String>,
    /// Bucket ID (find it with `i2vm inspect`)
    #[arg(long, env = "BUCKET_ID")]
    pub bucket_id: Option<String>,
    /// Bucket name, resolved to an ID via the API (needs INFLUX_URL + INFLUX_TOKEN)
    #[arg(long, env = "BUCKET")]
    pub bucket: Option<String>,
    /// Only needed for BUCKET, bucket names in inspect and the START fallback, e.g. http://influxdb:8086
    #[arg(long, env = "INFLUX_URL")]
    pub influx_url: Option<String>,
    /// InfluxDB API token
    #[arg(long, env = "INFLUX_TOKEN", hide_env_values = true)]
    pub influx_token: Option<String>,
    /// InfluxDB organisation (only if a bucket name exists in several orgs)
    #[arg(long, env = "INFLUX_ORG")]
    pub influx_org: Option<String>,
}

/// Default of SOURCE; ignored if it does not exist.
pub const DEFAULT_SOURCE: &str = "/source";

impl SourceArgs {
    pub fn source_vm_url(&self) -> Option<&str> {
        nonempty(&self.source_vm_url)
    }
    pub fn source_match(&self) -> Option<&str> {
        nonempty(&self.source_match)
    }
    pub fn database(&self) -> Option<&str> {
        nonempty(&self.database)
    }
    pub fn retention_policy(&self) -> Option<&str> {
        nonempty(&self.retention_policy)
    }
    pub fn bucket_id(&self) -> Option<&str> {
        nonempty(&self.bucket_id)
    }
    pub fn bucket(&self) -> Option<&str> {
        nonempty(&self.bucket)
    }
    pub fn influx_url(&self) -> Option<&str> {
        nonempty(&self.influx_url)
    }
    pub fn influx_token(&self) -> Option<&str> {
        nonempty(&self.influx_token)
    }
    pub fn influx_org(&self) -> Option<&str> {
        nonempty(&self.influx_org)
    }
    /// True if the optional InfluxDB API can be used.
    pub fn has_api(&self) -> bool {
        self.influx_url().is_some() && self.influx_token().is_some()
    }
}

// ---------------------------------------------------------------------------------------------
// time window
// ---------------------------------------------------------------------------------------------

/// Size of one export file / compare unit.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Chunk {
    /// one chunk per InfluxDB shard (usually a week): every TSM file is read by exactly one
    /// chunk, and the import and the parallel check read it at the same time
    Shard,
    Year,
    Month,
    Week,
    Day,
}

#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Time window")]
pub struct WindowArgs {
    /// RFC3339; empty = oldest point from the TSM files (offline), fallback: InfluxDB API
    #[arg(long, env = "START")]
    pub start: Option<String>,
    /// RFC3339 or 'now', exclusive. Set it to the moment your writers switched to VM [default: the last point]
    #[arg(long, env = "END")]
    pub end: Option<String>,
    /// Unit of import, check and resume: shard (one per InfluxDB shard file, usually a week), year, month, week, day
    #[arg(long, env = "CHUNK", value_enum, default_value = "shard")]
    pub chunk: Chunk,
    /// Redo chunks that state.json marks as done (re-importing creates duplicates)
    #[arg(long, env = "FORCE")]
    pub force: bool,
    /// Import even if VictoriaMetrics already holds points of the same series in the time range
    /// (they are then stored twice, unless it runs with -dedup.minScrapeInterval)
    #[arg(long, env = "ALLOW_EXISTING")]
    pub allow_existing: bool,
}

impl WindowArgs {
    pub fn start(&self) -> Option<&str> {
        nonempty(&self.start)
    }
    pub fn end(&self) -> Option<&str> {
        nonempty(&self.end)
    }
}

// ---------------------------------------------------------------------------------------------
// VictoriaMetrics
// ---------------------------------------------------------------------------------------------

/// Compression of the upload to VictoriaMetrics.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadCompression {
    /// works with every VictoriaMetrics
    Gzip,
    /// faster and smaller than gzip; needs a recent VictoriaMetrics (zstd ingestion support)
    Zstd,
    /// no compression: least CPU, most bytes (fine on a LAN)
    None,
}

#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "VictoriaMetrics")]
pub struct VmArgs {
    /// Single-node URL (or vminsert/vmselect behind vmauth)
    #[arg(long, env = "VM_URL", default_value = "http://victoriametrics:8428")]
    pub vm_url: String,
    /// Value for /write?db=... - must match the db label of your live data; empty = none
    #[arg(long, env = "VM_DB")]
    pub vm_db: Option<String>,
    /// Basic auth user
    #[arg(long, env = "VM_USER")]
    pub vm_user: Option<String>,
    /// Basic auth password
    #[arg(long, env = "VM_PASSWORD", hide_env_values = true)]
    pub vm_password: Option<String>,
    /// Uncompressed bytes per /write request
    #[arg(long, env = "BATCH_BYTES", default_value_t = 8 * 1024 * 1024)]
    pub batch_bytes: usize,
    /// Compression of the /write requests: zstd (default; falls back to gzip by itself if VM rejects it), gzip (any VM), none (least CPU, LAN)
    #[arg(long, env = "UPLOAD_COMPRESSION", value_enum, default_value = "zstd")]
    pub upload_compression: UploadCompression,
    /// Send while decoding: a sender thread uploads the previous batch while the next one is
    /// decoded (still one request at a time). false = wait for every request
    #[arg(long, env = "PIPELINE", default_value_t = true, action = clap::ArgAction::Set)]
    pub pipeline: bool,
    /// HTTP read timeout in seconds (the compare export of a big chunk can take a while)
    #[arg(long, env = "TIMEOUT", default_value_t = 3600)]
    pub timeout: u64,
}

impl VmArgs {
    pub fn vm_db(&self) -> Option<&str> {
        nonempty(&self.vm_db)
    }
    pub fn auth(&self) -> crate::http::Auth {
        crate::http::Auth {
            user: nonempty(&self.vm_user).map(str::to_owned),
            password: nonempty(&self.vm_password).map(str::to_owned),
        }
    }
    /// Base URL without trailing slash, plus `path`.
    pub fn url(&self, path: &str) -> String {
        format!("{}{}", self.vm_url.trim_end_matches('/'), path)
    }
}

// ---------------------------------------------------------------------------------------------
// compare (mirror the VictoriaMetrics flags, so the compare predicts VM's metric names)
// ---------------------------------------------------------------------------------------------

/// How VictoriaMetrics treats string fields.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum StringFields {
    /// VM default: a string field becomes a series with value 0
    Zero,
    /// String-field series are dropped (e.g. via relabeling)
    Skip,
}

/// What happens to files InfluxDB has set aside, e.g. `*.tsm.bad`.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Aside {
    /// import them together with the others, each at its place in time
    #[default]
    With,
    /// only these: for a bucket that was imported before, without them
    Only,
    /// leave them out
    Off,
}

/// What VictoriaMetrics is checked against.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Check {
    /// `influxd inspect export-lp`, streamed: independent code, catches decoder bugs and import losses
    Influxd,
    /// i2vm's own decoder: catches import losses only (for setups without influxd)
    Native,
    /// no check
    Off,
}

#[derive(Args, Debug, Clone)]
#[command(next_help_heading = "Compare (mirror your VictoriaMetrics flags)")]
pub struct CompareArgs {
    /// What VictoriaMetrics is checked against (chunks with an export file use that file)
    #[arg(long, env = "CHECK", value_enum, default_value = "influxd")]
    pub check: Check,
    /// migrate: read the check data while the chunk is being imported (both read the same
    /// blocks at about the same time, so the page cache lets the disk serve them once).
    /// Uses one more CPU core; set to false on a single-core system
    #[arg(long, env = "PARALLEL_CHECK", default_value_t = true, action = clap::ArgAction::Set)]
    pub parallel_check: bool,
    /// VM -influxDBLabel
    #[arg(long, env = "DB_LABEL", default_value = "db")]
    pub db_label: String,
    /// VM -influxMeasurementFieldSeparator
    #[arg(long, env = "SEPARATOR", default_value = "_")]
    pub separator: String,
    /// VM runs with -influxSkipMeasurement
    #[arg(long, env = "SKIP_MEASUREMENT")]
    pub skip_measurement: bool,
    /// VM runs with -influxSkipSingleField
    #[arg(long, env = "SKIP_SINGLE_FIELD")]
    pub skip_single_field: bool,
    /// VictoriaMetrics stores string fields (e.g. HA's friendly_name_str) as series with value 0
    #[arg(long, env = "STRING_FIELDS", value_enum, default_value = "zero")]
    pub string_fields: StringFields,
    /// Series selector for the VM side [default: the metric names of the chunk, with the db label]
    #[arg(long, env = "MATCH")]
    pub r#match: Option<String>,
    /// Do not import these, separated by commas: names as in VictoriaMetrics, * = anything,
    /// e.g. "*_str, sun_*"
    #[arg(long, env = "EXCLUDE")]
    pub exclude: Option<String>,
    /// Import under other names: "old => new", separated by ; or lines. old: PV_power or
    /// PV_power{id="b"}, new: W_value (labels stay) or W_value{entity_id="meter_$id"}
    #[arg(long, env = "RENAME")]
    pub rename: Option<String>,
    /// EXCLUDE and RENAME, or what was entered in the page
    #[arg(skip)]
    pub map: Option<std::sync::Arc<crate::mapping::Mapping>>,
    /// Relative tolerance per value. VictoriaMetrics keeps 12 significant digits, so the default
    /// is just above that; raise it if VictoriaMetrics runs with -precisionBits below 64
    #[arg(long, env = "REL_TOL", default_value_t = 1.1e-12)]
    pub rel_tol: f64,
    /// CSV report path [default: <export-dir>/compare_report.csv]
    #[arg(long, env = "REPORT")]
    pub report: Option<PathBuf>,
}

impl CompareArgs {
    /// Read EXCLUDE and RENAME into `map`.
    pub fn read_rules(&mut self) -> anyhow::Result<()> {
        let text = |v: &Option<String>| v.clone().unwrap_or_default();
        self.set_rules(crate::mapping::Rules::parse(
            &text(&self.exclude),
            &text(&self.rename),
        )?)
    }

    pub fn set_rules(&mut self, r: crate::mapping::Rules) -> anyhow::Result<()> {
        self.map = if r.is_empty() {
            None
        } else {
            Some(std::sync::Arc::new(crate::mapping::Mapping::new(r)?))
        };
        Ok(())
    }

    pub fn rules(&self) -> crate::mapping::Rules {
        self.map
            .as_ref()
            .map(|m| m.rules.clone())
            .unwrap_or_default()
    }

    pub fn match_selector(&self) -> Option<&str> {
        nonempty(&self.r#match)
    }
}
