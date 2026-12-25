//! `state.json` - remembers which chunks are exported, imported and compared.
//!
//! The file is the resume mechanism: every step skips chunks the state marks as done, so a run
//! that was interrupted (or repeated) continues where it stopped and never imports a chunk twice.
//! It is written atomically (temp file + rename) after every chunk.
//!
//! The format is the same as in the former Python version (0.x), so existing export
//! directories keep working.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::mapping::Rules;
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

/// Progress of one chunk (e.g. `2024-01`).
#[derive(Serialize, Deserialize, Default, Debug, Clone)]
pub struct ChunkState {
    /// `influxd inspect export-lp` finished and the `.lp.gz` file is complete.
    #[serde(default)]
    pub exported: bool,
    /// All lines were accepted by VictoriaMetrics.
    #[serde(default)]
    pub imported: bool,
    /// Chunk window `[start, end)` as RFC3339.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<String>,
    /// Line count and size of the export file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lines: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// Lines sent to VictoriaMetrics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub imported_lines: Option<u64>,
    /// Import stopped on request (Ctrl+C / docker stop) after the first N lines of the chunk were
    /// sent; the next run skips those N lines and continues with line N+1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_lines: Option<u64>,
    /// Wall-clock start / end of the chunk's last run, and how long import and check took.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_s: Option<f64>,
    /// Size comparison when the chunk was finished, as running totals of that run: what the
    /// chunks imported so far take in InfluxDB, and how much VictoriaMetrics grew.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_influx: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_vm: Option<u64>,
    /// Result of the last compare: status -> number of series.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compare: Option<BTreeMap<String, u64>>,
}

#[derive(Serialize, Deserialize, Default, Debug)]
pub struct State {
    /// i2vm version that last wrote the file.
    #[serde(default)]
    pub version: String,
    /// Bucket the chunks came from (so `compare` can stream it again without BUCKET_ID).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_id: Option<String>,
    /// InfluxDB 1.x: database and retention policy the chunks came from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_policy: Option<String>,
    /// VictoriaMetrics as the source: its URL (no password) and what was copied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_vm_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_match: Option<String>,
    /// … and where to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_vm_url: Option<String>,
    /// What was left out or renamed: the same for all chunks (the resume point counts lines).
    #[serde(default, skip_serializing_if = "Rules::is_empty")]
    pub rules: Rules,
    /// Files InfluxDB has set aside that are imported together with the others.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aside: Vec<String>,
    /// Chunk label -> progress. A BTreeMap keeps the labels sorted, i.e. in time order.
    #[serde(default)]
    pub chunks: BTreeMap<String, ChunkState>,
    #[serde(skip)]
    path: PathBuf,
}

impl State {
    /// Load `<dir>/state.json`, or start empty if it does not exist yet.
    pub fn load(dir: &Path) -> Result<State> {
        let path = dir.join("state.json");
        let mut st = if path.exists() {
            let raw = fs::read_to_string(&path)
                .with_context(|| format!("cannot read {}", path.display()))?;
            serde_json::from_str::<State>(&raw)
                .with_context(|| format!("{} is not valid", path.display()))?
        } else {
            State::default()
        };
        st.path = path;
        Ok(st)
    }

    /// Progress entry of one chunk (created on first use).
    pub fn chunk(&mut self, label: &str) -> &mut ChunkState {
        self.chunks.entry(label.to_owned()).or_default()
    }

    /// Labels of all exported chunks, in time order.
    pub fn exported_labels(&self) -> Vec<String> {
        self.chunks
            .iter()
            .filter(|(_, c)| c.exported)
            .map(|(l, _)| l.clone())
            .collect()
    }

    /// Remember where the data came from (so `compare` can find it again without options).
    pub fn set_location(&mut self, loc: &crate::location::Location) {
        // a backup: record what was selected in it, not the made-up folder name
        if let Some(o) = &loc.origin {
            self.bucket_id = o.bucket.then(|| loc.db.clone());
            if let Some((db, rp)) = &o.database {
                self.database = Some(db.clone());
                self.retention_policy = Some(rp.clone());
            }
            return;
        }
        if loc.version == 2 {
            self.bucket_id = Some(loc.db.clone());
        } else {
            self.database = Some(loc.db.clone());
            self.retention_policy = loc.rp.clone();
        }
    }

    /// Fill missing source options from what this export folder was made from.
    /// The rules of this folder go before those given now: a run is continued as it was started.
    /// Different ones are an error, unless nothing was imported yet.
    pub fn agree_on_rules(&mut self, cmp: &mut crate::cli::CompareArgs) -> Result<()> {
        let given = cmp.rules();
        let started = self
            .chunks
            .values()
            .any(|c| c.imported || c.partial_lines.is_some());
        if !started {
            self.rules = given;
            return Ok(());
        }
        if self.rules == given {
            return Ok(());
        }
        if !given.is_empty() {
            bail!(
                "this export folder was started with other EXCLUDE / RENAME settings. To change them, empty \
                 VictoriaMetrics and use a new export folder; to continue, leave them out"
            );
        }
        log!("continuing with the EXCLUDE / RENAME settings this folder was started with");
        cmp.set_rules(self.rules.clone())
    }

    pub fn fill_source(&self, src: &mut crate::cli::SourceArgs) {
        if src.source_vm_url().is_none() {
            src.source_vm_url = self.source_vm_url.clone();
        }
        if src.source_match().is_none() {
            src.source_match = self.source_match.clone();
        }
        // the recorded ID wins over a bucket *name*: resolving a name needs the InfluxDB API,
        // which may be gone by now (InfluxDB stopped after the migration)
        if src.bucket_id().is_none() && self.bucket_id.is_some() {
            src.bucket_id = self.bucket_id.clone();
        }
        if src.database().is_none() {
            src.database = self.database.clone();
        }
        if src.retention_policy().is_none() {
            src.retention_policy = self.retention_policy.clone();
        }
    }

    /// Labels of all chunks that were exported or imported, in time order.
    pub fn known_labels(&self) -> Vec<String> {
        self.chunks
            .iter()
            .filter(|(_, c)| c.exported || c.imported)
            .map(|(l, _)| l.clone())
            .collect()
    }

    /// Write atomically: a crash never leaves a half-written state.json behind.
    pub fn save(&mut self) -> Result<()> {
        self.version = crate::VERSION.to_owned();
        let tmp = self.path.with_extension("json.tmp");
        let body = serde_json::to_string_pretty(self)?;
        fs::write(&tmp, body).with_context(|| format!("cannot write {}", tmp.display()))?;
        fs::rename(&tmp, &self.path)
            .with_context(|| format!("cannot replace {}", self.path.display()))?;
        crate::status::sync_state(self); // the status page's chunk table follows state.json
        Ok(())
    }
}

/// Path of a chunk's export file.
pub fn chunk_file(dir: &Path, label: &str) -> PathBuf {
    dir.join(format!("{label}.lp.gz"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_python_era_state() {
        // state.json as written by i2vm 0.2.0 (Python)
        let raw = r#"{"chunks": {"2024-01": {"bytes": 10, "compare": {"OK": 9}, "end": "2024-02-01T00:00:00Z",
            "exported": true, "imported": true, "imported_lines": 5, "lines": 5,
            "start": "2024-01-01T00:00:00Z"}}, "version": "0.2.0"}"#;
        let st: State = serde_json::from_str(raw).unwrap();
        let c = &st.chunks["2024-01"];
        assert!(c.exported && c.imported);
        assert_eq!(c.lines, Some(5));
        assert_eq!(c.compare.as_ref().unwrap()["OK"], 9);
    }

    #[test]
    fn save_and_reload() {
        let dir = std::env::temp_dir().join(format!("i2vm-state-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let mut st = State::load(&dir).unwrap();
        st.chunk("2024-02").exported = true;
        st.save().unwrap();
        let st2 = State::load(&dir).unwrap();
        assert_eq!(st2.exported_labels(), vec!["2024-02".to_string()]);
        fs::remove_dir_all(&dir).unwrap();
    }
}
