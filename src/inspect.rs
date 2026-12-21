//! `i2vm inspect` - list the buckets in an engine dir and suggest BUCKET_ID / START.
//!
//! Works fully offline (TSM index reader); bucket *names* need the API, because they live in
//! InfluxDB's metadata store (influxd.bolt), not in the engine directory.
//!
//! Output (stdout), sorted by size, largest first:
//!
//! ```text
//! BUCKET_ID         NAME            SIZE     WAL  SERIES*FIELDS  FIRST                 LAST
//! 7e05ccc630b4be7a  home_assistant  32.2 MB  0 B  9              2024-01-01T00:00:00Z  2024-03-31T23:45:00Z
//! ```

use anyhow::{bail, Result};

use crate::cli::SourceArgs;
use crate::influx;
use crate::timeutil::{floor_day, ns_to_time, rfc3339};
use crate::tsm::{self, BucketScan};

/// Human-readable size with binary units (1024), like `32.2 MB`.
pub fn human_bytes(n: u64) -> String {
    let units = ["B", "KB", "MB", "GB", "TB"];
    let mut v = n as f64;
    for (i, u) in units.iter().enumerate() {
        if v < 1024.0 || i == units.len() - 1 {
            return if i == 0 {
                format!("{v:.0} {u}")
            } else {
                format!("{v:.1} {u}")
            };
        }
        v /= 1024.0;
    }
    unreachable!()
}

pub fn run(src: &SourceArgs) -> Result<u8> {
    let data = src.engine_path.join("data");
    if !data.is_dir() {
        bail!(
            "{} not found - mount the InfluxDB data directory (the one containing engine/) \
             or set ENGINE_PATH to the engine folder",
            data.display()
        );
    }
    let names = influx::bucket_names(src);

    // one scan per bucket directory
    let mut ids: Vec<String> = std::fs::read_dir(&data)?
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().map(|t| t.is_dir()).unwrap_or(false))
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    ids.sort();
    let mut scans: Vec<BucketScan> = ids
        .iter()
        .map(|id| tsm::bucket_scan(&src.engine_path, id))
        .collect();
    scans.sort_by_key(|s| std::cmp::Reverse(s.data_bytes));

    let fmt = |ns: Option<i64>| {
        ns.map(|v| rfc3339(ns_to_time(v)))
            .unwrap_or_else(|| "-".into())
    };
    let mut rows: Vec<[String; 7]> = vec![[
        "BUCKET_ID",
        "NAME",
        "SIZE",
        "WAL",
        "SERIES*FIELDS",
        "FIRST",
        "LAST",
    ]
    .map(String::from)];
    for s in &scans {
        rows.push([
            s.id.clone(),
            names.get(&s.id).cloned().unwrap_or_else(|| "?".into()),
            human_bytes(s.data_bytes),
            human_bytes(s.wal_bytes),
            s.keys.to_string(),
            fmt(s.min_ns),
            fmt(s.max_ns),
        ]);
    }

    // column-aligned table, two spaces between columns, no trailing blanks
    let widths: Vec<usize> = (0..7)
        .map(|i| rows.iter().map(|r| r[i].chars().count()).max().unwrap_or(0))
        .collect();
    println!("engine: {}", src.engine_path.display());
    println!();
    for r in &rows {
        let line: Vec<String> = r
            .iter()
            .zip(&widths)
            .map(|(c, w)| format!("{c:<w$}"))
            .collect();
        println!("{}", line.join("  ").trim_end());
    }
    println!();
    if names.is_empty() {
        println!("Names need INFLUX_URL + INFLUX_TOKEN. Without them: the system buckets _monitoring and");
        println!("_tasks are small - the largest bucket is almost always your data.");
    }
    println!(
        "FIRST/LAST come from the TSM files; data still in the WAL (last minutes) is not included."
    );

    // suggestion for the largest user bucket (system buckets start with "_" when names are known)
    let best = scans
        .iter()
        .find(|s| s.min_ns.is_some() && !names.get(&s.id).is_some_and(|n| n.starts_with('_')));
    if let Some(b) = best {
        println!();
        println!("Suggested settings for the largest bucket:");
        println!("  BUCKET_ID={}", b.id);
        println!(
            "  START={}   (also detected automatically when START is empty)",
            rfc3339(floor_day(ns_to_time(b.min_ns.unwrap_or_default())))
        );
    }
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::human_bytes;

    #[test]
    fn sizes() {
        assert_eq!(human_bytes(0), "0 B");
        assert_eq!(human_bytes(2048), "2.0 KB");
        assert_eq!(human_bytes(33_764_147), "32.2 MB");
    }
}
