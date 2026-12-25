//! `i2vm inspect` - list the buckets (2.x) or databases / retention policies (1.x) and suggest
//! BUCKET_ID or DATABASE, and START.
//!
//! Works fully offline (TSM index reader); bucket *names* come from InfluxDB's metadata
//! file (influxd.bolt, next to the engine folder), or from the API if it is configured.
//!
//! Output (stdout), sorted by size, largest first:
//!
//! ```text
//! BUCKET_ID         NAME            SIZE     WAL  SERIES*FIELDS  FIRST                 LAST
//! 7e05ccc630b4be7a  home_assistant  32.2 MB  0 B  9              2024-01-01T00:00:00Z  2024-03-31T23:45:00Z
//! ```

use anyhow::{bail, Result};

use crate::anysource::{self, Kind};
use crate::cli::SourceArgs;
use crate::influx;
use crate::location;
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

/// Column-aligned table, two spaces between columns, no trailing blanks.
fn print_table(rows: &[Vec<String>]) {
    let cols = rows.first().map_or(0, |r| r.len());
    let widths: Vec<usize> = (0..cols)
        .map(|i| rows.iter().map(|r| r[i].chars().count()).max().unwrap_or(0))
        .collect();
    for r in rows {
        let line: Vec<String> = r
            .iter()
            .zip(&widths)
            .map(|(c, w)| format!("{c:<w$}"))
            .collect();
        println!("{}", line.join("  ").trim_end());
    }
}

fn fmt_ns(ns: Option<i64>) -> String {
    ns.map(|v| rfc3339(ns_to_time(v)))
        .unwrap_or_else(|| "-".into())
}

/// What another VictoriaMetrics holds, by its db label.
fn run_vm(v: &crate::vmsource::VmSource) -> Result<u8> {
    let head = ["DATA", "SERIES", "NAMES", "FIRST", "LAST", "SOURCE_MATCH"];
    let mut rows = vec![Vec::from(head.map(String::from))];
    v.flush();
    for g in v.groups("db")? {
        let part = v.part(&g.selector)?;
        let Some((first, last)) = part.range()? else {
            continue;
        };
        let names = part.inventory()?;
        let series: usize = names.iter().map(|m| m.series.len()).sum();
        // a name without series: too many to list them
        let more = names.iter().any(|m| m.series.is_empty());
        rows.push(vec![
            g.name,
            format!("{}{series}", if more { ">" } else { "" }),
            names.len().to_string(),
            fmt_ns(Some(first * 1_000_000)),
            fmt_ns(Some(last * 1_000_000)),
            g.selector,
        ]);
    }
    println!("VictoriaMetrics: {}", v.url());
    if let Some(h) = v.holds() {
        let points = h
            .points
            .map_or("?".into(), |p| crate::progress::count(p as f64));
        println!("holds {} in total, {points} points", human_bytes(h.size));
    }
    println!();
    print_table(&rows);
    println!();
    println!(
        "Copy one of them with SOURCE_MATCH, or all with SOURCE_MATCH='{}'",
        crate::vmsource::EVERYTHING
    );
    Ok(0)
}

pub fn run(src: &SourceArgs) -> Result<u8> {
    if let Some(v) = crate::vmsource::VmSource::open_alone(src)? {
        return run_vm(&v);
    }
    let mut src = src.clone();
    match anysource::detect(&src)? {
        Some(Kind::Backup(units)) => return run_backup(&src, &units),
        Some(Kind::Loose(p)) => return run_loose(&p),
        // a data folder: resolve() sets the paths, then as usual
        Some(_) => drop(anysource::resolve(&mut src)?),
        None => {}
    }
    let src = &src;
    if location::version(src)? == 1 {
        return run_v1(src);
    }
    let data = src.engine_path.join("data");
    if !data.is_dir() {
        bail!(
            "{} not found - mount the InfluxDB data directory (the one containing engine/) \
             or set ENGINE_PATH to the engine folder",
            data.display()
        );
    }
    let mut names = influx::offline_names(&src.engine_path);
    names.extend(influx::bucket_names(src)); // the API knows better, if it is configured

    // one scan per bucket directory
    let ids = location::dir_names(&data);
    let wal = src.engine_path.join("wal");
    let mut scans: Vec<BucketScan> = ids
        .iter()
        .map(|id| tsm::bucket_scan(&data.join(id), &wal.join(id), id))
        .collect();
    scans.sort_by_key(|s| std::cmp::Reverse(s.data_bytes));

    let mut rows: Vec<Vec<String>> = vec![[
        "BUCKET_ID",
        "NAME",
        "SIZE",
        "WAL",
        "SERIES*FIELDS",
        "FIRST",
        "LAST",
    ]
    .map(String::from)
    .to_vec()];
    for s in &scans {
        rows.push(vec![
            s.id.clone(),
            names.get(&s.id).cloned().unwrap_or_else(|| "?".into()),
            human_bytes(s.data_bytes),
            human_bytes(s.wal_bytes),
            s.keys.to_string(),
            fmt_ns(s.min_ns),
            fmt_ns(s.max_ns),
        ]);
    }
    println!("InfluxDB 2.x engine: {}", src.engine_path.display());
    println!();
    print_table(&rows);
    println!();
    if names.is_empty() {
        println!("No names: influxd.bolt was not found next to the engine folder, and INFLUX_URL + INFLUX_TOKEN");
        println!("are not set. Without them: the system buckets _monitoring and");
        println!("_tasks are small - the largest bucket is almost always your data.");
    }
    println!(
        "FIRST/LAST come from the TSM files; data still in the WAL (last minutes) is not included."
    );

    let rps = |id: &String| {
        let b = data.join(id);
        location::dir_names(&b)
            .into_iter()
            .map(move |n| b.join(n))
            .collect::<Vec<_>>()
    };
    print_aside(&ids.iter().flat_map(rps).collect::<Vec<_>>());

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

/// A backup: one row per bucket or database / retention policy, from the manifest - nothing is
/// unpacked for this.
fn run_backup(src: &SourceArgs, units: &[anysource::Unit]) -> Result<u8> {
    let v2 = units.iter().any(|u| u.version == 2);
    let head = if v2 {
        ["BUCKET_ID", "NAME", "ORG"]
    } else {
        ["DATABASE", "RETENTION_POLICY", ""]
    };
    let mut units: Vec<&anysource::Unit> = units.iter().collect();
    units.sort_by_key(|u| std::cmp::Reverse(u.archive_bytes()));
    let mut rows = vec![Vec::from(
        [
            "BACKUP", head[0], head[1], head[2], "SHARDS", "ARCHIVES", "FROM", "TO",
        ]
        .map(String::from),
    )];
    for u in &units {
        let (from, to) = anysource::unit_range(u);
        let [a, b, c] = if u.version == 2 {
            [u.id.clone(), u.name.clone(), u.sub.clone()]
        } else {
            [u.name.clone(), u.sub.clone(), String::new()]
        };
        rows.push(vec![
            u.set.clone(),
            a,
            b,
            c,
            u.shards.len().to_string(),
            human_bytes(u.archive_bytes()),
            from,
            to,
        ]);
    }
    println!(
        "InfluxDB {}.x backup: {}",
        if v2 { 2 } else { 1 },
        src.source.display()
    );
    println!();
    print_table(&rows);
    println!();
    println!(
        "migrate unpacks the chosen one first (into WORK_DIR, by default in the export folder)."
    );
    if let Some(u) = units
        .iter()
        .find(|u| !u.name.starts_with('_') && !u.shards.is_empty())
    {
        println!();
        println!("Suggested settings for the largest one:");
        if u.version == 2 {
            println!(
                "  BUCKET_ID={}   (or BUCKET={}, no API needed)",
                u.id, u.name
            );
        } else {
            println!("  DATABASE={}", u.name);
            println!(
                "  RETENTION_POLICY={}   (only needed if the database has several)",
                u.sub
            );
        }
    }
    Ok(0)
}

/// Files that were told by their content.
fn print_found(title: &str, files: &[crate::files::Found]) {
    if files.is_empty() {
        return;
    }
    let head = ["FILE", "SIZE", "USED", "FIRST", "LAST", "WHAT"];
    let mut rows = vec![Vec::from(head.map(String::from))];
    for f in files {
        rows.push(vec![
            f.name.clone(),
            human_bytes(f.bytes),
            if f.used { "yes" } else { "no" }.into(),
            f.first.clone().unwrap_or_else(|| "-".into()),
            f.last.clone().unwrap_or_else(|| "-".into()),
            f.note.clone(),
        ]);
    }
    println!();
    println!("{title}");
    println!();
    print_table(&rows);
}

/// Files InfluxDB has set aside, over all buckets or retention policies (`dirs`).
fn print_aside(dirs: &[std::path::PathBuf]) {
    let found = crate::files::set_aside(dirs);
    print_found("Files InfluxDB does not read:", &found);
    if found.iter().any(|f| f.used) {
        println!();
        println!("They have data that is missing in the others, and are imported with them (ASIDE=with, the default).");
    }
}

/// Loose TSM files: one row per time span (= chunk).
fn run_loose(p: &std::path::Path) -> Result<u8> {
    let odd = anysource::odd_files(p);
    let groups = anysource::loose_groups(p)?;
    let mut rows = vec![Vec::from(
        ["FILES", "SIZE", "FIRST", "LAST"].map(String::from),
    )];
    for g in &groups {
        let size = g
            .files
            .iter()
            .filter_map(|f| f.metadata().ok())
            .map(|m| m.len())
            .sum();
        rows.push(vec![
            g.files.len().to_string(),
            human_bytes(size),
            fmt_ns(Some(g.min)),
            fmt_ns(Some(g.max)),
        ]);
    }
    if !groups.is_empty() {
        println!("Loose TSM files: {}", p.display());
        println!();
        print_table(&rows);
        println!();
        println!("Each row becomes one chunk. No bucket or database has to be set.");
    }
    print_found("Other files, by their content:", &odd);
    Ok(0)
}

/// InfluxDB 1.x: one row per database / retention policy. Fully offline - in 1.x the names
/// are the folder names.
fn run_v1(src: &SourceArgs) -> Result<u8> {
    let mut scans: Vec<(String, String, BucketScan)> = Vec::new();
    for db in location::dir_names(&src.data_path) {
        for rp in location::rp_names(&src.data_path.join(&db)) {
            let scan = tsm::bucket_scan(
                &src.data_path.join(&db).join(&rp),
                &src.wal_path.join(&db).join(&rp),
                &format!("{db}/{rp}"),
            );
            scans.push((db.clone(), rp, scan));
        }
    }
    scans.sort_by_key(|(_, _, s)| std::cmp::Reverse(s.data_bytes));
    let mut rows: Vec<Vec<String>> = vec![[
        "DATABASE",
        "RETENTION_POLICY",
        "SIZE",
        "WAL",
        "SERIES*FIELDS",
        "FIRST",
        "LAST",
    ]
    .map(String::from)
    .to_vec()];
    for (db, rp, s) in &scans {
        rows.push(vec![
            db.clone(),
            rp.clone(),
            human_bytes(s.data_bytes),
            human_bytes(s.wal_bytes),
            s.keys.to_string(),
            fmt_ns(s.min_ns),
            fmt_ns(s.max_ns),
        ]);
    }
    println!(
        "InfluxDB 1.x data: {}  WAL: {}",
        src.data_path.display(),
        src.wal_path.display()
    );
    println!();
    print_table(&rows);
    println!();
    println!(
        "FIRST/LAST come from the TSM files; data still in the WAL (last minutes) is not included."
    );
    let dirs: Vec<_> = scans
        .iter()
        .map(|(db, rp, _)| src.data_path.join(db).join(rp))
        .collect();
    print_aside(&dirs);
    // `_internal` is InfluxDB's own monitoring database
    if let Some((db, rp, s)) = scans
        .iter()
        .find(|(db, _, s)| s.min_ns.is_some() && db != "_internal")
    {
        let several = scans.iter().filter(|(d, _, _)| d == db).count() > 1;
        println!();
        println!("Suggested settings for the largest database:");
        println!("  DATABASE={db}");
        if several {
            println!("  RETENTION_POLICY={rp}   (the database has several - migrate each one separately)");
        }
        println!(
            "  START={}   (also detected automatically when START is empty)",
            rfc3339(floor_day(ns_to_time(s.min_ns.unwrap_or_default())))
        );
        println!("  VM_DB={db}   (optional: the db label InfluxDB 1.x clients usually set)");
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
