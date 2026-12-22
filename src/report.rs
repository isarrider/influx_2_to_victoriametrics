//! Static HTML report next to the CSV (`compare_report.html`) - no web server involved.
//!
//! It is rendered *from the CSV*, so the two can never disagree. The mismatch table is capped
//! at [`HTML_MAX_ROWS`]; the CSV always has everything.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result};

/// Cap of the mismatch table.
pub const HTML_MAX_ROWS: usize = 1000;

/// One chunk's numbers for the "Chunks" table.
pub struct ChunkSummary {
    pub label: String,
    pub ok: u64,
    pub n: u64,
    pub pts_lp: u64,
    pub pts_vm: u64,
    /// seconds for the import of this chunk in this run (None: not imported in this run)
    pub import_s: Option<f64>,
    /// seconds for the check
    pub check_s: Option<f64>,
}

/// `12.3 s` / `-`
fn secs(v: Option<f64>) -> String {
    v.map(|s| crate::progress::dur(std::time::Duration::from_secs_f64(s)))
        .unwrap_or_else(|| "-".into())
}

/// Minimal HTML escaping for text and attribute values.
fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
}

/// `1234567` -> `1,234,567`
fn thousands(v: u64) -> String {
    let s = v.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `-1234` -> `-1,234`, `5` -> `+5`
fn signed(v: i64) -> String {
    let sign = if v < 0 { "-" } else { "+" };
    format!("{sign}{}", thousands(v.unsigned_abs()))
}

pub fn write_html(
    csv_path: &Path,
    html_path: &Path,
    summary: &[ChunkSummary],
    total: &BTreeMap<String, u64>,
    tot_lp: u64,
    tot_vm: u64,
    run: Option<&[(String, String)]>,
) -> Result<()> {
    // mismatching rows straight from the CSV
    let mut rdr = csv::Reader::from_path(csv_path)
        .with_context(|| format!("cannot read {}", csv_path.display()))?;
    let header: Vec<String> = rdr.headers()?.iter().map(str::to_owned).collect();
    let mut bad_rows: Vec<Vec<String>> = Vec::new();
    for rec in rdr.records() {
        let rec = rec?;
        if rec.get(1) != Some("OK") {
            bad_rows.push(rec.iter().map(str::to_owned).collect());
        }
    }
    let all_ok = bad_rows.is_empty();

    let chunk_rows: String = summary
        .iter()
        .map(|c| {
            format!(
                r#"<tr class="{}"><td>{}</td><td>{} / {}</td><td class="num">{}</td><td class="num">{}</td><td class="num">{}</td><td class="num">{}</td><td class="num">{}</td></tr>"#,
                if c.ok == c.n { "ok" } else { "bad" },
                esc(&c.label),
                c.ok,
                c.n,
                thousands(c.pts_lp),
                thousands(c.pts_vm),
                signed(c.pts_vm as i64 - c.pts_lp as i64),
                secs(c.import_s),
                secs(c.check_s)
            )
        })
        .collect();

    let mut order: Vec<(&String, &u64)> = total.iter().collect();
    order.sort_by_key(|(s, _)| (s.as_str() != "OK", s.to_string()));
    let status_rows: String = order
        .iter()
        .map(|(s, c)| {
            format!(
                r#"<tr class="{}"><td>{}</td><td class="num">{}</td></tr>"#,
                if s.as_str() == "OK" { "ok" } else { "bad" },
                esc(s),
                thousands(**c)
            )
        })
        .collect();

    // status first, then chunk, series, numbers
    let cols = [1usize, 0, 2, 12, 3, 4, 5, 6, 7, 8, 9, 10, 11];
    let diff_table = if all_ok {
        "<p>None.</p>".to_owned()
    } else {
        let head: String = cols
            .iter()
            .map(|&i| format!("<th>{}</th>", esc(header.get(i).map_or("", |s| s))))
            .collect();
        let body: String = bad_rows
            .iter()
            .take(HTML_MAX_ROWS)
            .map(|r| {
                let tds: String = cols
                    .iter()
                    .map(|&i| format!("<td>{}</td>", esc(r.get(i).map_or("", |s| s))))
                    .collect();
                format!("<tr>{tds}</tr>")
            })
            .collect();
        let more = if bad_rows.len() > HTML_MAX_ROWS {
            format!(
                "<p>{} more rows only in the CSV.</p>",
                thousands((bad_rows.len() - HTML_MAX_ROWS) as u64)
            )
        } else {
            String::new()
        };
        format!(r#"<div class="wide"><table><tr>{head}</tr>{body}</table></div>{more}"#)
    };

    let verdict = if total.is_empty() {
        "No points in this window - nothing was compared.".to_owned()
    } else if all_ok {
        "All series match.".to_owned()
    } else {
        format!(
            "{} series/chunk rows differ.",
            thousands(bad_rows.len() as u64)
        )
    };
    let verdict_color = if all_ok { "var(--ok)" } else { "var(--bad)" };
    let generated = chrono::Utc::now().format("%Y-%m-%d %H:%M UTC");
    let csv_name = csv_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let version = crate::VERSION;
    let delta = signed(tot_vm as i64 - tot_lp as i64);
    let (tot_lp, tot_vm) = (thousands(tot_lp), thousands(tot_vm));
    let verdict = esc(&verdict);
    let csv_name = esc(&csv_name);

    // run summary (migrate only): two-column table
    let run_html = match run {
        Some(rows) if !rows.is_empty() => {
            let trs: String = rows
                .iter()
                .map(|(k, v)| format!("<tr><td>{}</td><td>{}</td></tr>", esc(k), esc(v)))
                .collect();
            format!("<h2>Summary</h2>\n<table>{trs}</table>")
        }
        _ => String::new(),
    };

    let page = format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>i2vm compare report</title>
<style>
  :root {{ color-scheme: light dark; --ok:#1a7f37; --bad:#cf222e; --line:#8884; }}
  body {{ font: 14px/1.45 system-ui, sans-serif; margin: 2rem auto; max-width: 1200px; padding: 0 1rem; }}
  h1 {{ font-size: 1.4rem; margin-bottom: .2rem; }}
  .verdict {{ font-size: 1.1rem; font-weight: 600; color: {verdict_color}; }}
  .meta {{ opacity: .7; }}
  table {{ border-collapse: collapse; margin: .5rem 0 1.5rem; }}
  th, td {{ border-bottom: 1px solid var(--line); padding: .3rem .6rem; text-align: left; vertical-align: top; }}
  td.num {{ text-align: right; font-variant-numeric: tabular-nums; }}
  tr.ok td:first-child {{ border-left: 4px solid var(--ok); }}
  tr.bad td:first-child {{ border-left: 4px solid var(--bad); }}
  .wide {{ overflow-x: auto; }}
  .wide td {{ font-family: ui-monospace, monospace; font-size: 12px; white-space: nowrap; }}
</style></head><body>
<h1>i2vm compare report</h1>
<p class="verdict">{verdict}</p>
<p class="meta">Points: export {tot_lp} &middot; VictoriaMetrics {tot_vm} &middot; delta {delta}
 &middot; generated {generated} by i2vm {version} &middot; full data: {csv_name}</p>

{run_html}
<h2>Status</h2>
<table><tr><th>Status</th><th>Series</th></tr>{status_rows}</table>

<h2>Chunks</h2>
<table><tr><th>Chunk</th><th>Series OK</th><th>Points expected</th><th>Points VM</th><th>Delta</th><th>Import</th><th>Check</th></tr>{chunk_rows}</table>

<h2>Differences</h2>
{diff_table}
</body></html>
"#
    );
    std::fs::write(html_path, page).with_context(|| format!("cannot write {}", html_path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn number_formatting() {
        assert_eq!(thousands(0), "0");
        assert_eq!(thousands(1234567), "1,234,567");
        assert_eq!(signed(-1234), "-1,234");
        assert_eq!(signed(0), "+0");
        assert_eq!(esc(r#"<a href="x">&"#), "&lt;a href=&quot;x&quot;&gt;&amp;");
    }
}
