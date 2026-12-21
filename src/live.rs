//! `progress.html` - a live status page in the export folder.
//!
//! Written by `migrate` at the start, every 15 s (with the progress line) and after every chunk.
//! While the run is active the page reloads itself every 15 s; the final version does not.
//! It is a plain file - no web server in i2vm. To watch it from another machine, serve the
//! export folder with any static web server (see README), or open it from a network share.
//!
//! Content: status and current step (with ETAs), one row per chunk of the window (pending /
//! imported / OK / DIFF, lines, times), the summary when finished, the last log lines, and a
//! link to the per-series report.

use std::path::Path;

use crate::logfile;
use crate::state::State;
use crate::timeutil::ChunkSpan;

/// What the page shows besides the chunk table.
pub struct Page<'a> {
    pub title: &'a str,
    /// running / finished / stopped (differences)
    pub phase: &'a str,
    pub running: bool,
    /// current activity, e.g. the last progress line
    pub activity: String,
    pub summary: Option<&'a [(String, String)]>,
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn secs(v: Option<f64>) -> String {
    v.map(|s| crate::progress::dur(std::time::Duration::from_secs_f64(s)))
        .unwrap_or_default()
}

/// Write the page atomically (temp file + rename), so a browser never sees half a file.
/// Errors are only logged to stderr: the page must never stop a migration.
pub fn write(dir: &Path, st: &State, chunks: &[ChunkSpan], current: Option<&str>, p: &Page) {
    crate::status::set_activity(&p.activity);
    let mut rows = String::new();
    for c in chunks {
        let cs = st.chunks.get(&c.label);
        let ok = cs
            .and_then(|c| c.compare.as_ref())
            .map(|m| m.keys().all(|k| k == "OK"));
        let (status, class) = match (
            current == Some(c.label.as_str()),
            cs.map(|c| c.imported).unwrap_or(false),
            ok,
        ) {
            (true, _, _) => ("running", "run"),
            (_, true, Some(true)) => ("OK", "ok"),
            (_, true, Some(false)) => ("DIFF", "bad"),
            (_, true, None) => ("imported", "imp"),
            _ => ("pending", "pend"),
        };
        let lines = cs
            .and_then(|c| c.imported_lines)
            .map(|n| n.to_string())
            .unwrap_or_default();
        rows.push_str(&format!(
            r#"<tr class="{class}"><td>{}</td><td>{status}</td><td class="num">{lines}</td><td class="num">{}</td><td class="num">{}</td><td>{}</td><td>{}</td></tr>"#,
            esc(&c.label),
            secs(cs.and_then(|c| c.import_s)),
            secs(cs.and_then(|c| c.check_s)),
            esc(cs.and_then(|c| c.started.as_deref()).unwrap_or("")),
            esc(cs.and_then(|c| c.finished.as_deref()).unwrap_or("")),
        ));
    }
    let done = chunks
        .iter()
        .filter(|c| {
            st.chunks.get(&c.label).is_some_and(|cs| {
                cs.imported
                    && cs
                        .compare
                        .as_ref()
                        .is_some_and(|m| m.keys().all(|k| k == "OK"))
            })
        })
        .count();
    let summary = p
        .summary
        .map(|rows| {
            let trs: String = rows
                .iter()
                .map(|(k, v)| format!("<tr><td>{}</td><td>{}</td></tr>", esc(k), esc(v)))
                .collect();
            format!("<h2>Summary</h2><table>{trs}</table>")
        })
        .unwrap_or_default();
    let log: String = logfile::tail().iter().map(|l| esc(l) + "\n").collect();
    let refresh = if p.running {
        r#"<meta http-equiv="refresh" content="15">"#
    } else {
        ""
    };
    let page = format!(
        r#"<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">{refresh}
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>i2vm {phase} - {title}</title>
<style>
  :root {{ color-scheme: light dark; --ok:#1a7f37; --bad:#cf222e; --run:#0969da; --line:#8884; }}
  body {{ font: 14px/1.45 system-ui, sans-serif; margin: 2rem auto; max-width: 1100px; padding: 0 1rem; }}
  h1 {{ font-size: 1.3rem; margin-bottom: .2rem; }}
  .phase {{ font-weight: 600; }}
  .activity {{ font-family: ui-monospace, monospace; font-size: 13px; padding: .4rem .6rem; border-left: 4px solid var(--run); background: #8881; }}
  .meta {{ opacity: .7; }}
  table {{ border-collapse: collapse; margin: .5rem 0 1.5rem; }}
  th, td {{ border-bottom: 1px solid var(--line); padding: .25rem .6rem; text-align: left; }}
  td.num {{ text-align: right; font-variant-numeric: tabular-nums; }}
  tr.ok td:nth-child(2) {{ color: var(--ok); font-weight: 600; }}
  tr.bad td:nth-child(2) {{ color: var(--bad); font-weight: 600; }}
  tr.run td:nth-child(2) {{ color: var(--run); font-weight: 600; }}
  tr.pend td {{ opacity: .55; }}
  pre {{ font-size: 12px; overflow-x: auto; background: #8881; padding: .6rem; }}
</style></head><body>
<h1>i2vm - {title}</h1>
<p><span class="phase">{phase}</span> · {done} of {total} chunks done · page updated {updated}{reload}</p>
<p class="activity">{activity}</p>
{summary}
<h2>Chunks</h2>
<table><tr><th>Chunk</th><th>Status</th><th>Lines</th><th>Import</th><th>Check</th><th>Started</th><th>Finished</th></tr>{rows}</table>
<p>Per-series details: <a href="compare_report.html">compare_report.html</a> · full log: <a href="i2vm.log">i2vm.log</a></p>
<h2>Last log lines</h2>
<pre>{log}</pre>
</body></html>
"#,
        title = esc(p.title),
        phase = esc(p.phase),
        activity = esc(&p.activity),
        total = chunks.len(),
        updated = crate::progress::now_wall(),
        reload = if p.running {
            " (reloads every 15 s)"
        } else {
            ""
        },
    );
    let path = dir.join("progress.html");
    let tmp = dir.join("progress.html.tmp");
    if let Err(e) = std::fs::write(&tmp, page).and_then(|_| std::fs::rename(&tmp, &path)) {
        eprintln!("[i2vm] note: cannot write {}: {e}", path.display());
    }
}
