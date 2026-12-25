//! `POST /api/names`: the table for choosing and renaming in the page.
//!
//! The page sends the current settings and gets, for every name in the bucket, its size, what it
//! will be called, and what VictoriaMetrics already has under that name - as an example to copy,
//! and to see at once whether the old data will continue an existing series. Everything is
//! computed here, with the code of the import and the check, not guessed in the browser.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::cli::{CompareArgs, VmArgs};
use crate::compare::series_key;
use crate::http::{self, Req};
use crate::mapping::{merged, Decision, Mapping, Rules};
use crate::native::Metric;

/// Series listed one by one per name; examples of what VictoriaMetrics has per name.
const SERIES_SHOWN: usize = 60;
const EXAMPLES: usize = 4;
/// Names VictoriaMetrics is asked about per request (the rest is filled in with the next ones).
const ASK_AT_ONCE: usize = 25;
/// Names offered for completion.
const NAMES_SENT: usize = 5000;

/// Answers of VictoriaMetrics, kept while the page is used (cleared when a run was started).
#[derive(Default)]
struct Known {
    names: Option<Arc<Vec<String>>>,
    series: HashMap<String, Arc<Vec<String>>>,
}

static KNOWN: Mutex<Option<Known>> = Mutex::new(None);

fn known<R>(f: impl FnOnce(&mut Known) -> R) -> R {
    let mut g = KNOWN.lock().unwrap_or_else(|e| e.into_inner());
    f(g.get_or_insert_with(Known::default))
}

pub fn forget() {
    known(|k| *k = Known::default());
}

#[derive(Deserialize)]
struct Data<T> {
    data: T,
}

fn ask<T: serde::de::DeserializeOwned>(
    vm: &VmArgs,
    path: &str,
    query: &[(&str, &str)],
) -> Result<T> {
    let auth = vm.auth();
    let resp = http::send(
        &http::agent(20),
        &Req {
            method: "GET",
            url: &vm.url(path),
            query,
            headers: &[],
            body: None,
            auth: Some(&auth),
            attempts: 1,
        },
    )?;
    let d: Data<T> = serde_json::from_reader(resp.into_reader())
        .with_context(|| format!("unexpected answer from {path}"))?;
    Ok(d.data)
}

/// All metric names in VictoriaMetrics (start=1: of all time).
fn vm_names(vm: &VmArgs) -> Arc<Vec<String>> {
    if let Some(n) = known(|k| k.names.clone()) {
        return n;
    }
    let n =
        Arc::new(ask(vm, "/api/v1/label/__name__/values", &[("start", "1")]).unwrap_or_default());
    known(|k| k.names = Some(Arc::clone(&n)));
    n
}

/// The series VictoriaMetrics has under a name.
fn vm_series(vm: &VmArgs, name: &str) -> Arc<Vec<String>> {
    if let Some(s) = known(|k| k.series.get(name).cloned()) {
        return s;
    }
    let sel = format!(
        "{{__name__=\"{}\"}}",
        name.replace('\\', "\\\\").replace('"', "\\\"")
    );
    let raw: Vec<BTreeMap<String, String>> = ask(
        vm,
        "/api/v1/series",
        &[("start", "1"), ("limit", "2000"), ("match[]", &sel)],
    )
    .unwrap_or_default();
    let mut v: Vec<String> = raw
        .into_iter()
        .map(|mut m| {
            m.remove("__name__");
            series_key(name, &mut m.into_iter().collect::<Vec<_>>())
        })
        .collect();
    v.sort();
    let v = Arc::new(v);
    known(|k| k.series.insert(name.to_owned(), Arc::clone(&v)));
    v
}

/// The table for `metrics` with these settings. `cmp`: naming flags; its rules are not used.
/// `from_vm`: the source is another VictoriaMetrics; there VM_DB replaces the db label.
pub fn table(
    metrics: &[Metric],
    rules: Rules,
    vm: &VmArgs,
    cmp: &CompareArgs,
    from_vm: bool,
) -> Result<Value> {
    let map = Mapping::new(rules)?;
    let names = vm_names(vm);
    // name and key in VictoriaMetrics, with the db label
    let target = |name: &str, tags: &[(String, String)]| -> Option<(String, String)> {
        let (name, mut labels) = match map.decide(name, tags) {
            Decision::Exclude => return None,
            Decision::Keep => (name.to_owned(), tags.to_vec()),
            Decision::As(n, l) => (n, l),
        };
        if let Some(db) = vm.vm_db() {
            if from_vm {
                labels.retain(|(k, _)| *k != cmp.db_label);
            }
            if !labels.iter().any(|(k, _)| *k == cmp.db_label) {
                labels.push((cmp.db_label.clone(), db.to_owned()));
            }
        }
        let key = series_key(&name, &mut labels);
        Some((name, key))
    };
    let mut asked = 0;
    let mut there = |name: &str| -> Arc<Vec<String>> {
        // (sorted by VictoriaMetrics)
        if names.binary_search_by(|n| n.as_str().cmp(name)).is_err()
            && !names.iter().any(|n| n == name)
        {
            return Arc::default();
        }
        let new = known(|k| !k.series.contains_key(name));
        asked += usize::from(new);
        if new && asked > ASK_AT_ONCE {
            return Arc::default();
        }
        vm_series(vm, name)
    };
    let mut rows = Vec::new();
    for m in metrics {
        let mut series = Vec::new();
        let (mut joins, mut first) = (0, None);
        let mut examples: Vec<String> = Vec::new();
        for tags in &m.series {
            let old = series_key(&m.name, &mut tags.clone());
            let to = target(&m.name, tags);
            let mut found = false;
            if let Some((name, key)) = &to {
                let have = there(name);
                found = have.binary_search(key).is_ok();
                joins += usize::from(found);
                for e in have.iter() {
                    if examples.len() < EXAMPLES && !examples.contains(e) {
                        examples.push(e.clone());
                    }
                }
                first.get_or_insert_with(|| key.clone());
            }
            if series.len() < SERIES_SHOWN {
                series.push(json!({ "old": old, "to": to.map(|t| t.1), "joins": found }));
            }
        }
        rows.push(json!({
            "name": m.name, "measurement": m.measurement, "field": m.field, "text": m.text,
            "bytes": m.bytes, "series": m.series.len(),
            "to": first, "joins": joins, "there": examples, "list": series,
        }));
    }
    Ok(json!({
        "metrics": rows,
        "merged": merged(&map, metrics),
        "vm_names": names.iter().take(NAMES_SENT).collect::<Vec<_>>(),
    }))
}
