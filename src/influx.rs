//! Optional InfluxDB 2.x API calls.
//!
//! Nothing here is required: with only a data directory, `BUCKET_ID` is given directly and START
//! comes from the TSM files. The API is used when it is configured (INFLUX_URL + INFLUX_TOKEN):
//!
//! | use                         | endpoint                         |
//! |-----------------------------|----------------------------------|
//! | bucket name -> ID           | `GET /api/v2/buckets?name=...`   |
//! | bucket names in `inspect`   | `GET /api/v2/buckets?limit=100`  |
//! | START fallback (oldest pt.) | `POST /api/v2/query` (Flux)      |

use std::collections::HashMap;
use std::io::Read;

use anyhow::{anyhow, bail, Context, Result};
use serde::Deserialize;

use crate::cli::SourceArgs;
use crate::http::{self, Req};
use crate::timeutil::{self, Time};

#[derive(Deserialize)]
struct Buckets {
    #[serde(default)]
    buckets: Vec<Bucket>,
}

#[derive(Deserialize)]
struct Bucket {
    id: String,
    name: String,
}

/// Call the InfluxDB API and return the body as text.
fn api(
    src: &SourceArgs,
    method: &str,
    path: &str,
    query: &[(&str, &str)],
    body: Option<&[u8]>,
    accept: &str,
) -> Result<String> {
    let (Some(url), Some(token)) = (src.influx_url(), src.influx_token()) else {
        bail!("INFLUX_URL and INFLUX_TOKEN are needed for this");
    };
    let url = format!("{}{}", url.trim_end_matches('/'), path);
    let auth = format!("Token {token}");
    let mut headers = vec![("Authorization", auth.as_str()), ("Accept", accept)];
    if body.is_some() {
        headers.push(("Content-Type", "application/json"));
    }
    let agent = http::agent(600);
    let resp = http::send(
        &agent,
        &Req {
            method,
            url: &url,
            query,
            headers: &headers,
            body,
            auth: None,
            attempts: 3,
        },
    )?;
    let mut out = String::new();
    resp.into_reader().read_to_string(&mut out)?;
    Ok(out)
}

/// The bucket ID to export: `BUCKET_ID`, or `BUCKET` resolved via the API.
/// Stores the resolved ID in `src.bucket_id`, so later steps reuse it.
pub fn resolve_bucket(src: &mut SourceArgs) -> Result<String> {
    if let Some(id) = src.bucket_id() {
        return Ok(id.to_owned());
    }
    let Some(name) = src.bucket().map(str::to_owned) else {
        // Help the user: list what is there.
        let data = src.engine_path.join("data");
        let found: Vec<String> = std::fs::read_dir(&data)
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        bail!(
            "set BUCKET_ID, or BUCKET (name) together with INFLUX_URL and INFLUX_TOKEN. \
             Bucket IDs found in {}: {} (run `i2vm inspect` for details)",
            data.display(),
            if found.is_empty() {
                "none".to_owned()
            } else {
                found.join(", ")
            }
        );
    };
    let mut q = vec![("name", name.as_str())];
    let org = src.influx_org().map(str::to_owned);
    if let Some(o) = &org {
        q.push(("org", o.as_str()));
    }
    let raw = api(src, "GET", "/api/v2/buckets", &q, None, "application/json")?;
    let res: Buckets =
        serde_json::from_str(&raw).context("unexpected answer from /api/v2/buckets")?;
    if res.buckets.len() != 1 {
        bail!("bucket '{name}' not found (or ambiguous, set INFLUX_ORG)");
    }
    let id = res.buckets[0].id.clone();
    log!("bucket '{name}' -> id {id}");
    src.bucket_id = Some(id.clone());
    Ok(id)
}

/// id -> name for all buckets; empty if the API is not configured or fails (offline use).
pub fn bucket_names(src: &SourceArgs) -> HashMap<String, String> {
    if !src.has_api() {
        return HashMap::new();
    }
    match api(
        src,
        "GET",
        "/api/v2/buckets",
        &[("limit", "100")],
        None,
        "application/json",
    )
    .and_then(|raw| serde_json::from_str::<Buckets>(&raw).map_err(Into::into))
    {
        Ok(b) => b.buckets.into_iter().map(|b| (b.id, b.name)).collect(),
        Err(e) => {
            log!("note: could not read bucket names from the API ({e:#})");
            HashMap::new()
        }
    }
}

/// Bucket names without the API, from InfluxDB's metadata file `influxd.bolt` next to the engine
/// folder. Only for display.
///
/// InfluxDB stores each bucket there as one JSON object, `{"id":"..","orgID":"..","type":..,
/// "name":".."}`. Instead of reading the B-tree, the file is searched for these objects. Freed
/// pages can hold older versions of a bucket, so the one with the newest `updatedAt` wins.
pub fn offline_names(engine: &std::path::Path) -> HashMap<String, String> {
    let Some(bolt) = engine.parent().map(|p| p.join("influxd.bolt")) else {
        return HashMap::new();
    };
    // normally well below 1 MB; do not load something absurd
    match std::fs::metadata(&bolt) {
        Ok(m) if m.len() < 512 << 20 => {}
        _ => return HashMap::new(),
    }
    std::fs::read(&bolt)
        .map(|b| names_in_bolt(&b))
        .unwrap_or_default()
}

#[derive(Deserialize)]
struct BoltBucket {
    id: String,
    #[serde(rename = "orgID")]
    org_id: String,
    name: String,
    #[serde(rename = "retentionPeriod")]
    _retention: i64, // tells buckets from other objects with a name
    #[serde(rename = "updatedAt", default)]
    updated: String,
}

fn names_in_bolt(b: &[u8]) -> HashMap<String, String> {
    const START: &[u8] = b"{\"id\":\"";
    // id -> (updated, name)
    let mut best: HashMap<String, (i64, String)> = HashMap::new();
    let mut i = 0;
    while i + START.len() < b.len() {
        // memchr-like jump to the next '{'
        let Some(p) = b[i..].iter().position(|c| *c == b'{') else {
            break;
        };
        i += p;
        if b[i..].starts_with(START) {
            // the object ends where its JSON ends; what follows on the page does not matter
            let next = serde_json::Deserializer::from_slice(&b[i..])
                .into_iter::<BoltBucket>()
                .next();
            if let Some(Ok(v)) = next {
                let updated = chrono::DateTime::parse_from_rfc3339(&v.updated)
                    .map_or(0, |t| t.timestamp_micros());
                let newer = best.get(&v.id).map_or(true, |(u, _)| *u <= updated);
                if newer && v.id.len() == 16 && !v.org_id.is_empty() {
                    best.insert(v.id, (updated, v.name));
                }
            }
        }
        i += 1;
    }
    best.into_iter().map(|(id, (_, name))| (id, name)).collect()
}

/// Oldest point of the bucket via Flux (fallback when the TSM files have no data yet).
pub fn find_oldest(src: &SourceArgs) -> Result<Time> {
    let bucket = src.bucket().ok_or_else(|| {
        anyhow!("START is not set; set it, or BUCKET + INFLUX_URL + INFLUX_TOKEN")
    })?;
    // keep only _time before merging the tables: _value differs in type (float/bool/string)
    // between fields, and Flux refuses to merge such tables ("schema collision").
    let flux = format!(
        r#"from(bucket: "{bucket}") |> range(start: 0) |> first() |> keep(columns: ["_time"]) |> group() |> min(column: "_time")"#
    );
    let body = serde_json::json!({
        "query": flux, "type": "flux",
        "dialect": {"header": true, "annotations": []}
    })
    .to_string();
    let org = src.influx_org().map(str::to_owned);
    let q: Vec<(&str, &str)> = org.as_deref().map(|o| vec![("org", o)]).unwrap_or_default();
    let out = api(
        src,
        "POST",
        "/api/v2/query",
        &q,
        Some(body.as_bytes()),
        "application/csv",
    )?;

    // Flux CSV: header row with a "_time" column, then (at most) one data row.
    let mut rdr = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(true)
        .from_reader(out.as_bytes());
    let idx = rdr
        .headers()?
        .iter()
        .position(|h| h == "_time")
        .ok_or_else(|| anyhow!("bucket seems to be empty"))?;
    let row = rdr
        .records()
        .find_map(|r| r.ok())
        .ok_or_else(|| anyhow!("bucket seems to be empty"))?;
    let oldest = timeutil::parse_time(row.get(idx).unwrap_or_default())?;
    log!(
        "oldest point in bucket (API): {}",
        timeutil::rfc3339_nano(oldest, 0)
    );
    Ok(timeutil::floor_day(oldest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_names_from_bolt() {
        let old = r#"{"id":"6613aae8b26feb5a","orgID":"00000000000000aa","type":"user","name":"old","description":"","retentionPeriod":0,"shardGroupDuration":1,"createdAt":"2022-01-01T00:00:00Z","updatedAt":"2022-01-01T00:00:00.5Z"}"#;
        let new = old
            .replace("\"old\"", "\"vbus {\\\"x\\\"}\"")
            .replace("2022-01-01T00:00:00.5Z", "2023-01-01T00:00:00.25Z");
        let user = r#"{"id":"6613aae8b26feb5b","name":"admin","status":"active"}"#; // no bucket
        let mut b = vec![0u8, 1, 2, b'{', 9];
        for part in [new.as_str(), old, user, "{\"id\":\"trunc"] {
            b.extend_from_slice(b"6613aae8b26feb5a"); // the key right before the value
            b.extend_from_slice(part.as_bytes());
        }
        let n = names_in_bolt(&b);
        assert_eq!(n.len(), 1);
        assert_eq!(n["6613aae8b26feb5a"], "vbus {\"x\"}");
    }
}
