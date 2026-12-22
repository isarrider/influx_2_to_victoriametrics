//! Choosing what to import, and other names for it.
//!
//! Everything here is expressed in the names VictoriaMetrics would give the series: that is what
//! the user sees there, and it is the same for InfluxDB 1.x and 2.x. For the line
//! `PV,id=b power=5` that is `PV_power{id="b"}` (the db label is left out, it is set separately).
//!
//! * **Exclude**: a list of names, `*` stands for anything: `*_str`, `sun_*`, `PV_power`.
//! * **Rename**: rules `old => new`.
//!
//!   | old | applies to |
//!   |---|---|
//!   | `PV_power` | all series of this name |
//!   | `PV_power{id="b"}` | exactly this series; goes before a rule for the name |
//!
//!   | new | result |
//!   |---|---|
//!   | `W_value` | this name, the labels stay |
//!   | `W_value{entity_id="meter_b"}` | this name and exactly these labels |
//!   | `W_value{entity_id="meter_$id"}` | `$id` is the old value of the label `id` (also possible in the name) |
//!
//! The import and the check use the same decision ([`Mapping::decide`]), but carry it out in
//! different ways: the import rewrites the line that is sent, the check computes the series it
//! expects from the original line of InfluxDB's exporter. If the rewriting (escaping, for example)
//! went wrong, the check would find the series missing.
//!
//! How a free name is sent: VictoriaMetrics builds names as `measurement_field`. With an empty
//! measurement it takes the field alone, so `,entity_id=meter_b W_value=5` becomes
//! `W_value{entity_id="meter_b"}`, whatever its naming flags are.

use std::collections::{BTreeMap, HashMap};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::cli::CompareArgs;
use crate::compare::{metric_name, series_key, split_single_field};
use crate::lineproto;
use crate::native::Metric;

type Labels = Vec<(String, String)>;

/// The user's settings, as stored in state.json.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Rules {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude: Vec<String>,
    /// (old, new)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rename: Vec<(String, String)>,
}

impl Rules {
    pub fn is_empty(&self) -> bool {
        self.exclude.is_empty() && self.rename.is_empty()
    }

    /// From EXCLUDE (separated by commas or lines) and RENAME (`old => new`, separated by `;` or
    /// lines).
    pub fn parse(exclude: &str, rename: &str) -> Result<Rules> {
        let mut r = Rules::default();
        let parts = |s: &str, sep: char| -> Vec<String> {
            split_outside_quotes(s, sep)
                .iter()
                .flat_map(|p| p.lines().map(|l| l.trim().to_owned()).collect::<Vec<_>>())
                .filter(|p| !p.is_empty())
                .collect()
        };
        r.exclude = parts(exclude, ',');
        for rule in parts(rename, ';') {
            let Some((a, b)) = rule.split_once("=>") else {
                bail!("RENAME: '{rule}' is not of the form 'old => new'");
            };
            r.rename.push((a.trim().to_owned(), b.trim().to_owned()));
        }
        Ok(r)
    }
}

/// Split at `sep`, but not inside `"…"`.
fn split_outside_quotes(s: &str, sep: char) -> Vec<String> {
    let mut out = vec![String::new()];
    let (mut quoted, mut escaped) = (false, false);
    for c in s.chars() {
        if c == sep && !quoted {
            out.push(String::new());
            continue;
        }
        quoted ^= c == '"' && !escaped;
        escaped = c == '\\' && !escaped;
        out.last_mut().unwrap().push(c);
    }
    out
}

/// `name` or `name{a="b",c="d"}`; `None` for the labels if there are no braces.
fn parse_series(s: &str) -> Result<(String, Option<Labels>)> {
    let s = s.trim();
    if s.chars().any(|c| c == '\n' || c == '\r') {
        bail!("'{s}': line breaks are not possible in a name");
    }
    let Some(i) = s.find('{') else {
        if s.is_empty() {
            bail!("a name is missing");
        }
        return Ok((s.to_owned(), None));
    };
    let name = s[..i].trim();
    let Some(inner) = s[i + 1..].strip_suffix('}') else {
        bail!("'{s}': the closing }} is missing");
    };
    if name.is_empty() {
        bail!("'{s}': the name before {{ is missing");
    }
    let mut labels = Labels::new();
    for part in split_outside_quotes(inner, ',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let bad = || format!("'{s}': '{part}' is not of the form label=\"value\"");
        let (k, v) = part.split_once('=').with_context(bad)?;
        let (k, v) = (k.trim(), v.trim());
        let v = v
            .strip_prefix('"')
            .and_then(|v| v.strip_suffix('"'))
            .with_context(bad)?;
        if k.is_empty() || k == "__name__" {
            bail!("'{s}': '{k}' is not possible as a label here");
        }
        if labels.iter().any(|(o, _)| o == k) {
            bail!("'{s}': the label '{k}' is there twice");
        }
        labels.push((k.to_owned(), unescape(v)));
    }
    Ok((name.to_owned(), Some(labels)))
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut it = s.chars();
    while let Some(c) = it.next() {
        match c {
            '\\' => out.extend(it.next()),
            c => out.push(c),
        }
    }
    out
}

/// Replace `$label` by the old value of that label (nothing if the series does not have it).
fn fill(template: &str, old: &[(String, String)]) -> String {
    let mut out = String::new();
    let mut rest = template;
    while let Some(i) = rest.find('$') {
        out.push_str(&rest[..i]);
        rest = &rest[i + 1..];
        let end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        if end == 0 || rest.starts_with(|c: char| c.is_ascii_digit()) {
            out.push('$'); // `$` alone or `$5` is just that
            continue;
        }
        let key = &rest[..end];
        if let Some((_, v)) = old.iter().find(|(k, _)| k == key) {
            out.push_str(v);
        }
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

/// `*` stands for any number of characters.
fn matches(pattern: &str, name: &str) -> bool {
    let mut parts = pattern.split('*');
    let first = parts.next().unwrap_or("");
    let Some(mut rest) = name.strip_prefix(first) else {
        return false;
    };
    let parts: Vec<&str> = parts.collect();
    let Some((last, middle)) = parts.split_last() else {
        return rest.is_empty(); // no * at all
    };
    for p in middle {
        match rest.find(p) {
            Some(i) => rest = &rest[i + p.len()..],
            None => return false,
        }
    }
    rest.len() >= last.len() && rest.ends_with(last)
}

/// What to do with a series.
#[derive(Debug, Clone, PartialEq)]
pub enum Decision {
    /// as it is
    Keep,
    Exclude,
    /// this name and these labels
    As(String, Labels),
}

/// The rules, ready to use.
#[derive(Debug, Clone)]
pub struct Mapping {
    pub rules: Rules,
    /// new name and labels by old name, and by old series key
    names: HashMap<String, (String, Option<Labels>)>,
    series: HashMap<String, (String, Option<Labels>)>,
}

impl Mapping {
    pub fn new(rules: Rules) -> Result<Mapping> {
        let (mut names, mut series) = (HashMap::new(), HashMap::new());
        for (old, new) in &rules.rename {
            let (name, labels) = parse_series(old).context("rename, old name")?;
            let to = parse_series(new).context("rename, new name")?;
            let twice = match labels {
                None => names.insert(name, to),
                Some(mut l) => {
                    l.retain(|(_, v)| !v.is_empty());
                    series.insert(series_key(&name, &mut l), to)
                }
            };
            if twice.is_some() {
                bail!("rename: there are two rules for '{old}'");
            }
        }
        Ok(Mapping {
            rules,
            names,
            series,
        })
    }

    /// `name`, `labels`: as VictoriaMetrics would store the series, without the db label.
    pub fn decide(&self, name: &str, labels: &[(String, String)]) -> Decision {
        if self.rules.exclude.iter().any(|p| matches(p, name)) {
            return Decision::Exclude;
        }
        let mut to = None;
        if !self.series.is_empty() {
            to = self.series.get(&series_key(name, &mut labels.to_vec()));
        }
        let Some((new, wanted)) = to.or_else(|| self.names.get(name)) else {
            return Decision::Keep;
        };
        let new_labels = match wanted {
            None => labels.to_vec(),
            Some(w) => w
                .iter()
                .map(|(k, v)| (k.clone(), fill(v, labels)))
                // a label without a value does not exist in VictoriaMetrics
                .filter(|(_, v)| !v.is_empty())
                .collect(),
        };
        Decision::As(fill(new, labels), new_labels)
    }

    /// The decision for a series and field as they are in the files (escaped, `m,a=b` and `f`).
    pub fn of_key(&self, cmp: &CompareArgs, series: &[u8], field: &[u8]) -> Decision {
        let mut line = Vec::with_capacity(series.len() + field.len() + 8);
        crate::tsmdec::write_line(
            &mut line,
            series,
            field,
            &crate::tsmdec::Value::Bool(true),
            0,
        );
        match lineproto::parse_line(&String::from_utf8_lossy(&line)) {
            Some(p) if p.fields.len() == 1 => {
                let name = metric_name(cmp, &p.measurement, &p.fields[0].0, 1);
                self.decide(&name, &p.tags)
            }
            _ => Decision::Keep,
        }
    }
}

/// Rewrites the lines of the import. They come in runs of the same series and field, so the
/// result for the previous one is kept.
pub struct Rewriter<'a> {
    map: &'a Mapping,
    cmp: &'a CompareArgs,
    /// start of the previous line, up to and including the `=` of its field, and what replaces it
    last: Option<(Vec<u8>, Replace)>,
    out: Vec<u8>,
}

enum Replace {
    Nothing,
    Drop,
    With(Vec<u8>),
}

impl<'a> Rewriter<'a> {
    pub fn new(map: &'a Mapping, cmp: &'a CompareArgs) -> Self {
        Rewriter {
            map,
            cmp,
            last: None,
            out: Vec::new(),
        }
    }

    /// The line to send, or `None` if it is excluded. The decoder writes one field per line.
    pub fn line<'l>(&'l mut self, l: &'l [u8]) -> Result<Option<&'l [u8]>> {
        let known = self.last.as_ref().is_some_and(|(p, _)| {
            l.starts_with(p) && split_single_field(l.trim_ascii_end()).is_some_and(|s| s.0 == p)
        });
        if !known {
            let Some((prefix, _, _)) = split_single_field(l.trim_ascii_end()) else {
                bail!(
                    "cannot rename: unexpected line '{}'",
                    String::from_utf8_lossy(l).trim()
                );
            };
            let r = self.replace(prefix)?;
            self.last = Some((prefix.to_vec(), r));
        }
        let (prefix, r) = self.last.as_ref().unwrap();
        Ok(match r {
            Replace::Nothing => Some(l),
            Replace::Drop => None,
            Replace::With(new) => {
                self.out.clear();
                self.out.extend_from_slice(new);
                self.out.extend_from_slice(&l[prefix.len()..]);
                Some(&self.out)
            }
        })
    }

    fn replace(&self, prefix: &[u8]) -> Result<Replace> {
        let mut line = String::from_utf8_lossy(prefix).into_owned();
        line.push_str("t 0");
        let p = lineproto::parse_line(&line)
            .filter(|p| p.fields.len() == 1)
            .with_context(|| format!("cannot rename: unexpected series '{line}'"))?;
        let name = metric_name(self.cmp, &p.measurement, &p.fields[0].0, 1);
        Ok(match self.map.decide(&name, &p.tags) {
            Decision::Keep => Replace::Nothing,
            Decision::Exclude => Replace::Drop,
            Decision::As(name, labels) => {
                let mut b = Vec::new();
                for (k, v) in &labels {
                    b.push(b',');
                    escape(k, &mut b);
                    b.push(b'=');
                    escape(v, &mut b);
                }
                b.push(b' ');
                escape(&name, &mut b);
                b.push(b'=');
                Replace::With(b)
            }
        })
    }
}

/// Tag keys, tag values and field keys: comma, equals sign and space; a backslash as well, or it
/// would escape what follows.
fn escape(s: &str, out: &mut Vec<u8>) {
    for &c in s.as_bytes() {
        if matches!(c, b',' | b'=' | b' ' | b'\\') {
            out.push(b'\\');
        }
        out.push(c);
    }
}

/// Old series that get the same new name and labels: allowed (a replaced device, say), but where
/// they overlap in time, their points are mixed. New series -> old ones.
pub fn merged(map: &Mapping, metrics: &[Metric]) -> BTreeMap<String, Vec<String>> {
    let mut by_new: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for m in metrics {
        for tags in &m.series {
            let old = series_key(&m.name, &mut tags.clone());
            let new = match map.decide(&m.name, tags) {
                Decision::Exclude => continue,
                Decision::Keep => old.clone(),
                Decision::As(n, mut l) => series_key(&n, &mut l),
            };
            by_new.entry(new).or_default().push(old);
        }
    }
    by_new.retain(|_, v| v.len() > 1);
    by_new
}

/// One line for the log and the page.
pub fn describe(r: &Rules) -> BTreeMap<&'static str, String> {
    let mut m = BTreeMap::new();
    if !r.exclude.is_empty() {
        m.insert("excluded", r.exclude.join(", "));
    }
    if !r.rename.is_empty() {
        let v: Vec<String> = r
            .rename
            .iter()
            .map(|(a, b)| format!("{a} => {b}"))
            .collect();
        m.insert("renamed", v.join("; "));
    }
    m
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct T {
        #[command(flatten)]
        c: CompareArgs,
    }

    fn l(v: &[(&str, &str)]) -> Labels {
        v.iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect()
    }
    fn map(exclude: &str, rename: &str) -> Mapping {
        Mapping::new(Rules::parse(exclude, rename).unwrap()).unwrap()
    }

    #[test]
    fn patterns() {
        for (p, n, want) in [
            ("a_b", "a_b", true),
            ("a_b", "a_bc", false),
            ("*_str", "°C_friendly_name_str", true),
            ("*_str", "°C_string", false),
            ("sun_*", "sun_", true),
            ("a*b*c", "a1b2c", true),
            ("a*b*c", "a1c2b", false),
            ("a*a", "a", false),
            ("*", "x", true),
        ] {
            assert_eq!(matches(p, n), want, "{p} {n}");
        }
    }

    #[test]
    fn rules_from_text() {
        let r = Rules::parse(
            "a_b, *_str\nx",
            r#"PV_p => W_v{e="a;b"} ; PV_q{id="1"} => c
               d => e"#,
        )
        .unwrap();
        assert_eq!(r.exclude, ["a_b", "*_str", "x"]);
        assert_eq!(r.rename.len(), 3);
        assert_eq!(r.rename[0].1, r#"W_v{e="a;b"}"#);
        assert!(Rules::parse("", "a -> b").is_err());
        let bad = |s: &str| Mapping::new(Rules::parse("", s).unwrap()).is_err();
        for s in [
            "a => ",
            "a => {x=\"1\"}",
            "a => b{x=1}",
            "a => b{x=\"1\"",
            "a => b; a => c",
            "a => b{x=\"1\",x=\"2\"}",
        ] {
            assert!(bad(s), "{s}");
        }
    }

    #[test]
    fn decisions() {
        let m = map(
            "PV_debug",
            r#"PV_p => W_value{entity_id="meter_$id",area=""}; PV_p{id="b"} => B; PV_t => temp_$room; PV_x{a="1",b="2"} => y{k="$$1 $nope!"}"#,
        );
        let id = |v| l(&[("id", v)]);
        assert_eq!(m.decide("PV_debug", &[]), Decision::Exclude);
        assert_eq!(m.decide("PV_other", &id("a")), Decision::Keep);
        assert_eq!(
            m.decide("PV_p", &id("a")),
            Decision::As("W_value".into(), l(&[("entity_id", "meter_a")]))
        );
        // the rule for one series goes first; without braces the labels stay
        assert_eq!(
            m.decide("PV_p", &id("b")),
            Decision::As("B".into(), id("b"))
        );
        assert_eq!(
            m.decide("PV_t", &l(&[("room", "attic")])),
            Decision::As("temp_attic".into(), l(&[("room", "attic")]))
        );
        // the order of the labels does not matter; $ without a label is a dollar sign
        assert_eq!(
            m.decide("PV_x", &l(&[("b", "2"), ("a", "1")])),
            Decision::As("y".into(), l(&[("k", "$$1 !")]))
        );
    }

    #[test]
    fn series_that_become_one() {
        let metric = |name: &str, ids: &[&str]| Metric {
            name: name.into(),
            measurement: String::new(),
            field: String::new(),
            text: false,
            bytes: 0,
            series: ids.iter().map(|i| l(&[("id", i)])).collect(),
        };
        let ms = [metric("a", &["1", "2"]), metric("b", &["1"])];
        assert!(merged(&map("", "a => c"), &ms).is_empty());
        let m = merged(&map("", "a => c{x=\"y\"}"), &ms);
        assert_eq!(m["c{x=\"y\"}"], ["a{id=\"1\"}", "a{id=\"2\"}"]);
        assert_eq!(merged(&map("", "a => b"), &ms).len(), 1);
        assert!(merged(&map("b", "a => b"), &ms).is_empty());
    }

    #[test]
    fn rewritten_lines_say_what_was_decided() {
        let c = T::parse_from(["t"]).c;
        let m = map(
            "PV_debug",
            r#"PV_p => °C out=side,1{e="a b,c=d\\e $id"}; PV_q => q"#,
        );
        let mut r = Rewriter::new(&m, &c);
        let mut line = |s: &str| {
            r.line(s.as_bytes())
                .unwrap()
                .map(|l| String::from_utf8(l.to_vec()).unwrap())
        };
        assert_eq!(line("PV,id=b debug=1 5\n"), None);
        assert_eq!(line("PV,id=b debug=2 6\n"), None);
        assert_eq!(
            line("PV,id=b other=2i 6\n").unwrap(),
            "PV,id=b other=2i 6\n"
        );
        assert_eq!(line("PV q=t 6\n").unwrap(), " q=t 6\n");
        for v in ["1.5", "2i", "\"text, with = and space\""] {
            let out = line(&format!("PV,id=x\\ y p={v} 7\n")).unwrap();
            assert!(out.ends_with(&format!("={v} 7\n")), "{out}");
            let p = lineproto::parse_line(&format!("m{out}")).unwrap();
            assert_eq!(p.fields[0].0, "°C out=side,1");
            assert_eq!(p.tags, l(&[("e", r"a b,c=d\e x y")]));
        }
        // a longer field name that starts like the previous one is not the same field
        assert_eq!(line("PV q2=1 6\n").unwrap(), "PV q2=1 6\n");
    }
}
