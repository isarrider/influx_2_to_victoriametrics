//! InfluxDB line protocol parser, used by `compare` to read the export files.
//!
//! ```text
//! measurement[,tag=value...] field=value[,field=value...] timestamp
//! ```
//!
//! Escaping rules handled here (as written by `influxd inspect export-lp`):
//!
//! | element          | escaped characters        | example                          |
//! |------------------|---------------------------|----------------------------------|
//! | measurement      | comma, space              | `my\ measurement`                |
//! | tag key / value  | comma, space, equals      | `entity_id=pv\ power,zone=a\,b`  |
//! | field key        | comma, space, equals      |                                  |
//! | string value     | double quote, backslash   | `name="say \"hi\""` (may contain spaces/commas) |
//!
//! Field value types: float `1.5`, integer `5i`, unsigned `5u`, boolean `t/true/f/false`
//! (any case), string `"..."`.

/// A parsed field value.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldValue {
    /// float, integer, unsigned or boolean (1.0 / 0.0) - what VictoriaMetrics stores as-is
    Num(f64),
    /// a string field - VictoriaMetrics stores these as a series with value 0
    Str,
    /// unparsable value - ignored
    Invalid,
}

/// One parsed line.
#[derive(Debug, Clone, PartialEq)]
pub struct Line {
    pub measurement: String,
    /// Tags with non-empty values, in file order.
    pub tags: Vec<(String, String)>,
    pub fields: Vec<(String, FieldValue)>,
    /// Timestamp in nanoseconds.
    pub ts_ns: i64,
}

/// Split `s` on `sep`, honouring backslash escapes (kept in the pieces) and, optionally,
/// double-quoted strings (separators inside quotes do not split).
pub(crate) fn split_unescaped(s: &str, sep: char, respect_quotes: bool) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_q = false;
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        if c == '\\' {
            // keep the escape and the escaped char together; unescape() removes it later
            cur.push(c);
            if let Some(n) = it.next() {
                cur.push(n);
            }
            continue;
        }
        if respect_quotes && c == '"' {
            in_q = !in_q;
        } else if c == sep && !in_q {
            out.push(std::mem::take(&mut cur));
            continue;
        }
        cur.push(c);
    }
    out.push(cur);
    out
}

/// Remove the escape backslash before `,`, space, `=`, `"` and `\`.
pub(crate) fn unescape(s: &str) -> String {
    if !s.contains('\\') {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        if c == '\\' {
            if let Some(&n) = it.peek() {
                if matches!(n, ',' | ' ' | '=' | '"' | '\\') {
                    out.push(n);
                    it.next();
                    continue;
                }
            }
        }
        out.push(c);
    }
    out
}

/// Split at the first unescaped (and, optionally, unquoted) `sep`: `(before, after)`.
/// Everything after the first separator is the value, even if it contains more separators.
pub(crate) fn split_first(s: &str, sep: char, respect_quotes: bool) -> Option<(String, String)> {
    let parts = split_unescaped(s, sep, respect_quotes);
    if parts.len() < 2 {
        return None;
    }
    Some((parts[0].clone(), parts[1..].join(&sep.to_string())))
}

/// Parse a field value.
pub(crate) fn field_value(v: &str) -> FieldValue {
    if v.is_empty() {
        return FieldValue::Invalid;
    }
    if v.starts_with('"') {
        return FieldValue::Str;
    }
    if let Some(num) = v.strip_suffix('i').or_else(|| v.strip_suffix('u')) {
        return num
            .parse::<f64>()
            .map(FieldValue::Num)
            .unwrap_or(FieldValue::Invalid);
    }
    match v.to_ascii_lowercase().as_str() {
        "t" | "true" => FieldValue::Num(1.0),
        "f" | "false" => FieldValue::Num(0.0),
        _ => v
            .parse::<f64>()
            .map(FieldValue::Num)
            .unwrap_or(FieldValue::Invalid),
    }
}

/// Parse one line. `None` if it is not valid line protocol with a timestamp
/// (export-lp always writes one).
pub fn parse_line(line: &str) -> Option<Line> {
    // 1. measurement+tags | fields | timestamp, separated by unescaped, unquoted spaces
    let parts: Vec<String> = split_unescaped(line, ' ', true)
        .into_iter()
        .filter(|p| !p.is_empty())
        .collect();
    if parts.len() < 3 {
        return None;
    }
    let ts_ns: i64 = parts[2].trim().parse().ok()?;

    // 2. measurement and tags
    let sp = split_unescaped(&parts[0], ',', false);
    let measurement = unescape(&sp[0]);
    let mut tags = Vec::with_capacity(sp.len().saturating_sub(1));
    for t in &sp[1..] {
        if let Some((k, v)) = split_first(t, '=', false) {
            let v = unescape(&v);
            if !v.is_empty() {
                tags.push((unescape(&k), v));
            }
        }
    }

    // 3. fields (string values may contain commas, spaces and '=')
    let mut fields = Vec::new();
    for f in split_unescaped(&parts[1], ',', true) {
        if let Some((k, v)) = split_first(&f, '=', true) {
            fields.push((unescape(&k), field_value(&v)));
        }
    }
    Some(Line {
        measurement,
        tags,
        fields,
        ts_ns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use FieldValue::*;

    #[test]
    fn home_assistant_line() {
        let l = parse_line(r#"°C,domain=sensor,entity_id=wz value=21.5,friendly_name_str="Wohn zimmer" 1700000000000000000"#).unwrap();
        assert_eq!(l.measurement, "°C");
        assert_eq!(
            l.tags,
            vec![
                ("domain".into(), "sensor".into()),
                ("entity_id".into(), "wz".into())
            ]
        );
        assert_eq!(
            l.fields,
            vec![
                ("value".into(), Num(21.5)),
                ("friendly_name_str".into(), Str)
            ]
        );
        assert_eq!(l.ts_ns, 1_700_000_000_000_000_000);
    }

    #[test]
    fn escapes_in_measurement_tags_and_strings() {
        let l =
            parse_line(r#"my\ meas,entity_id=pv\ power,zone=a\,b,eq=x\=y s="a, b=c \"q\"",v=1 5"#)
                .unwrap();
        assert_eq!(l.measurement, "my meas");
        assert_eq!(
            l.tags,
            vec![
                ("entity_id".into(), "pv power".into()),
                ("zone".into(), "a,b".into()),
                ("eq".into(), "x=y".into())
            ]
        );
        assert_eq!(l.fields, vec![("s".into(), Str), ("v".into(), Num(1.0))]);
    }

    #[test]
    fn value_types() {
        let l = parse_line("state,e=p on=true,off=F,n=5i,u=7u,f=-1.5e3,bad=xyz 1").unwrap();
        let v: Vec<_> = l.fields.into_iter().map(|(_, v)| v).collect();
        assert_eq!(
            v,
            vec![
                Num(1.0),
                Num(0.0),
                Num(5.0),
                Num(7.0),
                Num(-1500.0),
                Invalid
            ]
        );
    }

    #[test]
    fn empty_tag_values_are_dropped_and_bad_lines_rejected() {
        let l = parse_line("m,a=,b=1 v=1 1").unwrap();
        assert_eq!(l.tags, vec![("b".into(), "1".into())]);
        assert!(parse_line("m v=1").is_none()); // no timestamp
        assert!(parse_line("m v=1 notanumber").is_none());
        assert!(parse_line("").is_none());
    }
}
