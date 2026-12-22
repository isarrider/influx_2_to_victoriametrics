//! Decoders for the compressed blocks inside InfluxDB TSM files, and line-protocol formatting
//! that matches `influxd inspect export-lp` byte for byte.
//!
//! A TSM data block (pointed to by an index entry) is:
//!
//! ```text
//!   CRC32 (4 B, IEEE, over the rest) | type (1 B) | uvarint len(ts) | timestamps (len B) | values
//! ```
//!
//! | block type | value encoding                                    | header nibble (byte 0 >> 4)      |
//! |------------|---------------------------------------------------|----------------------------------|
//! | 0 float    | Gorilla XOR bit stream, ends with a special NaN   | 1 = gorilla                      |
//! | 1 integer  | zigzag deltas: raw / simple8b / run-length         | 0 raw, 1 simple8b, 2 RLE         |
//! | 2 boolean  | uvarint count + bit-packed, MSB first             | 1 = bit-packed                   |
//! | 3 string   | snappy block of (uvarint length + bytes)*         | 1 = snappy                       |
//! | 4 unsigned | like integer (the encoder casts to int64)         | as integer                       |
//!
//! Timestamps: header nibble 0 = raw deltas, 1 = simple8b deltas, 2 = run-length; the low
//! nibble is log10 of a divisor that the (non-raw) deltas were divided by.
//!
//! These formats are InfluxDB's (tsdb/engine/tsm1, pkg/encoding/simple8b). Every decoder is
//! checked in CI against `influxd inspect export-lp` on real files (tests/integration.sh).

use anyhow::{bail, ensure, Context, Result};

/// One decoded value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Float(f64),
    Int(i64),
    Uint(u64),
    Bool(bool),
    Str(Vec<u8>),
}

// =============================================================================================
// small helpers
// =============================================================================================

/// Unsigned LEB128 varint (Go's binary.Uvarint). Returns (value, bytes used).
pub fn uvarint(b: &[u8]) -> Result<(u64, usize)> {
    let mut x = 0u64;
    let mut s = 0u32;
    for (i, &byte) in b.iter().enumerate().take(10) {
        if byte < 0x80 {
            ensure!(!(i == 9 && byte > 1), "uvarint overflows u64");
            return Ok((x | (byte as u64) << s, i + 1));
        }
        x |= ((byte & 0x7f) as u64) << s;
        s += 7;
    }
    bail!("uvarint truncated or too long")
}

fn be_u64(b: &[u8], at: usize) -> Result<u64> {
    let s = b.get(at..at + 8).context("block truncated (u64)")?;
    Ok(u64::from_be_bytes(s.try_into().unwrap()))
}

/// Zigzag decoding: 0,1,2,3,4 -> 0,-1,1,-2,2
fn zigzag(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

// =============================================================================================
// simple8b - up to 240 small integers packed into one 64-bit word
// =============================================================================================

/// selector -> (values per word, bits per value); selectors 0 and 1 are runs of the value 1.
const SIMPLE8B: [(usize, u32); 16] = [
    (240, 0),
    (120, 0),
    (60, 1),
    (30, 2),
    (20, 3),
    (15, 4),
    (12, 5),
    (10, 6),
    (8, 7),
    (7, 8),
    (6, 10),
    (5, 12),
    (4, 15),
    (3, 20),
    (2, 30),
    (1, 60),
];

/// Decode big-endian simple8b words, appending to `out`.
fn simple8b(words: &[u8], out: &mut Vec<u64>) -> Result<()> {
    ensure!(
        words.len() % 8 == 0,
        "simple8b data is not a multiple of 8 bytes"
    );
    for w in words.chunks_exact(8) {
        let w = u64::from_be_bytes(w.try_into().unwrap());
        let sel = (w >> 60) as usize;
        let (n, bits) = SIMPLE8B[sel];
        if bits == 0 {
            out.extend(std::iter::repeat(1).take(n));
        } else {
            let mask = (1u64 << bits) - 1;
            // values are packed starting at the least significant bits
            out.extend((0..n).map(|i| (w >> (i as u32 * bits)) & mask));
        }
    }
    Ok(())
}

// =============================================================================================
// timestamps
// =============================================================================================

/// Decode a timestamp block into `out` (nanoseconds).
pub fn timestamps(b: &[u8], out: &mut Vec<i64>) -> Result<()> {
    out.clear();
    if b.is_empty() {
        return Ok(());
    }
    let enc = b[0] >> 4;
    let div = 10u64
        .checked_pow((b[0] & 0x0f) as u32)
        .context("bad timestamp divisor")?;
    match enc {
        // raw: every value is a delta to the previous one (the first is absolute), no divisor
        0 => {
            let data = &b[1..];
            ensure!(
                data.len() % 8 == 0,
                "raw timestamps not a multiple of 8 bytes"
            );
            let mut prev = 0u64;
            for (i, c) in data.chunks_exact(8).enumerate() {
                let d = u64::from_be_bytes(c.try_into().unwrap());
                prev = if i == 0 { d } else { prev.wrapping_add(d) };
                out.push(prev as i64);
            }
        }
        // simple8b: first value absolute (8 B), then deltas / div
        1 => {
            let first = be_u64(b, 1)?;
            let mut deltas = Vec::new();
            simple8b(&b[9..], &mut deltas)?;
            let mut prev = first;
            out.push(prev as i64);
            for d in deltas {
                prev = prev.wrapping_add(d.wrapping_mul(div));
                out.push(prev as i64);
            }
        }
        // run-length: first (8 B), uvarint delta / div, uvarint count (incl. the first)
        2 => {
            let first = be_u64(b, 1)?;
            let (delta, n1) = uvarint(&b[9..])?;
            let (count, _) = uvarint(&b[9 + n1..])?;
            let delta = delta.wrapping_mul(div);
            let mut v = first;
            for i in 0..count {
                if i > 0 {
                    v = v.wrapping_add(delta);
                }
                out.push(v as i64);
            }
        }
        e => bail!("unknown timestamp encoding {e}"),
    }
    Ok(())
}

// =============================================================================================
// integers / unsigned
// =============================================================================================

/// Decode an integer block (zigzag deltas, cumulative) into `out`.
fn integers(b: &[u8], out: &mut Vec<i64>) -> Result<()> {
    out.clear();
    if b.is_empty() {
        return Ok(());
    }
    let mut zz: Vec<u64> = Vec::new();
    match b[0] >> 4 {
        // raw: 8-byte zigzag deltas
        0 => {
            let data = &b[1..];
            ensure!(
                data.len() % 8 == 0,
                "raw integers not a multiple of 8 bytes"
            );
            zz.extend(
                data.chunks_exact(8)
                    .map(|c| u64::from_be_bytes(c.try_into().unwrap())),
            );
        }
        // simple8b: first zigzag value (8 B), then simple8b zigzag deltas
        1 => {
            zz.push(be_u64(b, 1)?);
            simple8b(&b[9..], &mut zz)?;
        }
        // run-length: first zigzag value (8 B), uvarint zigzag delta, uvarint repeat count
        2 => {
            let first = zigzag(be_u64(b, 1)?);
            let (delta, n1) = uvarint(&b[9..])?;
            let (count, _) = uvarint(&b[9 + n1..])?;
            let delta = zigzag(delta);
            let mut v = first;
            out.push(v);
            for _ in 0..count {
                v = v.wrapping_add(delta);
                out.push(v);
            }
            return Ok(());
        }
        e => bail!("unknown integer encoding {e}"),
    }
    let mut prev = 0i64;
    for v in zz {
        prev = prev.wrapping_add(zigzag(v));
        out.push(prev);
    }
    Ok(())
}

// =============================================================================================
// floats (Gorilla)
// =============================================================================================

/// Special NaN that terminates a float stream.
const FLOAT_END: u64 = 0x7FF8_0000_0000_0001;

/// MSB-first bit reader.
struct Bits<'a> {
    data: &'a [u8],
    pos: usize, // in bits
}

impl<'a> Bits<'a> {
    fn new(data: &'a [u8]) -> Self {
        Bits { data, pos: 0 }
    }
    fn bit(&mut self) -> Result<bool> {
        let byte = *self
            .data
            .get(self.pos / 8)
            .context("float stream truncated")?;
        let v = byte & (0x80 >> (self.pos % 8)) != 0;
        self.pos += 1;
        Ok(v)
    }
    fn bits(&mut self, n: u32) -> Result<u64> {
        let mut v = 0u64;
        let mut need = n;
        while need > 0 {
            let byte = *self
                .data
                .get(self.pos / 8)
                .context("float stream truncated")?;
            let off = (self.pos % 8) as u32;
            let avail = 8 - off;
            let take = avail.min(need);
            let chunk = ((byte as u64) >> (avail - take)) & ((1u64 << take) - 1);
            v = if take == 64 {
                chunk
            } else {
                (v << take) | chunk
            };
            self.pos += take as usize;
            need -= take;
        }
        Ok(v)
    }
}

/// Decode a Gorilla-compressed float block into `out`.
fn floats(b: &[u8], out: &mut Vec<f64>) -> Result<()> {
    out.clear();
    if b.is_empty() {
        return Ok(());
    }
    ensure!(b[0] >> 4 == 1, "unknown float encoding {}", b[0] >> 4);
    let mut r = Bits::new(&b[1..]);
    // first value: 64 raw bits
    let mut val = r.bits(64)?;
    if val == FLOAT_END {
        return Ok(());
    }
    out.push(f64::from_bits(val));
    let (mut leading, mut trailing) = (0u32, 0u32);
    loop {
        // control bit 0: same value as before
        if !r.bit()? {
            out.push(f64::from_bits(val));
            continue;
        }
        // control bits 11: new leading/trailing zero counts follow; 10: reuse the previous ones
        if r.bit()? {
            leading = r.bits(5)? as u32;
            let mut sig = r.bits(6)? as u32;
            if sig == 0 {
                sig = 64; // 6 bits cannot hold 64; the encoder writes 0 for it
            }
            ensure!(leading + sig <= 64, "corrupt float stream");
            trailing = 64 - leading - sig;
        }
        let sig = 64 - leading - trailing;
        let xor = r.bits(sig)?;
        val ^= if trailing >= 64 { 0 } else { xor << trailing };
        if val == FLOAT_END {
            return Ok(());
        }
        out.push(f64::from_bits(val));
    }
}

/// Gorilla encoder, mirrors InfluxDB's FloatEncoder (incl. the NaN that ends the stream).
pub struct FloatEncoder {
    out: Vec<u8>,
    /// bits written
    n: usize,
    prev: Option<u64>,
    /// leading and trailing zeros of the current window
    window: Option<(u32, u32)>,
}

impl FloatEncoder {
    pub fn new() -> Self {
        FloatEncoder {
            out: vec![1 << 4],
            n: 8,
            prev: None,
            window: None,
        }
    }

    /// The lowest `bits` bits of `v`, most significant first.
    fn put(&mut self, v: u64, bits: u32) {
        for i in (0..bits).rev() {
            if self.n % 8 == 0 {
                self.out.push(0);
            }
            if (v >> i) & 1 == 1 {
                *self.out.last_mut().unwrap() |= 0x80 >> (self.n % 8);
            }
            self.n += 1;
        }
    }

    pub fn push(&mut self, v: f64) {
        self.push_bits(v.to_bits());
    }

    fn push_bits(&mut self, v: u64) {
        let Some(prev) = self.prev.replace(v) else {
            return self.put(v, 64);
        };
        let x = v ^ prev;
        if x == 0 {
            return self.put(0, 1);
        }
        self.put(1, 1);
        let (l, t) = (x.leading_zeros().min(31), x.trailing_zeros());
        match self.window {
            Some((pl, pt)) if l >= pl && t >= pt => {
                self.put(0, 1);
                self.put(x >> pt, 64 - pl - pt);
            }
            _ => {
                self.window = Some((l, t));
                self.put(1, 1);
                self.put(l as u64, 5);
                let sig = 64 - l - t;
                self.put(if sig == 64 { 0 } else { sig as u64 }, 6);
                self.put(x >> t, sig);
            }
        }
    }

    pub fn finish(mut self) -> Vec<u8> {
        self.push_bits(FLOAT_END);
        self.out
    }
}

/// Append a Go uvarint.
pub fn put_uvarint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8 & 0x7f) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

// =============================================================================================
// booleans and strings
// =============================================================================================

fn booleans(b: &[u8], out: &mut Vec<bool>) -> Result<()> {
    out.clear();
    if b.is_empty() {
        return Ok(());
    }
    ensure!(b[0] >> 4 == 1, "unknown boolean encoding {}", b[0] >> 4);
    let (n, k) = uvarint(&b[1..])?;
    let bits = &b[1 + k..];
    ensure!(bits.len() as u64 * 8 >= n, "boolean block truncated");
    out.extend((0..n as usize).map(|i| bits[i / 8] & (0x80 >> (i % 8)) != 0));
    Ok(())
}

fn strings(b: &[u8], out: &mut Vec<Vec<u8>>) -> Result<()> {
    out.clear();
    if b.is_empty() {
        return Ok(());
    }
    ensure!(b[0] >> 4 == 1, "unknown string encoding {}", b[0] >> 4);
    let raw = snap::raw::Decoder::new()
        .decompress_vec(&b[1..])
        .context("snappy")?;
    let mut i = 0;
    while i < raw.len() {
        let (len, k) = uvarint(&raw[i..])?;
        i += k;
        let s = raw
            .get(i..i + len as usize)
            .context("string block truncated")?;
        out.push(s.to_vec());
        i += len as usize;
    }
    Ok(())
}

// =============================================================================================
// whole block
// =============================================================================================

/// Reusable buffers for block decoding (avoids allocations per block).
#[derive(Default)]
pub struct BlockDecoder {
    ts: Vec<i64>,
    f: Vec<f64>,
    i: Vec<i64>,
    b: Vec<bool>,
    s: Vec<Vec<u8>>,
}

impl BlockDecoder {
    /// Decode one block (including its 4-byte CRC prefix) and call `f(ts, value)` per point.
    pub fn decode(
        &mut self,
        block: &[u8],
        mut f: impl FnMut(i64, Value) -> Result<()>,
    ) -> Result<()> {
        ensure!(block.len() >= 5, "block too short");
        let crc = u32::from_be_bytes(block[..4].try_into().unwrap());
        let data = &block[4..];
        ensure!(crc32fast::hash(data) == crc, "block checksum mismatch");
        let typ = data[0];
        let (tlen, k) = uvarint(&data[1..])?;
        let tstart = 1 + k;
        let tend = tstart + tlen as usize;
        let tsb = data
            .get(tstart..tend)
            .context("block truncated (timestamps)")?;
        let vb = &data[tend..];
        timestamps(tsb, &mut self.ts)?;
        let n = self.ts.len();
        macro_rules! emit {
            ($vals:expr, $wrap:expr) => {{
                ensure!(
                    $vals.len() == n,
                    "block has {} timestamps but {} values",
                    n,
                    $vals.len()
                );
                for (t, v) in self.ts.iter().zip($vals.iter()) {
                    f(*t, $wrap(v))?;
                }
            }};
        }
        match typ {
            0 => {
                floats(vb, &mut self.f)?;
                emit!(self.f, |v: &f64| Value::Float(*v))
            }
            1 => {
                integers(vb, &mut self.i)?;
                emit!(self.i, |v: &i64| Value::Int(*v))
            }
            2 => {
                booleans(vb, &mut self.b)?;
                emit!(self.b, |v: &bool| Value::Bool(*v))
            }
            3 => {
                strings(vb, &mut self.s)?;
                emit!(self.s, |v: &Vec<u8>| Value::Str(v.clone()))
            }
            4 => {
                integers(vb, &mut self.i)?;
                emit!(self.i, |v: &i64| Value::Uint(*v as u64))
            }
            t => bail!("unknown block type {t}"),
        }
        Ok(())
    }
}

// =============================================================================================
// line protocol output (identical to `influxd inspect export-lp`)
// =============================================================================================

/// Split a TSM key `<series key>#!~#<field>` at the first separator
/// (Go: tsm1.SeriesAndFieldFromCompositeKey).
pub fn split_key(key: &[u8]) -> (&[u8], &[u8]) {
    const SEP: &[u8] = b"#!~#";
    match key.windows(SEP.len()).position(|w| w == SEP) {
        Some(i) => (&key[..i], &key[i + SEP.len()..]),
        None => (key, &[]),
    }
}

/// Escape a field key like Go's escape.Bytes: `,` `"` space `=`.
pub fn escape_field(field: &[u8], out: &mut Vec<u8>) {
    for &c in field {
        if matches!(c, b',' | b'"' | b' ' | b'=') {
            out.push(b'\\');
        }
        out.push(c);
    }
}

/// Go's strconv.FormatFloat(v, 'g', -1, 64): shortest representation, exponent form when the
/// decimal exponent is < -4 or >= 6 (e.g. `21.5`, `100`, `1e+06`, `1.5e-07`).
pub fn go_float(v: f64) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 {
            "+Inf".into()
        } else {
            "-Inf".into()
        };
    }
    if v == 0.0 {
        return if v.is_sign_negative() {
            "-0".into()
        } else {
            "0".into()
        };
    }
    let sign = if v < 0.0 { "-" } else { "" };
    // Rust's {:e} gives the shortest round-trip digits, e.g. "1.234567e6", "1e-7"
    let e = format!("{:e}", v.abs());
    let (mant, exp) = e.split_once('e').unwrap();
    let exp: i32 = exp.parse().unwrap();
    let digits: String = mant.chars().filter(|c| *c != '.').collect();
    let nd = digits.len() as i32;
    if !(-4..6).contains(&exp) {
        let mut m = digits[..1].to_string();
        if nd > 1 {
            m.push('.');
            m.push_str(&digits[1..]);
        }
        let (es, ea) = if exp < 0 { ('-', -exp) } else { ('+', exp) };
        return format!("{sign}{m}e{es}{ea:02}");
    }
    let dp = exp + 1; // digits before the decimal point
    let body = if dp <= 0 {
        format!("0.{}{}", "0".repeat((-dp) as usize), digits)
    } else if dp >= nd {
        format!("{}{}", digits, "0".repeat((dp - nd) as usize))
    } else {
        format!("{}.{}", &digits[..dp as usize], &digits[dp as usize..])
    };
    format!("{sign}{body}")
}

/// Append one line `<series key> <field>=<value> <ts>\n` exactly like export-lp.
pub fn write_line(out: &mut Vec<u8>, series: &[u8], field: &[u8], v: &Value, ts: i64) {
    out.extend_from_slice(series);
    out.push(b' ');
    escape_field(field, out);
    out.push(b'=');
    match v {
        Value::Float(f) => out.extend_from_slice(go_float(*f).as_bytes()),
        Value::Int(i) => {
            out.extend_from_slice(i.to_string().as_bytes());
            out.push(b'i');
        }
        Value::Uint(u) => {
            out.extend_from_slice(u.to_string().as_bytes());
            out.push(b'u');
        }
        Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Str(s) => {
            // Go models.EscapeStringField: backslash and double quote
            out.push(b'"');
            for &c in s {
                if c == b'\\' || c == b'"' {
                    out.push(b'\\');
                }
                out.push(c);
            }
            out.push(b'"');
        }
    }
    out.push(b' ');
    out.extend_from_slice(ts.to_string().as_bytes());
    out.push(b'\n');
}

// =============================================================================================
// tests (encoders below mirror InfluxDB's, to build test blocks)
// =============================================================================================

#[cfg(test)]
pub mod tests {
    use super::*;

    fn zz(v: i64) -> u64 {
        ((v << 1) ^ (v >> 63)) as u64
    }

    /// Pack values into one simple8b word with the given selector.
    fn s8b_word(sel: usize, vals: &[u64]) -> [u8; 8] {
        let (_, bits) = SIMPLE8B[sel];
        let mut w = (sel as u64) << 60;
        for (i, v) in vals.iter().enumerate() {
            w |= v << (i as u32 * bits);
        }
        w.to_be_bytes()
    }

    #[test]
    fn uvarints() {
        for v in [0u64, 1, 127, 128, 300, u64::MAX] {
            let mut b = Vec::new();
            put_uvarint(&mut b, v);
            assert_eq!(uvarint(&b).unwrap(), (v, b.len()));
        }
        assert!(uvarint(&[0x80]).is_err());
    }

    #[test]
    fn simple8b_selectors() {
        let mut out = Vec::new();
        let mut words = Vec::new();
        words.extend_from_slice(&0u64.to_be_bytes()); // selector 0: 240 ones
        words.extend_from_slice(&s8b_word(15, &[123456789])); // 1 x 60 bits
        words.extend_from_slice(&s8b_word(
            5,
            &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
        )); // 15 x 4 bits
        simple8b(&words, &mut out).unwrap();
        assert_eq!(out.len(), 240 + 1 + 15);
        assert!(out[..240].iter().all(|&v| v == 1));
        assert_eq!(out[240], 123456789);
        assert_eq!(
            &out[241..],
            &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]
        );
    }

    #[test]
    fn timestamp_encodings() {
        let mut out = Vec::new();
        // RLE: first 1000, delta 10*10^1=100 (div nibble 1), 4 values
        let mut b = vec![(2 << 4) | 1];
        b.extend_from_slice(&1000u64.to_be_bytes());
        put_uvarint(&mut b, 10);
        put_uvarint(&mut b, 4);
        timestamps(&b, &mut out).unwrap();
        assert_eq!(out, [1000, 1100, 1200, 1300]);
        // packed: first 5, deltas 3,4 with div 10^0
        let mut b = vec![1 << 4];
        b.extend_from_slice(&5u64.to_be_bytes());
        b.extend_from_slice(&s8b_word(14, &[3, 4]));
        timestamps(&b, &mut out).unwrap();
        assert_eq!(out, [5, 8, 12]);
        // raw: first absolute, then deltas
        let mut b = vec![0];
        for v in [7u64, 2, 9] {
            b.extend_from_slice(&v.to_be_bytes());
        }
        timestamps(&b, &mut out).unwrap();
        assert_eq!(out, [7, 9, 18]);
    }

    #[test]
    fn integer_encodings() {
        let mut out = Vec::new();
        // packed: values 10, 8, 9 -> zigzag deltas 20, 3(-2), 2(+1)
        let mut b = vec![1 << 4];
        b.extend_from_slice(&zz(10).to_be_bytes());
        b.extend_from_slice(&s8b_word(14, &[zz(-2), zz(1)]));
        integers(&b, &mut out).unwrap();
        assert_eq!(out, [10, 8, 9]);
        // RLE: -5, then 3 more with delta +2
        let mut b = vec![2 << 4];
        b.extend_from_slice(&zz(-5).to_be_bytes());
        put_uvarint(&mut b, zz(2));
        put_uvarint(&mut b, 3);
        integers(&b, &mut out).unwrap();
        assert_eq!(out, [-5, -3, -1, 1]);
        // raw
        let mut b = vec![0];
        for v in [i64::MAX, i64::MIN] {
            b.extend_from_slice(&zz(v).to_be_bytes());
        }
        integers(&b, &mut out).unwrap();
        assert_eq!(out[0], i64::MAX);
        assert_eq!(out[1], i64::MAX.wrapping_add(i64::MIN));
    }

    pub fn encode_floats(vals: &[f64]) -> Vec<u8> {
        let mut e = FloatEncoder::new();
        vals.iter().for_each(|v| e.push(*v));
        e.finish()
    }

    #[test]
    fn float_roundtrip() {
        let vals = [
            21.5,
            21.5,
            21.7,
            -0.0,
            1e-300,
            1e300,
            12345678.9,
            0.1,
            f64::MAX,
            3.0,
            3.0,
        ];
        let mut out = Vec::new();
        floats(&encode_floats(&vals), &mut out).unwrap();
        assert_eq!(out.len(), vals.len());
        for (a, b) in out.iter().zip(vals.iter()) {
            assert_eq!(a.to_bits(), b.to_bits());
        }
        floats(&encode_floats(&[]), &mut out).unwrap();
        assert!(out.is_empty());
    }

    #[test]
    fn bools_and_strings() {
        let mut b = vec![1 << 4];
        put_uvarint(&mut b, 10);
        b.extend_from_slice(&[0b1010_0000, 0b1100_0000]);
        let mut out = Vec::new();
        booleans(&b, &mut out).unwrap();
        assert_eq!(
            out,
            [true, false, true, false, false, false, false, false, true, true]
        );

        let mut raw = Vec::new();
        for s in [&b"Wohn zimmer"[..], b"", b"a\"b"] {
            put_uvarint(&mut raw, s.len() as u64);
            raw.extend_from_slice(s);
        }
        let mut b = vec![1 << 4];
        b.extend(snap::raw::Encoder::new().compress_vec(&raw).unwrap());
        let mut out = Vec::new();
        strings(&b, &mut out).unwrap();
        assert_eq!(out, vec![b"Wohn zimmer".to_vec(), vec![], b"a\"b".to_vec()]);
    }

    #[test]
    fn whole_block_with_crc() {
        // float block: 2 points, RLE timestamps
        let mut ts = vec![2 << 4];
        ts.extend_from_slice(&1000u64.to_be_bytes());
        put_uvarint(&mut ts, 5);
        put_uvarint(&mut ts, 2);
        let mut data = vec![0u8];
        put_uvarint(&mut data, ts.len() as u64);
        data.extend_from_slice(&ts);
        data.extend(encode_floats(&[1.5, 2.5]));
        let mut block = crc32fast::hash(&data).to_be_bytes().to_vec();
        block.extend_from_slice(&data);
        let mut got = Vec::new();
        BlockDecoder::default()
            .decode(&block, |t, v| {
                got.push((t, v));
                Ok(())
            })
            .unwrap();
        assert_eq!(
            got,
            vec![(1000, Value::Float(1.5)), (1005, Value::Float(2.5))]
        );
        block[10] ^= 1;
        assert!(BlockDecoder::default()
            .decode(&block, |_, _| Ok(()))
            .is_err());
    }

    #[test]
    fn go_float_format() {
        let cases = [
            (21.5, "21.5"),
            (100.0, "100"),
            (1e6, "1e+06"),
            (1234567.0, "1.234567e+06"),
            (123456.0, "123456"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (1.5e-7, "1.5e-07"),
            (-2.5, "-2.5"),
            (0.0, "0"),
            (-0.0, "-0"),
            (1e21, "1e+21"),
            (999999.5, "999999.5"),
            (1e100, "1e+100"),
            (0.1, "0.1"),
            (12345678.9, "1.23456789e+07"),
        ];
        for (v, want) in cases {
            assert_eq!(go_float(v), want, "{v}");
        }
    }

    #[test]
    fn line_like_export_lp() {
        let mut out = Vec::new();
        let (series, field) = split_key(b"my\\ meas,entity_id=pv\\ power#!~#friendly name");
        write_line(
            &mut out,
            series,
            field,
            &Value::Str(b"say \"hi\" \\".to_vec()),
            5,
        );
        write_line(&mut out, series, b"v", &Value::Int(-3), 6);
        write_line(&mut out, series, b"u", &Value::Uint(7), 7);
        write_line(&mut out, series, b"b", &Value::Bool(true), 8);
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "my\\ meas,entity_id=pv\\ power friendly\\ name=\"say \\\"hi\\\" \\\\\" 5\n\
             my\\ meas,entity_id=pv\\ power v=-3i 6\n\
             my\\ meas,entity_id=pv\\ power u=7u 7\n\
             my\\ meas,entity_id=pv\\ power b=true 8\n"
        );
    }
}
