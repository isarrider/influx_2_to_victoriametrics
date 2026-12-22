//! Gaps in the InfluxDB data: pauses that are unusual for the series, and times without any data.
//!
//! The check reads every point of InfluxDB anyway, so this only adds a few operations per point.
//! It is information, not a result: a gap in InfluxDB is a gap in VictoriaMetrics, too, and does
//! not make a migration fail.
//!
//! **What is unusual?** That depends on the series: a meter reports every 10 s, a thermometer when
//! the temperature changes, a solar inverter not at all at night. So nothing is configured; every
//! series is compared with itself ([`Track::threshold`]). A pause is a gap if it is
//!
//! * at least 5 minutes long,
//! * more than 10 times the typical interval of the series (the median), and
//! * rare: pauses of this length happen less than once in 10 days on average. Nights of an
//!   inverter are therefore normal, a day without it is not.
//!
//! **Two kinds** are reported: *no data at all* (nothing of the whole bucket was written: power,
//! network, InfluxDB), and *single series*, without what the first kind explains. Series that
//! pause at the same time (all values of one device) are one entry.
//!
//! Memory: about 1 KB per series, whatever the number of points.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::timeutil::fmt_ms;

/// Shorter pauses are never reported (and not remembered).
const MIN_GAP_MS: i64 = 5 * 60_000;
/// More than this many typical intervals.
const TIMES_TYPICAL: i64 = 10;
/// Pauses at least this frequent are normal: one in so many days …
const NORMAL_EVERY_DAYS: i64 = 10;
/// … but a few are never enough to call it a habit.
const NORMAL_AT_LEAST: u64 = 3;
/// Longest pauses remembered per series, and for the whole bucket.
pub const KEEP_SERIES: usize = 64;
const KEEP_ALL: usize = 5000;
/// Pauses of different series are one event if both ends are this close together.
const SAME_MS: i64 = 5 * 60_000;
/// Entries of single series shown in the page (all are in the CSV), example series per entry.
const PAGE_ROWS: usize = 200;
const EXAMPLES: usize = 5;
/// `gaps.json` is written at most this often (and at the end).
const SAVE_EVERY: std::time::Duration = std::time::Duration::from_secs(300);

pub const CSV: &str = "gaps.csv";
const JSON: &str = "gaps.json";

const MINUTE: i64 = 60_000;
const DAY: i64 = 86_400_000;

/// The intervals between the points of one series.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct Track {
    first: Option<i64>,
    last: i64,
    /// intervals per size class: how many, and their sum (two classes per power of two,
    /// [`class_of`])
    classes: BTreeMap<u8, (u64, i64)>,
    /// the longest pauses (from, to)
    long: Vec<(i64, i64)>,
    /// class of the previous interval, how often it repeated and the sum: most are alike
    #[serde(skip)]
    run: (u8, u64, i64),
}

/// Size class of an interval: 2^k and 1.5 * 2^k.
fn class_of(ms: i64) -> u8 {
    let x = ms.max(1) as u64;
    let k = 63 - x.leading_zeros() as u8;
    let half = if k == 0 { 0 } else { (x >> (k - 1)) as u8 & 1 };
    2 * k + half
}

/// Smallest interval of a class.
fn class_start(c: u8) -> i64 {
    let base = 1i64 << (c / 2);
    if c % 2 == 1 {
        base + (base + 1) / 2 // (2 for the unused upper class of 1 ms)
    } else {
        base
    }
}

impl Track {
    /// The next point.
    pub fn point(&mut self, ts: i64, keep: usize) {
        if self.first.is_none() {
            (self.first, self.last) = (Some(ts), ts);
            return;
        }
        let d = ts - self.last;
        if d > 0 {
            self.interval(d);
            if d >= MIN_GAP_MS {
                self.pause(self.last, ts, keep);
            }
            self.last = ts;
        } else if d < 0 {
            self.late(ts);
        }
    }

    fn interval(&mut self, d: i64) {
        let c = class_of(d);
        if c == self.run.0 {
            self.run.1 += 1;
            self.run.2 += d;
        } else {
            self.settle();
            self.run = (c, 1, d);
        }
    }

    /// Move the repeated intervals into `classes`.
    fn settle(&mut self) {
        if self.run.1 > 0 {
            self.count(self.run.0, self.run.1, self.run.2);
            (self.run.1, self.run.2) = (0, 0);
        }
    }

    fn count(&mut self, class: u8, n: u64, sum: i64) {
        let c = self.classes.entry(class).or_default();
        c.0 += n;
        c.1 += sum;
    }

    fn pause(&mut self, from: i64, to: i64, keep: usize) {
        self.long.push((from, to));
        // now and then, not on every push
        if self.long.len() >= 2 * keep {
            self.long.sort_by_key(|(a, b)| a - b);
            self.long.truncate(keep);
        }
    }

    /// A point that is older than the last one (from the WAL, or files that overlap in time): it
    /// may lie inside a pause seen before, which then never was one.
    fn late(&mut self, ts: i64) {
        self.first = self.first.map(|f| f.min(ts));
        if let Some(i) = self.long.iter().position(|(a, b)| *a < ts && ts < *b) {
            let (a, b) = self.long.swap_remove(i);
            for (x, y) in [(a, ts), (ts, b)] {
                if y - x >= MIN_GAP_MS {
                    self.long.push((x, y));
                }
            }
        }
    }

    /// Append what the next chunk has of this series.
    fn append(&mut self, mut next: Track, keep: usize) {
        self.settle();
        next.settle();
        let Some(first) = next.first else { return };
        if self.first.is_some() && first > self.last {
            // the pause across the border of the chunks
            let d = first - self.last;
            self.count(class_of(d), 1, d);
            if d >= MIN_GAP_MS {
                self.pause(self.last, first, keep);
            }
        }
        self.first = Some(self.first.map_or(first, |f| f.min(first)));
        self.last = self.last.max(next.last);
        for (c, (n, sum)) in next.classes {
            self.count(c, n, sum);
        }
        for (a, b) in next.long {
            self.pause(a, b, keep);
        }
    }

    /// Typical interval: the average within the size class of the median.
    fn typical(&self) -> i64 {
        let total: u64 = self.classes.values().map(|c| c.0).sum();
        let mut n = 0;
        for (k, sum) in self.classes.values() {
            n += k;
            if 2 * n >= total {
                return sum / (*k).max(1) as i64;
            }
        }
        0
    }

    /// Pauses from this length on are unusual for this series (see the module's description).
    fn threshold(&self) -> i64 {
        let days = (self.last - self.first.unwrap_or(self.last)) / DAY;
        let normal = NORMAL_AT_LEAST.max((days / NORMAL_EVERY_DAYS) as u64);
        // from the longest class down: how many pauses are at least that long?
        let (mut n, mut rare) = (0, 0);
        for (c, (k, _)) in self.classes.iter().rev() {
            n += k;
            if n > normal {
                rare = class_start(c + 1); // this class is common, the next longer one is not
                break;
            }
        }
        MIN_GAP_MS.max(self.typical() * TIMES_TYPICAL).max(rare)
    }

    /// The unusual pauses, in time order.
    fn gaps(&self) -> Vec<(i64, i64)> {
        let min = self.threshold();
        let mut v: Vec<(i64, i64)> = self
            .long
            .iter()
            .filter(|(a, b)| b - a >= min)
            .copied()
            .collect();
        v.sort_unstable();
        v
    }
}

/// The minutes in which anything was written, collected while a chunk is read.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Minutes {
    /// 64 minutes per entry
    words: HashMap<i64, u64>,
    last: i64,
}

impl Minutes {
    pub fn mark(&mut self, ts_ms: i64) {
        let m = ts_ms.div_euclid(MINUTE);
        if m == self.last && !self.words.is_empty() {
            return;
        }
        self.last = m;
        *self.words.entry(m.div_euclid(64)).or_default() |= 1 << m.rem_euclid(64);
    }

    /// As a [`Track`] with one point per minute.
    fn track(&self) -> Track {
        let mut words: Vec<(&i64, &u64)> = self.words.iter().collect();
        words.sort_unstable();
        let mut t = Track::default();
        for (w, bits) in words {
            for b in 0..64 {
                if bits >> b & 1 == 1 {
                    t.point((w * 64 + b) * MINUTE, KEEP_ALL);
                }
            }
        }
        t
    }
}

/// One entry of the list.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Gap {
    /// nothing of the whole bucket was written
    pub all: bool,
    pub from: i64,
    pub to: i64,
    /// how many series paused (0 for `all`)
    pub series: usize,
    /// some of them
    pub examples: Vec<String>,
    /// their typical interval in ms (of the first one)
    pub typical: i64,
}

/// All series over all chunks.
#[derive(Default, Serialize, Deserialize)]
pub struct Gaps {
    /// chunks that are included, so a chunk checked again does not count twice
    chunks: HashSet<String>,
    all: Track,
    series: BTreeMap<String, Track>,
    #[serde(skip)]
    dir: PathBuf,
    #[serde(skip)]
    changed: Option<std::time::Instant>,
}

impl Gaps {
    /// Continue the list of an earlier run in this folder (`fresh`: start a new one).
    pub fn open(dir: &Path, fresh: bool) -> Gaps {
        let old = std::fs::read(dir.join(JSON))
            .ok()
            .filter(|_| !fresh)
            .and_then(|b| serde_json::from_slice::<Gaps>(&b).ok());
        let mut g = old.unwrap_or_default();
        g.dir = dir.to_path_buf();
        g
    }

    /// Add a chunk. Chunks must come in time order (they do).
    pub fn chunk(&mut self, label: &str, minutes: &Minutes, series: Vec<(String, Track)>) {
        if !self.chunks.insert(label.to_owned()) {
            return;
        }
        self.all.append(minutes.track(), KEEP_ALL);
        for (k, t) in series {
            self.series.entry(k).or_default().append(t, KEEP_SERIES);
        }
        let since = self.changed.get_or_insert_with(std::time::Instant::now);
        if since.elapsed() >= SAVE_EVERY {
            self.save();
        }
    }

    /// The list: first the times without any data, then the single series; both in time order.
    pub fn list(&self) -> Vec<Gap> {
        // a minute counts as a whole: the pause is between the end of one and the start of the next
        let typical = self.all.typical();
        let all: Vec<Gap> = self
            .all
            .gaps()
            .into_iter()
            .map(|(a, b)| Gap {
                all: true,
                from: a + MINUTE,
                to: b,
                series: 0,
                examples: Vec::new(),
                typical,
            })
            .collect();
        // Pauses of single series that these do not explain: without that time, the pause would
        // still be unusual for the series. (A power cut in the morning also makes the night of an
        // inverter longer.)
        let explained = |a: i64, b: i64, unusual: i64| {
            let i = all.partition_point(|g| g.to <= a);
            let covered: i64 = all[i..]
                .iter()
                .take_while(|g| g.from < b)
                .map(|g| g.to.min(b) - g.from.max(a))
                .sum();
            // (the outages are only known to the minute)
            covered > 0 && b - a - covered < unusual + 2 * MINUTE
        };
        let mut single: Vec<(i64, i64, &String, i64)> = Vec::new();
        for (k, t) in &self.series {
            let unusual = t.threshold();
            for (a, b) in t.gaps() {
                if !explained(a, b, unusual) {
                    single.push((a, b, k, t.typical()));
                }
            }
        }
        single.sort_unstable();
        let mut groups: Vec<Gap> = Vec::new();
        for (a, b, key, typical) in single {
            // the groups are in order of `from`, so only the last ones can fit
            let same = groups
                .iter_mut()
                .rev()
                .take_while(|g| a - g.from <= SAME_MS)
                .find(|g| (b - g.to).abs() <= SAME_MS);
            match same {
                Some(g) => {
                    g.series += 1;
                    if g.examples.len() < EXAMPLES {
                        g.examples.push(key.clone());
                    }
                }
                None => groups.push(Gap {
                    all: false,
                    from: a,
                    to: b,
                    series: 1,
                    examples: vec![key.clone()],
                    typical,
                }),
            }
        }
        all.into_iter().chain(groups).collect()
    }

    /// One line for the summary.
    pub fn summary(&self) -> String {
        let l = self.list();
        let part = |all: bool, one: &str, many: &str| {
            let v: Vec<&Gap> = l.iter().filter(|g| g.all == all).collect();
            let longest = v.iter().map(|g| g.to - g.from).max()?;
            let what = if v.len() == 1 { one } else { many };
            Some(format!(
                "{} {what} (longest {})",
                v.len(),
                duration(longest)
            ))
        };
        let parts: Vec<String> = [
            part(true, "time without any data", "times without any data"),
            part(
                false,
                "unusual pause of single series",
                "unusual pauses of single series",
            ),
        ]
        .into_iter()
        .flatten()
        .collect();
        if parts.is_empty() {
            "none found".into()
        } else {
            format!("{} - see {CSV}", parts.join(" · "))
        }
    }

    /// For the page: everything without data, and the longest pauses of single series.
    pub fn for_page(&self) -> Value {
        let (all, mut single): (Vec<Gap>, Vec<Gap>) = self.list().into_iter().partition(|g| g.all);
        let total = single.len();
        single.sort_by_key(|g| g.from - g.to);
        single.truncate(PAGE_ROWS);
        let without: i64 = all.iter().map(|g| g.to - g.from).sum();
        json!({
            "from": self.all.first, "to": self.all.first.map(|_| self.all.last + MINUTE),
            "chunks": self.chunks.len(), "series": self.series.len(), "without_ms": without,
            "all": all, "single": single, "single_total": total,
        })
    }

    /// Write `gaps.csv`, and `gaps.json` to continue from in a later run.
    fn save(&mut self) {
        if self.changed.take().is_none() || self.dir.as_os_str().is_empty() {
            return;
        }
        if let Err(e) = self.write() {
            log!("NOTE: cannot write {CSV}: {e:#}");
        }
    }

    fn write(&self) -> Result<()> {
        let mut w = csv::Writer::from_path(self.dir.join(CSV))?;
        w.write_record([
            "kind",
            "from",
            "to",
            "duration",
            "seconds",
            "series",
            "examples",
            "typical_interval_s",
        ])?;
        for g in self.list() {
            w.write_record([
                if g.all { "no data at all" } else { "series" },
                &fmt_ms(g.from),
                &fmt_ms(g.to),
                &duration(g.to - g.from),
                &((g.to - g.from) / 1000).to_string(),
                &g.series.to_string(),
                &g.examples.join(" | "),
                &(g.typical as f64 / 1000.0).to_string(),
            ])?;
        }
        w.flush()?;
        // first a new file, then the name: never half a file
        let tmp = self.dir.join("gaps.json.tmp");
        std::fs::write(&tmp, serde_json::to_vec(self)?)?;
        std::fs::rename(&tmp, self.dir.join(JSON)).context("rename")?;
        Ok(())
    }
}

/// However a run ends (stop, error, done): what was found is kept.
impl Drop for Gaps {
    fn drop(&mut self) {
        self.save();
    }
}

/// `3 d 04 h`, `5 h 12 m`, `7 m`
fn duration(ms: i64) -> String {
    let m = ms / MINUTE;
    match (m / 1440, m / 60 % 24, m % 60) {
        (0, 0, m) => format!("{m} m"),
        (0, h, m) => format!("{h} h {m:02} m"),
        (d, h, _) => format!("{d} d {h:02} h"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: i64 = 1_609_459_200_000; // 2021-01-01
    const H: i64 = 3_600_000;

    fn track(ts: impl IntoIterator<Item = i64>) -> Track {
        let mut t = Track::default();
        ts.into_iter().for_each(|x| t.point(x, KEEP_SERIES));
        t.settle();
        t
    }

    #[test]
    fn classes_cover_every_interval_once() {
        for ms in [1, 2, 3, 4, 5, 6, 7, 8, 1000, 10_000, H, 40 * DAY] {
            let c = class_of(ms);
            assert!(class_start(c) <= ms && ms < class_start(c + 1), "{ms}");
        }
    }

    #[test]
    fn a_meter_every_10_s() {
        // 30 days, off for 20 minutes once and for 3 minutes once
        let t = track((0..30 * 8640).map(|i| T0 + i * 10_000).filter(|t| {
            let o = t - T0;
            !(5 * DAY..5 * DAY + 20 * MINUTE).contains(&o)
                && !(9 * DAY..9 * DAY + 3 * MINUTE).contains(&o)
        }));
        let g = t.gaps();
        assert_eq!(g, [(T0 + 5 * DAY - 10_000, T0 + 5 * DAY + 20 * MINUTE)]);
    }

    #[test]
    fn nights_of_an_inverter_are_normal_a_lost_day_is_not() {
        // a year, every 30 s while the sun shines: 8 h in winter, 16 h in summer
        let mut ts = Vec::new();
        for d in 0..365i64 {
            if d == 200 {
                continue; // a day in July without the inverter
            }
            let half = 6.0 - 2.0 * (d as f64 / 365.0 * std::f64::consts::TAU).cos();
            let (a, b) = ((12.0 - half) * H as f64, (12.0 + half) * H as f64);
            let mut x = a as i64;
            while x < b as i64 {
                ts.push(T0 + d * DAY + x);
                x += 30_000;
            }
        }
        let g = track(ts).gaps();
        assert_eq!(g.len(), 1, "{g:?}");
        assert!(g[0].1 - g[0].0 > 30 * H && g[0].0 / DAY == T0 / DAY + 199);
    }

    #[test]
    fn a_sensor_that_reports_on_change() {
        // irregular: minutes to 6 hours, over 100 days
        let mut x = 99u64;
        let mut t = T0;
        let mut ts = Vec::new();
        while t < T0 + 100 * DAY {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            t += MINUTE + (x % (6 * H as u64)) as i64;
            ts.push(t);
        }
        assert!(track(ts.clone()).gaps().is_empty());
        // three days of silence stand out
        ts.retain(|t| !(T0 + 50 * DAY..T0 + 53 * DAY).contains(t));
        assert_eq!(track(ts).gaps().len(), 1);
    }

    #[test]
    fn late_points_close_a_gap() {
        let mut a: Vec<i64> = (0..1000).map(|i| T0 + i * 10_000).collect();
        let cut: Vec<i64> = a.drain(300..600).collect();
        assert_eq!(track(a.clone()).gaps().len(), 1);
        a.extend(&cut); // from the WAL, at the end
        assert!(track(a).gaps().is_empty());
    }

    /// Like the check does it: chunks of a week, two devices.
    fn run(chunk_days: i64, lost: impl Fn(&str, i64) -> bool) -> Gaps {
        let mut g = Gaps::default();
        for c in 0..(56 / chunk_days) {
            let mut m = Minutes::default();
            let mut series: BTreeMap<String, Track> = BTreeMap::new();
            for dev in ["a", "b"] {
                for v in ["u", "i", "p"] {
                    let key = format!("{dev}_{v}");
                    for k in 0..chunk_days * 1440 {
                        let t = T0 + c * chunk_days * DAY + k * MINUTE + 1234;
                        if !lost(dev, t - T0) {
                            series.entry(key.clone()).or_default().point(t, KEEP_SERIES);
                            m.mark(t);
                        }
                    }
                }
            }
            g.chunk(&format!("c{c}"), &m, series.into_iter().collect());
        }
        g
    }

    #[test]
    fn outage_of_everything_and_of_one_device_across_chunks() {
        // everything off for 5 h across the border of two weeks; device b off for a day later
        let lost = |dev: &str, o: i64| {
            (7 * DAY - 2 * H..7 * DAY + 3 * H).contains(&o)
                || dev == "b" && (20 * DAY..21 * DAY).contains(&o)
        };
        let g = run(7, lost);
        let l = g.list();
        assert_eq!(l.len(), 2, "{l:?}");
        assert!(l[0].all && l[0].from == T0 + 7 * DAY - 2 * H && l[0].to == T0 + 7 * DAY + 3 * H);
        assert_eq!(
            (l[1].all, l[1].series, l[1].examples[0].as_str()),
            (false, 3, "b_i")
        );
        assert_eq!(duration(l[1].to - l[1].from), "1 d 00 h");
        assert_eq!(g.summary(), "1 time without any data (longest 5 h 00 m) · 1 unusual pause of single series (longest 1 d 00 h) - see gaps.csv");
        // the size of the chunks makes no difference
        assert_eq!(run(28, lost).list(), l);
        assert_eq!(run(1, lost).list(), l);
        assert_eq!(run(7, |_, _| false).summary(), "none found");
    }

    #[test]
    fn continues_after_a_restart() {
        let dir = std::env::temp_dir().join(format!("i2vm-gaps-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let one = |t: i64| {
            let mut m = Minutes::default();
            m.mark(t);
            (
                m,
                vec![("s".to_string(), track((0..500).map(|i| t + i * MINUTE)))],
            )
        };
        {
            let mut g = Gaps::open(&dir, false);
            let (m, s) = one(T0);
            g.chunk("1", &m, s);
        } // written on drop
        let mut g = Gaps::open(&dir, false);
        let (m, s) = one(T0);
        g.chunk("1", &m, s); // again: not counted twice
        let (m, s) = one(T0 + 3 * DAY);
        g.chunk("2", &m, s);
        assert_eq!((g.chunks.len(), g.series["s"].gaps().len()), (2, 1));
        assert_eq!(
            g.series["s"].classes.values().map(|c| c.0).sum::<u64>(),
            499 * 2 + 1
        );
        assert_eq!(g.series["s"].typical(), MINUTE);
        drop(g);
        assert!(std::fs::read_to_string(dir.join(CSV))
            .unwrap()
            .contains("2 d 15 h"));
        assert!(Gaps::open(&dir, true).chunks.is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
