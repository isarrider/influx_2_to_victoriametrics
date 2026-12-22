//! What the check remembers of a series, and how the two sides are compared.
//!
//! Keeping every point would need too much memory (a week of one-second data is 600 000 points
//! per series), so each side keeps, per series, count / sum / first / last, and **per hour** two
//! fingerprints of all points in that hour:
//!
//! * **timestamps, exact**: the sum of a 64-bit hash of every timestamp. One shifted, missing or
//!   duplicated point changes it. Independent of the order the points arrive in.
//! * **values, tied to their timestamps**: the sum of `value * weight(timestamp)`, with a
//!   pseudo-random weight in [1, 2). Swapping two values, or changing one up and another down by
//!   the same amount, leaves a plain sum as it is, but not this one.
//!
//! Why values cannot be compared bit by bit: VictoriaMetrics stores decimals, not doubles.
//! Measured with v1.110 (40 000 points per kind of data, before and after a forced merge):
//! values with up to 12 significant digits come back exactly, longer ones within 1e-12 of the
//! value, plus at most 1.4e-15 of the largest value stored in the same block. The tolerance
//! below is that bound, summed over the points of one hour - which is why the groups are small.

use crate::cli::CompareArgs;
use crate::gaps::Track;

/// Length of a fingerprint group, and how many a chunk may have at most (longer chunks than a
/// week get longer groups, so memory stays bounded).
const GROUP_MS: i64 = 3_600_000;
const MAX_GROUPS: i64 = 200;

/// What a value may lose because larger values share its block (relative to the largest one).
const BLOCK_TOL: f64 = 1e-14;

/// The time grid of the fingerprints: both sides must use the same one.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Grid {
    lo_ms: i64,
    width: i64,
}

impl Grid {
    /// For the window `[lo_ms, hi_ms]`.
    pub fn new(lo_ms: i64, hi_ms: i64) -> Grid {
        let len = hi_ms.saturating_sub(lo_ms).max(0);
        // whole hours, so the reported times are round
        let hours = (len / MAX_GROUPS / GROUP_MS) + i64::from(len / MAX_GROUPS >= GROUP_MS);
        Grid {
            lo_ms,
            width: hours.max(1) * GROUP_MS,
        }
    }

    fn index(&self, ts_ms: i64) -> i64 {
        (ts_ms - self.lo_ms).div_euclid(self.width)
    }

    /// `[from, to)` of a group in ms.
    pub fn range(&self, idx: i64) -> (i64, i64) {
        let a = self.lo_ms + idx * self.width;
        (a, a + self.width)
    }
}

/// 64-bit mixer (splitmix64 finaliser): neighbouring timestamps give unrelated numbers.
fn mix(ts_ms: i64) -> u64 {
    let mut x = (ts_ms as u64).wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Fingerprint of the points of one group.
#[derive(Debug, Clone, PartialEq)]
struct Group {
    idx: i64,
    count: u64,
    /// wrapping sum of `mix(timestamp)`
    times: u64,
    /// sum of `value * weight(timestamp)`
    weighted: f64,
    /// sum of `|value|`, the scale of the tolerance
    abs: f64,
}

/// Running aggregate of one series.
#[derive(Debug, Clone, PartialEq)]
pub struct Agg {
    grid: Grid,
    pub count: u64,
    pub sum: f64,
    /// what `sum` lost to rounding (Neumaier): the order of the points must not matter
    lost: f64,
    pub first: Option<i64>,
    pub last: Option<i64>,
    /// largest `|value|`
    max: f64,
    /// sorted by `idx`
    groups: Vec<Group>,
    /// position of the group used last: points arrive in time order, so it nearly always fits
    cur: usize,
    /// the points themselves; only when a difference is looked at closely ([`Agg::keep_points`])
    points: Option<Vec<(i64, f64)>>,
    /// the intervals between the points (InfluxDB's side only, see `gaps.rs`)
    pub track: Option<Box<Track>>,
}

impl Agg {
    pub fn new(grid: Grid) -> Agg {
        Agg {
            grid,
            count: 0,
            sum: 0.0,
            lost: 0.0,
            first: None,
            last: None,
            max: 0.0,
            groups: Vec::new(),
            cur: 0,
            points: None,
            track: None,
        }
    }

    /// Also look at the intervals between the points.
    pub fn track_gaps(mut self) -> Agg {
        self.track = Some(Box::default());
        self
    }

    /// Also keep every point (for one hour of a few series, see `Report::points`).
    pub fn keep_points(mut self) -> Agg {
        self.points = Some(Vec::new());
        self
    }

    /// Largest `|value|`.
    pub fn max(&self) -> f64 {
        self.max
    }

    /// Add one point. `None` / non-finite values count as a point but not into the sum; their
    /// timestamp is hashed differently, so a real value on the other side is a difference.
    pub fn add(&mut self, v: Option<f64>, ts_ms: i64) {
        self.count += 1;
        self.first = Some(self.first.map_or(ts_ms, |f| f.min(ts_ms)));
        self.last = Some(self.last.map_or(ts_ms, |l| l.max(ts_ms)));
        if let Some(p) = self.points.as_mut() {
            p.push((ts_ms, v.unwrap_or(f64::NAN)));
        }
        if let Some(t) = self.track.as_mut() {
            t.point(ts_ms, crate::gaps::KEEP_SERIES);
        }
        let h = mix(ts_ms);
        let g = self.group(ts_ms);
        g.count += 1;
        let Some(v) = v.filter(|v| v.is_finite()) else {
            g.times = g.times.wrapping_add(!h);
            return;
        };
        g.times = g.times.wrapping_add(h);
        // top 52 bits as the mantissa of a double in [1, 2)
        g.weighted += v * f64::from_bits(0x3ff0_0000_0000_0000 | (h >> 12));
        g.abs += v.abs();
        self.max = self.max.max(v.abs());
        let t = self.sum + v;
        self.lost += if self.sum.abs() >= v.abs() {
            (self.sum - t) + v
        } else {
            (v - t) + self.sum
        };
        self.sum = t;
    }

    fn group(&mut self, ts_ms: i64) -> &mut Group {
        let idx = self.grid.index(ts_ms);
        if self.groups.get(self.cur).map(|g| g.idx) != Some(idx) {
            self.cur = match self.groups.binary_search_by_key(&idx, |g| g.idx) {
                Ok(i) => i,
                Err(i) => {
                    let g = Group {
                        idx,
                        count: 0,
                        times: 0,
                        weighted: 0.0,
                        abs: 0.0,
                    };
                    self.groups.insert(i, g);
                    i
                }
            };
        }
        &mut self.groups[self.cur]
    }

    /// The sum of all values.
    pub fn total(&self) -> f64 {
        self.sum + self.lost
    }
}

/// Result of comparing one series.
#[derive(Debug, PartialEq)]
pub struct Verdict {
    /// `OK`, `MISSING_IN_VM`, `EXTRA_IN_VM` or `DIFF_…`
    pub status: String,
    /// the groups that differ: first one as `(from, to)` in ms, and how many there are
    pub differs: Option<(i64, i64, usize)>,
}

/// How far two sums over `n` values with the absolute sum `abs` may be apart.
fn tolerance(cmp: &CompareArgs, n: u64, abs: f64, max: f64) -> f64 {
    let n = n as f64;
    // 2: the weights are below 2. The last part is the rounding of the additions themselves.
    2.0 * (cmp.rel_tol * abs + BLOCK_TOL * n * max) + 2.0 * f64::EPSILON * n * abs
}

/// Compare one series: `a` = expected (InfluxDB), `b` = VictoriaMetrics.
pub fn verdict(cmp: &CompareArgs, a: Option<&Agg>, b: Option<&Agg>) -> Verdict {
    let (a, b) = match (a, b) {
        (Some(a), Some(b)) => (a, b),
        (a, _) => {
            let status = if a.is_some() {
                "MISSING_IN_VM"
            } else {
                "EXTRA_IN_VM"
            };
            return Verdict {
                status: status.into(),
                differs: None,
            };
        }
    };
    let max = a.max.max(b.max);
    let mut probs = Vec::new();
    if a.count != b.count {
        probs.push("COUNT");
    }
    // `!(<=)`, not `>`: a sum that overflowed to infinity or NaN is a difference, not a match
    let abs = |x: &Agg| x.groups.iter().map(|g| g.abs).sum::<f64>();
    let tol = tolerance(cmp, a.count.max(b.count), abs(a).max(abs(b)), max);
    let near = |x: f64, y: f64, tol: f64| x == y || (x - y).abs() <= tol;
    if !near(a.total(), b.total(), tol) {
        probs.push("SUM");
    }
    if a.first != b.first || a.last != b.last {
        probs.push("RANGE");
    }

    // every hour on its own
    let (mut times, mut values) = (false, false);
    let mut bad: Vec<i64> = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a.groups.len() || j < b.groups.len() {
        let (x, y) = (a.groups.get(i), b.groups.get(j));
        let idx = match (x, y) {
            (Some(x), Some(y)) => x.idx.min(y.idx),
            (Some(g), None) | (None, Some(g)) => g.idx,
            (None, None) => unreachable!("loop condition"),
        };
        let (x, y) = (x.filter(|g| g.idx == idx), y.filter(|g| g.idx == idx));
        i += usize::from(x.is_some());
        j += usize::from(y.is_some());
        match (x, y) {
            (Some(x), Some(y)) if x.count == y.count && x.times == y.times => {
                let tol = tolerance(cmp, x.count, x.abs.max(y.abs), max);
                if !near(x.weighted, y.weighted, tol) {
                    values = true;
                    bad.push(idx);
                }
            }
            _ => {
                times = true;
                bad.push(idx);
            }
        }
    }
    // with a different count the timestamps differ anyway: COUNT says it all
    if times && a.count == b.count {
        probs.push("TIME");
    }
    if values {
        probs.push("VALUE");
    }
    Verdict {
        status: if probs.is_empty() {
            "OK".into()
        } else {
            format!("DIFF_{}", probs.join("+"))
        },
        differs: bad.first().map(|&g| {
            let (from, to) = a.grid.range(g);
            (from, to, bad.len())
        }),
    }
}

/// A timestamp at which the two sides differ, with the values each side has there.
#[derive(Debug, Clone, PartialEq)]
pub struct PointDiff {
    pub ts_ms: i64,
    pub influx: Vec<f64>,
    pub vm: Vec<f64>,
}

/// The exact points that differ between two aggregates that kept their points. `max`: largest
/// value of the series in the whole chunk (for the tolerance, as in [`verdict`]).
pub fn diff_points(
    cmp: &CompareArgs,
    a: Option<&Agg>,
    b: Option<&Agg>,
    max: f64,
) -> Vec<PointDiff> {
    let mut at: std::collections::BTreeMap<i64, (Vec<f64>, Vec<f64>)> = Default::default();
    for (t, v) in a.and_then(|a| a.points.as_ref()).into_iter().flatten() {
        at.entry(*t).or_default().0.push(*v);
    }
    for (t, v) in b.and_then(|b| b.points.as_ref()).into_iter().flatten() {
        at.entry(*t).or_default().1.push(*v);
    }
    at.into_iter()
        .filter_map(|(ts_ms, (mut x, mut y))| {
            x.sort_by(f64::total_cmp);
            y.sort_by(f64::total_cmp);
            let same = x.len() == y.len()
                && x.iter().zip(&y).all(|(p, q)| {
                    let tol = tolerance(cmp, 1, p.abs().max(q.abs()), max);
                    p == q || (p.is_nan() && q.is_nan()) || (p - q).abs() <= tol
                });
            (!same).then_some(PointDiff {
                ts_ms,
                influx: x,
                vm: y,
            })
        })
        .collect()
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
    fn cmp() -> CompareArgs {
        T::parse_from(["t"]).c
    }

    const LO: i64 = 1_704_067_200_000;
    const WEEK: i64 = 7 * 86_400_000;

    fn agg<'a>(points: impl IntoIterator<Item = &'a (i64, f64)>) -> Agg {
        let mut a = Agg::new(Grid::new(LO, LO + WEEK - 1));
        for (t, v) in points {
            a.add(Some(*v), *t);
        }
        a
    }
    fn st(a: &[(i64, f64)], b: &[(i64, f64)]) -> String {
        verdict(&cmp(), Some(&agg(a)), Some(&agg(b))).status
    }
    /// One day, one point per second: temperatures like 21.37.
    fn day() -> Vec<(i64, f64)> {
        (0..86_400)
            .map(|i| {
                let v = 20.0 + ((mix(i) % 1000) as f64) / 100.0;
                (LO + i * 1000, v)
            })
            .collect()
    }

    #[test]
    fn finds_what_count_sum_first_last_cannot_see() {
        let d = day();
        assert_eq!(st(&d, &d), "OK");

        // one point in the middle shifted by one millisecond
        let mut x = d.clone();
        x[40_000].0 += 1;
        assert_eq!(st(&d, &x), "DIFF_TIME");

        // two values swapped, right next to each other and far apart
        for (i, j) in [(500, 501), (500, 70_000)] {
            let mut x = d.clone();
            x[i].1 = 21.37;
            x[j].1 = 21.38;
            let mut y = x.clone();
            y[i].1 = 21.38;
            y[j].1 = 21.37;
            assert_eq!(st(&x, &y), "DIFF_VALUE", "{i} {j}");
        }

        // one up, one down: the sum stays
        let mut x = d.clone();
        x[10].1 += 0.01;
        x[20].1 -= 0.01;
        assert_eq!(st(&d, &x), "DIFF_VALUE");

        // a single value off by 0.00001 in a day of one-second data: too little for the sum of
        // the day, but not for its hour
        let mut x = d.clone();
        x[33_333].1 += 0.00001;
        assert_eq!(st(&d, &x), "DIFF_VALUE");

        // one point lost, one duplicated: same count
        let mut x = d.clone();
        x[50] = x[51];
        assert_eq!(st(&d, &x), "DIFF_SUM+TIME");
    }

    #[test]
    fn every_single_swap_in_an_hour_is_found() {
        // all 2 x 300 neighbours and a spread of distances: none may slip through
        let d: Vec<(i64, f64)> = (0..360)
            .map(|i| (LO + i * 10_000, 230.0 + (i % 7) as f64 * 0.1))
            .collect();
        let base = agg(&d);
        let c = cmp();
        let mut n = 0;
        for i in 0..d.len() {
            for j in i + 1..d.len() {
                if d[i].1 == d[j].1 {
                    continue;
                }
                let mut x = d.clone();
                (x[i].1, x[j].1) = (d[j].1, d[i].1);
                assert_ne!(verdict(&c, Some(&base), Some(&agg(&x))).status, "OK");
                n += 1;
            }
        }
        assert!(n > 50_000);
    }

    #[test]
    fn what_victoriametrics_rounds_is_not_a_difference() {
        // full doubles, rounded to 12 significant digits like VictoriaMetrics does
        let d: Vec<(i64, f64)> = (0..200_000)
            .map(|i| (LO + i * 1000, (mix(i) >> 11) as f64 / 9e15 * 1000.0 - 500.0))
            .collect();
        let r: Vec<(i64, f64)> = d
            .iter()
            .map(|(t, v)| (*t, format!("{v:.11e}").parse().unwrap()))
            .collect();
        assert!(d.iter().zip(&r).filter(|(a, b)| a.1 != b.1).count() > 190_000);
        assert_eq!(st(&d, &r), "OK");
        // small values next to a very large one lose digits relative to the large one
        let mut d = d;
        d[7].1 = 1e9;
        let r: Vec<(i64, f64)> = d
            .iter()
            .map(|(t, v)| (*t, (v * 1e6).round() / 1e6))
            .collect();
        assert_eq!(st(&d[..60], &r[..60]), "OK");
    }

    #[test]
    fn order_does_not_matter() {
        let d = day();
        let mut r = d.clone();
        r.reverse();
        assert_eq!(st(&d, &r), "OK");
        // WAL after TSM: a block of later points comes first
        r.rotate_left(12_345);
        assert_eq!(st(&d, &r), "OK");
    }

    #[test]
    fn says_where_and_how_often() {
        let d = day();
        let mut x = d.clone();
        x[3 * 3600 + 5].1 += 1.0;
        x[7 * 3600].1 += 1.0;
        let v = verdict(&cmp(), Some(&agg(&d)), Some(&agg(&x)));
        let h = 3_600_000;
        assert_eq!(v.differs, Some((LO + 3 * h, LO + 4 * h, 2)));
        // missing points: the hour they are missing in
        let mut x = d.clone();
        x.remove(5 * 3600 + 1);
        let v = verdict(&cmp(), Some(&agg(&d)), Some(&agg(&x)));
        assert_eq!(v.status, "DIFF_COUNT+SUM");
        assert_eq!(v.differs, Some((LO + 5 * h, LO + 6 * h, 1)));
    }

    #[test]
    fn missing_extra_and_unusual_values() {
        let c = cmp();
        let a = agg(&[(LO, 1.0)]);
        assert_eq!(verdict(&c, Some(&a), None).status, "MISSING_IN_VM");
        assert_eq!(verdict(&c, None, Some(&a)).status, "EXTRA_IN_VM");
        // 0 on one side, no number on the other
        let mut z = Agg::new(a.grid);
        z.add(Some(0.0), LO);
        let mut n = Agg::new(a.grid);
        n.add(None, LO);
        assert_eq!(verdict(&c, Some(&z), Some(&n)).status, "DIFF_TIME");
        // tiny values are compared relative to themselves, not to a fixed limit
        assert_ne!(st(&[(LO, 1e-15)], &[(LO, 2e-15)]), "OK");
        assert_eq!(st(&[(LO, 1e-15)], &[(LO, 1e-15)]), "OK");
        assert_ne!(
            st(&[(LO, 1e308), (LO + 1, 1e308)], &[(LO, 1.0), (LO + 1, 1.0)]),
            "OK"
        );
    }

    #[test]
    fn names_the_exact_points() {
        let keep = |p: &[(i64, f64)]| {
            let mut a = Agg::new(Grid::new(LO, LO + WEEK - 1)).keep_points();
            p.iter().for_each(|(t, v)| a.add(Some(*v), *t));
            a
        };
        let d: Vec<(i64, f64)> = (0..100).map(|i| (LO + i * 1000, 20.0 + i as f64)).collect();
        let mut x = d.clone();
        x[10].0 += 1; // moved: one gone, one new
        (x[20].1, x[30].1) = (x[30].1, x[20].1); // swapped
        x[40] = x[41]; // lost and doubled
        x[50].1 *= 1.0 + 1e-13; // rounded by VictoriaMetrics: no difference
        let r = diff_points(&cmp(), Some(&keep(&d)), Some(&keep(&x)), 120.0);
        let at: Vec<i64> = r.iter().map(|p| p.ts_ms - LO).collect();
        assert_eq!(at, [10_000, 10_001, 20_000, 30_000, 40_000, 41_000]);
        assert_eq!((r[0].influx.as_slice(), r[0].vm.len()), (&[30.0][..], 0));
        assert_eq!((r[2].influx[0], r[2].vm[0]), (40.0, 50.0));
        assert_eq!((r[5].influx.len(), r[5].vm.len()), (1, 2));
        // a series that is missing completely on one side
        assert_eq!(diff_points(&cmp(), Some(&keep(&d)), None, 120.0).len(), 100);
    }

    #[test]
    fn long_chunks_get_longer_groups() {
        assert_eq!(Grid::new(LO, LO + WEEK - 1).width, GROUP_MS);
        let g = Grid::new(LO, LO + 366 * 86_400_000);
        assert!(g.width > GROUP_MS && g.width % GROUP_MS == 0);
        assert!(g.index(LO + 366 * 86_400_000) <= MAX_GROUPS);
        Grid::new(0, i64::MAX); // no overflow
    }
}
