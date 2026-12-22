//! Progress output: durations, rates, ETAs, wall-clock times.
//!
//! The ETA is deliberately simple and explained in the log:
//!
//! * **chunk ETA**: from the share of the chunk's TSM bytes already read (import) or of its
//!   lines already seen (check), extrapolated with the time spent so far;
//! * **total ETA**: from the throughput of the run so far (estimated TSM bytes per second,
//!   including the check), applied to the estimated TSM bytes of the chunks still to do.
//!
//! The TSM bytes per chunk are an estimate (file size x share of the file's time range that
//! overlaps the chunk), good enough for an ETA but not exact.

use std::time::{Duration, Instant};

/// `1h02m`, `3m05s`, `12.3s`
pub fn dur(d: Duration) -> String {
    let s = d.as_secs_f64();
    if s < 60.0 {
        format!("{s:.1}s")
    } else if s < 3600.0 {
        format!("{}m{:02}s", (s / 60.0) as u64, (s % 60.0) as u64)
    } else {
        format!(
            "{}h{:02}m",
            (s / 3600.0) as u64,
            ((s % 3600.0) / 60.0) as u64
        )
    }
}

/// `1.2 M`, `850 k`, `999`
pub fn count(v: f64) -> String {
    if v >= 1e9 {
        format!("{:.2} G", v / 1e9)
    } else if v >= 1e6 {
        format!("{:.2} M", v / 1e6)
    } else if v >= 1e4 {
        format!("{:.0} k", v / 1e3)
    } else {
        format!("{v:.0}")
    }
}

/// Wall-clock time for the log, with its UTC offset: `2026-12-22 01:42:00+01:00`. The time
/// zone is the container's (UTC unless /etc/localtime is mounted or TZ is set); the offset makes
/// it unambiguous, so the status page can show it in the browser's time zone.
pub fn now_wall() -> String {
    chrono::Local::now()
        .format("%Y-%m-%d %H:%M:%S%:z")
        .to_string()
}

/// Remaining time if `done` of `total` took `elapsed`; `None` before there is anything to go on.
pub fn eta(elapsed: Duration, done: f64, total: f64) -> Option<Duration> {
    if done <= 0.0 || total <= 0.0 {
        return None;
    }
    let frac = (done / total).min(1.0);
    Some(elapsed.mul_f64((1.0 - frac) / frac))
}

/// `Some(d)` -> `3m05s`, `None` -> `?`
pub fn opt_dur(d: Option<Duration>) -> String {
    d.map(dur).unwrap_or_else(|| "?".into())
}

/// Lets an action through at most every `interval`.
pub struct Throttle {
    last: Instant,
    interval: Duration,
}

impl Throttle {
    pub fn new(interval: Duration) -> Throttle {
        Throttle {
            last: Instant::now(),
            interval,
        }
    }
    pub fn ready(&mut self) -> bool {
        if self.last.elapsed() >= self.interval {
            self.last = Instant::now();
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formatting_and_eta() {
        assert_eq!(dur(Duration::from_millis(12_300)), "12.3s");
        assert_eq!(dur(Duration::from_secs(185)), "3m05s");
        assert_eq!(dur(Duration::from_secs(3720)), "1h02m");
        assert_eq!(count(1_234_567.0), "1.23 M");
        assert_eq!(count(850_000.0), "850 k");
        // a quarter done in 10 s -> 30 s left
        assert_eq!(
            eta(Duration::from_secs(10), 25.0, 100.0),
            Some(Duration::from_secs(30))
        );
        assert_eq!(eta(Duration::from_secs(10), 0.0, 100.0), None);
    }
}
