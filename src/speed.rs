//! The speed slider of the status page: slow the run down, or pause it.
//!
//! The speed is a share of the time: at 50 % a thread works as long as it rests, in turns of a few
//! milliseconds. That needs no knowledge about the machine, unlike a limit in MB/s.
//!
//! Two threads are slowed down, each by its own [`Pace`]: the import (reading, decoding, and with
//! it the upload) and the reader of the check. The latter also slows `influxd` / `influx_inspect`:
//! they write to a pipe, and have to wait when it is full.
//!
//! Uploading happens in a thread of its own while the next batch is decoded, so it would catch up
//! while the import rests. Therefore the import rests for whichever of the two worked longer
//! ([`sent`]).
//!
//! At 0 % (pause) both wait. Nothing is lost and nothing ends: the open files, the batch and the
//! exporter stay as they are, and go on with the next line.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use crate::stop;

/// 0 = pause, 100 = full speed.
static PERCENT: AtomicU32 = AtomicU32::new(100);
/// Time the import rested in this run (ms), for the ETA.
static RESTED_MS: AtomicU64 = AtomicU64::new(0);

/// Time spent on uploads in this run (µs).
static SENT_US: AtomicU64 = AtomicU64::new(0);

/// Longest nap, so a change of the slider or a stop takes effect at once.
const NAP: Duration = Duration::from_millis(100);

pub fn percent() -> u32 {
    PERCENT.load(Relaxed)
}

pub fn set(percent: u32) {
    let p = percent.min(100);
    if PERCENT.swap(p, Relaxed) != p {
        match p {
            0 => log!("paused in the page"),
            100 => log!("speed: 100 % (full)"),
            _ => log!("speed: {p} %"),
        }
    }
}

/// A new run starts: forget the time the previous one rested (the speed stays).
pub fn new_run() {
    RESTED_MS.store(0, Relaxed);
    SENT_US.store(0, Relaxed);
}

/// The upload of a batch took this long (compressing and waiting for the answer).
pub fn sent(took: Duration) {
    SENT_US.fetch_add(took.as_micros() as u64, Relaxed);
}

/// How the time left changes with the speed: the measured pace includes `rested` of `elapsed`; from
/// now on it is `percent`. `None` while paused.
pub fn eta_factor(elapsed_s: f64) -> Option<f64> {
    factor(
        elapsed_s,
        RESTED_MS.load(Relaxed) as f64 / 1000.0,
        percent(),
    )
}

fn factor(elapsed_s: f64, rested_s: f64, percent: u32) -> Option<f64> {
    if percent == 0 {
        return None;
    }
    let so_far = (1.0 - rested_s / elapsed_s.max(0.001)).clamp(0.01, 1.0);
    Some(so_far / (percent as f64 / 100.0))
}

/// The pace of one thread. Call [`Pace::keep`] every few thousand lines.
pub struct Pace {
    since: Instant,
    /// the import: uploads count, and its rests matter for the ETA
    main: bool,
    /// the accounts below are for this speed; a change starts new ones
    percent: u32,
    worked: Duration,
    rested: Duration,
    /// uploads before these accounts
    sent0: u64,
}

impl Pace {
    pub fn new(main: bool) -> Pace {
        Pace {
            since: Instant::now(),
            main,
            percent: 100,
            worked: Duration::ZERO,
            rested: Duration::ZERO,
            sent0: 0,
        }
    }

    /// Work starts now (the time since the last call was something else).
    pub fn begin(&mut self) {
        self.since = Instant::now();
    }

    /// Rest as long as the speed asks for, given the work since the last call.
    pub fn keep(&mut self) {
        let work = self.since.elapsed();
        if percent() < 100 {
            // looks at the slider again after every nap
            while !stop::requested() {
                let p = percent();
                if p != self.percent {
                    self.percent = p;
                    (self.worked, self.rested) = (Duration::ZERO, Duration::ZERO);
                    self.sent0 = SENT_US.load(Relaxed);
                }
                let left = match p {
                    0 => NAP,
                    p => self.owed(work, p).saturating_sub(self.rested),
                };
                if left.is_zero() {
                    break;
                }
                let t = Instant::now();
                std::thread::sleep(left.min(NAP));
                self.rested += t.elapsed();
                if self.main {
                    RESTED_MS.fetch_add(t.elapsed().as_millis() as u64, Relaxed);
                }
            }
            self.worked += work;
        } else {
            self.percent = 100;
        }
        self.since = Instant::now();
    }

    /// How long to rest in total for the work in these accounts, `work` being the latest.
    fn owed(&self, work: Duration, percent: u32) -> Duration {
        let mut busy = self.worked + work;
        if self.main {
            let sent = SENT_US.load(Relaxed).saturating_sub(self.sent0);
            busy = busy.max(Duration::from_micros(sent));
        }
        busy.mul_f64(100.0 / percent as f64 - 1.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rests_for_the_busier_of_import_and_upload() {
        let ms = Duration::from_millis;
        let mut p = Pace::new(false);
        p.worked = ms(30);
        assert_eq!(p.owed(ms(10), 50), ms(40));
        assert_eq!(p.owed(ms(10), 25), ms(120));
        assert_eq!(p.owed(ms(10), 100), ms(0));
    }

    #[test]
    fn time_left_follows_the_speed() {
        // full speed so far, now half: twice as long
        assert_eq!(factor(100.0, 0.0, 50), Some(2.0));
        // rested 75 % of the time, now full speed: a quarter
        assert_eq!(factor(100.0, 75.0, 100), Some(0.25));
        // unchanged
        assert_eq!(factor(100.0, 50.0, 50), Some(1.0));
        assert_eq!(factor(100.0, 0.0, 0), None);
    }
}
