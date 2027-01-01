// SPDX-License-Identifier: AGPL-3.0-only

//! Whether this machine kept up. A starved simulator produces numbers about itself.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::measure::quantile;

#[derive(Clone, Debug, Serialize)]
pub struct HostReport {
    pub load_before: String,
    pub load_after: String,
    /// How late a thread that sleeps for a few milliseconds at a time woke up.
    pub wakeup_lag_p99_us: u64,
    pub wakeup_lag_max_us: u64,
    /// In how many of the periods in which this run did something a CPU quota held it back.
    pub throttled_pct: f64,
}

impl HostReport {
    /// Well below the delays being judged, which start at tens of milliseconds.
    const MAX_LAG_P99_US: u64 = 20_000;
    /// A period is a tenth of a second. A quota that is large enough is met now and then.
    const MAX_THROTTLED_PCT: f64 = 5.0;

    pub fn kept_up(&self) -> bool {
        self.wakeup_lag_p99_us <= Self::MAX_LAG_P99_US
            && self.throttled_pct <= Self::MAX_THROTTLED_PCT
    }
}

pub struct HostProbe {
    load_before: String,
    throttled_before: Vec<(u64, u64)>,
    stop: Arc<AtomicBool>,
    lags: JoinHandle<Vec<u64>>,
}

impl HostProbe {
    pub fn start() -> Self {
        const NAP: Duration = Duration::from_millis(5);

        let stop = Arc::new(AtomicBool::new(false));
        let lags = thread::spawn({
            let stop = stop.clone();
            move || {
                let mut lags = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let start = Instant::now();
                    thread::sleep(NAP);
                    lags.push(start.elapsed().saturating_sub(NAP).as_micros() as u64);
                }
                lags
            }
        });
        Self {
            load_before: load(),
            throttled_before: throttled(),
            stop,
            lags,
        }
    }

    pub fn finish(self) -> anyhow::Result<HostReport> {
        self.stop.store(true, Ordering::Relaxed);
        let mut lags = self
            .lags
            .join()
            .map_err(|_| anyhow::anyhow!("the host probe crashed"))?;
        lags.sort_unstable();
        let throttled = throttled().into_iter().zip(self.throttled_before);
        let throttled = throttled.map(|(after, before)| {
            let periods = after.0.saturating_sub(before.0).max(1);
            after.1.saturating_sub(before.1) as f64 * 100.0 / periods as f64
        });
        let throttled_pct = throttled.fold(0.0, f64::max);
        Ok(HostReport {
            load_before: self.load_before,
            load_after: load(),
            wakeup_lag_p99_us: quantile(&lags, 0.99).unwrap_or(u64::MAX),
            wakeup_lag_max_us: lags.last().copied().unwrap_or(u64::MAX),
            throttled_pct,
        })
    }
}

/// How long a program, all its threads together, was ready to go on while others had the processors.
pub struct WaitProbe {
    stop: Arc<AtomicBool>,
    looks: JoinHandle<Vec<Look>>,
}

/// One look at how long the program had waited. To look takes time as well, and more if the probe has to wait itself.
struct Look {
    from: Duration,
    until: Duration,
    waited: Duration,
}

impl WaitProbe {
    const SPAN: Duration = Duration::from_secs(8);

    pub fn start(process: u32) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let looks = thread::spawn({
            let stop = stop.clone();
            move || {
                let start = Instant::now();
                let mut looks = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let from = start.elapsed();
                    let waited = waited(process);
                    let until = start.elapsed();
                    looks.push(Look {
                        from,
                        until,
                        waited,
                    });
                    thread::sleep(Duration::from_secs(1));
                }
                looks
            }
        });
        Self { stop, looks }
    }

    /// Seconds of each second, in the worst stretch of eight or a little more, at least.
    pub fn finish(self) -> anyhow::Result<f64> {
        self.stop.store(true, Ordering::Relaxed);
        let looks = self.looks.join();
        let looks = looks.map_err(|_| anyhow::anyhow!("the wait probe crashed"))?;
        Ok(Self::worst(&looks))
    }

    /// A stretch counts as long as it can have been, so that no failed run is called invalid because the probe was late.
    fn worst(looks: &[Look]) -> f64 {
        let stretches = looks.iter().enumerate().filter_map(|(first, before)| {
            let mut later = looks[first..].iter();
            let after = later.find(|after| after.from >= before.until + Self::SPAN)?;
            let waited = after.waited.saturating_sub(before.waited);
            Some(waited.as_secs_f64() / (after.until - before.from).as_secs_f64())
        });
        stretches.fold(0.0, f64::max)
    }
}

/// Since it started, without threads that ended.
fn waited(process: u32) -> Duration {
    let threads = fs::read_dir(format!("/proc/{process}/task"));
    let waited_ns = threads.into_iter().flatten().flatten().map(|thread| {
        let schedule = fs::read_to_string(thread.path().join("schedstat")).unwrap_or_default();
        let waited = schedule.split_whitespace().nth(1);
        waited.map_or(0, |waited| waited.parse().unwrap_or(0))
    });
    Duration::from_nanos(waited_ns.sum())
}

fn load() -> String {
    fs::read_to_string("/proc/loadavg")
        .unwrap_or_default()
        .trim()
        .to_owned()
}

/// In how many periods something ran, and in how many of those it was held back, for every cgroup from the top down to
/// this one. The quota can be in any of them.
fn throttled() -> Vec<(u64, u64)> {
    let cgroup = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let mut lines = cgroup.lines();
    let path = lines.find_map(|line| line.strip_prefix("0::/"));
    let path = path.unwrap_or_default();
    let mut above: Vec<_> = Path::new(path).ancestors().collect();
    above.reverse();
    let counts = above.into_iter().map(|path| {
        let path = Path::new("/sys/fs/cgroup").join(path).join("cpu.stat");
        let stat = fs::read_to_string(path).unwrap_or_default();
        let count = |name| {
            let mut counts = stat.lines().filter_map(|line| line.strip_prefix(name));
            counts.next().map_or(0, |count| count.parse().unwrap_or(0))
        };
        (count("nr_periods "), count("nr_throttled "))
    });
    counts.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Looks each so many ms, at a program that waits 0.44 s of each second. To look takes a while, and the value is
    /// from the end of that.
    fn worst(every_ms: u64, takes_ms: impl Fn(u64) -> u64) -> f64 {
        let looks = (0..30).map(|n| {
            let (from, until) = (n * every_ms, n * every_ms + takes_ms(n));
            Look {
                from: Duration::from_millis(from),
                until: Duration::from_millis(until),
                waited: Duration::from_micros(until * 440),
            }
        });
        WaitProbe::worst(&looks.collect::<Vec<_>>())
    }

    #[test]
    fn a_probe_that_is_late_finds_no_longer_waits() {
        assert!((worst(1_000, |_| 0) - 0.44).abs() < 1e-9);
        assert!((worst(1_250, |_| 0) - 0.44).abs() < 1e-9);
        let once_late = worst(1_500, |n| if n == 12 { 1_250 } else { 0 });
        assert!((0.43..=0.44 + 1e-9).contains(&once_late), "{once_late}");
    }
}
