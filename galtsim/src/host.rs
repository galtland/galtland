// SPDX-License-Identifier: AGPL-3.0-only

//! Whether this machine kept up. A starved simulator produces numbers about itself.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::limits::OWN_CGROUP;
use crate::measure::quantile;

#[derive(Clone, Debug, Serialize)]
pub struct HostReport {
    pub load_before: String,
    pub load_after: String,
    /// How late a thread that sleeps for a few milliseconds at a time woke up.
    pub wakeup_lag_p99_us: u64,
    pub wakeup_lag_max_us: u64,
    /// Time this run's cgroup spent held back by its CPU quota.
    pub throttled_us: Option<u64>,
}

impl HostReport {
    /// Well below the delays being judged, which start at tens of milliseconds.
    const MAX_LAG_P99_US: u64 = 20_000;

    pub fn kept_up(&self) -> bool {
        self.wakeup_lag_p99_us <= Self::MAX_LAG_P99_US
    }
}

pub struct HostProbe {
    load_before: String,
    throttled_before: Option<u64>,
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
            throttled_before: throttled_us(),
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
        Ok(HostReport {
            load_before: self.load_before,
            load_after: load(),
            wakeup_lag_p99_us: quantile(&lags, 0.99).unwrap_or(u64::MAX),
            wakeup_lag_max_us: lags.last().copied().unwrap_or(u64::MAX),
            throttled_us: throttled_us()
                .zip(self.throttled_before)
                .map(|(after, before)| after - before),
        })
    }
}

fn load() -> String {
    fs::read_to_string("/proc/loadavg")
        .unwrap_or_default()
        .trim()
        .to_owned()
}

fn throttled_us() -> Option<u64> {
    let cgroup = fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = cgroup.trim().strip_prefix("0::")?;
    // The quota is above.
    let path = path.strip_suffix(OWN_CGROUP).unwrap_or(path);
    let stat = fs::read_to_string(format!("/sys/fs/cgroup{path}/cpu.stat")).ok()?;
    stat.lines()
        .find_map(|line| line.strip_prefix("throttled_usec "))?
        .parse()
        .ok()
}
