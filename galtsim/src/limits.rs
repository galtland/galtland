// SPDX-License-Identifier: AGPL-3.0-only

//! What a process may use, enforced by the kernel from outside, and what it did use.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use std::{fs, thread};

use anyhow::Context;
use serde::Serialize;

/// The cgroup this program moves to, because one with children of its own may hold no process.
pub const OWN_CGROUP: &str = "galtsim";

/// Room for cgroups with limits below the one that this program was started in. Works without root if that one belongs
/// to the user, as in a unit of `systemd --user`.
pub struct Cgroups(PathBuf);

impl Cgroups {
    pub fn new() -> anyhow::Result<Self> {
        let own = fs::read_to_string("/proc/self/cgroup")?;
        // Other hierarchies may be listed as well.
        let mut lines = own.lines();
        let own = lines.find_map(|line| line.strip_prefix("0::/"));
        let own = own.context("no cgroup v2")?;
        let base = Path::new("/sys/fs/cgroup").join(own);
        let leaf = base.join(OWN_CGROUP);
        fs::create_dir_all(&leaf)?;
        for process in fs::read_to_string(base.join("cgroup.procs"))?.lines() {
            fs::write(leaf.join("cgroup.procs"), process)?;
        }
        fs::write(base.join("cgroup.subtree_control"), "+cpu +memory")?;
        Ok(Self(base))
    }

    /// A cgroup that gets this share of one core and this much memory at most.
    pub fn limited(&self, name: &str, cpu_percent: u32, memory_mb: u64) -> anyhow::Result<PathBuf> {
        let cgroup = self.0.join(name);
        fs::create_dir_all(&cgroup)?;
        fs::write(
            cgroup.join("cpu.max"),
            format!("{} 100000", cpu_percent * 1000),
        )?;
        fs::write(cgroup.join("memory.max"), (memory_mb << 20).to_string())?;
        fs::write(cgroup.join("memory.swap.max"), "0")?;
        Ok(cgroup)
    }
}

impl Drop for Cgroups {
    /// Leaves the cgroup as it was, or else systemd cannot run what is due when the unit ends.
    fn drop(&mut self) {
        if let Err(error) = self.remove() {
            eprintln!("could not remove the cgroups of limited processes: {error:#}");
        }
    }
}

impl Cgroups {
    fn remove(&self) -> anyhow::Result<()> {
        for entry in fs::read_dir(&self.0)? {
            let cgroup = entry?.path();
            if !cgroup.is_dir() || cgroup.ends_with(OWN_CGROUP) {
                continue;
            }
            fs::write(cgroup.join("cgroup.kill"), "1")?;
            let deadline = Instant::now() + Duration::from_secs(2);
            while let Err(error) = fs::remove_dir(&cgroup) {
                anyhow::ensure!(Instant::now() < deadline, "{}: {error}", cgroup.display());
                thread::sleep(Duration::from_millis(10));
            }
        }
        fs::write(self.0.join("cgroup.subtree_control"), "-cpu -memory")?;
        let leaf = self.0.join(OWN_CGROUP);
        for process in fs::read_to_string(leaf.join("cgroup.procs"))?.lines() {
            fs::write(self.0.join("cgroup.procs"), process)?;
        }
        Ok(fs::remove_dir(leaf)?)
    }
}

/// How hard a limited process hit its limits.
#[derive(Clone, Debug, Serialize)]
pub struct Limited {
    pub cpu_max: String,
    pub memory_max: String,
    /// Includes what the kernel holds for the process.
    pub memory_peak: u64,
    pub throttled_us: u64,
}

impl Limited {
    pub fn read(cgroup: &Path) -> anyhow::Result<Self> {
        let read = |name| anyhow::Ok(fs::read_to_string(cgroup.join(name))?.trim().to_owned());
        Ok(Self {
            cpu_max: read("cpu.max")?,
            memory_max: read("memory.max")?,
            memory_peak: read("memory.peak")?.parse()?,
            throttled_us: field(&read("cpu.stat")?, "throttled_usec").context("no throttling")?,
        })
    }
}

/// What a process used since it started.
#[derive(Clone, Copy, Debug, Default)]
pub struct Usage {
    pub cpu_ms: u64,
    /// How often one of its threads went to sleep, which is how often one was woken.
    pub wakeups: u64,
    pub peak_memory_kb: u64,
}

/// What the processes of a cgroup hold for themselves, without files that the kernel keeps for them.
pub fn anonymous_mb(cgroup: &Path) -> anyhow::Result<u64> {
    let stat = fs::read_to_string(cgroup.join("memory.stat"))?;
    Ok(field(&stat, "anon").context("no anonymous memory")? >> 20)
}

impl Usage {
    /// What all processes of a cgroup used so far. Threads that ended no longer count as woken.
    pub fn of_cgroup(cgroup: &Path) -> anyhow::Result<Self> {
        let read = |name| fs::read_to_string(cgroup.join(name));
        let mut wakeups = 0;
        for process in read("cgroup.procs")?.lines() {
            // It may end meanwhile.
            wakeups += Self::read(process.parse()?).map_or(0, |usage| usage.wakeups);
        }
        Ok(Self {
            cpu_ms: field(&read("cpu.stat")?, "usage_usec").context("no usage")? / 1_000,
            wakeups,
            peak_memory_kb: read("memory.peak")?.trim().parse::<u64>()? >> 10,
        })
    }

    pub fn read(process: u32) -> anyhow::Result<Self> {
        /// The unit of time in this file on Linux.
        const TICK_MS: u64 = 10;

        let dir = PathBuf::from(format!("/proc/{process}"));
        let stat = fs::read_to_string(dir.join("stat"))?;
        // The program's name comes first and may contain anything but this.
        let (_, stat) = stat.rsplit_once(')').context("no name")?;
        let ticks = stat.split_whitespace().skip(11).take(2);
        let ticks: u64 = ticks.filter_map(|ticks| ticks.parse::<u64>().ok()).sum();
        let mut wakeups = 0;
        for thread in fs::read_dir(dir.join("task"))? {
            // A thread may end meanwhile.
            let status = fs::read_to_string(thread?.path().join("status")).unwrap_or_default();
            wakeups += field(&status, "voluntary_ctxt_switches:").unwrap_or(0);
        }
        let status = fs::read_to_string(dir.join("status"))?;
        Ok(Self {
            cpu_ms: ticks * TICK_MS,
            wakeups,
            peak_memory_kb: field(&status, "VmHWM:").context("no peak")?,
        })
    }
}

/// The first number after `name`.
fn field(text: &str, name: &str) -> Option<u64> {
    let value = text.lines().find_map(|line| line.strip_prefix(name))?;
    value.split_whitespace().next()?.parse().ok()
}
