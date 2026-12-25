// SPDX-License-Identifier: AGPL-3.0-only

use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use patchbay::Device;
use serde::Serialize;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep, sleep_until, timeout};

use crate::host::{HostProbe, HostReport};
use crate::measure::{DEADLINE_US, Delays, Delivery, Entry, delivery, parse_log, quantile};
use crate::network::{Link, Network, sent_bytes};
use crate::{Verdict, now_us};

const BITRATE: u32 = 4_000_000;
const FRAMES_PER_SECOND: u32 = 30;
const PUBLISHER: Link = Link {
    up_kbit: 12_000,
    down_kbit: 20_000,
    delay_ms: 10,
    loss_pct: 0.0,
};
const MEASURE: Duration = Duration::from_secs(60);
const MAX_DELAY_P95_US: u64 = 2_000_000;

pub struct Scenario {
    viewers: usize,
    /// Viewers start at random times within this span.
    join_within: Duration,
    /// Whether every viewer must get every frame, or must not.
    full_stream: bool,
}

impl Scenario {
    pub fn control() -> Self {
        Self {
            viewers: 50,
            join_within: Duration::from_secs(10),
            full_stream: false,
        }
    }

    pub fn small() -> Self {
        Self {
            viewers: 2,
            join_within: Duration::from_secs(1),
            full_stream: true,
        }
    }
}

#[derive(Debug, Serialize)]
struct Report {
    host: HostReport,
    publisher: PublisherReport,
    viewers_with_full_stream: usize,
    /// All viewers and frames together.
    delay: Delays,
    checks: Checks,
    viewers: Vec<ViewerReport>,
}

/// What each number was judged to be. Which of them must hold depends on the scenario.
#[derive(Debug, Serialize)]
struct Checks {
    full_stream: bool,
    delay: bool,
    /// The publisher never sent faster than its link allows.
    upload_limited: bool,
    /// The publisher used nearly all of its link.
    upload_saturated: bool,
    /// The host and the publisher process kept to their schedules.
    simulator_kept_up: bool,
}

#[derive(Debug, Serialize)]
struct PublisherReport {
    link: Link,
    payload_kbit_per_s: f64,
    /// From interface counters.
    upload_kbit_per_s: f64,
    upload_peak_kbit_per_s: f64,
    upload_over_payload: f64,
    /// How far frames were behind the publisher's own frame rate.
    schedule_lag_p99_us: u64,
}

#[derive(Debug, Serialize)]
struct ViewerReport {
    name: String,
    link: Link,
    /// From starting the program to its first verified frame.
    startup_us: Option<u64>,
    #[serde(flatten)]
    delivery: Delivery,
    delay: Delays,
}

struct Node {
    name: String,
    link: Link,
    device: Device,
    log: PathBuf,
    started_us: u64,
    // Kills the program when dropped.
    process: Option<Child>,
}

impl Node {
    async fn new(network: &Network, name: String, link: Link, dir: &Path) -> anyhow::Result<Self> {
        let device = network.add(&name, link).await?;
        let log = dir.join(format!("{name}.csv"));
        Ok(Self {
            name,
            link,
            device,
            log,
            started_us: 0,
            process: None,
        })
    }

    fn start(&mut self, galt: &Path, args: &[&str]) -> anyhow::Result<&mut Child> {
        let mut command = Command::new(galt);
        command
            .args(args)
            .arg("--no-offload")
            .arg("--log")
            .arg(&self.log);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true);
        command.stderr(fs::File::create(self.log.with_extension("err"))?);
        self.started_us = now_us();
        let process = self.device.spawn_command(command)?;
        Ok(self.process.insert(process))
    }

    fn has_frames(&self) -> bool {
        fs::metadata(&self.log).is_ok_and(|log| log.len() > 0)
    }

    fn entries(&self) -> anyhow::Result<Vec<Entry>> {
        parse_log(
            &fs::read_to_string(&self.log).with_context(|| format!("no log from {}", self.name))?,
        )
    }
}

pub async fn run(
    scenario: &Scenario,
    seed: u64,
    galt: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    /// A viewer without a frame this long after the last one started has failed to join.
    const JOIN_GRACE: Duration = Duration::from_secs(10);

    let mut random = Random(seed);
    let network = Network::new().await?;
    let mut publisher = Node::new(&network, "publisher".into(), PUBLISHER, dir).await?;
    let mut viewers = Vec::new();
    for (index, link) in viewer_links(scenario.viewers, &mut random)
        .into_iter()
        .enumerate()
    {
        viewers.push(Node::new(&network, format!("viewer{index:02}"), link, dir).await?);
    }
    let mut joins: Vec<Duration> = viewers
        .iter()
        .map(|_| scenario.join_within.mul_f64(random.fraction()))
        .collect();
    joins.sort_unstable();

    let host = HostProbe::start();
    let max_viewers = scenario.viewers.to_string();
    let (bitrate, rate) = (BITRATE.to_string(), FRAMES_PER_SECOND.to_string());
    let args = [
        "publish",
        "--bitrate",
        &bitrate,
        "--frames-per-second",
        &rate,
        "--max-viewers",
        &max_viewers,
    ];
    let link = first_line(publisher.start(galt, &args)?).await?;
    let start = Instant::now();
    for (viewer, join) in viewers.iter_mut().zip(joins) {
        sleep_until(start + join).await;
        viewer.start(galt, &["watch", &link])?;
    }
    let _ = timeout(JOIN_GRACE, async {
        while !viewers.iter().all(Node::has_frames) {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;

    // Everyone who joined holds a frame of the current group or an older one, so owes every frame from now on.
    let mut samples = vec![(now_us(), sent_bytes(&publisher.device)?)];
    let measuring = Instant::now();
    for second in 1..=MEASURE.as_secs() {
        sleep_until(measuring + Duration::from_secs(second)).await;
        samples.push((now_us(), sent_bytes(&publisher.device)?));
    }
    sleep(Duration::from_micros(DEADLINE_US)).await;
    for node in viewers.iter_mut().chain([&mut publisher]) {
        if let Some(mut process) = node.process.take() {
            process
                .kill()
                .await
                .with_context(|| format!("{} had already stopped", node.name))?;
        }
    }

    let report = report(host.finish()?, &publisher, &viewers, &samples)?;
    let Checks {
        full_stream,
        delay,
        upload_limited,
        upload_saturated,
        simulator_kept_up,
    } = report.checks;
    let verdict = if !upload_limited || !simulator_kept_up {
        Verdict::Invalid
    } else if scenario.full_stream && full_stream && delay
        || !scenario.full_stream && !full_stream && upload_saturated
    {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    Ok((verdict, serde_json::to_value(report)?))
}

/// Link properties of ordinary viewers: the same capacity, a random delay, and loss on every fourth in random order.
fn viewer_links(count: usize, random: &mut Random) -> Vec<Link> {
    let mut links: Vec<Link> = (0..count)
        .map(|index| Link {
            up_kbit: 10_000,
            down_kbit: 20_000,
            delay_ms: 10 + (random.fraction() * 41.0) as u32,
            loss_pct: if index % 4 == 0 { 0.5 } else { 0.0 },
        })
        .collect();
    for index in (1..links.len()).rev() {
        links.swap(index, (random.fraction() * (index + 1) as f64) as usize);
    }
    links
}

async fn first_line(process: &mut Child) -> anyhow::Result<String> {
    let stdout = process.stdout.take().context("stdout is piped")?;
    let mut lines = BufReader::new(stdout).lines();
    timeout(Duration::from_secs(10), lines.next_line())
        .await??
        .context("the publisher printed no link")
}

fn report(
    host: HostReport,
    publisher: &Node,
    viewers: &[Node],
    samples: &[(u64, u64)],
) -> anyhow::Result<Report> {
    /// Allows for the shaper's burst and for sampling a second late.
    const LIMIT_TOLERANCE: f64 = 1.05;
    const SATURATED: f64 = 0.85;
    const MAX_SCHEDULE_LAG_P99_US: u64 = 100_000;

    let [(start_us, first_bytes), .., (end_us, last_bytes)] = *samples else {
        anyhow::bail!("no samples")
    };
    let window_us = start_us..end_us;
    let published = publisher.entries()?;
    let viewers = viewers
        .iter()
        .map(|viewer| {
            let received = viewer.entries()?;
            let delivery = delivery(&published, &received, &window_us);
            Ok(ViewerReport {
                name: viewer.name.clone(),
                link: viewer.link,
                startup_us: received
                    .first()
                    .map(|first| first.logged_us - viewer.started_us),
                delay: Delays::of(&delivery.delays_us),
                delivery,
            })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;

    let kbit_per_s = |bytes: u64, us: u64| bytes as f64 * 8000.0 / us as f64;
    let payload: u64 = published
        .iter()
        .filter(|entry| window_us.contains(&entry.published_us))
        .map(|entry| entry.payload)
        .sum();
    let payload_kbit_per_s = kbit_per_s(payload, end_us - start_us);
    let upload_kbit_per_s = kbit_per_s(last_bytes - first_bytes, end_us - start_us);
    let upload_peak_kbit_per_s = samples
        .windows(2)
        .map(|pair| kbit_per_s(pair[1].1 - pair[0].1, pair[1].0 - pair[0].0))
        .fold(0.0, f64::max);
    let publisher = PublisherReport {
        link: publisher.link,
        payload_kbit_per_s,
        upload_kbit_per_s,
        upload_peak_kbit_per_s,
        upload_over_payload: upload_kbit_per_s / payload_kbit_per_s,
        schedule_lag_p99_us: schedule_lag_p99_us(&published, &window_us),
    };

    let delay = Delays::of(viewers.iter().flat_map(|viewer| &viewer.delivery.delays_us));
    let viewers_with_full_stream = viewers
        .iter()
        .filter(|viewer| viewer.delivery.is_full())
        .count();
    let limit = f64::from(publisher.link.up_kbit);
    let checks = Checks {
        full_stream: viewers_with_full_stream == viewers.len(),
        delay: delay.p95_us.is_some_and(|p95| p95 < MAX_DELAY_P95_US),
        upload_limited: upload_peak_kbit_per_s <= limit * LIMIT_TOLERANCE,
        upload_saturated: upload_kbit_per_s >= limit * SATURATED,
        simulator_kept_up: host.kept_up()
            && publisher.schedule_lag_p99_us <= MAX_SCHEDULE_LAG_P99_US,
    };
    Ok(Report {
        host,
        publisher,
        viewers_with_full_stream,
        delay,
        checks,
        viewers,
    })
}

/// Compares publication times with a perfectly even frame rate anchored at the most punctual frame.
fn schedule_lag_p99_us(published: &[Entry], window_us: &Range<u64>) -> u64 {
    let offsets = published
        .iter()
        .enumerate()
        .filter(|(_, entry)| window_us.contains(&entry.published_us));
    let offsets = offsets.map(|(index, entry)| {
        entry.published_us as i64 - (index as u64 * 1_000_000 / u64::from(FRAMES_PER_SECOND)) as i64
    });
    let mut offsets: Vec<i64> = offsets.collect();
    offsets.sort_unstable();
    let lags: Vec<u64> = offsets
        .iter()
        .map(|offset| offset.abs_diff(offsets[0]))
        .collect();
    quantile(&lags, 0.99).unwrap_or(u64::MAX)
}

/// SplitMix64: small, seedable and the same on every platform.
struct Random(u64);

impl Random {
    /// Uniform in `0.0..1.0`.
    fn fraction(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^= mixed >> 31;
        (mixed >> 11) as f64 / (1u64 << 53) as f64
    }
}
