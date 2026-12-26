// SPDX-License-Identifier: AGPL-3.0-only

//! One computer that is fifty browsers. Some take all slots of the only gateway and watch, and all others are in the
//! way. Then people come who only want to watch.

use std::path::Path;
use std::time::Duration;

use galtcore::random::Random;
use serde::Serialize;
use tokio::time::sleep;

use super::browser::{Browser, Kind, View};
use super::{BITRATE, home};
use crate::Verdict;
use crate::host::HostProbe;
use crate::network::{Access, Network};
use crate::relay::Relay;
use crate::swarm::Node;

const SLOTS: usize = 4;
const CROWD: &str = "50";
const FIRST_FRAME_MS: u64 = 10_000;
/// For the crowd to get all that it can, and then for each newcomer.
const SETTLING: Duration = Duration::from_secs(12);
const WATCHING: Duration = Duration::from_secs(20);

#[derive(Debug, Serialize)]
struct Newcomer {
    kind: Kind,
    first_frame_ms: Option<u64>,
    /// In the last five seconds.
    frames_per_s: f64,
}

pub async fn run(
    seed: u64,
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    let mut random = Random(seed);
    let mut link = |up_kbit| home(up_kbit, 10 + random.below(41) as u32);
    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let relay_args = relay.args()?;
    let relay_args = || relay_args.iter().map(String::as_str);
    let host = HostProbe::start();
    let (name, public) = ("gateway".into(), Access::Public);
    let mut gateway = Node::new(&network, name, link(60_000), public, dir).await?;
    let mut crowd = Node::new(&network, "crowd".into(), link(20_000), public, dir).await?;
    let mut newcomers = Vec::new();
    for kind in [Kind::Chromium, Kind::Firefox] {
        let name = format!("{kind:?}").to_lowercase();
        let newcomer = Browser::new(&network, &name, kind, link(5_000), Access::Home, dir);
        newcomers.push(newcomer.await?);
    }
    let slots = format!("--browsers={SLOTS}");
    let mut args = vec!["publish", "--bitrate", BITRATE, "--upload-kbit", "50000"];
    args.push(&slots);
    args.extend(relay_args());
    gateway.start(galt, &args)?;
    let (node_link, link) = (gateway.link().await?, gateway.web_link().await?);
    let hostile = std::env::current_exe()?.with_file_name("galtsim-hostile");
    let mut args = vec![node_link.as_str(), "--upload-kbit", "0"];
    args.extend(["--attack", &link, "--crowd", CROWD]);
    args.extend(relay_args());
    gateway.start_counting()?;
    crowd.start(&hostile, &args)?;
    sleep(SETTLING).await;
    let taken = gateway.browsers_served();
    for newcomer in &mut newcomers {
        newcomer.open(page, &[&relay], &link, View::PROBE).await?;
        sleep(WATCHING).await;
    }
    gateway.stop_counting()?;
    let mut reports = Vec::new();
    for newcomer in &mut newcomers {
        let seen = newcomer.reports();
        let last = newcomer.last().unwrap_or_default();
        let late = seen.iter().flat_map(|report| &report.seen);
        let late = late.filter(|(at, _)| at + 5_000 >= last.now).count();
        reports.push(Newcomer {
            kind: newcomer.kind,
            first_frame_ms: last.first_ms,
            frames_per_s: late as f64 / 5.0,
        });
        newcomer.stop().await?;
    }
    crowd.stop().await?;
    gateway.stop().await?;
    let host = host.finish()?;
    let seconds = (SETTLING + WATCHING * 2).as_secs_f64();
    let cpu_percent = gateway.usage.cpu_ms as f64 / seconds / 10.0;
    let memory_mb = gateway.usage.peak_memory_kb as f64 / 1024.0;
    println!("{reports:?}, {taken} served before, {cpu_percent:.1}% of a core, {memory_mb:.0} MB");
    let watches = |newcomer: &Newcomer| {
        let first = newcomer.first_frame_ms;
        first.is_some_and(|ms| ms <= FIRST_FRAME_MS) && newcomer.frames_per_s >= 25.0
    };
    let verdict = if !host.kept_up() {
        Verdict::Invalid
    } else if taken >= SLOTS && reports.iter().all(watches) {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    let report = serde_json::json!({
        "newcomers": reports,
        "served_before": taken,
        "gateway_cpu_percent": cpu_percent,
        "gateway_memory_mb": memory_mb,
        "host": host,
    });
    Ok((verdict, report))
}
