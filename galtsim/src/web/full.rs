// SPDX-License-Identifier: AGPL-3.0-only

//! A gateway with as many browsers as it takes at most. All but one are stand-ins, since so many real ones would need
//! more than this computer has. The last is Chromium with the real page. The publisher streams a clip and is the gateway.

use std::path::Path;
use std::time::Duration;

use tokio::time::sleep;

use super::broadcast::Broadcast;
use super::browser::{Browser, Kind, View};
use super::home;
use crate::Verdict;
use crate::host::HostProbe;
use crate::network::{Access, Link, Network};
use crate::relay::Relay;
use crate::swarm::Node;

/// As many as `galt` allows.
const SLOTS: usize = 32;
/// Of the pictures alone, so that a copy has more.
const RATE_MBIT: f64 = 3.8;
const FIRST_FRAME_MS: u64 = 10_000;
const IN_TIME_MS: f64 = 3_000.0;
/// For the stand-ins to get their slots, and then for Chromium to get going.
const SETTLING: Duration = Duration::from_secs(15);
const WATCHING: Duration = Duration::from_secs(30);

pub async fn run(
    seed: u64,
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    let line = |up_kbit, down_kbit| Link {
        up_kbit,
        down_kbit,
        delay_ms: 10 + (seed % 20) as u32,
        loss_pct: 0.0,
    };
    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let relay_args = relay.args()?;
    let (public, wide) = (Access::Public, line(250_000, 250_000));
    let publisher = Node::new(&network, "publisher".into(), wide, public, dir).await?;
    let mut others = Node::new(&network, "others".into(), wide, public, dir).await?;
    let (kind, at_home) = (Kind::Chromium, home(5_000, 20));
    let mut watcher = Browser::new(&network, "chromium", kind, at_home, Access::Home, dir).await?;
    let mut broadcast =
        Broadcast::start(publisher, &relay_args, SLOTS as u8, None, galt, dir).await?;
    let host = HostProbe::start();
    let (node_link, link) = (broadcast.publisher.link().await?, broadcast.link.clone());
    let hostile = std::env::current_exe()?.with_file_name("galtsim-hostile");
    let count = (SLOTS - 1).to_string();
    let mut args = vec![node_link.as_str(), "--upload-kbit", "0"];
    args.extend(["--attack", &link, "--crowd", &count]);
    args.extend(relay_args.iter().map(String::as_str));
    others.start(&hostile, &args)?;
    sleep(SETTLING).await;
    watcher.open(page, &[&relay], &link, View::Page).await?;
    sleep(SETTLING).await;
    let gateway = &mut broadcast.publisher;
    let watching = |gateway: &Node| {
        gateway
            .browsers_served()
            .saturating_sub(gateway.browsers_gone())
    };
    let (served, gone) = (watching(gateway), gateway.browsers_gone());
    gateway.start_counting()?;
    let from = crate::now_us() as f64 / 1_000.0;
    sleep(WATCHING).await;
    gateway.stop_counting()?;
    let lost = gateway.browsers_gone() - gone;
    let (sent, usage) = (gateway.traffic.sent, gateway.usage);
    let until = from + WATCHING.as_secs_f64() * 1_000.0;

    let reports = watcher.reports();
    let first_ms = watcher.last().and_then(|report| report.first_ms);
    let arrivals = reports.iter().flat_map(|report| &report.sight.arrivals);
    let arrivals = arrivals.filter(|(at, ..)| (from..until).contains(at));
    let mut delays: Vec<f64> = arrivals.map(|(at, published, ..)| at - published).collect();
    delays.sort_by(f64::total_cmp);
    let pictures = reports.iter().flat_map(|report| &report.sight.pictures);
    let mut shown: Vec<f64> = pictures.map(|picture| picture.0).collect();
    shown.retain(|at| (from..until).contains(at));
    let stops = shown.windows(2).map(|pair| pair[1] - pair[0]);
    let longest_stop_ms = stops.fold(0.0, f64::max);
    watcher.stop().await?;
    others.stop().await?;
    broadcast.stop().await?;
    let host = host.finish()?;

    let seconds = WATCHING.as_secs_f64();
    let delay_ms = |part: f64| delays.get((delays.len() as f64 * part) as usize).copied();
    let pictures_per_s = shown.len() as f64 / seconds;
    let in_time = delays.partition_point(|delay| *delay <= IN_TIME_MS) as f64;
    let in_time = in_time / delays.len().max(1) as f64;
    let sent_mbit = sent as f64 * 8.0 / 1e6 / seconds;
    let cpu_percent = usage.cpu_ms as f64 / seconds / 10.0;
    let memory_mb = usage.peak_memory_kb as f64 / 1024.0;
    println!(
        "{served} served, {lost} lost, {sent_mbit:.1} Mbit/s, {cpu_percent:.1}% of a core, {memory_mb:.0} MB; first \
         frame {first_ms:?} ms, {pictures_per_s:.1} pictures per second, longest stop {longest_stop_ms:.0} ms, half of \
         the frames within {:?} ms, 95% within {:?} ms",
        delay_ms(0.5),
        delay_ms(0.95),
    );
    let verdict = if !host.kept_up() {
        Verdict::Invalid
    } else if served == SLOTS
        && lost == 0
        && sent_mbit >= RATE_MBIT * SLOTS as f64
        && first_ms.is_some_and(|ms| ms <= FIRST_FRAME_MS)
        && pictures_per_s >= 29.0
        && longest_stop_ms <= 2_000.0
        && in_time >= 0.999
    {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    let report = serde_json::json!({
        "served": served,
        "lost": lost,
        "sent_mbit_per_s": sent_mbit,
        "gateway_cpu_percent": cpu_percent,
        "gateway_memory_mb": memory_mb,
        "first_frame_ms": first_ms,
        "pictures_per_s": pictures_per_s,
        "longest_stop_ms": longest_stop_ms,
        "in_time": in_time,
        "delay_ms_half": delay_ms(0.5),
        "delay_ms_95": delay_ms(0.95),
        "host": host,
    });
    Ok((verdict, report))
}
