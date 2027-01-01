// SPDX-License-Identifier: AGPL-3.0-only

//! A gateway with as many browsers as it takes at most. All but one are stand-ins, since so many real ones would need
//! more than this computer has. The last is Chromium with the real page. The publisher streams a clip and is the gateway,
//! and its log says which frames everybody has to get.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::Context;
use tokio::time::sleep;

use super::broadcast::Broadcast;
use super::browser::{Browser, Kind, View};
use super::home;
use crate::Verdict;
use crate::host::{HostProbe, WaitProbe};
use crate::measure::Entry;
use crate::network::{Access, Link, Network};
use crate::relay::Relay;
use crate::swarm::Node;

/// As many as `galt` allows.
const SLOTS: usize = 32;
/// Pictures alone, without the sound and the groups at either end.
const LEAST_FRAMES: usize = 28 * 30;
const FIRST_FRAME_MS: u64 = 10_000;
const IN_TIME_MS: f64 = 3_000.0;
/// The stand-ins need a processor for a fifth of each second. If they wait for it longer than this for a while, they lose
/// packets and the gateway leaves them, as it should. That says nothing about the gateway.
const MOST_WAITED: f64 = 0.5;
/// For the stand-ins to get their slots, and then for Chromium to get going.
const SETTLING: Duration = Duration::from_secs(15);
const WATCHING: Duration = Duration::from_secs(30);
/// Until the last frames and reports of that time are there.
const REPORTING: Duration = Duration::from_secs(5);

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
    let waits = WaitProbe::start(others.process().context("it has just begun")?);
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
    let from_us = crate::now_us();
    sleep(WATCHING).await;
    gateway.stop_counting()?;
    let lost = gateway.browsers_gone() - gone;
    let (sent, usage) = (gateway.traffic.sent, gateway.usage);
    let until_us = crate::now_us();
    let waited = waits.finish()?;
    sleep(REPORTING).await;

    // All groups that began and ended within that time. One has ended if the log goes on with the next.
    let published = broadcast.publisher.log()?.frames;
    let mut groups = BTreeMap::<u64, Vec<Entry>>::new();
    for frame in published {
        groups.entry(frame.group).or_default().push(frame);
    }
    let within = |frame: &Entry| (from_us..until_us).contains(&frame.logged_us);
    let last = groups.keys().next_back().copied().unwrap_or(0);
    groups.retain(|group, frames| *group < last && frames.iter().all(within));
    let expected: usize = groups.values().map(Vec::len).sum();
    let taken = others.taken();
    let got = |viewer| {
        let frames = groups.values().flatten();
        let got = |frame: &&Entry| taken.contains(&(viewer, frame.group, frame.frame, frame.hash));
        frames.filter(got).count()
    };
    let least_got = (0..SLOTS - 1).map(got).min().unwrap_or(0);

    let reports = watcher.reports();
    let first_ms = watcher.last().and_then(|report| report.first_ms);
    let arrivals = reports.iter().flat_map(|report| &report.sight.arrivals);
    let arrivals: BTreeMap<(u64, u32), f64> = arrivals
        .map(|&(at, _, group, frame)| ((group, frame), at))
        .collect();
    // One that never came counts as later than any other.
    let delays = groups.values().flatten().map(|frame| {
        let at = arrivals.get(&(frame.group, frame.frame));
        at.map_or(f64::INFINITY, |at| at - frame.published_us as f64 / 1e3)
    });
    let mut delays: Vec<f64> = delays.collect();
    delays.sort_by(f64::total_cmp);
    let (from, until) = (from_us as f64 / 1e3, until_us as f64 / 1e3);
    let pictures = reports.iter().flat_map(|report| &report.sight.pictures);
    let mut shown: Vec<f64> = pictures.map(|picture| picture.0).collect();
    shown.retain(|at| (from..until).contains(at));
    let pictures_per_s = shown.len() as f64 / WATCHING.as_secs_f64();
    shown.extend([from, until]);
    shown.sort_by(f64::total_cmp);
    let stops = shown.windows(2).map(|pair| pair[1] - pair[0]);
    let longest_stop_ms = stops.fold(0.0, f64::max);
    watcher.stop().await?;
    others.stop().await?;
    broadcast.stop().await?;
    let host = host.finish()?;

    let seconds = WATCHING.as_secs_f64();
    let delay_ms = |part: f64| delays.get((delays.len() as f64 * part) as usize).copied();
    let in_time = delays.partition_point(|delay| *delay <= IN_TIME_MS) as f64;
    let in_time = in_time / expected.max(1) as f64;
    let sent_mbit = sent as f64 * 8.0 / 1e6 / seconds;
    let cpu_percent = usage.cpu_ms as f64 / seconds / 10.0;
    let memory_mb = usage.peak_memory_kb as f64 / 1024.0;
    println!(
        "{served} served, {lost} lost, {sent_mbit:.1} Mbit/s, {cpu_percent:.1}% of a core, {memory_mb:.0} MB; of \
         {expected} frames each stand-in got at least {least_got} whole and unaltered; Chromium: {:.2}% in time, first frame \
         {first_ms:?} ms, {pictures_per_s:.1} pictures per second, longest stop {longest_stop_ms:.0} ms, half of \
         the frames within {:?} ms, 95% within {:?} ms; at worst the stand-ins waited {waited:.2} s of each second for a \
         processor",
        in_time * 100.0,
        delay_ms(0.5),
        delay_ms(0.95),
    );
    let is_good = served == SLOTS
        && lost == 0
        && expected >= LEAST_FRAMES
        && least_got == expected
        && first_ms.is_some_and(|ms| ms <= FIRST_FRAME_MS)
        && pictures_per_s >= 29.0
        && longest_stop_ms <= 2_000.0
        && in_time >= 0.999;
    let verdict = if !host.kept_up() {
        Verdict::Invalid
    } else if is_good {
        Verdict::Pass
    } else if waited > MOST_WAITED {
        Verdict::Invalid
    } else {
        Verdict::Fail
    };
    let report = serde_json::json!({
        "served": served,
        "lost": lost,
        "frames": expected,
        "least_frames_of_a_stand_in": least_got,
        "sent_mbit_per_s": sent_mbit,
        "gateway_cpu_percent": cpu_percent,
        "gateway_memory_mb": memory_mb,
        "is_within_limits": is_good,
        "stand_ins_waited": waited,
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
