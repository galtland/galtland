// SPDX-License-Identifier: AGPL-3.0-only

//! Browsers that watch for a while through gateways behind home routers, and what goes wrong meanwhile.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::Path;
use std::time::Duration;

use galtcore::random::Random;
use serde::Serialize;
use tokio::time::{Instant, sleep, sleep_until};

use super::browser::{Attempt, Browser, Kind, Report, View};
use super::{BITRATE, home};
use crate::host::HostProbe;
use crate::limits::{Cgroups, Usage};
use crate::network::{Access, Network, silence};
use crate::relay::Relay;
use crate::swarm::{Node, PHONE, PHONE_CPU_PERCENT};
use crate::{Verdict, now_us};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Scenario {
    /// Two of three gateways vanish, one after the other.
    Vanish,
    /// Two of four gateways spoil frames and one withholds some. The honest one loses packets. Hostile browsers turn to
    /// the only one with a public address.
    Hostile,
}

const FIRST_FRAME_MS: u64 = 5_000;
const LONGEST_GAP_MS: u64 = 5_000;
/// The page judges a gateway every 8 s, so it knows after twice that at the latest.
const LONGEST_STAY_MS: u64 = 16_000;
/// Of one core.
const CHECKING_PERCENT: f64 = 10.0;
/// Of what all browsers received in the steady time. Nodes and gateways keep in touch through the relay.
const RELAYED_PERCENT: f64 = 1.0;
/// Of a gateway under attack. It takes about a fifth of it otherwise.
const GATEWAY_MEMORY_MB: f64 = 128.0;
/// How long to watch before anything goes wrong, and then after each trouble.
const STEADY: Duration = Duration::from_secs(15);
const TROUBLE: Duration = Duration::from_secs(12);

#[derive(Debug, Serialize)]
struct BrowserReport {
    name: String,
    kind: Kind,
    access: Access,
    /// Its processes together get only as much of a core as a simulated phone.
    is_slow: bool,
    first_frame_ms: Option<u64>,
    /// When it began to load the page.
    begun: f64,
    attempts: Vec<Attempt>,
    /// While nothing went wrong.
    frames_per_s: f64,
    /// Between its first frame and the steady time.
    searching_gap_ms: Option<u64>,
    longest_gap_ms: Option<u64>,
    /// Time the page took to check frames, in percent of a core.
    checking_percent: f64,
    /// How often the page had to run at all.
    events_per_s: f64,
    /// All processes of the browser.
    cpu_percent: f64,
    wakeups_per_s: f64,
    peak_memory_mb: u64,
    /// The longest time without a new frame after each trouble, if it concerned this browser.
    gaps_ms: Vec<Option<u64>>,
    /// The longest that a hostile gateway served it, beside others or not.
    hostile_stay_ms: u64,
    /// Whom it left for another during the steady time.
    left_in_steady_time: BTreeSet<String>,
    served_in_steady_time: BTreeSet<String>,
    barred: Vec<String>,
    local_candidates: Vec<String>,
}

#[derive(Debug, Serialize)]
struct GatewayReport {
    name: String,
    cpu_percent: f64,
    peak_memory_mb: f64,
}

pub async fn run(
    scenario: Scenario,
    seed: u64,
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    const LATECOMER: usize = 10;

    let is_hostile = scenario == Scenario::Hostile;
    // Without the helper. Of the hostile ones, the last does not send anything wrong.
    let gateway_count = if is_hostile { 4 } else { 3 };
    let hostile_count = if is_hostile { 3 } else { 0 };
    let mut random = Random(seed);
    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let relay_args = relay.args()?;
    let relay_args = || relay_args.iter().map(String::as_str);
    let cgroups = Cgroups::new()?;
    let host = HostProbe::start();

    let mut publisher = Node::new(
        &network,
        "publisher".into(),
        home(20_000, 10),
        Access::Home,
        dir,
    )
    .await?;
    let mut gateways = Vec::new();
    for index in 0..=gateway_count {
        // The last one is the helper.
        let (name, access) = match index {
            _ if index == gateway_count => ("helper".into(), Access::Public),
            _ => (format!("gateway{index}"), Access::Home),
        };
        let mut link = home(80_000, 10 + random.below(31) as u32);
        if is_hostile && index == hostile_count {
            link.loss_pct = 2.0;
        }
        gateways.push(Node::new(&network, name, link, access, dir).await?);
    }
    let mut browsers = Vec::new();
    // One more comes in the middle of the attack.
    for index in 0..10 + usize::from(is_hostile) {
        let kind = [Kind::Chromium, Kind::Firefox][index % 2];
        let (access, link) = match index {
            0..6 | LATECOMER => (Access::Home, home(5_000, 10 + random.below(41) as u32)),
            _ => (Access::Carrier, PHONE),
        };
        let is_slow = (8..10).contains(&index);
        let name = format!("{kind:?}{index}").to_lowercase();
        let mut browser = Browser::new(&network, &name, kind, link, access, dir).await?;
        let cpu_percent = if is_slow { PHONE_CPU_PERCENT } else { 400 };
        browser.cgroup = Some(cgroups.limited(&name, cpu_percent, 2_048)?);
        browsers.push((browser, is_slow));
    }
    let mut attacker = Node::new(
        &network,
        "attacker".into(),
        home(20_000, 10),
        Access::Public,
        dir,
    )
    .await?;

    let mut args = vec![
        "publish",
        "--bitrate",
        BITRATE,
        "--upload-kbit",
        "15000",
        "--browsers=0",
    ];
    args.extend(relay_args());
    publisher.start(galt, &args)?;
    let link = publisher.link().await?;
    let hostile_program = std::env::current_exe()?.with_file_name("galtsim-hostile");
    let mut links = Vec::new();
    for (index, node) in gateways.iter_mut().enumerate() {
        let mut args = vec![link.as_str(), "--upload-kbit", "60000"];
        let spoils = ["forge", "alter", "withhold"]
            .get(index)
            .filter(|_| is_hostile);
        if let Some(how) = spoils {
            args.extend(["--gateway", how]);
            args.extend(relay_args());
            node.start(&hostile_program, &args)?;
        } else {
            // The helper has too few for all, so that the others have to serve some.
            let slots = match (index == gateway_count, is_hostile) {
                (true, false) => "--browsers=1",
                (true, true) => "--browsers=4",
                (false, _) => "--browsers=10",
            };
            args.insert(0, "relay");
            args.push(slots);
            args.extend(relay_args());
            node.start(galt, &args)?;
        }
        links.push(node.web_link().await?);
    }
    // Until all know of each other, as in a broadcast that has gone on for a while.
    sleep(Duration::from_secs(10)).await;

    let mut relayed_until = vec![relay.relayed_bytes()?];
    for (index, (browser, _)) in browsers.iter_mut().take(LATECOMER).enumerate() {
        // The same number each start at one that will fail them.
        let first = index / 2 % hostile_count.max(2);
        browser
            .open(page, &[&relay], &links[first], View::PROBE)
            .await?;
        sleep(Duration::from_millis(500)).await;
    }
    let until = Instant::now() + Duration::from_secs(25);
    while Instant::now() < until && !browsers[..LATECOMER].iter().all(|(b, _)| b.has_frames()) {
        sleep(Duration::from_millis(200)).await;
    }

    if is_hostile {
        // The last ones still have to get away from those that fail them.
        sleep(TROUBLE).await;
    }
    for gateway in &mut gateways {
        gateway.start_counting()?;
    }
    let use_of = |browsers: &[(Browser, bool)]| -> anyhow::Result<Vec<Usage>> {
        let cgroups = browsers.iter().filter_map(|(b, _)| b.cgroup.as_deref());
        cgroups.map(Usage::of_cgroup).collect()
    };
    let received = |browsers: &[(Browser, bool)]| -> u64 {
        let reports = browsers.iter().filter_map(|(browser, _)| browser.last());
        reports.map(|report| report.total.bytes).sum()
    };
    let received_before = received(&browsers);
    relayed_until.push(relay.relayed_bytes()?);
    let (usage, steady_ms) = (use_of(&browsers)?, now_ms());
    sleep(STEADY).await;
    let (used, steady_ms) = (use_of(&browsers)?, steady_ms..now_ms());

    let received = received(&browsers) - received_before;
    relayed_until.push(relay.relayed_bytes()?);
    let mut troubles = Vec::new();
    if is_hostile {
        let mut args = vec![
            link.as_str(),
            "--upload-kbit",
            "0",
            "--attack",
            &links[gateway_count],
        ];
        args.extend(relay_args());
        attacker.start(&hostile_program, &args)?;
        let begun = now_ms();
        sleep(TROUBLE).await;
        // It knows only the gateway under attack.
        browsers[LATECOMER]
            .0
            .open(page, &[&relay], &links[gateway_count], View::PROBE)
            .await?;
        sleep(TROUBLE).await;
        troubles.push((begun..now_ms(), None));
    } else {
        for how in ["silent", "killed"] {
            let (peer, index) = busiest(&browsers, &gateways[..gateway_count])?;
            println!("{} goes {how}", gateways[index].name);
            let begun = Instant::now();
            let begun_ms = now_ms();
            if how == "silent" {
                silence(&gateways[index].device).await?;
            } else {
                gateways[index].stop().await?;
            }
            sleep_until(begun + TROUBLE).await;
            troubles.push((begun_ms..now_ms(), Some(peer)));
        }
    }
    for gateway in &mut gateways {
        gateway.stop_counting()?;
    }

    let hostile: BTreeSet<String> = gateways[..hostile_count]
        .iter()
        .map(|gateway| anyhow::Ok(gateway.log()?.peer))
        .collect::<anyhow::Result<_>>()?;
    let seconds = STEADY.as_secs_f64();
    let mut reports = Vec::new();
    for (index, (browser, is_slow)) in browsers.iter_mut().enumerate() {
        let seen = browser.reports();
        browser.stop().await?;
        let last = seen.iter().rfind(|report| report.error.is_none());
        let last = last.cloned().unwrap_or_default();
        let steady = |value: fn(&Report) -> f64| {
            let mut within = seen.iter().filter(|report| steady_ms.contains(&report.now));
            let first = within.next();
            let ends = first.zip(within.next_back());
            ends.map_or(0.0, |(first, last)| {
                (value(last) - value(first)) * 1e3 / (last.now - first.now) as f64
            })
        };
        let is_late = index == LATECOMER;
        let gap = |(span, peer): &(Range<u64>, Option<String>)| {
            let concerns = match peer {
                Some(peer) => serving_at(&seen, span.start).as_ref() == Some(peer),
                None => !is_late,
            };
            concerns.then(|| longest_gap_ms(&seen, span))
        };
        let (before, after) = (usage[index], used[index]);
        reports.push(BrowserReport {
            name: browser.name.clone(),
            kind: browser.kind,
            access: browser.access,
            is_slow: *is_slow,
            first_frame_ms: last.first_ms,
            begun: last.begun,
            attempts: last.attempts,
            frames_per_s: steady(|report| report.total.frames as f64),
            searching_gap_ms: {
                let first = arrivals(&seen).next().filter(|_| !is_late);
                first.map(|(at, _)| longest_gap_ms(&seen, &(*at..steady_ms.start)))
            },
            longest_gap_ms: (!is_late).then(|| longest_gap_ms(&seen, &steady_ms)),
            checking_percent: steady(|report| report.total.checking_ms) / 10.0,
            events_per_s: steady(|report| (report.total.messages + report.total.timers) as f64),
            cpu_percent: (after.cpu_ms - before.cpu_ms) as f64 / seconds / 10.0,
            // A thread that ended takes its count with it.
            wakeups_per_s: after.wakeups.saturating_sub(before.wakeups) as f64 / seconds,
            peak_memory_mb: after.peak_memory_kb >> 10,
            gaps_ms: troubles.iter().map(gap).collect(),
            hostile_stay_ms: longest_stay_ms(&seen, &hostile),
            served_in_steady_time: arrivals(&seen)
                .filter(|(at, _)| steady_ms.contains(at))
                .map(|(_, peer)| peer.clone())
                .collect(),
            left_in_steady_time: {
                let within = arrivals(&seen).filter(|(at, _)| steady_ms.contains(at));
                let served: Vec<&String> = within.map(|(_, peer)| peer).collect();
                let changes = served.windows(2).filter(|pair| pair[0] != pair[1]);
                changes.map(|pair| pair[0].clone()).collect()
            },
            barred: last.barred,
            local_candidates: seen
                .iter()
                .flat_map(|report| &report.paths)
                .filter_map(|path| path.local.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
        });
    }
    relayed_until.push(relay.relayed_bytes()?);
    // Introductions, and an attacker, go through it before and after.
    let relayed = relayed_until[2] - relayed_until[1];
    let measured = (STEADY + 2 * TROUBLE).as_secs_f64();
    let gateway_reports: Vec<GatewayReport> = gateways
        .iter()
        .map(|gateway| GatewayReport {
            name: gateway.name.clone(),
            cpu_percent: gateway.usage.cpu_ms as f64 / measured / 10.0,
            peak_memory_mb: gateway.usage.peak_memory_kb as f64 / 1024.0,
        })
        .collect();
    let spoilers: BTreeSet<String> = if is_hostile {
        let spoilers = gateways[..2]
            .iter()
            .map(|gateway| anyhow::Ok(gateway.log()?.peer));
        spoilers.collect::<anyhow::Result<_>>()?
    } else {
        BTreeSet::new()
    };
    let lossy = BTreeSet::from([gateways[hostile_count].log()?.peer]);
    for node in gateways.iter_mut().chain([&mut publisher, &mut attacker]) {
        node.stop().await?;
    }
    let host = host.finish()?;

    let of_all = |check: &dyn Fn(&BrowserReport) -> bool| reports.iter().all(check);
    let relayed_percent = relayed as f64 * 100.0 / received.max(1) as f64;
    let bars_only_spoilers = |report: &BrowserReport| {
        let mut barred = report.barred.iter();
        barred.all(|line| spoilers.iter().any(|peer| line.starts_with(peer)))
    };
    let is_barred = |peer: &String| {
        let mut barred = reports.iter().flat_map(|report| &report.barred);
        barred.any(|line| line.starts_with(peer))
    };
    let checks: BTreeMap<&str, bool> = BTreeMap::from([
        (
            "first frame within 5 s",
            of_all(&|r| r.is_slow || r.first_frame_ms.is_some_and(|ms| ms <= FIRST_FRAME_MS)),
        ),
        (
            "at most 5 s without a frame, whatever happens",
            of_all(&|r| {
                let gaps = r.gaps_ms.iter().flatten();
                let gaps = gaps.chain(&r.searching_gap_ms).chain(&r.longest_gap_ms);
                r.is_slow || gaps.max().is_none_or(|gap| *gap <= LONGEST_GAP_MS)
            }),
        ),
        (
            "every trouble concerned a browser",
            (0..troubles.len()).all(|t| reports.iter().any(|r| r.gaps_ms[t].is_some())),
        ),
        (
            "checking takes at most 10% of a core",
            of_all(&|r| r.is_slow || r.checking_percent <= CHECKING_PERCENT),
        ),
        (
            "no media went through a relay",
            relayed_percent <= RELAYED_PERCENT
                && of_all(&|r| r.local_candidates.iter().all(|kind| kind != "relay")),
        ),
        (
            "whoever sends a bad frame is barred, and nobody else",
            of_all(&bars_only_spoilers) && spoilers.iter().all(is_barred),
        ),
        (
            "nobody stays with a hostile gateway",
            of_all(&|r| r.hostile_stay_ms <= LONGEST_STAY_MS),
        ),
        (
            "nobody leaves an honest gateway while all is well",
            of_all(&|r| r.is_slow || r.left_in_steady_time.is_subset(&hostile)),
        ),
        (
            "an honest gateway on a lossy link keeps browsers all the time",
            !is_hostile || {
                let served = reports.iter().map(|r| &r.served_in_steady_time);
                served.filter(|by| **by == lossy).count() >= 3
            },
        ),
        (
            "gateways stay within 128 MB",
            gateway_reports
                .iter()
                .all(|g| g.peak_memory_mb <= GATEWAY_MEMORY_MB),
        ),
    ]);
    for report in &reports {
        println!("{report:?}");
    }
    for report in &gateway_reports {
        println!("{report:?}");
    }
    println!(
        "relayed {relayed} bytes in the steady time, {relayed_percent:.3}% of what browsers got"
    );
    println!(
        "relayed before the browsers, until all had frames, until the troubles, in all: {relayed_until:?}"
    );
    for (name, pass) in &checks {
        println!("{}: {name}", if *pass { "ok" } else { "FAILED" });
    }
    let verdict = if !host.kept_up() {
        Verdict::Invalid
    } else if checks.values().all(|pass| *pass) {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    let report = serde_json::json!({
        "checks": checks,
        "host": host,
        "browsers": reports,
        "gateways": gateway_reports,
        "troubles_ms": troubles.iter().map(|(span, _)| span.start).collect::<Vec<_>>(),
        "received_bytes": received,
        "relayed_bytes": relayed,
        "relayed_percent": relayed_percent,
        "relayed_until_bytes": relayed_until,
    });
    Ok((verdict, report))
}

pub(super) fn now_ms() -> u64 {
    now_us() / 1_000
}

/// The gateway that serves most browsers, by name and index.
pub(super) fn busiest(
    browsers: &[(Browser, bool)],
    gateways: &[Node],
) -> anyhow::Result<(String, usize)> {
    let mut count = BTreeMap::new();
    for (browser, _) in browsers {
        if let Some(peer) = browser.last().and_then(|report| report.serving) {
            *count.entry(peer).or_insert(0) += 1;
        }
    }
    let mut busiest = None;
    for (index, gateway) in gateways.iter().enumerate() {
        let peer = gateway.log()?.peer;
        let served = count.get(&peer).copied().unwrap_or(0);
        if busiest.as_ref().is_none_or(|(most, _)| served > *most) {
            busiest = Some((served, (peer, index)));
        }
    }
    let busiest = busiest.filter(|(served, _)| *served > 0);
    busiest
        .map(|(_, gateway)| gateway)
        .ok_or_else(|| anyhow::anyhow!("no gateway serves anybody"))
}

fn arrivals(reports: &[Report]) -> impl Iterator<Item = &(u64, String)> {
    reports.iter().flat_map(|report| &report.seen)
}

/// Who sent the last new frame before that time.
pub(super) fn serving_at(reports: &[Report], at_ms: u64) -> Option<String> {
    let before = arrivals(reports).filter(|(at, _)| *at <= at_ms).last();
    before.map(|(_, peer)| peer.clone())
}

/// The longest time in which these gateways sent new frames, with no pause as long as a trial of another one.
fn longest_stay_ms(reports: &[Report], gateways: &BTreeSet<String>) -> u64 {
    const PAUSE_MS: u64 = 5_000;

    let (mut begun, mut last, mut longest) = (0, 0, 0);
    for (at, _) in arrivals(reports).filter(|(_, peer)| gateways.contains(peer)) {
        if *at > last + PAUSE_MS {
            begun = *at;
        }
        last = *at;
        longest = longest.max(last - begun);
    }
    longest
}

/// The longest time within `span` without a new frame.
pub(super) fn longest_gap_ms(reports: &[Report], span: &Range<u64>) -> u64 {
    // The last second may not have been reported yet.
    let end = span.end - 1_500;
    let mut last = span.start;
    let mut longest = 0;
    let within = arrivals(reports).map(|(at, _)| *at);
    for at in within
        .filter(|at| (span.start..end).contains(at))
        .chain([end])
    {
        longest = longest.max(at.saturating_sub(last));
        last = at;
    }
    longest
}
