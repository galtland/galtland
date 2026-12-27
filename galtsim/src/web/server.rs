// SPDX-License-Identifier: AGPL-3.0-only

//! A broadcast that needs nothing but two servers of our own. Everybody has the page from them, and everybody is behind
//! a router. One server is killed while people watch, and later the other one.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use galtcore::random::Random;
use serde::Serialize;
use serde_json::json;
use tokio::time::{Instant, sleep, sleep_until};

use super::broadcast::{Broadcast, publisher};
use super::browser::{Browser, Kind, Report, View};
use super::home;
use super::watch::{busiest, longest_gap_ms, now_ms, serving_at};
use crate::Verdict;
use crate::host::HostProbe;
use crate::measure::{DEADLINE_US, delivery};
use crate::network::{Access, Network};
use crate::relay::Relay;
use crate::swarm::Node;

const FIRST_FRAME_MS: u64 = 5_000;
/// For whoever comes while everybody still looks for the other server.
const FIRST_FRAME_IN_TROUBLE_MS: u64 = 10_000;
/// When a gateway is lost, and when a server is.
const LONGEST_GAP_MS: u64 = 5_000;
const LONGEST_STOP_MS: u64 = 1_000;
const RELAYED_PERCENT: f64 = 1.0;
const STEADY: Duration = Duration::from_secs(15);
/// After a server is gone, one comes at once and one when all have found the other server.
const AT_ONCE: Duration = Duration::from_secs(2);
const LATER: Duration = Duration::from_secs(20);
const TROUBLE: Duration = Duration::from_secs(35);

#[derive(Debug, Serialize)]
struct Watched {
    name: String,
    first_frame_ms: Option<u64>,
    /// The longest time without a new frame, by what happened. Whoever was not there yet has none.
    gaps_ms: BTreeMap<&'static str, u64>,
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
    let near = Relay::add(&network, "server0", 10, dir).await?;
    let far = Relay::add(&network, "server1", 30, dir).await?;
    let settings = |other: &Relay| {
        let page = page.canonicalize()?;
        let other = other.ip;
        anyhow::Ok(format!(
            "other_servers = ['{other}']\npage = '{}'",
            page.display()
        ))
    };
    let host = HostProbe::start();

    let node = |name: &str, link| Node::new(&network, name.into(), link, Access::Home, dir);
    let mut gateways = Vec::new();
    for index in 0..3 {
        gateways.push(node(&format!("gateway{index}"), link(80_000)).await?);
    }
    let mut viewers = Vec::new();
    // The last two come when a server is gone.
    for index in 0..6 {
        viewers.push(node(&format!("viewer{index}"), link(10_000)).await?);
    }
    let mut browsers = Vec::new();
    // Here it is the last four.
    for index in 0..10 {
        let kind = [Kind::Chromium, Kind::Firefox][index % 2];
        let name = format!("{kind:?}{index}").to_lowercase();
        let access = [Access::Home, Access::Carrier][index / 2 % 2];
        let browser = Browser::new(&network, &name, kind, link(5_000), access, dir).await?;
        browsers.push((browser, false));
    }
    let mut served = Vec::new();
    for kind in [Kind::Chromium, Kind::Firefox] {
        let name = format!("served-{kind:?}").to_lowercase();
        served.push(Browser::new(&network, &name, kind, link(5_000), Access::Home, dir).await?);
    }
    near.run(&settings(&far)?).await?;
    far.run(&settings(&near)?).await?;

    let names = [near.ip.to_string(), far.ip.to_string()];
    let ca = [&near, &far].map(|server| server.ca.display().to_string());
    let trust = ["--relay-ca", &ca[0], "--relay-ca", &ca[1]];
    let mut args = Vec::new();
    for (name, ca) in names.iter().zip(&ca) {
        args.extend(["--server", name, "--relay-ca", ca].map(str::to_owned));
    }
    let publisher = publisher(&network, dir).await?;
    let mut broadcast = Broadcast::start(publisher, &args, 0, None, galt, dir).await?;
    // The link names the servers, so nobody else has to.
    let link = broadcast.publisher.link().await?;
    let mut links = Vec::new();
    for gateway in &mut gateways {
        let mut args = vec!["relay", &link, "--upload-kbit", "60000", "--browsers=10"];
        args.extend(trust);
        gateway.start(galt, &args)?;
        let (page, link) = gateway.page_and_link().await?;
        anyhow::ensure!(
            page.is_empty(),
            "vouches for {page}, which only the link named"
        );
        links.push(link);
    }
    let mut args = vec!["watch", &link, "--upload-kbit", "10000"];
    args.extend(trust);
    let latecomers = viewers.split_off(4);
    for viewer in &mut viewers {
        viewer.start(galt, &args)?;
    }
    let mut latecomers = latecomers.into_iter();
    sleep(Duration::from_secs(10)).await;

    let servers = [&near, &far];
    let stun = servers.map(|server| (server.ip, 3478).into());
    let view = View::Probe {
        only: false,
        stun: &stun,
    };
    let before_browsers = near.relayed_bytes()? + far.relayed_bytes()?;
    // Nothing of the simulator is in these two. The first is asked what it shows.
    let mut remote = served[0].steer().await?;
    served[0]
        .open(page, &servers, &links[0], View::Steered)
        .await?;
    remote.attach().await?;
    remote
        .call(
            "Page.navigate",
            json!({"url": format!("{}#{}", near.url, links[0])}),
        )
        .await?;
    // Without a finger, the browser lets it play only in silence.
    let shows = "(() => { const v = document.querySelector('video'); const b = document.getElementById('begin'); \
                 v.muted = true; if (!b.hidden) b.click(); return v.currentTime; })()";
    served[1]
        .open(page, &servers, &links[0], View::Served)
        .await?;
    let until = Instant::now() + Duration::from_secs(20);
    let mut shown = vec![None];
    let mut gets_page = 0;
    while Instant::now() < until && (gets_page < 2 || shown[0] <= Some(0.0)) {
        sleep(Duration::from_millis(500)).await;
        shown = vec![remote.ask(shows).await?.as_f64()];
        gets_page = gateways.iter().map(Node::browsers_served).sum();
    }
    for (index, (browser, _)) in browsers.iter_mut().take(6).enumerate() {
        browser
            .open(page, &servers, &links[index % 3], view)
            .await?;
        sleep(Duration::from_millis(500)).await;
    }
    let until = Instant::now() + Duration::from_secs(20);
    while Instant::now() < until && !browsers[..6].iter().all(|(b, _)| b.has_frames()) {
        sleep(Duration::from_millis(200)).await;
    }
    sleep(Duration::from_secs(3)).await;

    let mut spans = Vec::new();
    let received = |browsers: &[(Browser, bool)]| -> u64 {
        let reports = browsers.iter().filter_map(|(browser, _)| browser.last());
        reports.map(|report| report.total.bytes).sum()
    };
    let begun_us = crate::now_us();
    let relayed = near.relayed_bytes()? + far.relayed_bytes()?;
    let (begun, before) = (now_ms(), received(&browsers));
    sleep(STEADY).await;
    spans.push(("nothing", begun..now_ms()));
    let relayed = near.relayed_bytes()? + far.relayed_bytes()? - relayed;
    let relayed_percent = relayed as f64 * 100.0 / (received(&browsers) - before).max(1) as f64;
    let page_bytes = near.numbers()?["page_bytes"].as_u64();

    shown.push(remote.ask(shows).await?.as_f64());
    let mut next = 6;
    let mut came_us = Vec::new();
    let mut lost = None;
    for (what, gone, left) in [("server0", &near, &far), ("server1", &far, &near)] {
        println!("{what} is killed");
        let (begun, begun_ms) = (Instant::now(), now_ms());
        gone.kill().await?;
        for (when, link) in [(AT_ONCE, 1), (LATER, 2)] {
            sleep_until(begun + when).await;
            // The page still names both.
            let (browser, _) = &mut browsers[next];
            browser.open(page, &servers, &links[link], view).await?;
            next += 1;
        }
        let mut latecomer = latecomers.next();
        if let Some(viewer) = &mut latecomer {
            came_us.push(crate::now_us());
            viewer.start(galt, &args)?;
        }
        viewers.extend(latecomer);
        sleep_until(begun + TROUBLE).await;
        spans.push((what, begun_ms..now_ms()));
        shown.push(remote.ask(shows).await?.as_f64());
        if lost.is_none() {
            // Now all have to find each other without the server they began with.
            let (peer, index) = busiest(&browsers, &gateways)?;
            println!("{} is killed", gateways[index].name);
            let begun = now_ms();
            gateways[index].stop().await?;
            sleep(Duration::from_secs(12)).await;
            spans.push(("gateway", begun..now_ms()));
            lost = Some(peer);
            gone.run(&settings(left)?).await?;
            // iroh looks at each server again every half minute.
            sleep(Duration::from_secs(10)).await;
        }
    }
    let ended_us = crate::now_us();
    sleep(Duration::from_micros(DEADLINE_US)).await;

    let mut reports = Vec::new();
    for (index, (browser, _)) in browsers.iter_mut().enumerate() {
        let seen: Vec<Report> = browser.reports();
        browser.stop().await?;
        let last = seen.iter().rfind(|report| report.error.is_none());
        let first_frame_ms = last.and_then(|last| last.first_ms);
        let came = last.map_or(u64::MAX, |last| {
            last.begun as u64 + first_frame_ms.unwrap_or(0)
        });
        let there = spans.iter().filter(|(what, span)| {
            let concerns = *what != "gateway" || serving_at(&seen, span.start) == lost;
            concerns && (index < 6 || came < span.start)
        });
        reports.push(Watched {
            name: browser.name.clone(),
            first_frame_ms,
            gaps_ms: there
                .map(|(what, span)| (*what, longest_gap_ms(&seen, span)))
                .collect(),
        });
    }
    broadcast.is_on()?;
    let published = broadcast.publisher.log()?.frames;
    let mut nodes = Vec::new();
    let mut is_full = true;
    for (index, viewer) in viewers.iter_mut().enumerate() {
        let log = viewer.log()?;
        let from_us = index
            .checked_sub(4)
            .map_or(begun_us, |late| came_us[late] + 10_000_000);
        let got = delivery(&published, &log.frames, &(from_us..ended_us));
        println!("{}: {} of {}", viewer.name, got.on_time, got.expected);
        is_full &= got.expected > 0 && got.on_time * 1_000 >= got.expected * 999;
        let first = log.frames.first();
        nodes.push(Watched {
            name: viewer.name.clone(),
            first_frame_ms: first.map(|frame| (frame.logged_us - viewer.started_us) / 1_000),
            gaps_ms: spans
                .iter()
                .filter(|(_, span)| from_us / 1_000 <= span.start)
                .map(|(what, span)| (*what, span.start * 1_000..span.end * 1_000))
                .map(|(what, span)| (what, log.longest_gap_us(&span) / 1_000))
                .collect(),
        });
        viewer.stop().await?;
    }
    for browser in &mut served {
        browser.stop().await?;
    }
    broadcast.stop().await?;
    for node in &mut gateways {
        node.stop().await?;
    }
    let host = host.finish()?;

    let everybody = || reports.iter().chain(&nodes);
    let gaps = |what: &'static str| everybody().filter_map(move |w| w.gaps_ms.get(what));
    let within = |watched: &Watched, most| watched.first_frame_ms.is_some_and(|ms| ms <= most);
    let checks: BTreeMap<&str, bool> = BTreeMap::from([
        (
            "first frame within 5 s",
            reports[..6]
                .iter()
                .chain([&reports[7], &reports[9]])
                .all(|r| within(r, FIRST_FRAME_MS)),
        ),
        (
            "who comes at once after a server is gone gets in within 10 s",
            [&reports[6], &reports[8]]
                .iter()
                .all(|r| within(r, FIRST_FRAME_IN_TROUBLE_MS)),
        ),
        (
            "nobody who watches notices that a server is gone",
            ["nothing", "server0", "server1"].iter().all(|what| {
                gaps(what).count() >= 10 && gaps(what).all(|ms| *ms <= LONGEST_STOP_MS)
            }),
        ),
        (
            "at most 5 s without a frame when a gateway is lost",
            gaps("gateway").all(|ms| *ms <= LONGEST_GAP_MS)
                && reports.iter().any(|r| r.gaps_ms.contains_key("gateway")),
        ),
        ("nodes get 99.9% of the frames in time", is_full),
        (
            "no media went through a server",
            relayed_percent <= RELAYED_PERCENT,
        ),
        (
            "the page from the server itself plays in both browsers, and goes on",
            gets_page >= 2 && {
                // Between the first two it is only the steady time.
                let mut pairs = shown.windows(2);
                pairs.all(|pair| pair[1] > pair[0].map(|before| before + 10.0))
            },
        ),
    ]);
    for report in everybody() {
        println!("{report:?}");
    }
    println!(
        "relayed {relayed} bytes in the steady time, {relayed_percent:.3}%; the page from the server showed {shown:?}"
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
    let report = json!({
        "checks": checks,
        "host": host,
        "browsers": reports,
        "nodes": nodes,
        "relayed_percent": relayed_percent,
        "relayed_before_browsers": before_browsers,
        "page_bytes": page_bytes,
        "shown_s": shown,
    });
    Ok((verdict, report))
}
