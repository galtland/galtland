// SPDX-License-Identifier: AGPL-3.0-only

//! How long people wait for the picture with a page that names no server, and a publisher that uses the public relays of
//! the iroh project, as the page does then. Stand-ins for them are as far away as the real ones. One answers late, and
//! one not at all.

use std::collections::BTreeMap;
use std::net::ToSocketAddrs;
use std::path::Path;
use std::time::Duration;

use anyhow::Context;
use serde::Serialize;
use tokio::time::{Instant, sleep};

use super::broadcast::Broadcast;
use super::browser::{Attempt, Browser, Kind, View};
use super::home;
use crate::Verdict;
use crate::host::HostProbe;
use crate::measure::quantile;
use crate::network::{Access, Network, silence};
use crate::relay::Relay;
use crate::swarm::{Node, PHONE};

/// What 95% may wait at most.
const FIRST_PICTURE_MS: u64 = 5_000;

#[derive(Debug, Serialize)]
struct Start {
    name: String,
    access: Access,
    /// From the start of loading the page to its first frame and to the first picture.
    frame_ms: Option<u64>,
    picture_ms: Option<u64>,
    /// Until its last report.
    watched_ms: u64,
    /// How long after the start each step was done, for every attempt.
    steps: Vec<BTreeMap<String, u64>>,
}

pub async fn run(
    seed: u64,
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    /// Each with the delay to it in one direction.
    const RELAYS: [(&str, &str, u32); 4] = [
        ("east", "use1-1.relay.n0.iroh.link.", 60),
        ("europe", "euc1-1.relay.n0.iroh.link.", 100),
        ("west", "usw1-1.relay.n0.iroh.link.", 700),
        ("asia", "aps1-1.relay.n0.iroh.link.", 150),
    ];
    const ROUNDS: usize = 5;
    /// From the start of loading the page. Before that, a browser starts, which can take long on a busy computer.
    const PATIENCE: Duration = Duration::from_secs(12);
    const LONGEST_START: Duration = Duration::from_secs(15);
    /// Until the publisher has noticed that the last browsers are gone, which take its slots until then.
    const PAUSE: Duration = Duration::from_secs(9);

    let network = Network::new().await?;
    let mut relays = Vec::new();
    for (name, host, delay_ms) in RELAYS {
        let relay = Relay::stand_in(&network, name, delay_ms, dir, Some(host)).await?;
        relay.run("").await?;
        relays.push(relay);
    }
    let link = home(20_000, 10 + (seed % 20) as u32);
    let publisher = Node::new(&network, "publisher".into(), link, Access::Home, dir).await?;
    let mut browsers = Vec::new();
    for (name, kind, link, access) in [
        ("chromium", Kind::Chromium, home(20_000, 15), Access::Home),
        ("firefox", Kind::Firefox, home(20_000, 30), Access::Home),
        ("chromium-phone", Kind::Chromium, PHONE, Access::Carrier),
        ("firefox-phone", Kind::Firefox, PHONE, Access::Carrier),
    ] {
        browsers.push(Browser::new(&network, name, kind, link, access, dir).await?);
    }
    silence(&relays[3].device).await?;
    // The names must lead to the stand-ins and nowhere else.
    for relay in &relays {
        let host = relay.host.context("each has one")?;
        let found = publisher
            .device
            .run_sync(move || Ok((host, 443).to_socket_addrs()?.next()))?;
        anyhow::ensure!(
            found.is_some_and(|addr| addr.ip() == relay.ip),
            "{host} is at {found:?}"
        );
    }
    let mut args = vec!["--no-port-mapping".to_owned()];
    for relay in &relays {
        let host = relay.host.context("each has one")?;
        args.extend(["--relay".to_owned(), format!("https://{host}/")]);
        args.extend(["--relay-ca".to_owned(), relay.ca.display().to_string()]);
    }
    let mut broadcast = Broadcast::start(publisher, &args, 4, None, galt, dir).await?;
    let host = HostProbe::start();
    let stun = [(relays[0].ip, 3478).into(), (relays[1].ip, 3478).into()];
    let servers: Vec<&Relay> = relays.iter().collect();
    let mut starts = Vec::new();
    for _ in 0..ROUNDS {
        broadcast.is_on()?;
        for browser in &mut browsers {
            let view = View::Unset(&stun);
            browser.open(page, &servers, &broadcast.link, view).await?;
        }
        let until = Instant::now() + LONGEST_START + PATIENCE;
        let is_done = |browser: &Browser| {
            let start = start(browser);
            start.picture_ms.is_some() || start.watched_ms > PATIENCE.as_millis() as u64
        };
        while Instant::now() < until && !browsers.iter().all(is_done) {
            sleep(Duration::from_millis(100)).await;
        }
        for browser in &mut browsers {
            starts.push(start(browser));
            browser.stop().await?;
        }
        sleep(PAUSE).await;
    }
    broadcast.stop().await?;
    let host = host.finish()?;
    for start in &starts {
        println!("{start:?}");
    }
    let sorted = |of: fn(&Start) -> Option<u64>| {
        let mut all: Vec<u64> = starts.iter().map(|s| of(s).unwrap_or(u64::MAX)).collect();
        all.sort_unstable();
        all
    };
    let (frames, pictures) = (sorted(|s| s.frame_ms), sorted(|s| s.picture_ms));
    let numbers = |all: &[u64]| {
        serde_json::json!({
            "median": quantile(all, 0.5),
            "p95": quantile(all, 0.95),
            "worst": all.last(),
        })
    };
    let summary = serde_json::json!({
        "first_frame_ms": numbers(&frames),
        "first_picture_ms": numbers(&pictures),
    });
    println!("{summary}");
    let verdict = if !host.kept_up() {
        Verdict::Invalid
    } else if quantile(&pictures, 0.95).is_some_and(|ms| ms <= FIRST_PICTURE_MS) {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    let report = serde_json::json!({"summary": summary, "starts": starts, "host": host});
    Ok((verdict, report))
}

fn start(browser: &Browser) -> Start {
    let reports = browser.reports();
    let last = browser.last().unwrap_or_default();
    let mut pictures = reports.iter().flat_map(|report| &report.sight.pictures);
    let since = |at: u64| at.saturating_sub(last.begun as u64);
    let steps = |attempt: &Attempt| {
        let steps = attempt.steps.iter();
        steps.map(|(name, at)| (name.clone(), since(*at))).collect()
    };
    Start {
        name: browser.name.clone(),
        access: browser.access,
        frame_ms: last.first_ms,
        watched_ms: last.now.saturating_sub(last.begun as u64),
        picture_ms: pictures.next().map(|(at, ..)| since(*at as u64)),
        steps: last.attempts.iter().map(steps).collect(),
    }
}
