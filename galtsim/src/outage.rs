// SPDX-License-Identifier: AGPL-3.0-only

//! The line of the publisher or of a viewer that is dead for a while, as when a router starts again.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::Context;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio::time::sleep;

use crate::host::HostProbe;
use crate::network::{Access, Link, Network, restore, silence};
use crate::relay::Relay;
use crate::server::judge;
use crate::swarm::Node;
use crate::{Verdict, now_us};

const LINK: Link = Link {
    up_kbit: 20_000,
    down_kbit: 50_000,
    delay_ms: 20,
    loss_pct: 0.0,
};
const BEFORE: Duration = Duration::from_secs(15);
/// How long after the line is back somebody new comes, and how long all watch.
const NEWCOMER: Duration = Duration::from_secs(3);
const AFTER: Duration = Duration::from_secs(40);
const MAX_BACK_MS: u64 = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum Who {
    Publisher,
    Viewer,
}

#[derive(Debug, Serialize)]
struct Outage {
    who: Who,
    seconds: u64,
    /// From when the line was back until frames arrived again, for each viewer that had none.
    back_ms: Vec<Option<u64>>,
    /// The longest time without a frame after that.
    gap_ms: u64,
    /// How long somebody who came soon after waited for the first frame.
    newcomer_ms: Option<u64>,
}

pub async fn run(galt: &Path, dir: &Path) -> anyhow::Result<(Verdict, Value)> {
    let host = HostProbe::start();
    let mut measuring = JoinSet::new();
    for who in [Who::Publisher, Who::Viewer] {
        for seconds in [10, 30, 60] {
            let dir = dir.join(format!("{who:?}{seconds}").to_lowercase());
            let galt = galt.to_owned();
            measuring.spawn(async move { measure(who, seconds, &galt, &dir).await });
        }
    }
    let mut outages = Vec::new();
    while let Some(outage) = measuring.join_next().await {
        outages.push(outage??);
    }
    let host = host.finish()?;
    outages.sort_by_key(|outage| (outage.who, outage.seconds));
    for outage in &outages {
        println!("{outage:?}");
    }
    let is_soon = |ms: &Option<u64>| ms.is_some_and(|ms| ms <= MAX_BACK_MS);
    let all = |holds: &dyn Fn(&Outage) -> bool| outages.iter().all(holds);
    let checks = BTreeMap::from([
        (
            "frames arrive again within 10 s",
            all(&|outage| outage.back_ms.iter().all(is_soon)),
        ),
        (
            "at most 3 s without a frame after that",
            all(&|outage| outage.gap_ms <= 3_000),
        ),
        (
            "a newcomer has a frame within 10 s",
            all(&|outage| is_soon(&outage.newcomer_ms)),
        ),
    ]);
    let report = json!({ "checks": checks, "outages": outages, "host": host });
    Ok((judge(&checks, &host), report))
}

async fn measure(who: Who, seconds: u64, galt: &Path, dir: &Path) -> anyhow::Result<Outage> {
    std::fs::create_dir_all(dir)?;
    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let relays = relay.args()?;
    let relays: Vec<&str> = relays.iter().map(String::as_str).collect();
    let mut publisher = Node::new(&network, "publisher".into(), LINK, Access::Home, dir).await?;
    let mut viewers = Vec::new();
    for (index, access) in [Access::Home, Access::Home, Access::Carrier, Access::Home]
        .into_iter()
        .enumerate()
    {
        let name = format!("viewer{index}");
        viewers.push(Node::new(&network, name, LINK, access, dir).await?);
    }
    let mut newcomer = viewers.pop().context("there are four")?;
    publisher.start(galt, &[&["publish"], &relays[..]].concat())?;
    let link = publisher.link().await?;
    let watch = ["watch", &link, "--upload-kbit", "20000"];
    let watch = [&watch, &relays[..]].concat();
    for viewer in &mut viewers {
        viewer.start(galt, &watch)?;
    }
    sleep(BEFORE).await;
    let device = match who {
        Who::Publisher => &publisher.device,
        Who::Viewer => &viewers[0].device,
    };
    silence(device).await?;
    sleep(Duration::from_secs(seconds)).await;
    restore(device, LINK).await?;
    let restored = now_us();
    sleep(NEWCOMER).await;
    newcomer.start(galt, &watch)?;
    sleep(AFTER).await;
    let end = now_us();
    let affected = match who {
        Who::Publisher => viewers.len(),
        Who::Viewer => 1,
    };
    let mut back_ms = Vec::new();
    let mut gap_ms = 0;
    for viewer in &mut viewers[..affected] {
        viewer.stop().await?;
        let log = viewer.log()?;
        let mut arrivals = log.frames.iter().map(|frame| frame.logged_us);
        let back = arrivals.find(|at| *at >= restored);
        back_ms.push(back.map(|at| (at - restored) / 1_000));
        if let Some(back) = back {
            gap_ms = gap_ms.max(log.longest_gap_us(&(back..end)) / 1_000);
        }
    }
    newcomer.stop().await?;
    let first = newcomer.log()?.frames.first().map(|frame| frame.logged_us);
    let newcomer_ms = first.map(|at| (at - newcomer.started_us) / 1_000);
    for node in viewers[affected..].iter_mut().chain([&mut publisher]) {
        node.stop().await?;
    }
    Ok(Outage {
        who,
        seconds,
        back_ms,
        gap_ms,
        newcomer_ms,
    })
}
