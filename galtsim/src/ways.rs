// SPDX-License-Identifier: AGPL-3.0-only

//! A publisher that viewers can reach in two ways, each of which dies in silence for a while.

use std::collections::BTreeMap;
use std::ops::Range;
use std::path::Path;
use std::time::Duration;

use serde::Serialize;
use serde_json::{Value, json};
use tokio::time::sleep;

use crate::host::HostProbe;
use crate::measure::delivery;
use crate::network::{Access, IFACE, Link, Network, SECOND_IFACE, restore_way, silence_way};
use crate::relay::Relay;
use crate::server::judge;
use crate::swarm::Node;
use crate::{Verdict, now_us};

const SLOW: Link = Link {
    up_kbit: 20_000,
    down_kbit: 50_000,
    delay_ms: 30,
    loss_pct: 0.0,
};
const FAST: Link = Link {
    delay_ms: 10,
    ..SLOW
};
/// How long a way is dead, and how long both are there before that.
const DEAD: Duration = Duration::from_secs(8);
const ALIVE: Duration = Duration::from_secs(12);
/// As after a change of networks.
const MAX_GAP_US: u64 = 3_000_000;

/// What the viewers noticed when a way died.
#[derive(Debug, Serialize)]
struct Death {
    is_fast: bool,
    gaps_ms: Vec<u64>,
    /// The same while both ways were there before it.
    gaps_before_ms: Vec<u64>,
}

pub async fn run(galt: &Path, dir: &Path) -> anyhow::Result<(Verdict, Value)> {
    const ROUNDS: usize = 3;

    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let args = relay.args()?;
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let device = network.add_with_two_ways("publisher", SLOW, FAST).await?;
    let mut publisher = Node::on(device, "publisher".into(), SLOW, Access::Public, dir);
    let mut viewers = Vec::new();
    for index in 0..3 {
        let name = format!("viewer{index}");
        viewers.push(Node::new(&network, name, SLOW, Access::Home, dir).await?);
    }
    let host = HostProbe::start();
    publisher.start(galt, &[&["publish"], &args[..]].concat())?;
    let link = publisher.link().await?;
    for viewer in &mut viewers {
        let watch = ["watch", &link, "--upload-kbit", "20000"];
        viewer.start(galt, &[&watch, &args[..]].concat())?;
    }
    sleep(ALIVE).await;
    let begun = now_us();
    let mut spans: Vec<(bool, Range<u64>, Range<u64>)> = Vec::new();
    for _ in 0..ROUNDS {
        for (is_fast, iface, link) in [(true, SECOND_IFACE, FAST), (false, IFACE, SLOW)] {
            let before = now_us();
            sleep(ALIVE).await;
            let died = now_us();
            silence_way(&publisher.device, iface).await?;
            sleep(DEAD).await;
            restore_way(&publisher.device, iface, link).await?;
            spans.push((is_fast, before..died, died..now_us()));
        }
    }
    sleep(ALIVE).await;
    let window = begun..now_us() - 5_000_000;
    publisher.stop().await?;
    let mut logs = Vec::new();
    for viewer in &mut viewers {
        viewer.stop().await?;
        logs.push(viewer.log()?);
    }
    let host = host.finish()?;
    let gaps = |span: &Range<u64>| {
        let gaps = logs.iter().map(|log| log.longest_gap_us(span) / 1_000);
        gaps.collect::<Vec<u64>>()
    };
    let deaths: Vec<Death> = spans
        .iter()
        .map(|(is_fast, before, after)| Death {
            is_fast: *is_fast,
            gaps_ms: gaps(after),
            gaps_before_ms: gaps(before),
        })
        .collect();
    for death in &deaths {
        println!("{death:?}");
    }
    let published = publisher.log()?.frames;
    let delivered: Vec<_> = logs
        .iter()
        .map(|log| delivery(&published, &log.frames, &window))
        .collect();
    let within = |gaps: fn(&Death) -> &Vec<u64>| {
        let mut gaps = deaths.iter().flat_map(gaps);
        gaps.all(|ms| *ms * 1_000 <= MAX_GAP_US)
    };
    let checks = BTreeMap::from([
        (
            "a gap of 3 s at most when a way dies",
            within(|death| &death.gaps_ms),
        ),
        (
            "none like it when one comes back",
            within(|death| &death.gaps_before_ms),
        ),
        ("full stream", delivered.iter().all(|one| one.is_full())),
    ]);
    let report = json!({ "checks": checks, "deaths": deaths, "delivery": delivered, "host": host });
    println!("{:#}", report["delivery"]);
    Ok((judge(&checks, &host), report))
}
