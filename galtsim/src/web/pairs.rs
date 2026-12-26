// SPDX-License-Identifier: AGPL-3.0-only

//! Which routers let a browser reach a gateway, and how long that takes.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use galtcli::browsers::discovery;
use galtcore::random::Random;
use serde::Serialize;
use tokio::net::UdpSocket;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until};

use super::browser::{Browser, Kind, View};
use super::{BITRATE, home};
use crate::Verdict;
use crate::network::{Access, Network};
use crate::relay::Relay;
use crate::swarm::Node;

/// How long a browser gets. It tries again after six seconds and then one more.
const PATIENCE: Duration = Duration::from_secs(15);

/// Who tells a browser its own address, which it has to know behind most routers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum Help {
    /// Another gateway, with a public address.
    Gateway,
    Nobody,
    /// A STUN server that the settings of the page name.
    Settings,
}

#[derive(Debug, Serialize)]
struct Pair {
    gateway: Access,
    browser: Access,
    kind: Kind,
    help: Help,
    /// From the start of loading the page, until it turned to the gateway and until the first frame.
    ready_ms: Option<u64>,
    first_frame_ms: Option<u64>,
    /// How the browser reached it, by its own account.
    path: Option<String>,
    frames: u64,
}

pub async fn run(
    seed: u64,
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    /// Networks at once, with two browsers each.
    const AT_ONCE: usize = 8;

    let room = Arc::new(Semaphore::new(AT_ONCE));
    let mut measuring = JoinSet::new();
    let ways = [
        (Help::Gateway, &Access::ALL[..]),
        (Help::Nobody, &Access::ALL),
        // One that opens a port. The scenario for that tries the other protocols.
        (Help::Nobody, &[Access::Upnp]),
        (Help::Settings, &[Access::Home, Access::Carrier]),
    ];
    for (help, gateways) in ways {
        for &gateway in gateways {
            for browser in Access::ALL {
                let name = format!("{gateway:?}-{browser:?}-{help:?}");
                let (dir, page, galt) = (dir.join(name), page.to_owned(), galt.to_owned());
                let room = room.clone();
                measuring.spawn(async move {
                    let _room = room.acquire().await?;
                    std::fs::create_dir_all(&dir)?;
                    let access = (gateway, browser);
                    measure(access, help, seed, &galt, &page, &dir).await
                });
            }
        }
    }
    let mut pairs = Vec::new();
    let mut relayed = Vec::new();
    while let Some(measured) = measuring.join_next().await {
        let (both, bytes) = measured??;
        pairs.extend(both);
        relayed.push(bytes);
    }
    pairs.sort_by_key(|pair| (pair.help, pair.gateway, pair.browser, pair.kind));
    for pair in &pairs {
        println!("{pair:?}");
    }
    let is_easy = |access| matches!(access, Access::Public | Access::Home);
    let mut required = pairs.iter().filter(|pair| match (pair.help, pair.gateway) {
        // Whoever can send UDP at all reaches a port that is open.
        (_, Access::Upnp) => pair.browser != Access::NoUdp,
        (Help::Nobody, _) => false,
        (_, gateway) => is_easy(gateway) && is_easy(pair.browser),
    });
    let are_quick = required.all(|pair| pair.first_frame_ms.is_some_and(|ms| ms <= 5_000));
    // Two browsers took a few megabytes each where they could.
    let relayed_most = relayed.into_iter().max().unwrap_or(0);
    println!("most bytes through the relay of a network: {relayed_most}");
    let verdict = if are_quick && relayed_most < 500_000 {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    let report = serde_json::json!({"pairs": pairs, "relayed_bytes_most": relayed_most});
    Ok((verdict, report))
}

async fn measure(
    (gateway, browser): (Access, Access),
    help: Help,
    seed: u64,
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<(Vec<Pair>, u64)> {
    let mut random = Random(seed * 100 + gateway as u64 * 10 + browser as u64);
    let mut link = || home(20_000, 10 + random.below(41) as u32);
    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let relay_args = relay.args()?;
    let mut publisher = Node::new(&network, "publisher".into(), link(), gateway, dir).await?;
    let mut helper = Node::new(&network, "helper".into(), link(), Access::Public, dir).await?;
    let mut browsers = Vec::new();
    for kind in [Kind::Chromium, Kind::Firefox] {
        let name = format!("{kind:?}").to_lowercase();
        browsers.push(Browser::new(&network, &name, kind, link(), browser, dir).await?);
    }
    let mut args = vec![
        "publish",
        "--bitrate",
        BITRATE,
        "--upload-kbit",
        "20000",
        "--browsers=2",
    ];
    args.extend(relay_args.iter().map(String::as_str));
    publisher.start(galt, &args)?;
    let (node_link, link_for_browsers) = (publisher.link().await?, publisher.web_link().await?);

    if help == Help::Gateway {
        let mut args = vec![
            "relay",
            &node_link,
            "--upload-kbit",
            "20000",
            "--browsers=1",
        ];
        args.extend(relay_args.iter().map(String::as_str));
        helper.start(galt, &args)?;
    }
    // Until the publisher knows of it, as in a broadcast that has gone on for a while.
    sleep(Duration::from_secs(10)).await;
    let before = relay.relayed_bytes();
    let stun = if help == Help::Settings {
        vec![answer_stun(&network).await?]
    } else {
        Vec::new()
    };
    let view = View::Probe {
        only: true,
        stun: &stun,
    };
    for browser in &mut browsers {
        browser.open(page, &relay, &link_for_browsers, view).await?;
    }
    let until = Instant::now() + PATIENCE;
    while Instant::now() < until && !browsers.iter().all(Browser::has_frames) {
        sleep(Duration::from_millis(200)).await;
    }
    // Long enough for media to show in the relay's counter.
    sleep_until(until.min(Instant::now() + Duration::from_secs(3))).await;
    let mut pairs = Vec::new();
    for browser in &mut browsers {
        let last = browser.last().unwrap_or_default();
        pairs.push(Pair {
            gateway,
            browser: browser.access,
            kind: browser.kind,
            help,
            ready_ms: last.ready_ms(),
            first_frame_ms: last.first_ms,
            path: last.paths.first().and_then(|path| path.local.clone()),
            frames: last.total.frames,
        });
        browser.stop().await?;
    }
    let relayed = relay.relayed_bytes() - before;
    for node in [&mut publisher, &mut helper] {
        node.stop().await?;
    }
    Ok((pairs, relayed))
}

/// Starts a STUN server and returns its address.
async fn answer_stun(network: &Network) -> anyhow::Result<SocketAddr> {
    const PORT: u16 = 3478;

    let server = network.add("stun", home(20_000, 10)).await?;
    let ip = server.ip().context("it has an address")?;
    server.spawn(async move |_| {
        let socket = UdpSocket::bind((ip, PORT)).await?;
        let mut packet = [0; 1_500];
        loop {
            let (len, from) = socket.recv_from(&mut packet).await?;
            if let Some(answer) = discovery::answer_stun(&packet[..len], from) {
                socket.send_to(&answer, from).await?;
            }
        }
        #[allow(unreachable_code)]
        anyhow::Ok(())
    })?;
    Ok((ip, PORT).into())
}
