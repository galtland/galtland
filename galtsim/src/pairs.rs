// SPDX-License-Identifier: AGPL-3.0-only

//! Which routers let two nodes connect directly, and how long that takes.

use std::path::Path;
use std::time::Duration;

use anyhow::Context;
use galtcli::net::{NetConfig, bind};
use galtcli::relays::Relays;
use galtcore::random::Random;
use galtcore::wire::ALPN;
use iroh::endpoint::Connection;
use iroh::{Endpoint, EndpointAddr};
use patchbay::Device;
use serde::Serialize;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};

use crate::Verdict;
use crate::network::{Access, Link, Network};
use crate::relay::Relay;

/// How long to wait for each step. A node tries again after 5 seconds, so this covers two attempts.
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Debug, Serialize)]
struct Pair {
    dialer: Access,
    listener: Access,
    /// From starting the dialer.
    fresh: Attempt,
    /// From dialing, once the dialer knows its relay and its own address.
    warm: Attempt,
    /// The same to a node on a relay that the dialer is not connected to yet.
    other_relay: Attempt,
}

/// Times in milliseconds. `None` if it did not happen.
#[derive(Debug, Serialize)]
struct Attempt {
    connected: Option<u64>,
    direct: Option<u64>,
}

pub async fn run(seed: u64, dir: &Path) -> anyhow::Result<(Verdict, serde_json::Value)> {
    let mut pairs = Vec::new();
    // Each pair has a network of its own and is idle most of the time.
    let mut measuring = JoinSet::new();
    for dialer in Access::ALL {
        for (index, listener) in Access::ALL.into_iter().enumerate() {
            let dir = dir.join(format!("{dialer:?}-{listener:?}"));
            let seed = seed * 100 + dialer as u64 * 10 + index as u64;
            measuring.spawn(async move {
                std::fs::create_dir_all(&dir)?;
                measure(dialer, listener, seed, &dir).await
            });
        }
    }
    while let Some(pair) = measuring.join_next().await {
        pairs.push(pair??);
    }
    pairs.sort_by_key(|pair| (pair.dialer, pair.listener));
    for pair in &pairs {
        println!("{pair:?}");
    }
    let is_easy = |access| matches!(access, Access::Public | Access::Home);
    let mut required = pairs
        .iter()
        .filter(|pair| is_easy(pair.dialer) && is_easy(pair.listener));
    let are_direct = required.all(|pair| {
        let attempts = [&pair.fresh, &pair.warm, &pair.other_relay];
        attempts.iter().all(|attempt| attempt.direct.is_some())
    });
    let verdict = if are_direct {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    Ok((verdict, serde_json::to_value(pairs)?))
}

async fn measure(dialer: Access, listener: Access, seed: u64, dir: &Path) -> anyhow::Result<Pair> {
    let mut random = Random(seed);
    let mut link = || Link {
        up_kbit: 10_000,
        down_kbit: 20_000,
        delay_ms: 10 + random.below(41) as u32,
        loss_pct: 0.0,
    };
    let network = Network::new().await?;
    // Every node prefers the first.
    let near = Relay::start(&network, "relay0", 10, dir).await?;
    let far = Relay::start(&network, "relay1", 30, dir).await?;
    let relays = Relays::new([near.url.parse()?, far.url.parse()?])
        .with_ca(&near.ca)?
        .with_ca(&far.ca)?;
    let only_far = Relays::new([far.url.parse()?]).with_ca(&far.ca)?;
    let first = network.add_behind("first", link(), listener).await?;
    let second = network.add_behind("second", link(), listener).await?;
    let third = network.add_behind("third", link(), listener).await?;
    let dialing = network.add_behind("dialer", link(), dialer).await?;
    let (first, second, third) = tokio::try_join!(
        listen(&first, relays.clone()),
        listen(&second, relays.clone()),
        listen(&third, only_far),
    )?;
    let attempts = dialing.spawn(async move |_| {
        let config = NetConfig {
            relays,
            no_offload: true,
            ..NetConfig::default()
        };
        let started = Instant::now();
        let endpoint = bind(config).await?;
        let fresh = dial(&endpoint, first, started).await;
        timeout(PATIENCE, endpoint.online())
            .await
            .context("no relay")?;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let now = Instant::now();
        let (warm, other_relay) =
            tokio::join!(dial(&endpoint, second, now), dial(&endpoint, third, now));
        anyhow::Ok((fresh, warm, other_relay))
    })?;
    let (fresh, warm, other_relay) = attempts.await??;
    Ok(Pair {
        dialer,
        listener,
        fresh,
        warm,
        other_relay,
    })
}

/// Accepts every connection until the simulation ends.
async fn listen(device: &Device, relays: Relays) -> anyhow::Result<EndpointAddr> {
    let (sender, addr) = oneshot::channel();
    device.spawn(async move |_| {
        let config = NetConfig {
            relays,
            no_offload: true,
            ..NetConfig::default()
        };
        let endpoint = bind(config).await?;
        timeout(PATIENCE, endpoint.online())
            .await
            .context("no relay")?;
        let _ = sender.send(endpoint.addr());
        while let Some(incoming) = endpoint.accept().await {
            tokio::spawn(async move {
                let conn = incoming.accept()?.await?;
                conn.closed().await;
                anyhow::Ok(())
            });
        }
        anyhow::Ok(())
    })?;
    addr.await.context("the listener failed")
}

async fn dial(endpoint: &Endpoint, to: EndpointAddr, started: Instant) -> Attempt {
    let since = || started.elapsed().as_millis() as u64;
    let Ok(Ok(conn)) = timeout(PATIENCE, endpoint.connect(to, ALPN)).await else {
        return Attempt {
            connected: None,
            direct: None,
        };
    };
    let connected = Some(since());
    let direct = timeout(PATIENCE, direct(&conn)).await.is_ok();
    Attempt {
        connected,
        direct: direct.then(since),
    }
}

async fn direct(conn: &Connection) {
    let mut paths = conn.paths_stream();
    let found = paths.wait_any(|path| path.is_selected() && path.is_ip());
    if found.await.is_none() {
        std::future::pending::<()>().await;
    }
}
