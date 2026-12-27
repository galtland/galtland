// SPDX-License-Identifier: AGPL-3.0-only

//! What a gateway asks of a router that opens ports.

use std::path::Path;
use std::time::Duration;

use serde::Serialize;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

use crate::Verdict;
use crate::network::{Access, Link, Network, OpeningRouter, restore, silence};
use crate::relay::Relay;
use crate::swarm::Node;

const HOME: Link = Link {
    up_kbit: 20_000,
    down_kbit: 50_000,
    delay_ms: 10,
    loss_pct: 0.0,
};

#[derive(Debug, Default, Serialize)]
struct Ports {
    router: Option<Access>,
    /// Ports open at the end of each step.
    without_browsers: usize,
    turned_off: usize,
    /// How long it took until one was open, and to come back after the router forgot it.
    opened_ms: Option<u64>,
    /// Several times as long as this router keeps one without a renewal, except over UPnP, where that takes hours.
    after_a_while: usize,
    reopened_ms: Option<u64>,
    /// Over PCP, when one is over that nobody renews.
    after_the_end: usize,
    /// Whether it said beforehand what it asks of the router, and then what came of it.
    is_told: bool,
}

impl Ports {
    fn is_right(&self) -> bool {
        let closed = [self.without_browsers, self.turned_off, self.after_the_end];
        // With PCP the one before stays open until its time is over.
        let most = if self.router == Some(Access::Pcp) {
            2
        } else {
            1
        };
        self.is_told
            && closed == [0; 3]
            && (1..=most).contains(&self.after_a_while)
            && self.opened_ms.is_some_and(|ms| ms < 10_000)
            && self.reopened_ms.is_some_and(|ms| ms < 30_000)
    }
}

pub async fn run(galt: &Path, dir: &Path) -> anyhow::Result<(Verdict, serde_json::Value)> {
    let mut measuring = JoinSet::new();
    for router in Access::OPENING {
        let (galt, dir) = (galt.to_owned(), dir.join(format!("{router:?}")));
        measuring.spawn(async move { measure(router, &galt, &dir).await });
    }
    let mut ports = Vec::new();
    while let Some(measured) = measuring.join_next().await {
        ports.push(measured??);
    }
    for ports in &ports {
        println!("{ports:?}");
    }
    let verdict = if ports.iter().all(Ports::is_right) {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    Ok((verdict, serde_json::to_value(ports)?))
}

/// Both halves at once, each in a network of its own.
async fn measure(router: Access, galt: &Path, dir: &Path) -> anyhow::Result<Ports> {
    let closed = async {
        let mut publisher = Publisher::new(router, &dir.join("closed")).await?;
        let mut open = Vec::new();
        let mut is_told = true;
        for more in [&[][..], &["--browsers", "--no-port-mapping"]] {
            publisher.start(galt, more)?;
            publisher.node.link().await?;
            sleep(Duration::from_secs(8)).await;
            open.push(publisher.open_ports()?);
            is_told &= publisher.node.told("asks your router for nothing");
            publisher.node.interrupt().await?;
        }
        anyhow::Ok((open, is_told))
    };
    let opened = async {
        let publisher = Publisher::new(router, &dir.join("opened")).await?;
        publisher.open_and_close(galt).await
    };
    let ((closed, is_told), opened) = tokio::try_join!(closed, opened)?;
    Ok(Ports {
        router: Some(router),
        without_browsers: closed[0],
        turned_off: closed[1],
        is_told: is_told && opened.is_told,
        ..opened
    })
}

/// A publisher behind a router that opens ports.
struct Publisher {
    router: Access,
    network: Network,
    relay: Relay,
    node: Node,
}

impl Publisher {
    const NAME: &str = "publisher";

    async fn new(router: Access, dir: &Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let network = Network::new().await?;
        Ok(Self {
            router,
            relay: Relay::start(&network, "relay", 10, dir).await?,
            node: Node::new(&network, Self::NAME.into(), HOME, router, dir).await?,
            network,
        })
    }

    fn start(&mut self, galt: &Path, more: &[&str]) -> anyhow::Result<()> {
        let relay = self.relay.args()?;
        let mut args = vec!["publish"];
        args.extend_from_slice(more);
        args.extend(relay.iter().map(String::as_str));
        self.node.start(galt, &args)
    }

    fn open_ports(&self) -> anyhow::Result<usize> {
        Ok(self.network.open_ports(Self::NAME)?.len())
    }

    async fn open_and_close(mut self, galt: &Path) -> anyhow::Result<Ports> {
        const LIFETIME: Duration = Duration::from_secs(OpeningRouter::LIFETIME_S as u64);
        /// What a router needs to start.
        const OUTAGE: Duration = Duration::from_secs(40);

        self.start(galt, &["--browsers"])?;
        let opened_ms = self.until_open().await?;
        sleep(3 * LIFETIME).await;
        let after_a_while = self.open_ports()?;
        // Somebody pulls the plug and puts it back.
        silence(&self.node.device).await?;
        self.network.restart_router(Self::NAME).await?;
        sleep(OUTAGE).await;
        restore(&self.node.device, HOME).await?;
        let reopened_ms = self.until_open().await?;
        let is_told = [
            "asks your router to open one",
            "your router opened UDP port",
        ];
        let is_told = is_told.iter().all(|text| self.node.told(text));
        self.node.interrupt().await?;
        if self.router == Access::Pcp {
            sleep(LIFETIME + Duration::from_secs(1)).await;
        }
        Ok(Ports {
            opened_ms,
            after_a_while,
            reopened_ms,
            is_told,
            after_the_end: self.open_ports()?,
            ..Ports::default()
        })
    }

    async fn until_open(&self) -> anyhow::Result<Option<u64>> {
        const PATIENCE: Duration = Duration::from_secs(40);

        let begun = Instant::now();
        while begun.elapsed() < PATIENCE {
            if self.open_ports()? > 0 {
                return Ok(Some(begun.elapsed().as_millis() as u64));
            }
            sleep(Duration::from_millis(100)).await;
        }
        Ok(None)
    }
}
