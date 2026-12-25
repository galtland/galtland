// SPDX-License-Identifier: AGPL-3.0-only

use std::fs;
use std::net::Ipv4Addr;
use std::process::Command;

use anyhow::{Context, ensure};
use patchbay::{
    Device, IfaceConfig, IpSupport, Lab, LinkCondition, LinkDirection, NodeId, RouterPreset,
};
use serde::Serialize;

const IFACE: &str = "eth0";
/// Bytes of Ethernet, IPv4 and UDP headers around a datagram. The shaper and the counters include them.
pub const PACKET_OVERHEAD: u64 = 14 + 20 + 8;

/// Access link of one node. Delay and loss apply once in each direction.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Link {
    pub up_kbit: u32,
    pub down_kbit: u32,
    pub delay_ms: u32,
    pub loss_pct: f32,
}

impl Link {
    /// How long a packet may queue at a full link before it is dropped.
    const BUFFER_MS: u32 = 200;

    fn condition(&self, kbit: u32) -> LinkCondition {
        LinkCondition::new()
            .rate_kbit(kbit)
            .latency_ms(self.delay_ms)
            .random_loss(self.loss_pct)
            .buffer_ms(Self::BUFFER_MS)
    }
}

/// What stands between a node and the network. All of it is IPv4: with IPv6 more pairs would connect.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    /// A public address of its own.
    Public,
    /// One external port for all destinations, open to those it was used for.
    Home,
    /// Carrier-grade NAT as RFC 6888 wants it, which behaves the same.
    Carrier,
    /// Another random external port for each destination.
    Symmetric,
    /// Lets no UDP through but DNS, like the networks of some hotels.
    NoUdp,
}

impl Access {
    pub const ALL: [Self; 5] = [
        Self::Public,
        Self::Home,
        Self::Carrier,
        Self::Symmetric,
        Self::NoUdp,
    ];

    fn router(self) -> Option<RouterPreset> {
        match self {
            Self::Public => None,
            Self::Home => Some(RouterPreset::Home),
            Self::Carrier => Some(RouterPreset::IspCgnat),
            Self::Symmetric => Some(RouterPreset::IspCgnatSymmetric),
            Self::NoUdp => Some(RouterPreset::Hotel),
        }
    }
}

/// Nodes around one router that itself limits nothing. They reach each other only through it, or through a router of
/// their own that is connected to it.
pub struct Network {
    lab: Lab,
    router: NodeId,
    gateway: Ipv4Addr,
}

impl Network {
    pub async fn new() -> anyhow::Result<Self> {
        let lab = Lab::new().await?;
        let router = lab
            .add_router("core")
            .preset(RouterPreset::PublicV4)
            .build()
            .await?;
        // Otherwise the router tells the nodes that they could reach each other directly.
        router.run_sync(|| set_everywhere("send_redirects", "0"))?;
        Ok(Self {
            gateway: router.downstream_gw().context("no gateway")?,
            router: router.id(),
            lab,
        })
    }

    pub async fn add_behind(
        &self,
        name: &str,
        link: Link,
        access: Access,
    ) -> anyhow::Result<Device> {
        let Some(preset) = access.router() else {
            return self.add(name, link).await;
        };
        let router = self.lab.add_router(&format!("{name}-router"));
        let router = router.preset(preset).ip_support(IpSupport::V4Only);
        self.connect(name, link, router.build().await?.id()).await
    }

    async fn connect(&self, name: &str, link: Link, router: NodeId) -> anyhow::Result<Device> {
        let iface = IfaceConfig::routed(router)
            .condition(link.condition(link.up_kbit), LinkDirection::Egress)
            .condition(link.condition(link.down_kbit), LinkDirection::Ingress);
        self.lab.add_device(name).iface(IFACE, iface).build().await
    }

    /// Adds a node with a public address.
    pub async fn add(&self, name: &str, link: Link) -> anyhow::Result<Device> {
        let node = self.connect(name, link, self.router).await?;
        let gateway = self.gateway;
        node.run_sync(move || route_through(gateway))?;
        Ok(node)
    }
}

/// Makes the gateway the only neighbour of the node whose namespace this runs in.
///
/// All namespaces share the kernel's table of neighbours, which holds 1024 by default. Fifty nodes
/// that all talk to each other directly overflow it, and then packets to new peers are lost.
fn route_through(gateway: Ipv4Addr) -> anyhow::Result<()> {
    let [a, b, c, _] = gateway.octets();
    let network = format!("{a}.{b}.{c}.0/24");
    let gateway = gateway.to_string();
    ip(&["route", "add", &gateway, "dev", IFACE])?;
    ip(&["route", "del", &network, "dev", IFACE])
}

fn ip(args: &[&str]) -> anyhow::Result<()> {
    let status = Command::new("ip").args(args).status()?;
    ensure!(status.success(), "ip {args:?} failed");
    Ok(())
}

fn set_everywhere(setting: &str, value: &str) -> anyhow::Result<()> {
    for interface in fs::read_dir("/proc/sys/net/ipv4/conf")? {
        fs::write(interface?.path().join(setting), value)?;
    }
    Ok(())
}

/// Loses every packet from and to the node from now on, without telling anyone.
pub async fn silence(node: &Device) -> anyhow::Result<()> {
    let iface = node.iface(IFACE).context("the node has no interface")?;
    let nothing = LinkCondition::new().random_loss(100.0);
    iface.set_condition(nothing, LinkDirection::Both).await
}

/// Bytes the node's network interface has sent.
pub fn sent_bytes(node: &Device) -> anyhow::Result<u64> {
    node.run_sync(|| {
        let table = fs::read_to_string("/proc/thread-self/net/dev")?;
        parse_sent_bytes(&table).context("the interface has no counters")
    })
}

fn parse_sent_bytes(table: &str) -> Option<u64> {
    let counters = table
        .lines()
        .find_map(|line| line.trim_start().strip_prefix(IFACE)?.strip_prefix(':'))?;
    counters.split_whitespace().nth(8)?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_transmit_column() {
        let table = "Inter-|   Receive\n    lo: 1 2 3 4 5 6 7 8 9 10\n  eth0: 11 12 13 14 15 16 17 18 19 20 21\n";
        assert_eq!(parse_sent_bytes(table), Some(19));
        assert_eq!(parse_sent_bytes("lo: 1 2 3 4 5 6 7 8 9"), None);
    }
}
