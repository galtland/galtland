// SPDX-License-Identifier: AGPL-3.0-only

use std::fs;

use anyhow::Context;
use patchbay::{Device, IfaceConfig, Lab, LinkCondition, LinkDirection, NodeId, RouterPreset};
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

/// Nodes around one router that itself limits nothing.
pub struct Network {
    lab: Lab,
    router: NodeId,
}

impl Network {
    pub async fn new() -> anyhow::Result<Self> {
        let lab = Lab::new().await?;
        let router = lab
            .add_router("core")
            .preset(RouterPreset::Public)
            .build()
            .await?
            .id();
        Ok(Self { lab, router })
    }

    pub async fn add(&self, name: &str, link: Link) -> anyhow::Result<Device> {
        let iface = IfaceConfig::routed(self.router)
            .condition(link.condition(link.up_kbit), LinkDirection::Egress)
            .condition(link.condition(link.down_kbit), LinkDirection::Ingress);
        self.lab.add_device(name).iface(IFACE, iface).build().await
    }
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
