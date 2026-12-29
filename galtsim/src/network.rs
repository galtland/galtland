// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::net::Ipv4Addr;
use std::process::{Command, Stdio};
use std::sync::{Mutex, MutexGuard, PoisonError};

use anyhow::{Context, ensure};
use patchbay::{
    Device, IfaceConfig, IpSupport, Lab, LinkCondition, LinkDirection, NodeId, Router, RouterPreset,
};
use rustix::mount::{MountFlags, mount};
use serde::Serialize;
use tokio::process::Child;

pub const IFACE: &str = "eth0";
/// Of a node that can be reached in two ways.
pub const SECOND_IFACE: &str = "eth1";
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

    fn iface(&self, router: NodeId) -> IfaceConfig {
        IfaceConfig::routed(router)
            .condition(self.condition(self.up_kbit), LinkDirection::Egress)
            .condition(self.condition(self.down_kbit), LinkDirection::Ingress)
    }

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
    /// Like [`Self::Home`], with a router that opens ports for whoever asks over this protocol.
    Pcp,
    NatPmp,
    Upnp,
}

impl Access {
    /// Those that never open a port.
    pub const ALL: [Self; 5] = [
        Self::Public,
        Self::Home,
        Self::Carrier,
        Self::Symmetric,
        Self::NoUdp,
    ];
    pub const OPENING: [Self; 3] = [Self::Pcp, Self::NatPmp, Self::Upnp];

    fn router(self) -> Option<RouterPreset> {
        match self {
            Self::Public => None,
            Self::Home | Self::Pcp | Self::NatPmp | Self::Upnp => Some(RouterPreset::Home),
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
    /// By the name of the node behind it.
    opening: Mutex<BTreeMap<String, OpeningRouter>>,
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
            opening: Mutex::default(),
            lab,
        })
    }

    /// Add all nodes before starting anything on them. A new one can cut others off that already have connections.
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
        let router = router.build().await?;
        let device = self.connect(name, link, router.id()).await?;
        if Access::OPENING.contains(&access) {
            let router = OpeningRouter::start(router, access)?;
            self.opening().insert(name.to_owned(), router);
        }
        Ok(device)
    }

    fn opening(&self) -> MutexGuard<'_, BTreeMap<String, OpeningRouter>> {
        self.opening.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The ports that the router of this node holds open now.
    pub fn open_ports(&self, name: &str) -> anyhow::Result<Vec<String>> {
        let routers = self.opening();
        let router = routers.get(name).context("not such a router")?;
        router.open_ports()
    }

    /// Lets the router of this node forget every port and begin anew.
    pub async fn restart_router(&self, name: &str) -> anyhow::Result<()> {
        let router = self.opening().remove(name);
        let router = router.context("not such a router")?.restart().await?;
        self.opening().insert(name.to_owned(), router);
        Ok(())
    }

    /// Adds a node to the home of another one, so that both share its router and its address.
    pub async fn add_at_home_of(
        &self,
        other: &str,
        name: &str,
        link: Link,
    ) -> anyhow::Result<Device> {
        let router = self.lab.router_by_name(&format!("{other}-router"));
        let router = router.context("that one has no router")?.id();
        self.connect(name, link, router).await
    }

    async fn connect(&self, name: &str, link: Link, router: NodeId) -> anyhow::Result<Device> {
        let device = self
            .lab
            .add_device(name)
            .iface(IFACE, link.iface(router))
            .build()
            .await?;
        device.run_sync(hide_resolver)?;
        Ok(device)
    }

    /// Moves a node to another network, behind a router of its own. The old address and all paths to it are gone at once.
    pub async fn move_behind(
        &self,
        name: &str,
        node: &Device,
        link: Link,
        access: Access,
    ) -> anyhow::Result<()> {
        let router = self.lab.add_router(&format!("{name}-next"));
        let preset = access.router().context("a router is needed")?;
        let router = router.preset(preset).ip_support(IpSupport::V4Only);
        let router = router.build().await?.id();
        let iface = node.iface(IFACE).context("the node has no interface")?;
        iface.replug(router).await?;
        restore(node, link).await
    }

    /// Adds a node with two public addresses, each on a link of its own. What it sends from an address goes over its link.
    pub async fn add_with_two_ways(
        &self,
        name: &str,
        first: Link,
        second: Link,
    ) -> anyhow::Result<Device> {
        let node = self.add(name, first).await?;
        let iface = second.iface(self.router);
        let second = node.add_iface(SECOND_IFACE, iface).await?;
        let own = second.ip().context("no second address")?.to_string();
        let gateway = self.gateway;
        node.run_sync(move || {
            // Each address answers only on its own link.
            set_everywhere("arp_ignore", "1")?;
            set_everywhere("arp_announce", "2")?;
            set_everywhere("rp_filter", "0")?;
            remove_network(gateway, SECOND_IFACE)?;
            let gateway = gateway.to_string();
            ip(&["route", "add", &gateway, "dev", SECOND_IFACE, "table", "2"])?;
            let way = ["via", &gateway, "dev", SECOND_IFACE, "table", "2"];
            ip(&[&["route", "add", "default"], &way[..]].concat())?;
            ip(&["rule", "add", "from", &own, "lookup", "2"])
        })?;
        Ok(node)
    }

    /// Lets everybody find this name. Nobody finds any other.
    pub fn name(&self, host: &str, ip: Ipv4Addr) -> anyhow::Result<()> {
        self.lab.dns_server()?.set_host(host, ip.into())
    }

    /// Adds a node with a public address.
    pub async fn add(&self, name: &str, link: Link) -> anyhow::Result<Device> {
        let node = self.connect(name, link, self.router).await?;
        let gateway = self.gateway;
        node.run_sync(move || route_through(gateway))?;
        Ok(node)
    }
}

/// A home router that runs the daemon of many real ones, which opens ports.
pub struct OpeningRouter {
    router: Router,
    config: String,
    // Ends when dropped.
    daemon: Child,
}

impl OpeningRouter {
    /// How long it keeps a port open that nobody renews. Real ones allow hours.
    pub const LIFETIME_S: u32 = 8;

    fn start(router: Router, access: Access) -> anyhow::Result<Self> {
        let [wan, lan] = &router.interfaces()[..] else {
            anyhow::bail!("a router with other interfaces");
        };
        let (wan, lan) = (wan.name(), lan.name());
        let is_upnp = access == Access::Upnp;
        let yes = |is_true| if is_true { "yes" } else { "no" };
        // Chains of its own before the rules of the simulated router, which let in only answers.
        let mut rules = String::from(
            "add chain ip nat opened\nadd chain ip nat opened_after\nadd chain ip filter opened\n\
             insert rule ip nat prerouting jump opened\ninsert rule ip filter forward jump opened\n\
             insert rule inet fw forward ct status dnat accept\n",
        );
        // Both protocols use one port. The first byte says which it is.
        if let Some(unknown) = match access {
            Access::NatPmp => Some(2),
            Access::Pcp => Some(0),
            _ => None,
        } {
            rules += &format!(
                "add table ip speaks\n\
                 add chain ip speaks input {{ type filter hook input priority 0; }}\n\
                 add rule ip speaks input udp dport 5351 @th,64,8 {unknown} drop\n"
            );
        }
        router.run_sync(move || run("nft", &["-f", "-"], &rules).map(drop))?;
        let config = format!(
            "ext_ifname={wan}\nlistening_ip={lan}\nipv6_disable=yes\nenable_upnp={}\nenable_pcp_pmp={}\n\
             min_lifetime=1\nmax_lifetime={}\nupnp_table_name=filter\nupnp_nat_table_name=nat\n\
             upnp_nftables_family_split=yes\nupnp_forward_chain=opened\nupnp_nat_chain=opened\n\
             upnp_nat_postrouting_chain=opened_after\nuuid=00000000-0000-0000-0000-000000000001\n\
             allow 1024-65535 0.0.0.0/0 1024-65535\n",
            yes(is_upnp),
            yes(!is_upnp),
            Self::LIFETIME_S,
        );
        Ok(Self {
            daemon: Self::daemon(&router, &config)?,
            router,
            config,
        })
    }

    fn daemon(router: &Router, config: &str) -> anyhow::Result<Child> {
        // It reads its configuration only from a file.
        let mut command = tokio::process::Command::new("sh");
        command
            .args([
                "-c",
                r#"exec miniupnpd -d -f /dev/stdin <<E
$0
E"#,
            ])
            .arg(config);
        command.stdout(Stdio::null()).stderr(Stdio::null());
        router.spawn_command({
            command.kill_on_drop(true);
            command
        })
    }

    fn open_ports(&self) -> anyhow::Result<Vec<String>> {
        let rules = self
            .router
            .run_sync(|| run("nft", &["list", "chain", "ip", "nat", "opened"], ""))?;
        let ports = rules.lines().map(str::trim);
        Ok(ports
            .filter(|rule| rule.contains("dnat"))
            .map(str::to_owned)
            .collect())
    }

    async fn restart(mut self) -> anyhow::Result<Self> {
        self.daemon.kill().await?;
        let flush = "flush chain ip nat opened\nflush chain ip filter opened\n";
        self.router
            .run_sync(|| run("nft", &["-f", "-"], flush).map(drop))?;
        self.router.flush_nat_state().await?;
        self.daemon = Self::daemon(&self.router, &self.config)?;
        Ok(self)
    }
}

/// Runs a program in the namespace that this runs in, and returns what it printed.
fn run(program: &str, args: &[&str], input: &str) -> anyhow::Result<String> {
    let mut command = Command::new(program);
    command.args(args).stdin(Stdio::piped());
    let mut child = command.stdout(Stdio::piped()).spawn()?;
    let mut stdin = child.stdin.take().context("stdin is piped")?;
    stdin.write_all(input.as_bytes())?;
    drop(stdin);
    let output = child.wait_with_output()?;
    ensure!(output.status.success(), "{program} {args:?} failed");
    Ok(String::from_utf8(output.stdout)?)
}

/// Makes the gateway the only neighbour of the node whose namespace this runs in.
///
/// All namespaces share the kernel's table of neighbours, which holds 1024 by default. Fifty nodes
/// that all talk to each other directly overflow it, and then packets to new peers are lost.
fn route_through(gateway: Ipv4Addr) -> anyhow::Result<()> {
    ip(&["route", "add", &gateway.to_string(), "dev", IFACE])?;
    remove_network(gateway, IFACE)
}

/// Forgets that the network of the gateway can be reached without it.
fn remove_network(gateway: Ipv4Addr, iface: &str) -> anyhow::Result<()> {
    let [a, b, c, _] = gateway.octets();
    ip(&["route", "del", &format!("{a}.{b}.{c}.0/24"), "dev", iface])
}

/// Programs also ask this computer's own service for names, over a socket in the file system. That one would look on the
/// internet.
fn hide_resolver() -> anyhow::Result<()> {
    for place in ["/run/nscd", "/run/systemd/resolve"] {
        if fs::exists(place)? {
            mount("none", place, "tmpfs", MountFlags::empty(), None)?;
        }
    }
    Ok(())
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
    silence_way(node, IFACE).await
}

/// The same for one of the links of a node that has two.
pub async fn silence_way(node: &Device, iface: &str) -> anyhow::Result<()> {
    let iface = node.iface(iface).context("the node has no interface")?;
    let nothing = LinkCondition::new().random_loss(100.0);
    iface.set_condition(nothing, LinkDirection::Both).await
}

/// Undoes [`silence`].
pub async fn restore(node: &Device, link: Link) -> anyhow::Result<()> {
    restore_way(node, IFACE, link).await
}

/// Undoes [`silence_way`].
pub async fn restore_way(node: &Device, iface: &str, link: Link) -> anyhow::Result<()> {
    let iface = node.iface(iface).context("the node has no interface")?;
    let (up, down) = (link.condition(link.up_kbit), link.condition(link.down_kbit));
    iface.set_condition(up, LinkDirection::Egress).await?;
    iface.set_condition(down, LinkDirection::Ingress).await
}

/// Bytes on a node's network interface.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    pub received: u64,
    pub sent: u64,
}

pub fn traffic(node: &Device) -> anyhow::Result<Traffic> {
    node.run_sync(|| {
        let table = fs::read_to_string("/proc/thread-self/net/dev")?;
        parse_traffic(&table).context("the interface has no counters")
    })
}

fn parse_traffic(table: &str) -> Option<Traffic> {
    let counters = table
        .lines()
        .find_map(|line| line.trim_start().strip_prefix(IFACE)?.strip_prefix(':'))?;
    let counters: Vec<&str> = counters.split_whitespace().collect();
    Some(Traffic {
        received: counters.first()?.parse().ok()?,
        sent: counters.get(8)?.parse().ok()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_byte_columns() {
        let table = "Inter-|   Receive\n    lo: 1 2 3 4 5 6 7 8 9 10\n  eth0: 11 12 13 14 15 16 17 18 19 20 21\n";
        let expected = Traffic {
            received: 11,
            sent: 19,
        };
        assert_eq!(parse_traffic(table), Some(expected));
        assert_eq!(parse_traffic("lo: 1 2 3 4 5 6 7 8 9"), None);
    }
}
