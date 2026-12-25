// SPDX-License-Identifier: AGPL-3.0-only

use std::cell::RefCell;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use galtcli::cache::LiveCache;
use galtcli::channel;
use galtcli::log::Log;
use galtcli::net::{NetConfig, bind, home_relay, is_located, now_us};
use galtcli::node::{self, Config, MEDIA_TRACK, Observed};
use galtcli::publish::{Signal, generate};
use galtcli::relays::Relays;
use galtcli::summary::Summary;
use galtcore::id::{PeerId, Track};
use galtcore::link::{Candidate, Link};
use iroh::RelayUrl;
use tokio::time::{sleep, timeout};
use tracing::warn;
use tracing_subscriber::EnvFilter;

/// Experimental peer-to-peer live streaming.
#[derive(Parser)]
#[command(name = "galt", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Publish a generated test signal and print its link.
    Publish(Publish),
    /// Watch a broadcast, and pass it on to others if there is upload to give.
    Watch(Watch),
    /// Pass a broadcast on without watching it.
    Relay(Relay),
}

#[derive(Args)]
struct Publish {
    /// Channel key file, created if missing. Without it the channel is new every time.
    #[arg(long)]
    key: Option<PathBuf>,
    /// Payload bits per second.
    #[arg(long, default_value_t = 4_000_000)]
    bitrate: u32,
    #[arg(long, default_value_t = 30)]
    frames_per_second: u32,
    /// Stop after this many seconds. Without it, publish until interrupted.
    #[arg(long)]
    seconds: Option<u64>,
    /// Upload to give, in kbit/s. It decides how many viewers are served directly.
    #[arg(long, default_value_t = 12_000)]
    upload_kbit: u32,
    #[command(flatten)]
    node: Node,
}

#[derive(Args)]
struct Watch {
    /// Link printed by the publisher.
    link: Link,
    /// Upload to give, in kbit/s. Without it, nobody is served.
    #[arg(long, default_value_t = 0)]
    upload_kbit: u32,
    #[command(flatten)]
    node: Node,
}

#[derive(Args)]
struct Relay {
    /// Link printed by the publisher.
    link: Link,
    /// Upload to give, in kbit/s. It decides how many viewers are served.
    #[arg(long)]
    upload_kbit: u32,
    #[command(flatten)]
    node: Node,
}

#[derive(Args)]
struct Node {
    /// Listen on this address and port instead of on every interface.
    #[arg(long)]
    bind: Option<SocketAddr>,
    /// Give the kernel one packet at a time, so that simulated loss and interface counters see real packets.
    #[arg(long)]
    no_offload: bool,
    /// Contact these relay servers and no others. They introduce nodes behind home routers to each other, and carry no
    /// video. Without this, the public ones of the iroh project are used. All nodes of a broadcast need the same list.
    #[arg(long = "relay", value_name = "URL")]
    relays: Vec<RelayUrl>,
    /// Trust the certificate in this DER file instead of the public authorities, for relays of your own.
    #[arg(long, value_name = "FILE", requires = "relays")]
    relay_ca: Vec<PathBuf>,
    /// Contact no relay. Only nodes with public addresses, or on the same network, can then be reached.
    #[arg(long, conflicts_with = "relays")]
    no_relay: bool,
    /// Write a CSV line for each frame, parent and barred peer.
    #[arg(long)]
    log: Option<PathBuf>,
}

impl Node {
    fn net(&self) -> anyhow::Result<NetConfig> {
        let relays = match &self.relays[..] {
            _ if self.no_relay => Relays::default(),
            [] => Relays::public(),
            urls => Relays::new(urls.iter().cloned()),
        };
        let mut authorities = self.relay_ca.iter();
        Ok(NetConfig {
            bind: self.bind,
            no_offload: self.no_offload,
            relays: authorities.try_fold(relays, |relays, file| relays.with_ca(file))?,
        })
    }
}

// The work fits easily, and waking threads for every packet costs more than it does.
#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn,galtcli=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        .init();
    match Cli::parse().command {
        Command::Publish(args) => run_publish(args).await,
        Command::Watch(Watch {
            link,
            upload_kbit,
            node,
        }) => {
            let (summary, result) = follow(link, upload_kbit, node).await?;
            println!("{summary}");
            result
        }
        Command::Relay(Relay {
            link,
            upload_kbit,
            node,
        }) => follow(link, upload_kbit, node).await?.1,
    }
}

async fn run_publish(args: Publish) -> anyhow::Result<()> {
    /// The link has to say where to ask for this node.
    const LOCATE: Duration = Duration::from_secs(10);

    let Publish {
        key,
        bitrate,
        frames_per_second,
        seconds,
        upload_kbit,
        node,
    } = args;
    let signal = Signal::new(bitrate, frames_per_second)?;
    let log = RefCell::new(Log::create(node.log.as_deref())?);
    let (key, broadcast) = channel::open(key.as_deref())?;
    let track = Track {
        channel: key.id(),
        broadcast,
        track: MEDIA_TRACK,
    };
    let net = node.net()?;
    let relays = net.relays.clone();
    let endpoint = bind(net).await?;
    if !relays.is_empty() && timeout(LOCATE, is_located(&endpoint)).await.is_err() {
        warn!("no relay answers. Viewers on other networks may not reach this link");
    }
    let addrs = endpoint.addr().ip_addrs().copied().collect();
    let link = Link {
        channel: track.channel,
        broadcast,
        bitrate,
        root: Candidate {
            peer: PeerId(*endpoint.id().as_bytes()),
            relay: home_relay(&endpoint),
            addrs,
        },
    };
    println!("{link}");

    let (stop, stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            () = async { match seconds {
                Some(seconds) => sleep(Duration::from_secs(seconds)).await,
                None => std::future::pending().await,
            } } => {}
        }
        // Nobody is listening if the broadcast already ended.
        let _ = stop.send(true);
    });
    let cache = Arc::new(LiveCache::default());
    let config = Config {
        relays,
        ..Config::new(track, None, link.slots(upload_kbit))
    };
    let (serving, ()) = tokio::join!(
        node::run(&endpoint, config, cache.clone(), |observed| log
            .borrow_mut()
            .write(&observed)),
        generate(&key, &track, signal, &cache, stopped, |frame| {
            log.borrow_mut().write(&Observed::Frame(frame));
        }),
    );
    endpoint.close().await;
    serving
}

/// Takes part until the broadcast ends or the user interrupts. Returns what arrived until then, and how it ended.
async fn follow(
    link: Link,
    upload_kbit: u32,
    node: Node,
) -> anyhow::Result<(Summary, anyhow::Result<()>)> {
    let mut log = Log::create(node.log.as_deref())?;
    let net = node.net()?;
    let relays = net.relays.clone();
    let endpoint = bind(net).await?;
    let slots = link.slots(upload_kbit);
    let track = Track {
        channel: link.channel,
        broadcast: link.broadcast,
        track: MEDIA_TRACK,
    };
    let config = Config {
        relays,
        ..Config::new(track, Some(link.root), slots)
    };
    let mut summary = Summary::default();
    let result = tokio::select! {
        result = node::run(&endpoint, config, Arc::default(), |observed| {
            if let Observed::Frame(frame) = observed {
                summary.frame(frame.position(), now_us());
            }
            log.write(&observed);
        }) => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    summary.finish(&endpoint, now_us());
    endpoint.close().await;
    Ok((summary, result))
}
