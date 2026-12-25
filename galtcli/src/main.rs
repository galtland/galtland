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
use galtcli::net::{NetConfig, bind};
use galtcli::node::{self, Config, MEDIA_TRACK, Observed};
use galtcli::publish::{Signal, generate};
use galtcore::id::{PeerId, Track};
use galtcore::link::{Candidate, Link};
use tokio::time::sleep;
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
    /// Write a CSV line for each frame, parent and barred peer.
    #[arg(long)]
    log: Option<PathBuf>,
}

impl Node {
    fn net(&self) -> NetConfig {
        NetConfig {
            bind: self.bind,
            no_offload: self.no_offload,
            ..NetConfig::default()
        }
    }
}

#[tokio::main]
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
            let frames = follow(link, upload_kbit, node).await?;
            println!("{frames} verified frames");
            Ok(())
        }
        Command::Relay(Relay {
            link,
            upload_kbit,
            node,
        }) => follow(link, upload_kbit, node).await.map(|_| ()),
    }
}

async fn run_publish(args: Publish) -> anyhow::Result<()> {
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
    let endpoint = bind(node.net()).await?;
    let addrs = endpoint.addr().ip_addrs().copied().collect();
    let link = Link {
        channel: track.channel,
        broadcast,
        bitrate,
        root: Candidate {
            peer: PeerId(*endpoint.id().as_bytes()),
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
    let config = Config::new(track, None, link.slots(upload_kbit));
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

/// Takes part until the broadcast ends or the user interrupts. Returns the number of verified frames.
async fn follow(link: Link, upload_kbit: u32, node: Node) -> anyhow::Result<u64> {
    let mut log = Log::create(node.log.as_deref())?;
    let endpoint = bind(node.net()).await?;
    let slots = link.slots(upload_kbit);
    let track = Track {
        channel: link.channel,
        broadcast: link.broadcast,
        track: MEDIA_TRACK,
    };
    let config = Config::new(track, Some(link.root), slots);
    let mut frames = 0;
    let result = tokio::select! {
        result = node::run(&endpoint, config, Arc::default(), |observed| {
            frames += u64::from(matches!(observed, Observed::Frame(_)));
            log.write(&observed);
        }) => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    endpoint.close().await;
    result.map(|()| frames)
}
