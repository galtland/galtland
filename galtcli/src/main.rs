// SPDX-License-Identifier: AGPL-3.0-only

use std::fs::File;
use std::io::{self, LineWriter, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::{Args, Parser, Subcommand, value_parser};
use galtcli::cache::LiveCache;
use galtcli::net::{NetConfig, bind, now_us};
use galtcli::publish::{Signal, generate};
use galtcli::receive::MEDIA_TRACK;
use galtcli::serve::Server;
use galtcli::{channel, watch};
use galtcore::frame::Frame;
use galtcore::id::{PeerId, Track};
use galtcore::link::Link;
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
    /// Watch a broadcast.
    Watch(Watch),
}

#[derive(Args)]
struct Publish {
    /// Channel key file, created if missing. Without it the channel is new every time.
    #[arg(long)]
    key: Option<PathBuf>,
    /// Payload bits per second.
    #[arg(long, default_value_t = 4_000_000, value_parser = value_parser!(u32).range(100_000..=100_000_000))]
    bitrate: u32,
    #[arg(long, default_value_t = 30, value_parser = value_parser!(u32).range(2..=240))]
    frames_per_second: u32,
    /// Stop after this many seconds. Without it, publish until interrupted.
    #[arg(long)]
    seconds: Option<u64>,
    /// Viewers served at once.
    #[arg(long, default_value_t = 2)]
    max_viewers: usize,
    #[command(flatten)]
    node: Node,
}

#[derive(Args)]
struct Watch {
    /// Link printed by the publisher.
    link: Link,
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
    /// Write a CSV line per frame: local time and publisher time in microseconds, group, frame, payload bytes.
    #[arg(long)]
    log: Option<PathBuf>,
}

impl Node {
    fn net(&self) -> NetConfig {
        NetConfig {
            bind: self.bind,
            no_offload: self.no_offload,
        }
    }
}

struct FrameLog(Option<LineWriter<File>>);

impl FrameLog {
    fn create(path: Option<&Path>) -> anyhow::Result<Self> {
        let file = path
            .map(File::create)
            .transpose()
            .context("could not create the frame log")?;
        Ok(Self(file.map(LineWriter::new)))
    }

    fn write(&mut self, frame: &Frame) {
        let Some(file) = &mut self.0 else { return };
        let position = frame.position();
        let line = writeln!(
            file,
            "{},{},{},{},{}",
            now_us(),
            position.timestamp_us,
            position.group,
            position.frame,
            frame.payload().len()
        );
        if let Err(error) = line {
            tracing::error!("frame log is incomplete: {error}");
            self.0 = None;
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
        Command::Watch(args) => run_watch(args).await,
    }
}

async fn run_publish(args: Publish) -> anyhow::Result<()> {
    const DRAIN: Duration = Duration::from_secs(5);

    let Publish {
        key,
        bitrate,
        frames_per_second,
        seconds,
        max_viewers,
        node,
    } = args;
    let mut log = FrameLog::create(node.log.as_deref())?;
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
        peer: PeerId(*endpoint.id().as_bytes()),
        addrs,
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
    let server = Server::new(track, cache.clone(), max_viewers);
    let signal = Signal {
        bitrate,
        frames_per_second,
    };
    tokio::join!(
        generate(&key, &track, signal, &cache, stopped, |frame| log
            .write(frame)),
        server.run(&endpoint, DRAIN),
    );
    endpoint.close().await;
    Ok(())
}

async fn run_watch(args: Watch) -> anyhow::Result<()> {
    let Watch { link, node } = args;
    let mut log = FrameLog::create(node.log.as_deref())?;
    let endpoint = bind(node.net()).await?;
    let mut frames = 0u64;
    let result = tokio::select! {
        result = watch::watch(&endpoint, &link, |frame| {
            frames += 1;
            log.write(frame);
        }) => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    endpoint.close().await;
    println!("{frames} verified frames");
    result
}
