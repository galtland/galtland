// SPDX-License-Identifier: AGPL-3.0-only

use std::cell::RefCell;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::{Args, Parser, Subcommand};
use data_encoding::HEXLOWER;
use galtcli::browsers::{self, Router};
use galtcli::cache::LiveCache;
use galtcli::line::{MAX_BROWSERS, Upload};
use galtcli::log::Log;
use galtcli::net::{NetConfig, bind, home_relay, is_located, now_us};
use galtcli::node::{self, Config, MEDIA_TRACK, Observed};
use galtcli::play::{self, Queue};
use galtcli::publish::{Publisher, Signal, forward, generate};
use galtcli::relays::Relays;
use galtcli::summary::Summary;
use galtcli::{channel, ingest};
use galtcore::browser::{Gateway, WebLink};
use galtcore::frame::Frame;
use galtcore::id::{PeerId, Track};
use galtcore::link::{Candidate, Link, MAX_SERVERS, is_server};
use iroh::{Endpoint, RelayUrl};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

/// Says which commit it is, if whoever built it did.
const VERSION: &str = match option_env!("GALT_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};

/// Experimental peer-to-peer live streaming.
#[derive(Parser)]
#[command(name = "galt", version = VERSION)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Publish from OBS with --rtmp, or else a generated test signal, and print the link to share.
    Publish(Publish),
    /// Play a broadcast in a window, and pass it on to others if there is upload to give.
    Play(Watch),
    /// Take part like `play`, but show no picture. Prints what arrived.
    Watch(Watch),
    /// Pass a broadcast on without watching it.
    Relay(Relay),
}

#[derive(Args)]
struct Publish {
    /// Channel key file, created if missing. Without it the channel is new every time.
    #[arg(long)]
    key: Option<PathBuf>,
    /// Wait here for OBS, or another program that sends RTMP. Without an address, only this computer can connect.
    /// RTMP is not encrypted: give another address only in a network you trust.
    #[arg(long, value_name = "ADDRESS:PORT", num_args = 0..=1, require_equals = true)]
    #[arg(default_missing_value = "127.0.0.1:1935")]
    rtmp: Option<SocketAddr>,
    /// Bits per second of the stream, video and audio together. It tells how many viewers fit in an upload.
    #[arg(long, default_value_t = 4_000_000)]
    bitrate: u32,
    /// Of the test signal.
    #[arg(long, default_value_t = 30, conflicts_with = "rtmp")]
    frames_per_second: u32,
    /// Stop after this many seconds. Without it, publish until interrupted.
    #[arg(long)]
    seconds: Option<u64>,
    /// Upload to give, in kbit/s. It decides how many viewers are served directly. Without it, up to 12000, and less if
    /// the line turns out to carry less.
    #[arg(long)]
    upload_kbit: Option<u32>,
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
    /// Contact this server, which runs `galt-server`, and no others. It introduces nodes behind home routers to each
    /// other, and carries no video. If it is given more than once, a broadcast goes on when one of them fails. The
    /// publisher's link names them, so nobody else needs this. Without it, the public relays of the iroh project are used.
    #[arg(long = "server", value_name = "HOST", value_parser = server)]
    servers: Vec<String>,
    /// Contact this relay of the iroh project's kind, too. Links do not name it, so all nodes of a broadcast need it.
    #[arg(long = "relay", value_name = "URL")]
    relays: Vec<RelayUrl>,
    /// Trust the certificate in this DER file instead of the public authorities, for servers of your own.
    #[arg(long, value_name = "FILE")]
    relay_ca: Vec<PathBuf>,
    /// Contact no server. Only nodes with public addresses, or on the same network, can then be reached.
    #[arg(long, conflicts_with_all = ["servers", "relays"])]
    no_relay: bool,
    /// Serve web browsers too, this many at most, and print a link for them. They pass nothing on, so each takes a slot
    /// that other nodes could use to pass the stream on. Without a number, they get what nodes leave. With 0, this
    /// node only tells browsers of others that serve them.
    #[arg(long, value_name = "SLOTS", num_args = 0..=1, require_equals = true, conflicts_with = "no_relay")]
    #[arg(value_parser = clap::value_parser!(u8).range(..=i64::from(MAX_BROWSERS)))]
    browsers: Option<Option<u8>>,
    /// Do not ask the router of this network to let browsers in. Without this, --browsers opens one UDP port there while
    /// `galt` runs, over UPnP, NAT-PMP or PCP.
    #[arg(long)]
    no_port_mapping: bool,
    /// Write a CSV line for each frame, parent and barred peer.
    #[arg(long)]
    log: Option<PathBuf>,
}

/// Reads the name of a server.
fn server(name: &str) -> Result<String, &'static str> {
    if !is_server(name) {
        return Err("only its name, such as live.example.org");
    }
    Ok(name.to_ascii_lowercase())
}

impl Node {
    /// Those servers that the link names count only if the command line says nothing else.
    fn take_servers(&mut self, link: &Link) {
        if self.servers.is_empty() && self.relays.is_empty() && !self.no_relay {
            self.servers.clone_from(&link.servers);
        }
    }

    fn net(&self, bitrate: u32) -> anyhow::Result<NetConfig> {
        let relays = if self.no_relay {
            Relays::default()
        } else if self.servers.is_empty() && self.relays.is_empty() {
            Relays::public()
        } else {
            let servers = self
                .servers
                .iter()
                .map(|name| format!("https://{name}/").parse());
            let servers = servers.collect::<Result<Vec<RelayUrl>, _>>()?;
            Relays::new(servers.into_iter().chain(self.relays.iter().cloned()))
        };
        let mut authorities = self.relay_ca.iter();
        Ok(NetConfig {
            bind: self.bind,
            no_offload: self.no_offload,
            relays: authorities.try_fold(relays, |relays, file| relays.with_ca(file))?,
            browsers: self.browsers.is_some(),
            bitrate,
        })
    }

    /// What to ask for a way in for browsers. Close it in the end.
    fn router(&self) -> Option<Router> {
        (self.browsers.is_some() && !self.no_port_mapping).then(Router::default)
    }

    /// What there is for nodes and for browsers. `told` is what the user gives, if they said so.
    fn upload(&self, link: &Link, told: Option<u32>) -> anyhow::Result<Arc<Upload>> {
        const USUAL_KBIT: u32 = 12_000;

        let slots = link.slots(told.unwrap_or(USUAL_KBIT));
        let fixed = match self.browsers {
            None => Some((slots, 0)),
            Some(None) => None,
            Some(Some(browsers)) => {
                let left = slots.checked_sub(browsers).with_context(|| {
                    format!(
                        "the upload is enough for {slots} slots, but --browsers asks for {browsers}"
                    )
                })?;
                Some((left, browsers))
            }
        };
        let upload = Upload::new(link.bitrate, slots, told.is_some(), fixed);
        Ok(Arc::new(upload))
    }
}

/// Takes part in a broadcast, and serves browsers as well if the user wants that.
async fn run_node(
    endpoint: &Endpoint,
    mut config: Config,
    router: Option<Router>,
    args: &Node,
    cache: Arc<LiveCache>,
    observe: impl FnMut(Observed<'_>),
) -> anyhow::Result<()> {
    /// How long browsers may take to get the end of the broadcast.
    const LAST_FRAMES: Duration = Duration::from_secs(5);

    if args.browsers.is_none() {
        return node::run(endpoint, config, cache, observe).await;
    }
    let (connections, received) = mpsc::channel(16);
    config.browsers = Some(connections);
    let gateway = browsers::Config {
        track: config.track,
        upload: config.upload.clone(),
        bind: args.bind.and_then(|addr| match addr.ip() {
            IpAddr::V4(ip) => Some(ip),
            IpAddr::V6(_) => None,
        }),
        relays: config.relays.clone(),
        root: config.root.clone(),
        router,
        spoil: None,
    };
    let own = Gateway {
        peer: PeerId(*endpoint.id().as_bytes()),
        relay: home_relay(endpoint),
    };
    let root = config.root.as_ref().map(|root| Gateway {
        peer: root.peer,
        relay: root.relay,
    });
    let link = WebLink {
        channel: config.track.channel,
        broadcast: config.track.broadcast,
        gateways: [own].into_iter().chain(root).collect(),
    };
    // Each server has the page, so that people can take another one if theirs is gone.
    for server in &args.servers {
        println!("for browsers: https://{server}/#{link}");
    }
    if args.servers.is_empty() {
        println!("for browsers: {link}");
    }
    let mut serving = pin!(browsers::run(endpoint, gateway, cache.clone(), received));
    let mut node = pin!(node::run(endpoint, config, cache, observe));
    tokio::select! {
        result = &mut node => result?,
        result = &mut serving => {
            result?;
            return node.await;
        }
    }
    // Some may be gone without a word.
    let _ = timeout(LAST_FRAMES, serving).await;
    Ok(())
}

/// How long to wait for a relay before printing a link, which has to say where to ask for this node.
const LOCATE: Duration = Duration::from_secs(10);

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
        Command::Play(args) => run_play(args).await,
        Command::Watch(Watch {
            link,
            upload_kbit,
            node,
        }) => {
            let log = RefCell::new(Log::create(node.log.as_deref())?);
            let (summary, result) =
                follow(link, upload_kbit, node, &log, |_| {}, interrupted()).await?;
            println!("{summary}");
            result
        }
        Command::Relay(Relay {
            link,
            upload_kbit,
            node,
        }) => {
            let log = RefCell::new(Log::create(node.log.as_deref())?);
            let followed = follow(link, upload_kbit, node, &log, |_| {}, interrupted());
            followed.await?.1
        }
    }
}

/// Waits until the user or the system asks this program to stop.
async fn interrupted() -> anyhow::Result<()> {
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result?,
        _ = terminate.recv() => {}
    }
    Ok(())
}

async fn close(router: Option<Router>) {
    if let Some(router) = router {
        router.close().await;
    }
}

async fn run_play(args: Watch) -> anyhow::Result<()> {
    /// For what the player holds when the broadcast ends.
    const PLAY_OUT: Duration = Duration::from_secs(10);

    let Watch {
        link,
        upload_kbit,
        node,
    } = args;
    play::check().await?;
    let log = RefCell::new(Log::create(node.log.as_deref())?);
    let queue = Queue::default();
    let mut playing = pin!(play::run(&queue, |position, media| {
        log.borrow_mut().write(&Observed::Played(position, media));
    }));
    let mut is_closed = false;
    info!("looking for the broadcast. A window opens with the first picture");
    let until = async {
        let result = tokio::select! {
            result = &mut playing => result,
            result = interrupted() => result,
        };
        is_closed = true;
        result
    };
    let show = |frame: &Frame| queue.push(frame);
    let (_, result) = follow(link, upload_kbit, node, &log, show, until).await?;
    result?;
    queue.close();
    if !is_closed && let Ok(played) = timeout(PLAY_OUT, playing).await {
        return played;
    }
    Ok(())
}

async fn run_publish(args: Publish) -> anyhow::Result<()> {
    const STREAM_KEY: &str = "galtland 2026 RTMP stream key";

    let Publish {
        key,
        rtmp,
        bitrate,
        frames_per_second,
        seconds,
        upload_kbit,
        node,
    } = args;
    let signal = Signal::new(bitrate, frames_per_second)?;
    let log = RefCell::new(Log::create(node.log.as_deref())?);
    let (key, broadcast) = channel::open(key.as_deref())?;
    let listener = match rtmp {
        Some(addr) => Some(TcpListener::bind(addr).await.with_context(|| {
            format!(
                "could not listen on {addr}. Is another program there? Try --rtmp=127.0.0.1:1936"
            )
        })?),
        None => None,
    };
    anyhow::ensure!(
        node.servers.len() <= MAX_SERVERS,
        "a link has room for {MAX_SERVERS} servers"
    );
    let track = Track {
        channel: key.id(),
        broadcast,
        track: MEDIA_TRACK,
    };
    let net = node.net(bitrate)?;
    let relays = net.relays.clone();
    let endpoint = bind(net).await?;
    if !relays.is_empty()
        && timeout(LOCATE, is_located(&endpoint)).await.is_err()
        && home_relay(&endpoint).is_none()
    {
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
        servers: node.servers.clone(),
    };
    let upload = node.upload(&link, upload_kbit)?;
    let router = node.router();
    println!("{link}");
    let source = match listener {
        None => None,
        Some(listener) => {
            let stream_key = HEXLOWER.encode(&key.derive(STREAM_KEY)[..16]);
            let addr = listener.local_addr()?;
            let host = if addr.ip().is_unspecified() {
                "ADDRESS-OF-THIS-COMPUTER".into()
            } else {
                addr.ip().to_string()
            };
            eprintln!(
                "\nShare the link above. To watch: galt play LINK\n\nIn OBS, open Settings > Stream and set\n  \
                 Service:    Custom...\n  Server:     rtmp://{host}:{}/live\n  Stream Key: {stream_key}\n\
                 Then open Settings > Output, choose the Output Mode Advanced, and set Keyframe Interval to 1 s.\n\
                 Press Start Streaming. The link stays valid when OBS stops and starts again.\n",
                addr.port()
            );
            Some((listener, stream_key))
        }
    };

    let (stop, stopped) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        tokio::select! {
            _ = interrupted() => {}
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
        upload,
        ..Config::new(track, None, 0)
    };
    let publisher = Publisher::new(key, track, cache.clone(), |frame: &Frame| {
        log.borrow_mut().write(&Observed::Frame(frame));
    });
    let publishing = async {
        let Some((listener, stream_key)) = source else {
            return generate(publisher, signal, stopped).await;
        };
        let (inputs, received) = mpsc::channel(256);
        tokio::select! {
            () = ingest::listen(listener, stream_key, inputs) => {}
            () = forward(publisher, bitrate, received, stopped) => {}
        }
    };
    let (serving, ()) = tokio::join!(
        run_node(
            &endpoint,
            config,
            router.clone(),
            &node,
            cache,
            |observed| {
                log.borrow_mut().write(&observed);
            }
        ),
        publishing,
    );
    close(router).await;
    endpoint.close().await;
    serving
}

/// Takes part until the broadcast ends or `until` does. Returns what arrived until then, and how it ended. `show` sees
/// every frame.
async fn follow(
    link: Link,
    upload_kbit: u32,
    mut node: Node,
    log: &RefCell<Log>,
    show: impl Fn(&Frame),
    until: impl Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<(Summary, anyhow::Result<()>)> {
    node.take_servers(&link);
    let net = node.net(link.bitrate)?;
    let relays = net.relays.clone();
    let endpoint = bind(net).await?;
    let upload = node.upload(&link, Some(upload_kbit))?;
    let router = node.router();
    if node.browsers.is_some() {
        // Browsers can only ask for this node at a relay.
        let _ = timeout(LOCATE, is_located(&endpoint)).await;
    }
    let track = Track {
        channel: link.channel,
        broadcast: link.broadcast,
        track: MEDIA_TRACK,
    };
    let config = Config {
        relays,
        upload,
        ..Config::new(track, Some(link.root), 0)
    };
    let mut summary = Summary::default();
    let result = tokio::select! {
        result = run_node(&endpoint, config, router.clone(), &node, Arc::default(), |observed| {
            if let Observed::Frame(frame) = observed {
                summary.frame(frame.position(), now_us());
                show(frame);
            }
            log.borrow_mut().write(&observed);
        }) => result,
        result = until => result,
    };
    summary.finish(&endpoint, now_us());
    close(router).await;
    endpoint.close().await;
    Ok((summary, result))
}
