// SPDX-License-Identifier: AGPL-3.0-only

mod guide;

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
use galtcli::decoder::become_decoder;
use galtcli::line::{MAX_BROWSERS, Upload};
use galtcli::log::Log;
use galtcli::net::{NetConfig, bind, home_relay, is_located, now_us, reach};
use galtcli::node::{self, Config, MEDIA_TRACK, Observed};
use galtcli::play::{self, Queue};
use galtcli::publish::{Publisher, Signal, forward, generate};
use galtcli::relays::Relays;
use galtcli::summary::Summary;
use galtcli::{channel, ingest};
use galtcore::browser::{Gateway, WebLink};
use galtcore::frame::Frame;
use galtcore::id::{PeerId, Track};
use galtcore::link::{Candidate, Link, MAX_SERVERS, copy_takes, is_server};
use galtcore::wire::Reach;
use iroh::{Endpoint, RelayUrl, Watcher};
use rustix::termios::{QueueSelector, tcflush};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::guide::Guide;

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
    /// Stream from OBS, or another program that sends RTMP. Says what to enter there, and prints the links to share.
    Publish(Publish),
    /// Play a broadcast in a window, and pass it on to others if there is upload to give.
    Play(Watch),
    /// Take part like `play`, but show no picture. Prints what arrived.
    Watch(Watch),
    /// Pass a broadcast on without watching it.
    Relay(Relay),
    /// What `play` starts to decode in.
    #[command(hide = true)]
    Decode {
        #[arg(long)]
        check: bool,
    },
}

#[derive(Args)]
struct Publish {
    /// Channel key file, created if missing. The key of OBS follows from it. Without this, it is
    /// ~/.local/share/galtland/channel.key
    #[arg(long, value_name = "FILE")]
    key: Option<PathBuf>,
    /// Take a channel that exists only until `galt` stops, and keep no key.
    #[arg(long, conflicts_with = "key")]
    new_channel: bool,
    /// Wait here for OBS. By default, only programs on this computer can connect. RTMP is not encrypted: give another
    /// address only in a network you trust.
    #[arg(long, value_name = "ADDRESS:PORT", num_args = 0..=1, require_equals = true)]
    #[arg(
        default_value = "127.0.0.1:1935",
        default_missing_value = "127.0.0.1:1935"
    )]
    rtmp: SocketAddr,
    /// Send a generated signal without a picture instead, to test how it arrives.
    #[arg(long, conflicts_with = "rtmp")]
    test_signal: bool,
    /// Bits per second of the stream, video and audio together. It tells how many viewers fit in an upload.
    #[arg(long, default_value_t = 4_000_000)]
    bitrate: u32,
    /// Of the test signal.
    #[arg(long, default_value_t = 30, requires = "test_signal")]
    frames_per_second: u32,
    /// Stop after this many seconds. Without it, publish until interrupted.
    #[arg(long)]
    seconds: Option<u64>,
    /// Upload to give, in kbit/s. It decides how many viewers are served directly. Without it, up to 12000, and less if
    /// the line turns out to carry less.
    #[arg(long)]
    upload_kbit: Option<u32>,
    /// Serve no web browsers. By default they are served if a server has the page for them, as with --browsers.
    #[arg(long, conflicts_with = "browsers")]
    no_browsers: bool,
    #[command(flatten)]
    node: Node,
}

#[derive(Args)]
struct Watch {
    /// Link printed by the publisher. Without it, `galt` asks for it.
    link: Option<Link>,
    /// Upload to give, in kbit/s. Without it, nobody is served.
    #[arg(long, default_value_t = 0)]
    upload_kbit: u32,
    #[command(flatten)]
    node: Node,
}

#[derive(Args)]
struct Relay {
    /// Link printed by the publisher. Without it, `galt` asks for it.
    link: Option<Link>,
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
    /// publisher's link names them, so nobody else needs this. Without it, a publisher uses live.galtland.network.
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

/// The server that a publisher uses who names none.
const PUBLIC_SERVER: &str = "live.galtland.network";

/// What a node gives if nobody says how much.
const USUAL_KBIT: u32 = 12_000;

/// Reads the name of a server.
fn server(name: &str) -> Result<String, &'static str> {
    if !is_server(name) {
        return Err("only its name, such as live.example.org");
    }
    Ok(name.to_ascii_lowercase())
}

impl Node {
    /// Those servers that a link names count only if the command line says nothing else.
    fn net(&self, bitrate: u32, of_link: &[String]) -> anyhow::Result<NetConfig> {
        let says_nothing = self.servers.is_empty() && self.relays.is_empty();
        let relays = if self.no_relay {
            Relays::default()
        } else if says_nothing && of_link.is_empty() {
            Relays::public()
        } else {
            let servers = if says_nothing { of_link } else { &self.servers };
            let servers = servers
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

/// Links for browsers that want the stream from this node: one for each server that has the page, so that people can take
/// another one if theirs is gone. Without a server, what belongs behind the address of a page.
fn pages(
    endpoint: &Endpoint,
    track: Track,
    root: Option<&Candidate>,
    servers: &[String],
) -> Vec<String> {
    let own = Gateway {
        peer: PeerId(*endpoint.id().as_bytes()),
        relay: home_relay(endpoint),
    };
    let root = root.map(|root| Gateway {
        peer: root.peer,
        relay: root.relay,
    });
    let link = WebLink {
        channel: track.channel,
        broadcast: track.broadcast,
        gateways: [own].into_iter().chain(root).collect(),
    };
    if servers.is_empty() {
        return vec![format!("#{link}")];
    }
    let page = |server| format!("https://{server}/#{link}");
    servers.iter().map(page).collect()
}

/// Asks for it if it was not given. So what others send never has to be part of a command.
fn or_ask(link: Option<Link>) -> anyhow::Result<Link> {
    if let Some(link) = link {
        return Ok(link);
    }
    let mut lines = io::stdin().lines();
    loop {
        eprint!("Paste the link, and press Enter: ");
        let line = lines.next().context("there is no link")??;
        // If more was pasted, the shell would take it for commands later. This fails if nobody types here.
        let _ = tcflush(io::stdin(), QueueSelector::IFlush);
        if let Ok(link) = line.trim().parse() {
            return Ok(link);
        }
        eprintln!("This is not a link of galt, which begins with galt:");
    }
}

/// How long to wait for a relay before printing a link, which has to say where to ask for this node.
const LOCATE: Duration = Duration::from_secs(10);

// The work fits easily, and waking threads for every packet costs more than it does.
#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let log = tracing_subscriber::fmt().with_writer(io::stderr);
    if let Ok(filter) = EnvFilter::try_from_default_env() {
        log.with_env_filter(filter).init();
    } else {
        // For people, who can do nothing with what the libraries warn about.
        log.with_env_filter("error,galt=info,galtcli=info")
            .with_target(false)
            .without_time()
            .init();
    }
    match Cli::parse().command {
        Command::Publish(args) => run_publish(args).await,
        Command::Play(args) => run_play(args).await,
        Command::Watch(Watch {
            link,
            upload_kbit,
            node,
        }) => {
            let link = or_ask(link)?;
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
            let link = or_ask(link)?;
            let log = RefCell::new(Log::create(node.log.as_deref())?);
            let followed = follow(link, upload_kbit, node, &log, |_| {}, interrupted());
            followed.await?.1
        }
        Command::Decode { check } => become_decoder(check).map(|never| match never {}),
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
    let link = or_ask(link)?;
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
        new_channel,
        rtmp,
        test_signal,
        bitrate,
        frames_per_second,
        seconds,
        upload_kbit,
        no_browsers,
        mut node,
    } = args;
    let signal = Signal::new(bitrate, frames_per_second)?;
    let gives = upload_kbit.unwrap_or(USUAL_KBIT);
    let takes = copy_takes(bitrate).div_ceil(1000);
    anyhow::ensure!(
        u64::from(gives) >= takes,
        "an upload of {gives} kbit/s is too small for this stream: a single viewer takes {takes}. If your line has more, \
         say so with --upload-kbit. If not, give a lower --bitrate, and enter it in OBS too"
    );
    if node.servers.is_empty() && node.relays.is_empty() && !node.no_relay {
        node.servers.push(PUBLIC_SERVER.to_owned());
    }
    if !no_browsers && !node.servers.is_empty() {
        node.browsers.get_or_insert(None);
    }
    anyhow::ensure!(
        node.servers.len() <= MAX_SERVERS,
        "a link has room for {MAX_SERVERS} servers"
    );
    let log = RefCell::new(Log::create(node.log.as_deref())?);
    let listener = if test_signal {
        None
    } else {
        Some(TcpListener::bind(rtmp).await.with_context(|| {
            format!(
                "could not wait for OBS on {rtmp}. Does another galt run, or another program for streams? Take another \
                 port with --rtmp=127.0.0.1:1936"
            )
        })?)
    };
    let key_file = match key {
        _ if new_channel => None,
        Some(file) => Some(file),
        None => Some(channel::usual_file()?),
    };
    let (key, broadcast) = channel::open(key_file.as_deref())?;
    let track = Track {
        channel: key.id(),
        broadcast,
        track: MEDIA_TRACK,
    };
    let net = node.net(bitrate, &[])?;
    let relays = net.relays.clone();
    let endpoint = bind(net).await?;
    if !relays.is_empty() {
        eprintln!("Finding out how others can reach this computer. This takes up to 10 seconds.");
        let is_late = timeout(LOCATE, is_located(&endpoint)).await.is_err();
        if is_late && home_relay(&endpoint).is_none() {
            if node.servers.is_empty() {
                warn!(
                    "no server that introduces viewers answers. Is this computer online? People on other networks may \
                     not get the stream"
                );
            } else {
                // The links say at which server this node can be found, so without one they would never work.
                eprintln!(
                    "This computer cannot reach {}. Is it online? Then the server may be down, or this network may \
                     not let you through. galt goes on trying. Another server can be named with --server.",
                    node.servers.join(", ")
                );
                is_located(&endpoint).await;
            }
        }
    }
    let report = endpoint.net_report().get();
    if report.is_some_and(|report| reach(&report) == Reach::Confined) {
        warn!(
            "this network lets in only people whose own network is open, as some mobile and company networks do. If others \
             cannot watch, try another connection"
        );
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
    let stream_key = HEXLOWER.encode(&key.derive(STREAM_KEY)[..16]);
    let source = listener.map(|listener| (listener, stream_key));
    let obs = source
        .as_ref()
        .map(|(listener, key)| Ok::<_, io::Error>((listener.local_addr()?, key.clone())));
    let guide = Guide {
        link: &link,
        pages: &match node.browsers {
            Some(_) => pages(&endpoint, track, None, &node.servers),
            None => Vec::new(),
        },
        servers: &node.servers,
        obs: obs.transpose()?,
        key_file,
        upload_kbit: gives,
        asks_router: router.is_some(),
    };
    guide.print();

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
    // Without the node, nobody would get what is published.
    let done = tokio::try_join!(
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
        async {
            publishing.await;
            Ok(())
        },
    );
    close(router).await;
    endpoint.close().await;
    done.map(|((), ())| ())
}

/// Takes part until the broadcast ends or `until` does. Returns what arrived until then, and how it ended. `show` sees
/// every frame.
async fn follow(
    link: Link,
    upload_kbit: u32,
    node: Node,
    log: &RefCell<Log>,
    show: impl Fn(&Frame),
    until: impl Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<(Summary, anyhow::Result<()>)> {
    let net = node.net(link.bitrate, &link.servers)?;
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
    if node.browsers.is_some() {
        // Whoever made the link can have named any server, and its page can be anything.
        eprintln!(
            "For browsers that watch through this node{}:",
            if node.servers.is_empty() {
                ", behind the address of a page that you trust"
            } else {
                ""
            }
        );
        for page in pages(&endpoint, track, Some(&link.root), &node.servers) {
            println!("{page}");
        }
    }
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
