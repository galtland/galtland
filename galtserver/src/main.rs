// SPDX-License-Identifier: AGPL-3.0-only

//! A server for broadcasts that need nobody else's: it introduces nodes and browsers to each other, tells them their
//! own address, and serves the web page. It never carries media.

mod check;
mod config;
mod discovery;
mod http;
mod limits;
mod log;
mod page;
mod relay;
mod stun;
mod tls;

use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::os::linux::net::SocketAddrExt;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{SocketAddr as UnixAddr, UnixDatagram};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;

use ::http::HeaderValue;
use anyhow::Context;
use clap::{Parser, Subcommand};
use iroh::RelayUrl;
use tokio::net::{TcpListener, UdpSocket};
use tokio::signal::unix::{SignalKind, signal};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::config::{Config, Limits};
use crate::discovery::Discovery;
use crate::http::{Port, Server};
use crate::limits::{Limit, Seats};
use crate::log::AddressLog;
use crate::page::Page;
use crate::relay::Relay;
use crate::stun::Stun;
use crate::tls::Tls;

/// Says which commit it is, if whoever built it did.
const VERSION: &str = match option_env!("GALT_SERVER_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};

/// Introduces the nodes and browsers of galtland broadcasts to each other, and serves the web page.
#[derive(Parser)]
#[command(name = "galt-server", version = VERSION)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the server.
    Run {
        /// The configuration file.
        config: PathBuf,
    },
    /// Ask the server on this computer whether all is well, and what it counted. Fails if something is wrong.
    Health {
        /// The port where it speaks HTTP. Without it, the one in /etc/galt-server.toml, or else 80.
        #[arg(long)]
        port: Option<u16>,
    },
    /// Try every part of a server from here, over the network. Fails if one does not work.
    Check {
        /// The name of the server.
        host: String,
        /// Trust the authorities in this PEM file instead of the public ones.
        #[arg(long, value_name = "FILE")]
        authority: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<ExitCode> {
    // The libraries name addresses in their messages, so only this program's own are shown.
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("off,galt_server=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(io::stderr)
        // The journal adds the time.
        .without_time()
        .with_target(false)
        .init();
    match Cli::parse().command {
        Command::Run { config } => run(Config::read(&config)?).await?,
        Command::Health { port } => {
            let configured = || Config::read(Path::new("/etc/galt-server.toml")).ok();
            let port = port.or_else(|| Some(configured()?.listen.http));
            if !check::health(port.unwrap_or(80)).await? {
                return Ok(ExitCode::FAILURE);
            }
        }
        Command::Check { host, authority } => {
            if !check::run(&host, authority.as_deref()).await? {
                return Ok(ExitCode::FAILURE);
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn run(config: Config) -> anyhow::Result<()> {
    let Limits {
        open_each,
        open_all,
        new_each,
        new_all,
        relayed_each,
        relayed_all,
        relayed_to_one,
        page_each,
        page_all,
        discovery_open_each,
        discovery_open_all,
        discovery_new_each,
        discovery_new_all,
        stun_each,
        stun_all,
    } = config.limits;
    let log = AddressLog::new(config.log_addresses_until()?);
    if log.is_on() {
        warn!(
            "the log names the address of everybody who connects, until the time in the configuration"
        );
    }
    let listen = &config.listen;
    let at = |port| SocketAddr::new(listen.address, port);
    let https = listen_tcp(at(listen.https)).await?;
    let http = listen_tcp(at(listen.http)).await?;
    // The answers have room only for addresses of IPv4.
    let stun_ip = match listen.address {
        IpAddr::V6(ip) if ip.is_unspecified() => Ipv4Addr::UNSPECIFIED.into(),
        ip => ip,
    };
    let stun_at = SocketAddr::new(stun_ip, listen.stun);
    let stun_socket = UdpSocket::bind(stun_at).await;
    let stun_socket = stun_socket.with_context(|| format!("could not listen on UDP {stun_at}"))?;

    let settings = config.settings()?;
    let folder = config.page.clone().or_else(page_beside_program);
    if folder.is_none() {
        warn!("there is no page to serve");
    }
    let tls = Tls::new(&config).await?;
    let discovery_at = at(listen.discovery);
    let endpoint = Discovery::listen(discovery_at, &tls.config)
        .or_else(|_| Discovery::listen(without_ipv6(discovery_at), &tls.config))
        .with_context(|| format!("could not listen on UDP {discovery_at}"))?;
    let server = Arc::new(Server {
        started: Instant::now(),
        seats: Seats::new(open_each, open_all),
        new: Limit::new(new_each, new_all),
        tls,
        page: Page::read(
            folder.as_deref(),
            &settings,
            Limit::new(page_each, page_all),
        )?,
        relay: Arc::new(Relay::new(
            config.relay()?,
            Limit::new(relayed_each, relayed_all),
            Limit::new(relayed_to_one, relayed_all),
        )?),
        discovery: Arc::new(Discovery::new(
            Seats::new(discovery_open_each, discovery_open_all),
            Limit::new(discovery_new_each, discovery_new_all),
        )),
        stun: Arc::new(Stun::new(Limit::new(stun_each, stun_all))),
        log,
        policy: policy(&settings)?,
        place: match listen.https {
            443 => config.host.clone(),
            port => format!("{}:{port}", config.host),
        },
        host: config.host,
    });
    info!("galt-server {VERSION} serves {}", server.host);
    tell_systemd("READY=1");

    let mut terminate = signal(SignalKind::terminate())?;
    // If any part ended, the rest would look as if all were well.
    tokio::select! {
        () = server.clone().accept(https, Port::Https) => anyhow::bail!("HTTPS ended"),
        () = server.clone().accept(http, Port::Http) => anyhow::bail!("HTTP ended"),
        () = server.discovery.clone().run(endpoint, log) => anyhow::bail!("address discovery ended"),
        () = server.stun.run(stun_socket, log) => anyhow::bail!("STUN ended"),
        interrupted = tokio::signal::ctrl_c() => interrupted?,
        _ = terminate.recv() => {}
    }
    Ok(())
}

/// The page belongs to the version of the program, so it lies next to it.
fn page_beside_program() -> Option<PathBuf> {
    let program = std::env::current_exe().ok()?;
    Some(program.parent()?.join("page")).filter(|page| page.is_dir())
}

/// Lets the page contact the servers in its settings, and nobody else. WebRTC is not covered by such a policy.
fn policy(settings: &serde_json::Value) -> anyhow::Result<HeaderValue> {
    let mut connect = String::from("'self'");
    let relays = settings["relays"].as_array().into_iter().flatten();
    for relay in relays.filter_map(|relay| relay.as_str()) {
        // With a path, only that very path would be allowed.
        let origin = relay.parse::<RelayUrl>()?.origin().ascii_serialization();
        connect += &format!(" {origin} {}", origin.replacen("http", "ws", 1));
    }
    let policy = format!(
        "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; connect-src {connect}; media-src blob:; \
         object-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'"
    );
    Ok(HeaderValue::from_str(&policy)?)
}

/// `[::]` stands for every address of both kinds. Where there is no IPv6 at all, it is `0.0.0.0`.
fn without_ipv6(addr: SocketAddr) -> SocketAddr {
    if addr.ip() == IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED) {
        (Ipv4Addr::UNSPECIFIED, addr.port()).into()
    } else {
        addr
    }
}

async fn listen_tcp(addr: SocketAddr) -> anyhow::Result<TcpListener> {
    let listener = match TcpListener::bind(addr).await {
        Err(error) if error.kind() != io::ErrorKind::AddrInUse => {
            TcpListener::bind(without_ipv6(addr)).await
        }
        listener => listener,
    };
    listener.with_context(|| format!("could not listen on TCP {addr}"))
}

/// Tells the service manager that everything listens, if there is one that waits for it.
fn tell_systemd(state: &str) {
    let Some(path) = std::env::var_os("NOTIFY_SOCKET") else {
        return;
    };
    let addr = match path.as_bytes() {
        [b'@', name @ ..] => UnixAddr::from_abstract_name(name),
        name => UnixAddr::from_pathname(std::ffi::OsStr::from_bytes(name)),
    };
    let sent =
        UnixDatagram::unbound().and_then(|socket| socket.send_to_addr(state.as_bytes(), &addr?));
    if let Err(error) = sent {
        warn!("could not tell systemd that the server is ready: {error}");
    }
}
