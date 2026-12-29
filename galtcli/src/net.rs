// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Context;
use galtcore::browser;
use galtcore::id::{PeerId, RelayId};
use galtcore::receive::Violation;
use galtcore::swarm::SILENT;
use galtcore::wire::{ALPN, MAX_CONTROL_LEN, Reach};
use iroh::endpoint::transports::{FourTuple, PathSelection, PathSelectionContext, PathSelector};
use iroh::endpoint::{
    Connection, LocalTransportAddr, Path, QuicTransportConfig, ReadExactError, RecvStream,
    SendStream, VarInt, presets,
};
use iroh::unstable_net_report::NetReport;
use iroh::{Endpoint, TransportAddr, Watcher};
use rustix::time::{ClockId, clock_gettime};
use thiserror::Error;
use tokio::time::timeout;

use crate::congestion::LossTolerantConfig;
use crate::relays::Relays;

/// Close code for an orderly end.
pub const CLOSE_DONE: VarInt = VarInt::from_u32(0);
/// Close code for a peer that broke the protocol.
pub const CLOSE_VIOLATION: VarInt = VarInt::from_u32(1);
/// How long a peer may take over each step of setting up a session.
pub const SETUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Why a session with a peer ended.
#[derive(Debug, Error)]
pub enum SessionError {
    #[error("peer broke the protocol: {0}")]
    Violation(#[from] Violation),
    #[error("connection lost: {0:#}")]
    Lost(#[from] anyhow::Error),
}

#[derive(Clone, Debug)]
pub struct NetConfig {
    /// Listen only here instead of on every interface.
    pub bind: Option<SocketAddr>,
    /// Hand packets to the kernel one by one instead of in batches.
    pub no_offload: bool,
    pub relays: Relays,
    /// Also listen for browsers.
    pub browsers: bool,
    /// Bits per second of the stream that connections are for.
    pub bitrate: u32,
}

impl Default for NetConfig {
    fn default() -> Self {
        Self {
            bind: None,
            no_offload: false,
            relays: Relays::default(),
            browsers: false,
            bitrate: 4_000_000,
        }
    }
}

/// Streams with media a peer may have open at once. Five seconds of 60 pictures and 47 pieces of
/// sound per second need 107.
pub const MAX_STREAMS: u32 = 128;
/// Bytes a peer may send on one connection before they are read. Five seconds of 32 Mbit/s.
pub const MAX_UNREAD: u32 = 20_000_000;

/// Binds an endpoint that talks only to the relays in its list and to addresses it is given. No address lookup.
pub async fn bind(config: NetConfig) -> anyhow::Result<Endpoint> {
    let NetConfig {
        bind,
        no_offload,
        relays,
        browsers,
        bitrate,
    } = config;
    /// Every connection carries something several times a second, so a vanished peer frees its slot this soon.
    const IDLE: Duration = Duration::from_secs(3);
    const KEEP_ALIVE: Duration = Duration::from_secs(1);
    /// The path that carries the connection is never quiet. This is for the relayed one behind it.
    const PATH_KEEP_ALIVE: Duration = Duration::from_secs(5);
    /// A packet that is lost before the round trip of a path was measured is sent again after three times this, and once
    /// more after nine times. By default the first repeat takes a second. iroh uses this value towards relays.
    const EXPECTED_ROUND_TRIP: Duration = Duration::from_millis(111);

    // Every second packet is acknowledged, which is nearly all that a viewer without children sends. Asking for fewer
    // (`ack_frequency_config`) can end the connection with a panic after losses: https://github.com/n0-computer/noq/issues/957
    let transport = QuicTransportConfig::builder()
        .initial_rtt(EXPECTED_ROUND_TRIP)
        .max_idle_timeout(Some(IDLE.try_into()?))
        .default_path_max_idle_timeout(IDLE)
        .keep_alive_interval(KEEP_ALIVE)
        .default_path_keep_alive_interval(PATH_KEEP_ALIVE)
        .max_concurrent_bidi_streams(1u8.into())
        .max_concurrent_uni_streams(MAX_STREAMS.into())
        .receive_window(MAX_UNREAD.into())
        .congestion_controller_factory(Arc::new(LossTolerantConfig::new(bitrate)))
        .enable_segmentation_offload(!no_offload)
        .build();
    let mut alpns = vec![ALPN.to_vec()];
    alpns.extend(browsers.then(|| browser::ALPN.to_vec()));
    let mut builder = Endpoint::builder(presets::Minimal)
        .alpns(alpns)
        .transport_config(transport)
        .path_selector(Arc::new(Steady))
        .relay_mode(relays.mode())
        .ca_tls_config(relays.tls());
    if let Some(addr) = bind {
        builder = builder.clear_ip_transports().bind_addr(addr)?;
    }
    builder.bind().await.context("could not open a socket")
}

/// Stays with a direct path to a peer while a connection has it open, though another may be a little faster.
///
/// All connections to a peer share the choice. By default iroh changes it for 5 ms, also to a path that only one of them
/// has. The others then have no chosen path for a round trip, and may use the relay, so [`stops_being_direct`] ends them.
/// A path that dies in silence stays open for seconds, so one that is [`Quiet`] has to give way to another.
#[derive(Debug)]
struct Steady;

impl PathSelector for Steady {
    fn select(&self, context: &PathSelectionContext<'_>) -> PathSelection {
        let open = context.paths();
        let open: Vec<_> = open
            .filter_map(|path| Some((path.stats()?.rtt, path)))
            .collect();
        let ways = Quiet::all();
        // One connection on which something comes is enough.
        let is_quiet = |path: &FourTuple| {
            let FourTuple::Ip { remote, local } = path else {
                return false;
            };
            let mut on_it = ways.values().filter(|(way, _)| *way == (*remote, *local));
            on_it.next().is_some_and(|(_, first)| *first) && on_it.all(|(_, quiet)| *quiet)
        };
        let mut choice = PathSelection::none();
        let stays = open.iter().any(|(_, path)| {
            let path = path.network_path();
            path.is_ip() && Some(path) == context.current() && !is_quiet(path)
        });
        // An empty choice leaves everything as it is.
        if !stays {
            let best = open.iter().min_by_key(|(rtt, path)| {
                let path = path.network_path();
                (!path.is_ip(), is_quiet(path), *rtt)
            });
            if let Some((_, path)) = best {
                choice.set(path);
            }
        }
        choice
    }
}

/// The address of a peer and the one of this node that a direct path is between. A node with two networks is reached at
/// two addresses, and may see the same address of a peer from both.
type Way = (SocketAddr, Option<IpAddr>);

/// Notices when nothing comes over the direct path of a connection any more, until it is dropped. If the peer comes back
/// another way, that is the one to use at once: the peer has given up the old connection, and cannot say so.
pub struct Quiet {
    connection: usize,
    /// How many datagrams came over which path, and when the last of them was noticed.
    heard: Option<(Way, u64, Instant)>,
}

impl Quiet {
    pub fn new(conn: &Connection) -> Self {
        Self {
            connection: conn.stable_id(),
            heard: None,
        }
    }

    /// The path of each connection, and whether it is quiet. Those that were not watched for long enough are missing.
    fn all() -> MutexGuard<'static, BTreeMap<usize, (Way, bool)>> {
        static ALL: Mutex<BTreeMap<usize, (Way, bool)>> = Mutex::new(BTreeMap::new());
        ALL.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// To be called with every heartbeat, which the peer confirms.
    pub fn look(&mut self, conn: &Connection) {
        /// Before a peer gives up a silent connection.
        const QUIET: Duration = Duration::from_millis(SILENT * 2 / 3);

        let paths = conn.paths();
        let path = paths.iter().find(carries_directly);
        let found = path.and_then(|path| match (path.remote_addr(), path.local_addr()) {
            (TransportAddr::Ip(remote), LocalTransportAddr::Ip(local)) => {
                Some(((*remote, *local), path.stats().udp_rx.datagrams))
            }
            _ => None,
        });
        let now = Instant::now();
        let before = self.heard.take();
        self.heard = found.map(|(way, datagrams)| match before {
            Some(before) if (before.0, before.1) == (way, datagrams) => before,
            _ => (way, datagrams, now),
        });
        let mut all = Self::all();
        match (before, self.heard) {
            (Some((way, before, _)), Some((same, datagrams, since))) if way == same => {
                if before != datagrams {
                    all.insert(self.connection, (way, false));
                } else if now >= since + QUIET {
                    all.insert(self.connection, (way, true));
                }
            }
            _ => {
                all.remove(&self.connection);
            }
        }
    }
}

impl Drop for Quiet {
    fn drop(&mut self) {
        Self::all().remove(&self.connection);
    }
}

pub fn peer_id(conn: &Connection) -> PeerId {
    PeerId(*conn.remote_id().as_bytes())
}

/// Microseconds since the Unix epoch. The system's clock is read only once, so that setting it does not disturb a running
/// broadcast. After that a clock counts that never jumps, and that goes on while the computer sleeps.
pub fn now_us() -> u64 {
    static STARTED: LazyLock<(u64, u64)> = LazyLock::new(|| {
        let wall = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
        let wall_us = wall.map_or(0, |elapsed| elapsed.as_micros() as u64);
        (wall_us, uptime_us())
    });
    let (wall_us, started_us) = *STARTED;
    wall_us + uptime_us().saturating_sub(started_us)
}

fn uptime_us() -> u64 {
    let now = clock_gettime(ClockId::Boottime);
    now.tv_sec as u64 * 1_000_000 + now.tv_nsec as u64 / 1_000
}

/// The peer's address, if packets go straight to it. Other paths that are open may be on trial, or on their way out.
pub fn direct_addr(conn: &Connection) -> Option<SocketAddr> {
    let paths = conn.paths();
    let mut paths = paths.iter().filter(carries_directly);
    paths.find_map(|path| match path.remote_addr() {
        TransportAddr::Ip(addr) => Some(*addr),
        _ => None,
    })
}

pub fn is_direct(conn: &Connection) -> bool {
    conn.paths().iter().any(|path| carries_directly(&path))
}

fn carries_directly(path: &Path<'_>) -> bool {
    path.is_selected() && path.is_ip()
}

/// Waits until packets go straight to the peer.
pub async fn becomes_direct(conn: &Connection) {
    let mut paths = conn.paths_stream();
    if paths.wait_any(carries_directly).await.is_none() {
        // The connection ended, which others notice.
        std::future::pending::<()>().await;
    }
}

/// Waits until packets go through a relay, or nowhere: right after a change of network a connection can have no path.
pub async fn stops_being_direct(conn: &Connection) {
    let mut paths = conn.paths_stream();
    if paths.wait_none(carries_directly).await.is_none() {
        std::future::pending::<()>().await;
    }
}

/// The relay where others can ask for this node.
pub fn home_relay(endpoint: &Endpoint) -> Option<RelayId> {
    let addr = endpoint.addr();
    addr.relay_urls()
        .next()
        .map(|url| RelayId::of(url.as_str()))
}

/// Waits until relays told the node how others can reach it.
pub async fn is_located(endpoint: &Endpoint) {
    endpoint.online().await;
    let mut reports = endpoint.net_report();
    while reports.get().is_none() {
        if reports.updated().await.is_err() {
            return;
        }
    }
}

/// Whether an address belongs to this computer, and not to a router in front of it.
pub fn is_own(ip: IpAddr) -> bool {
    UdpSocket::bind((ip, 0)).is_ok()
}

/// With whom a node can have a direct path, by what relays saw of it.
pub fn reach(report: &NetReport) -> Reach {
    if report
        .global_v4
        .is_some_and(|addr| is_own((*addr.ip()).into()))
    {
        Reach::Open
    } else if report.mapping_varies_by_dest_ipv4 == Some(true) && !report.udp_v6 {
        Reach::Confined
    } else {
        Reach::Usual
    }
}

/// Fails if the peer does not read, so that nobody can keep the caller waiting.
pub async fn write_control(stream: &mut SendStream, body: &[u8]) -> anyhow::Result<()> {
    let len = u16::try_from(body.len()).context("control messages are far shorter than 64 KiB")?;
    let written = timeout(SETUP_TIMEOUT, async {
        stream.write_all(&len.to_be_bytes()).await?;
        stream.write_all(body).await
    });
    Ok(written.await.context("the peer does not read")??)
}

pub async fn read_control(stream: &mut RecvStream) -> Result<Vec<u8>, SessionError> {
    let mut len = [0; 2];
    // Leaving between two messages, or in the middle of one, is no violation.
    let ended = |error: ReadExactError| SessionError::Lost(error.into());
    stream.read_exact(&mut len).await.map_err(ended)?;
    let len = usize::from(u16::from_be_bytes(len));
    if len > MAX_CONTROL_LEN {
        return Err(Violation::Oversized.into());
    }
    let mut body = vec![0; len];
    stream.read_exact(&mut body).await.map_err(ended)?;
    Ok(body)
}

/// Fills `buf`. A stream that finishes early is a violation: honest peers reset what they do not complete.
pub async fn read_exact(stream: &mut RecvStream, buf: &mut [u8]) -> Result<(), SessionError> {
    match stream.read_exact(buf).await {
        Ok(()) => Ok(()),
        Err(ReadExactError::FinishedEarly(_)) => Err(Violation::Truncated.into()),
        Err(ReadExactError::ReadError(error)) => Err(SessionError::Lost(error.into())),
    }
}

/// Runs until the peer opens a stream it has no business opening, or the connection ends.
pub async fn unexpected_bi(conn: &Connection) -> SessionError {
    match conn.accept_bi().await {
        Ok(_) => Violation::UnexpectedStream.into(),
        Err(error) => SessionError::Lost(error.into()),
    }
}

/// The unidirectional counterpart of [`unexpected_bi`].
pub async fn unexpected_uni(conn: &Connection) -> SessionError {
    match conn.accept_uni().await {
        Ok(_) => Violation::UnexpectedStream.into(),
        Err(error) => SessionError::Lost(error.into()),
    }
}
