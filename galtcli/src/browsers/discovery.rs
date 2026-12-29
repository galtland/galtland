// SPDX-License-Identifier: AGPL-3.0-only

//! How each side learns its own address, without a STUN server of anybody else.
//!
//! A gateway asks the relay it uses anyway, which tells QUIC clients where they come from. That takes a QUIC connection
//! from the very socket that browsers will talk to, since a router gives each socket a port of its own. A browser asks a
//! gateway with a public address, which answers the simplest kind of STUN request.

use std::fmt;
use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use anyhow::Context as _;
use iroh::endpoint::RelayStatus;
use iroh::{Endpoint, Watcher};
use iroh_relay::defaults::DEFAULT_RELAY_QUIC_PORT;
use iroh_relay::quic::QuicClient;
use n0_future::{FuturesUnordered, StreamExt};
use noq::udp::{RecvMeta, Transmit};
use noq::{AsyncUdpSocket, Connection, UdpSender};
use tokio::net::{UdpSocket, lookup_host};
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep, timeout};
use tracing::debug;

use crate::net::is_own;
use crate::relays::Relays;

/// What is known about the way to a gateway's socket from outside.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Located {
    /// How others see the socket.
    pub public: Option<SocketAddr>,
    /// Where the router lets packets for it in, by its own account.
    pub forwarded: Option<SocketAddr>,
    /// How often the way out came back, or changed. A router that forgot it this way forgot the rest as well.
    pub renewals: u32,
}

impl Located {
    /// Where anybody can send packets. What the router says counts only if a relay sees the same address: with another
    /// router in front of that one, as many providers have, nothing gets in there.
    pub fn open(&self) -> Option<SocketAddr> {
        let public = self.public?;
        if is_own(public.ip()) {
            return Some(public);
        }
        self.forwarded.filter(|addr| addr.ip() == public.ip())
    }
}

/// Tells this socket's public address, and keeps it valid, until the receiver is gone. `packets` are those on the socket
/// that are for nobody else.
pub async fn run(
    socket: Arc<UdpSocket>,
    packets: mpsc::Receiver<(Vec<u8>, SocketAddr)>,
    relays: Relays,
    found: watch::Sender<Located>,
) -> anyhow::Result<()> {
    /// Between a connection that ended and the next.
    const PAUSE: Duration = Duration::from_secs(5);

    let shared = Shared { socket, packets };
    let runtime = Arc::new(noq::TokioRuntime);
    let mut config = noq::EndpointConfig::default();
    // Otherwise the relay clears the bit by which the gateway tells QUIC from the rest, in every second packet.
    config.grease_quic_bit(false);
    let endpoint =
        noq::Endpoint::new_with_abstract_socket(config, None, Box::new(shared), runtime)?;
    let client = QuicClient::new(endpoint, relays.tls_client()?);
    let hosts: Vec<String> = relays.hosts().collect();
    while !found.is_closed() && !hosts.is_empty() {
        let conn = reach(&client, &hosts).await;
        tokio::select! {
            // It has told one address by now, which counts even if it has ended since.
            biased;
            () = watch_address(&conn, &found) => {}
            // The addresses do not end with it.
            _ = conn.closed() => {}
        }
        debug!("a relay does not tell this gateway's address any more");
        sleep(PAUSE).await;
    }
    Ok(())
}

/// Connects to whichever relay is the first to tell the address. Browsers may be waiting for the address, so one lost packet or a relay that
/// is gone must not hold up the others.
async fn reach(client: &QuicClient, hosts: &[String]) -> Connection {
    const FIRST_STAGGER: Duration = Duration::from_millis(500);
    const LONGEST_STAGGER: Duration = Duration::from_secs(5);

    let mut stagger = FIRST_STAGGER;
    let mut attempts = FuturesUnordered::new();
    for host in hosts.iter().cycle() {
        attempts.push(connect(client, host));
        let next = sleep(stagger);
        tokio::pin!(next);
        loop {
            tokio::select! {
                Some(attempt) = attempts.next() => match attempt {
                    Ok(conn) => return conn,
                    Err(error) => debug!("a relay does not tell this gateway's address: {error:#}"),
                },
                () = &mut next => break,
            }
        }
        stagger = (stagger * 2).min(LONGEST_STAGGER);
    }
    std::future::pending().await
}

async fn connect(client: &QuicClient, host: &str) -> anyhow::Result<Connection> {
    /// Includes looking up the name, which takes five seconds if a packet is lost.
    const PATIENCE: Duration = Duration::from_secs(10);

    let connecting = async {
        let mut addrs = lookup_host((host, DEFAULT_RELAY_QUIC_PORT)).await?;
        let addr = addrs.find(SocketAddr::is_ipv4).context("no IPv4 address")?;
        let conn = client.create_conn(addr, host).await?;
        let mut observed = conn.observed_external_addr();
        tokio::select! {
            _ = observed.next() => {}
            why = conn.closed() => return Err(why.into()),
        }
        Ok(conn)
    };
    timeout(PATIENCE, connecting)
        .await
        .context(host.to_owned())?
}

/// Reports the address for as long as the relay answers.
async fn watch_address(conn: &Connection, found: &watch::Sender<Located>) {
    let mut observed = conn.observed_external_addr();
    while let Some(addr) = observed.next().await {
        let addr = SocketAddr::new(addr.ip().to_canonical(), addr.port());
        found.send_if_modified(|located| {
            let before = located.public.replace(addr);
            located.renewals += u32::from(before.is_some_and(|before| before != addr));
            before != Some(addr)
        });
    }
}

/// Counts how often the relay is there again after it was gone, which takes half a minute to show.
pub async fn watch_way_out(endpoint: Endpoint, found: watch::Sender<Located>) {
    let mut status = endpoint.home_relay_status();
    let mut was_lost = false;
    let mut has_begun = false;
    loop {
        let is_there = status.get().iter().any(RelayStatus::is_connected);
        if is_there && was_lost {
            found.send_modify(|located| located.renewals += 1);
        }
        has_begun |= is_there;
        was_lost = has_begun && !is_there;
        if status.updated().await.is_err() {
            return;
        }
    }
}

/// The part of the socket's traffic that is QUIC.
struct Shared {
    socket: Arc<UdpSocket>,
    packets: mpsc::Receiver<(Vec<u8>, SocketAddr)>,
}

impl fmt::Debug for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Shared")
    }
}

impl AsyncUdpSocket for Shared {
    fn create_sender(&self) -> Pin<Box<dyn UdpSender>> {
        Box::pin(Sender(self.socket.clone()))
    }

    fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        let Some((packet, addr)) = ready!(self.packets.poll_recv(cx)) else {
            return Poll::Pending;
        };
        let len = packet.len().min(bufs[0].len());
        bufs[0][..len].copy_from_slice(&packet[..len]);
        meta[0] = RecvMeta::default();
        (meta[0].addr, meta[0].len, meta[0].stride) = (addr, len, len);
        Poll::Ready(Ok(1))
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
}

#[derive(Debug)]
struct Sender(Arc<UdpSocket>);

impl UdpSender for Sender {
    fn poll_send(
        self: Pin<&mut Self>,
        transmit: &Transmit<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let sent = ready!(
            self.0
                .poll_send_to(cx, transmit.contents, transmit.destination)
        );
        Poll::Ready(sent.map(drop))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_router_behind_another_one_opens_nothing() {
        let at = |ip: [u8; 4], port| Some(SocketAddr::from((ip, port)));
        let (public, elsewhere) = (at([192, 0, 2, 1], 5), at([100, 64, 0, 1], 9));
        let open = |public, forwarded| {
            let located = Located {
                public,
                forwarded,
                renewals: 0,
            };
            located.open()
        };
        assert_eq!(open(public, at([192, 0, 2, 1], 9)), at([192, 0, 2, 1], 9));
        assert_eq!(open(public, elsewhere), None);
        assert_eq!(open(public, None), None);
        assert_eq!(open(None, elsewhere), None);
        assert_eq!(open(at([127, 0, 0, 1], 5), None), at([127, 0, 0, 1], 5));
    }
}
