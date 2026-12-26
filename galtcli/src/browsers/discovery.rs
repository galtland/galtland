// SPDX-License-Identifier: AGPL-3.0-only

//! How each side learns its own address, without a STUN server of anybody else.
//!
//! A gateway asks the relay it uses anyway, which tells QUIC clients where they come from. That takes a QUIC connection
//! from the very socket that browsers will talk to, since a router gives each socket a port of its own. A browser asks a
//! gateway with a public address, which answers the simplest kind of STUN request.

use std::fmt;
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use anyhow::Context as _;
use iroh_relay::defaults::DEFAULT_RELAY_QUIC_PORT;
use iroh_relay::quic::QuicClient;
use n0_future::StreamExt;
use noq::udp::{RecvMeta, Transmit};
use noq::{AsyncUdpSocket, UdpSender};
use tokio::net::{UdpSocket, lookup_host};
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep, timeout};
use tracing::debug;

use crate::relays::Relays;

/// Tells this socket's public address, and keeps it valid, until the receiver is gone. `packets` are those on the socket
/// that are for nobody else.
pub async fn run(
    socket: Arc<UdpSocket>,
    packets: mpsc::Receiver<(Vec<u8>, SocketAddr)>,
    relays: Relays,
    found: watch::Sender<Option<SocketAddr>>,
) -> anyhow::Result<()> {
    const RETRY: Duration = Duration::from_secs(5);

    let shared = Shared { socket, packets };
    let runtime = Arc::new(noq::TokioRuntime);
    let mut config = noq::EndpointConfig::default();
    // Otherwise the relay clears the bit by which the gateway tells QUIC from the rest, in every second packet.
    config.grease_quic_bit(false);
    let endpoint =
        noq::Endpoint::new_with_abstract_socket(config, None, Box::new(shared), runtime)?;
    let client = QuicClient::new(endpoint, relays.tls_client()?);
    while !found.is_closed() {
        for host in relays.hosts() {
            if let Err(error) = watch_address(&client, &host, &found).await {
                debug!("{host} does not tell this gateway's address: {error:#}");
            }
        }
        sleep(RETRY).await;
    }
    Ok(())
}

/// Reports the address for as long as the relay answers.
async fn watch_address(
    client: &QuicClient,
    host: &str,
    found: &watch::Sender<Option<SocketAddr>>,
) -> anyhow::Result<()> {
    const PATIENCE: Duration = Duration::from_secs(3);

    let mut addrs = lookup_host((host, DEFAULT_RELAY_QUIC_PORT)).await?;
    let addr = addrs.find(SocketAddr::is_ipv4).context("no IPv4 address")?;
    let conn = timeout(PATIENCE, client.create_conn(addr, host)).await??;
    let mut observed = conn.observed_external_addr();
    while let Some(addr) = observed.next().await {
        let addr = SocketAddr::new(addr.ip().to_canonical(), addr.port());
        found.send_if_modified(|known| known.replace(addr) != Some(addr));
    }
    anyhow::bail!("the connection ended")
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

/// The answer to a STUN request that only asks where it came from. `None` for anything else, such as the checks of ICE,
/// which name a user.
pub fn answer_stun(packet: &[u8], source: SocketAddr) -> Option<Vec<u8>> {
    const REQUEST: [u8; 2] = [0, 1];
    const COOKIE: [u8; 4] = [0x21, 0x12, 0xa4, 0x42];
    const USERNAME: [u8; 2] = [0, 6];

    let (header, mut attributes) = packet.split_first_chunk::<20>()?;
    let len = usize::from(u16::from_be_bytes([header[2], header[3]]));
    if header[..2] != REQUEST || header[4..8] != COOKIE || attributes.len() != len {
        return None;
    }
    while let Some((head, rest)) = attributes.split_first_chunk::<4>() {
        let len = usize::from(u16::from_be_bytes([head[2], head[3]]));
        if head[..2] == USERNAME {
            return None;
        }
        attributes = rest.get(len.next_multiple_of(4)..)?;
    }
    let IpAddr::V4(ip) = source.ip().to_canonical() else {
        return None;
    };
    // XOR-MAPPED-ADDRESS: 8 bytes after its own header of 4.
    let mut out = vec![1, 1, 0, 12];
    out.extend_from_slice(&header[4..]);
    out.extend_from_slice(&[0, 0x20, 0, 8, 0, 1]);
    let plain = source.port().to_be_bytes().into_iter().zip(COOKIE);
    out.extend(plain.map(|(byte, mask)| byte ^ mask));
    out.extend(
        ip.octets()
            .into_iter()
            .zip(COOKIE)
            .map(|(byte, mask)| byte ^ mask),
    );
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stun_tells_the_source_and_leaves_checks_of_ice_alone() {
        // The sample of RFC 5769, 2.2: this address in this transaction.
        let source = ([192, 0, 2, 1], 32853).into();
        let mut request = vec![0, 1, 0, 0, 0x21, 0x12, 0xa4, 0x42];
        request.extend_from_slice(&[
            0xb7, 0xe7, 0xa7, 0x01, 0xbc, 0x34, 0xd6, 0x86, 0xfa, 0x87, 0xdf, 0xae,
        ]);
        let answer = answer_stun(&request, source).expect("a plain request");
        assert_eq!(answer[..4], [1, 1, 0, 12]);
        assert_eq!(answer[4..20], request[4..]);
        let address = [0, 0x20, 0, 8, 0, 1, 0xa1, 0x47, 0xe1, 0x12, 0xa6, 0x43];
        assert_eq!(answer[20..], address);

        assert!((0..request.len()).all(|len| answer_stun(&request[..len], source).is_none()));
        request[3] = 8;
        request.extend_from_slice(&[0, 6, 0, 3, b'a', b':', b'b', 0]);
        assert_eq!(answer_stun(&request, source), None);
        // An attribute that claims to be longer than the message.
        request[20..24].copy_from_slice(&[0x80, 0x22, 0xff, 0xff]);
        assert_eq!(answer_stun(&request, source), None);
    }
}
