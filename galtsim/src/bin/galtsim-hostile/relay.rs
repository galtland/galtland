// SPDX-License-Identifier: AGPL-3.0-only

//! What somebody can do with a server that passes messages on: send media through it, or bother a node with it.

use std::fs::File;
use std::io::Write;
use std::net::Ipv4Addr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use galtcli::relays::Relays;
use galtcore::id::PeerId;
use galtcore::wire::ALPN;
use iroh::endpoint::presets;
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey, TransportAddr};
use iroh_relay::client::{Client, ClientBuilder};
use iroh_relay::http::ProtocolVersion;
use iroh_relay::protos::relay::{ClientToRelayMsg, Datagrams, RelayToClientMsg};
use iroh_relay::tls::default_provider;
use n0_future::{SinkExt, StreamExt};
use tokio::net::UdpSocket;
use tokio::task::JoinSet;
use tokio::time::{interval, sleep, timeout};

/// Both sides have to know whom to send to.
fn taker(index: u8) -> SecretKey {
    SecretKey::from_bytes(&[index + 1; 32])
}

async fn connect(relays: &Relays, url: &RelayUrl, key: SecretKey) -> anyhow::Result<Client> {
    let tls = relays.tls().client_config(default_provider())?;
    let client = ClientBuilder::new(url.clone(), key, iroh::dns::DnsResolver::new())
        .tls_client_config(tls)
        .min_protocol_version(ProtocolVersion::V3);
    Ok(client.connect().await?)
}

/// Sends as much as it can over so many connections, each to a receiver of its own, until it is stopped.
pub async fn push(relays: Relays, url: RelayUrl, count: u8) -> anyhow::Result<()> {
    const PACKET: [u8; 1_200] = [0x40; 1_200];

    let mut pushing = JoinSet::new();
    for index in 0..count {
        let (relays, url) = (relays.clone(), url.clone());
        pushing.spawn(async move {
            loop {
                let Ok(mut client) = connect(&relays, &url, SecretKey::generate()).await else {
                    sleep(Duration::from_secs(1)).await;
                    continue;
                };
                loop {
                    let message = ClientToRelayMsg::Datagrams {
                        dst_endpoint_id: taker(index).public(),
                        datagrams: Datagrams::from(PACKET),
                    };
                    if client.send(message).await.is_err() {
                        break;
                    }
                }
            }
        });
    }
    while pushing.join_next().await.is_some() {}
    Ok(())
}

/// Receives that, and writes down how many bytes came each second.
pub async fn take(relays: Relays, url: RelayUrl, count: u8, log: &Path) -> anyhow::Result<()> {
    let received = Arc::new(AtomicU64::new(0));
    let mut taking = JoinSet::new();
    for index in 0..count {
        let mut client = connect(&relays, &url, taker(index)).await?;
        let received = received.clone();
        taking.spawn(async move {
            while let Some(Ok(message)) = client.next().await {
                match message {
                    RelayToClientMsg::Datagrams { datagrams, .. } => {
                        received.fetch_add(datagrams.contents.len() as u64, Ordering::Relaxed);
                    }
                    // Whoever does not answer this is thrown out.
                    RelayToClientMsg::Ping(question) => {
                        let _ = client.send(ClientToRelayMsg::Pong(question)).await;
                    }
                    _ => {}
                }
            }
        });
    }
    let mut log = File::create(log)?;
    let mut seconds = interval(Duration::from_secs(1));
    loop {
        seconds.tick().await;
        writeln!(log, "{}", received.swap(0, Ordering::Relaxed))?;
    }
}

/// Knocks at a node as so many strangers as it can, and never says anything else. Each time is the true beginning of a
/// connection, for which the node has to hold a place until it gives up.
pub async fn knock(relays: Relays, url: RelayUrl, peer: PeerId) -> anyhow::Result<()> {
    const AT_ONCE: usize = 8;

    let peer = EndpointId::from_bytes(&peer.0).context("no such node")?;
    // iroh believes that the node is here, so that its first packets can be had.
    let trap = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let at = [TransportAddr::Ip(trap.local_addr()?)];
    let to = EndpointAddr::from_parts(peer, at);
    let mut knocking = JoinSet::new();
    for _ in 0..AT_ONCE {
        let to = to.clone();
        knocking.spawn(async move {
            loop {
                let builder = Endpoint::builder(presets::Minimal);
                let Ok(endpoint) = builder.relay_mode(RelayMode::Disabled).bind().await else {
                    continue;
                };
                for _ in 0..100 {
                    let begun = endpoint.connect(to.clone(), ALPN);
                    let _ = timeout(Duration::from_millis(20), begun).await;
                }
                endpoint.close().await;
            }
        });
    }
    let mut packet = [0; 2_000];
    loop {
        let Ok(client) = connect(&relays, &url, SecretKey::generate()).await else {
            sleep(Duration::from_millis(200)).await;
            continue;
        };
        let (mut receiver, mut sender) = client.split();
        // What the node answers has to go somewhere.
        let ignoring =
            tokio::spawn(async move { while let Some(Ok(_)) = receiver.next().await {} });
        loop {
            let len = trap.recv(&mut packet).await?;
            // Only beginnings: a long header of the first kind.
            if len < 1_200 || packet[0] & 0xb0 != 0x80 {
                continue;
            }
            let message = ClientToRelayMsg::Datagrams {
                dst_endpoint_id: peer,
                datagrams: Datagrams::from(&packet[..len.min(1_200)]),
            };
            if sender.send(message).await.is_err() {
                break;
            }
        }
        ignoring.abort();
    }
}
