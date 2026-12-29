// SPDX-License-Identifier: AGPL-3.0-only

//! Two nodes that can reach each other in more than one way.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use galtcli::net::{NetConfig, becomes_direct, bind, stops_being_direct};
use galtcli::relays::Relays;
use galtcore::wire::ALPN;
use iroh::endpoint::Connection;
use iroh::{Endpoint, EndpointAddr};
use tokio::net::UdpSocket;
use tokio::time::{sleep, timeout};

async fn node() -> anyhow::Result<Endpoint> {
    let config = NetConfig {
        bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
        relays: Relays::new([]),
        ..NetConfig::default()
    };
    bind(config).await
}

/// Another way to `to`, which takes this much longer in each direction. For one peer only.
async fn slow_way(to: SocketAddr, delay: Duration) -> anyhow::Result<SocketAddr> {
    let near = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?);
    let far = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?);
    far.connect(to).await?;
    let addr = near.local_addr()?;
    tokio::spawn(async move {
        let (mut there, mut back) = ([0; 65536], [0; 65536]);
        let mut peer = None;
        loop {
            tokio::select! {
                Ok((len, from)) = near.recv_from(&mut there) => {
                    peer = Some(from);
                    let (far, packet) = (far.clone(), there[..len].to_vec());
                    tokio::spawn(async move {
                        sleep(delay).await;
                        let _ = far.send(&packet).await;
                    });
                }
                Ok(len) = far.recv(&mut back) => {
                    let Some(peer) = peer else { continue };
                    let (near, packet) = (near.clone(), back[..len].to_vec());
                    tokio::spawn(async move {
                        sleep(delay).await;
                        let _ = near.send_to(&packet, peer).await;
                    });
                }
            }
        }
    });
    Ok(addr)
}

/// A viewer has two connections to its parent. When one of them finds a faster way, both have to keep the one they have.
#[tokio::test]
async fn a_faster_way_costs_no_connection_its_path() -> anyhow::Result<()> {
    let (parent, viewer) = (node().await?, node().await?);
    // The parent names its own address, which is faster, to who comes this way.
    let slow = slow_way(parent.bound_sockets()[0], Duration::from_millis(30)).await?;
    let to = EndpointAddr::new(parent.id()).with_ip_addr(slow);
    let accept = async || anyhow::Ok(parent.accept().await.context("closed")?.await?);
    let connected = async {
        tokio::try_join!(
            async { anyhow::Ok(viewer.connect(to.clone(), ALPN).await?) },
            async { anyhow::Ok(viewer.connect(to.clone(), ALPN).await?) },
            accept(),
            accept(),
        )
    };
    let connected = timeout(Duration::from_secs(5), connected).await??;
    let (stream, standby, served, stood_by) = &connected;
    let watched = async |conn: &Connection, whose: &'static str| {
        let direct = timeout(Duration::from_secs(1), becomes_direct(conn)).await;
        direct.context(whose).context("never direct")?;
        tokio::select! {
            () = stops_being_direct(conn) => anyhow::bail!("{whose} has no direct path any more"),
            error = conn.closed() => anyhow::bail!("{whose} ended: {error}"),
            () = sleep(Duration::from_secs(2)) => anyhow::Ok(()),
        }
    };
    tokio::try_join!(
        watched(stream, "the viewer's first connection"),
        watched(standby, "the viewer's second connection"),
        watched(served, "the parent's first connection"),
        watched(stood_by, "the parent's second connection"),
    )?;
    Ok(())
}
