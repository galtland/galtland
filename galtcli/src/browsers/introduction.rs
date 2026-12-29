// SPDX-License-Identifier: AGPL-3.0-only

//! What a browser and a gateway, or two gateways, say to each other through a relay before anything else. No media: the
//! only messages here are short ones, and few of them.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use anyhow::Context;
use galtcore::browser::{ALPN, Ask, Gateway, Reply};
use galtcore::id::{PeerId, Track};
use galtcore::link::Candidate;
use galtcore::receive::Violation;
use iroh::Endpoint;
use iroh::endpoint::Connection;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, timeout, timeout_at};
use tracing::debug;

use super::TELL;
use super::discovery::Located;
use crate::net::{
    CLOSE_DONE, CLOSE_VIOLATION, SessionError, becomes_direct, direct_addr, home_relay, peer_id,
    read_control, write_control,
};
use crate::relays::Relays;

/// How long two gateways keep in touch to find a path without the relay.
const LOCATE: Duration = Duration::from_secs(2);
/// Introductions under way at once. One more ends the oldest, since a relay does not say where anybody is.
pub const MAX_INTRODUCTIONS: usize = 64;

pub enum Event {
    Asked(Asked),
    /// Another gateway is there.
    Announced {
        ask: Ask,
        peer: PeerId,
        /// Where it is, if it was reached without the relay. Nobody can pretend to be somewhere else.
        source: Option<IpAddr>,
    },
    /// What the publisher knows of other gateways, and of those that tell browsers their address.
    Told {
        others: Vec<Gateway>,
        helpers: Vec<SocketAddr>,
    },
}

pub struct Asked {
    pub peer: PeerId,
    pub ask: Ask,
    pub reply: oneshot::Sender<Option<Reply>>,
}

/// Passes on what one browser asks, until it leaves or had enough time. Until `known_by`, an offer waits for this
/// gateway to know its address: the answer names it, and nothing can be added later.
pub async fn run(
    conn: Connection,
    events: mpsc::Sender<Event>,
    located: watch::Receiver<Located>,
    known_by: Instant,
) {
    /// Long enough to find a path.
    const PATIENCE: Duration = Duration::from_secs(10);

    let result = timeout(PATIENCE, talk(&conn, &events, located, known_by)).await;
    match result {
        Ok(Err(SessionError::Violation(violation))) => {
            conn.close(CLOSE_VIOLATION, violation.to_string().as_bytes());
        }
        _ => conn.close(CLOSE_DONE, b""),
    }
}

async fn talk(
    conn: &Connection,
    events: &mpsc::Sender<Event>,
    mut located: watch::Receiver<Located>,
    known_by: Instant,
) -> Result<(), SessionError> {
    /// A greeting, an offer, and more addresses than most browsers have.
    const MAX_ASKS: usize = 10;

    let (mut answers, mut asks) = conn.accept_bi().await.context("no question")?;
    for _ in 0..MAX_ASKS {
        let body = read_control(&mut asks).await?;
        let ask = Ask::decode(&body).ok_or(Violation::Malformed)?;
        if matches!(ask, Ask::Offer(..)) {
            let is_known = timeout_at(known_by, located.wait_for(|l| l.public.is_some()));
            tokio::select! {
                biased;
                _ = conn.closed() => return Ok(()),
                _ = is_known => {}
            }
        }
        let (reply, answer) = oneshot::channel();
        let peer = peer_id(conn);
        let announced = matches!(ask, Ask::Announce { .. }).then(|| ask.clone());
        let send = async |event| {
            events
                .send(event)
                .await
                .ok()
                .context("the gateway has stopped")
        };
        send(Event::Asked(Asked { peer, ask, reply })).await?;
        if let Some(answer) = answer.await.context("the gateway has stopped")? {
            write_control(&mut answers, &answer.encode()).await?;
        }
        if let Some(ask) = announced {
            // Closing the connection would overtake the answer.
            let _ = answers.finish();
            let _ = timeout(LOCATE, answers.stopped()).await;
            let source = timeout(LOCATE, becomes_direct(conn)).await.ok();
            let source = source.and_then(|()| direct_addr(conn));
            let source = source.map(|addr| addr.ip().to_canonical());
            return Ok(send(Event::Announced { ask, peer, source }).await?);
        }
    }
    // What else it says does not matter, and it may still be reading the answer to its offer.
    conn.closed().await;
    Ok(())
}

/// Tells the publisher again and again that this gateway is there, and learns of the others.
pub async fn announce(
    endpoint: Endpoint,
    relays: Relays,
    root: Candidate,
    track: Track,
    mut located: watch::Receiver<Located>,
    has_slot: watch::Receiver<bool>,
    events: mpsc::Sender<Event>,
) {
    /// How long to wait at first. It doubles each time, since others that begin at the same time are soon known.
    const FIRST_PAUSE: Duration = Duration::from_secs(1);
    /// A publisher that knows nothing of browsers never answers.
    const LONGEST_PAUSE: Duration = Duration::from_secs(120);
    const PATIENCE: Duration = Duration::from_secs(5);

    let mut pause = FIRST_PAUSE;
    loop {
        // The relay tells this one's own address.
        let _ = timeout(PATIENCE, located.wait_for(|l| l.public.is_some())).await;
        let helper = located.borrow().open();
        let ask = Ask::Announce {
            track,
            has_slot: *has_slot.borrow(),
            relay: home_relay(&endpoint),
            helper,
        };
        match timeout(PATIENCE, ask_root(&endpoint, &relays, &root, &ask)).await {
            Ok(Ok((told, conn))) => {
                pause = pause.min(TELL);
                if events.send(told).await.is_err() {
                    return;
                }
                // The publisher wants to see where this gateway is.
                let _ = timeout(2 * LOCATE, conn.closed()).await;
            }
            Ok(Err(error)) => debug!("the publisher knows no other gateways: {error:#}"),
            Err(_) => debug!("the publisher does not answer about other gateways"),
        }
        // Browsers should learn at once that this one can tell them their address.
        let _ = timeout(pause, located.wait_for(|l| l.open() != helper)).await;
        pause = (pause * 2).min(LONGEST_PAUSE);
    }
}

async fn ask_root(
    endpoint: &Endpoint,
    relays: &Relays,
    root: &Candidate,
    ask: &Ask,
) -> anyhow::Result<(Event, Connection)> {
    let conn = endpoint.connect(relays.locate(root)?, ALPN).await?;
    let (mut asking, mut answers) = conn.open_bi().await?;
    write_control(&mut asking, &ask.encode()).await?;
    let body = read_control(&mut answers).await?;
    let Some(Reply::Welcome {
        has_slot,
        helpers,
        mut others,
        ..
    }) = Reply::decode(&body)
    else {
        anyhow::bail!("no welcome");
    };
    others.extend(has_slot.then_some(Gateway {
        peer: root.peer,
        relay: root.relay,
    }));
    Ok((Event::Told { others, helpers }, conn))
}
