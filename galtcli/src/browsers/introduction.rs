// SPDX-License-Identifier: AGPL-3.0-only

//! What a browser and a gateway, or two gateways, say to each other through a relay before anything else. No media: the
//! only messages here are short ones, and few of them.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context;
use galtcore::browser::{ALPN, Ask, Gateway, Reply};
use galtcore::id::{PeerId, Track};
use galtcore::link::Candidate;
use galtcore::receive::Violation;
use iroh::Endpoint;
use iroh::endpoint::Connection;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{sleep, timeout};
use tracing::debug;

use super::TELL;
use crate::net::{
    CLOSE_DONE, CLOSE_VIOLATION, SessionError, home_relay, is_own, peer_id, read_control,
    write_control,
};
use crate::relays::Relays;

/// Introductions under way at once.
pub const MAX_INTRODUCTIONS: usize = 32;

pub enum Event {
    Asked(Asked),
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

/// Passes on what one browser asks, until it leaves or had enough time.
pub async fn run(conn: Connection, events: mpsc::Sender<Event>) {
    /// Long enough to find a path.
    const PATIENCE: Duration = Duration::from_secs(10);

    let result = timeout(PATIENCE, talk(&conn, &events)).await;
    match result {
        Ok(Err(SessionError::Violation(violation))) => {
            conn.close(CLOSE_VIOLATION, violation.to_string().as_bytes());
        }
        _ => conn.close(CLOSE_DONE, b""),
    }
}

async fn talk(conn: &Connection, events: &mpsc::Sender<Event>) -> Result<(), SessionError> {
    /// A greeting, an offer, and as many addresses as a browser can have.
    const MAX_ASKS: usize = 10;

    let (mut answers, mut asks) = conn.accept_bi().await.context("no question")?;
    for _ in 0..MAX_ASKS {
        let body = read_control(&mut asks).await?;
        let ask = Ask::decode(&body).ok_or(Violation::Malformed)?;
        let (reply, answer) = oneshot::channel();
        let peer = peer_id(conn);
        let asked = Event::Asked(Asked { peer, ask, reply });
        events
            .send(asked)
            .await
            .ok()
            .context("the gateway has stopped")?;
        if let Some(answer) = answer.await.context("the gateway has stopped")? {
            write_control(&mut answers, &answer.encode()).await?;
        }
    }
    Err(Violation::Oversized.into())
}

/// Tells the publisher again and again that this gateway is there, and learns of the others.
pub async fn announce(
    endpoint: Endpoint,
    relays: Relays,
    root: Candidate,
    track: Track,
    public: watch::Receiver<Option<SocketAddr>>,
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
        let mut found = public.clone();
        let _ = timeout(PATIENCE, found.wait_for(Option::is_some)).await;
        let helper = *public.borrow();
        let helper = helper.filter(|addr| is_own(addr.ip()));
        let ask = Ask::Announce {
            track,
            has_slot: *has_slot.borrow(),
            relay: home_relay(&endpoint),
            helper,
        };
        match timeout(PATIENCE, ask_root(&endpoint, &relays, &root, &ask)).await {
            Ok(Ok(told)) => {
                pause = pause.min(TELL);
                if events.send(told).await.is_err() {
                    return;
                }
            }
            failed => {
                debug!("the publisher knows no other gateways: {:?}", failed.err());
            }
        }
        sleep(pause).await;
        pause = (pause * 2).min(LONGEST_PAUSE);
    }
}

async fn ask_root(
    endpoint: &Endpoint,
    relays: &Relays,
    root: &Candidate,
    ask: &Ask,
) -> anyhow::Result<Event> {
    let conn = endpoint.connect(relays.locate(root)?, ALPN).await?;
    let (mut asking, mut answers) = conn.open_bi().await?;
    write_control(&mut asking, &ask.encode()).await?;
    let body = read_control(&mut answers).await?;
    conn.close(CLOSE_DONE, b"");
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
    Ok(Event::Told { others, helpers })
}
