// SPDX-License-Identifier: AGPL-3.0-only

//! The parent side of a session: accept children and send them groups.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context;
use galtcore::bars::BarList;
use galtcore::id::Track;
use galtcore::receive::{GroupWindow, Violation};
use galtcore::wire::{Refusal, Request, Response, encode_group_header};
use iroh::Endpoint;
use iroh::endpoint::{Connection, Incoming, SendStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::{debug, info, warn};

use crate::cache::{GroupFrames, LiveCache, Updates};
use crate::net::{
    CLOSE_DONE, CLOSE_VIOLATION, SETUP_TIMEOUT, SessionError, peer_id, read_control, unexpected_bi,
    unexpected_uni, write_control,
};

pub struct Server {
    track: Track,
    cache: Arc<LiveCache>,
    slots: Arc<Semaphore>,
    bars: Mutex<BarList>,
}

impl Server {
    /// Connections that may be setting up at once. More are turned away before any work is done for them.
    const MAX_SETUPS: usize = 64;

    pub fn new(track: Track, cache: Arc<LiveCache>, max_children: usize) -> Arc<Self> {
        let slots = Arc::new(Semaphore::new(max_children));
        Arc::new(Self {
            track,
            cache,
            slots,
            bars: Mutex::default(),
        })
    }

    /// Serves children until the broadcast ends and they have what is left of it, or `drain` has passed since.
    pub async fn run(self: Arc<Self>, endpoint: &Endpoint, drain: Duration) {
        let setups = Arc::new(Semaphore::new(Self::MAX_SETUPS));
        let mut children = JoinSet::new();
        let mut updates = self.cache.updates();
        loop {
            tokio::select! {
                incoming = endpoint.accept() => {
                    let Some(incoming) = incoming else { break };
                    match setups.clone().try_acquire_owned() {
                        Ok(setup) => { children.spawn(self.clone().handle(incoming, setup)); }
                        Err(_) => incoming.refuse(),
                    }
                }
                Some(_) = children.join_next() => {}
                () = updates.finished() => break,
            }
        }
        if timeout(drain, async {
            while children.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            warn!(
                "{} viewers did not get the end of the broadcast in time",
                children.len()
            );
        }
    }

    async fn handle(self: Arc<Self>, incoming: Incoming, setup: OwnedSemaphorePermit) {
        let conn = match timeout(SETUP_TIMEOUT, async {
            anyhow::Ok(incoming.accept()?.await?)
        })
        .await
        {
            Ok(Ok(conn)) => conn,
            Ok(Err(error)) => return debug!("handshake failed: {error:#}"),
            Err(_) => return debug!("handshake timed out"),
        };
        let peer = peer_id(&conn);
        if self.bars().contains(&peer) {
            debug!("{peer:?} is barred");
            return conn.close(CLOSE_VIOLATION, b"barred");
        }
        match self.serve(&conn, setup).await {
            Ok(()) => conn.close(CLOSE_DONE, b"done"),
            Err(SessionError::Violation(violation)) => {
                warn!("dropping and barring child {peer:?}: {violation}");
                self.bars().bar(peer);
                conn.close(CLOSE_VIOLATION, violation.to_string().as_bytes());
            }
            Err(error) => {
                info!("child {peer:?} left: {error}");
                conn.close(CLOSE_DONE, b"");
            }
        }
    }

    async fn serve(
        &self,
        conn: &Connection,
        setup: OwnedSemaphorePermit,
    ) -> Result<(), SessionError> {
        let request = async {
            let (reply, mut request) = conn.accept_bi().await.context("no request")?;
            let body = read_control(&mut request).await?;
            Ok::<_, SessionError>((reply, Request::decode(&body).ok_or(Violation::Malformed)?))
        };
        let (mut reply, Request::Subscribe { track, from }) = timeout(SETUP_TIMEOUT, request)
            .await
            .context("no request in time")??;
        let slot = if track == self.track {
            self.slots.try_acquire().map_err(|_| Refusal::Full)
        } else {
            Err(Refusal::UnknownTrack)
        };
        let _slot = match slot {
            Ok(slot) => slot,
            Err(refusal) => {
                write_control(&mut reply, &Response::Refused(refusal).encode()).await?;
                // Closing right away could overtake the answer. The child closes once it has read it.
                let _ = timeout(SETUP_TIMEOUT, conn.closed()).await;
                return Err(refusal.into());
            }
        };
        write_control(&mut reply, &Response::Accepted.encode()).await?;
        drop(setup);
        info!("serving {:?}", peer_id(conn));
        tokio::select! {
            result = send_groups(conn, self.track.track, self.cache.updates(), from) => result,
            error = unexpected_bi(conn) => Err(error),
            error = unexpected_uni(conn) => Err(error),
        }
    }

    fn bars(&self) -> std::sync::MutexGuard<'_, BarList> {
        self.bars.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Sends every group from the requested one on, each on its own stream, until the broadcast ends.
async fn send_groups(
    conn: &Connection,
    track: u8,
    mut updates: Updates,
    from: Option<u64>,
) -> Result<(), SessionError> {
    let start = updates
        .newest()
        .map_or(0, |newest| from.map_or(newest, |from| from.min(newest)));
    let mut window = GroupWindow::default();
    let mut sending = JoinSet::new();
    loop {
        let (groups, finished) = updates.groups(start);
        for (group, frames) in groups {
            if window.open(group).is_ok() {
                sending.spawn(send_group(conn.clone(), track, group, frames));
            }
        }
        tokio::select! {
            () = updates.changed(), if !finished => {}
            sent = sending.join_next(), if !sending.is_empty() => {
                if let Some(sent) = sent {
                    sent.context("a group sender crashed")??;
                }
            }
            else => return Ok(()),
        }
    }
}

/// Sends one group as its frames arrive, giving up when it leaves the cache.
async fn send_group(
    conn: Connection,
    track: u8,
    group: u64,
    frames: GroupFrames,
) -> anyhow::Result<()> {
    let mut stream = conn.open_uni().await?;
    // The oldest group is due first.
    stream.set_priority(i32::try_from(group).map_or(i32::MIN, |group| -group))?;
    let evicted = {
        let mut frames = frames.clone();
        async move { while frames.changed().await.is_ok() {} }
    };
    let sent = tokio::select! {
        sent = write_group(&mut stream, track, group, frames) => sent?,
        () = evicted => false,
    };
    if !sent {
        debug!("group {group} is too old for {:?}", peer_id(&conn));
        // Also discards data that is buffered or awaiting retransmission. Dropping the stream would finish it, which
        // tells the peer that the group is complete.
        let _ = stream.reset(CLOSE_DONE);
    }
    Ok(())
}

/// Returns whether the child acknowledged the whole group.
async fn write_group(
    stream: &mut SendStream,
    track: u8,
    group: u64,
    mut frames: GroupFrames,
) -> anyhow::Result<bool> {
    stream.write_all(&encode_group_header(track, group)).await?;
    for next in 0.. {
        let Ok(frame) = frames
            .wait_for(|frames| frames.len() > next)
            .await
            .map(|frames| frames[next].clone())
        else {
            return Ok(false);
        };
        stream
            .write_all_chunks(&mut [frame.header().clone(), frame.payload().clone()])
            .await?;
        if frame.position().flags.ends_group() {
            break;
        }
    }
    stream.finish()?;
    stream.stopped().await?;
    Ok(true)
}
