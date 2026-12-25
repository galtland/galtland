// SPDX-License-Identifier: AGPL-3.0-only

//! The child side of a session: subscribe to a parent and verify what it sends.

use std::sync::{Arc, Mutex, PoisonError};

use anyhow::Context;
use galtcore::frame::{FRAME_HEADER_LEN, Frame};
use galtcore::id::Track;
use galtcore::link::Link;
use galtcore::receive::{GroupReader, GroupWindow, Violation};
use galtcore::wire::{ALPN, GROUP_HEADER_LEN, Request, Response, decode_group_header};
use iroh::endpoint::{Connection, ReadError, RecvStream};
use iroh::{Endpoint, EndpointAddr, EndpointId};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::{debug, info};

use crate::net::{
    CLOSE_DONE, CLOSE_VIOLATION, SETUP_TIMEOUT, SessionError, now_us, read_control, read_exact,
    unexpected_bi, write_control,
};

/// Media track of a broadcast. The only one so far.
pub const MEDIA_TRACK: u8 = 0;

/// Subscribes to the node in `link` and passes on verified frames until the session ends.
///
/// Frames of different groups may interleave, and frames sent over an earlier session may repeat.
pub async fn receive(
    endpoint: &Endpoint,
    link: &Link,
    from: Option<u64>,
    verified: mpsc::Sender<Frame>,
) -> Result<(), SessionError> {
    let id = EndpointId::from_bytes(&link.peer.0).context("the link names an invalid node")?;
    let addr = link
        .addrs
        .iter()
        .fold(EndpointAddr::new(id), |addr, ip| addr.with_ip_addr(*ip));
    let conn = timeout(SETUP_TIMEOUT, endpoint.connect(addr, ALPN))
        .await
        .context("no answer in time")?
        .context("could not connect")?;
    let track = Track {
        channel: link.channel,
        broadcast: link.broadcast,
        track: MEDIA_TRACK,
    };
    let result = receive_groups(&conn, track, from, verified).await;
    match &result {
        Err(SessionError::Violation(violation)) => {
            conn.close(CLOSE_VIOLATION, violation.to_string().as_bytes());
        }
        _ => conn.close(CLOSE_DONE, b""),
    }
    result
}

async fn receive_groups(
    conn: &Connection,
    track: Track,
    from: Option<u64>,
    verified: mpsc::Sender<Frame>,
) -> Result<(), SessionError> {
    // The control stream stays open for the whole session: dropping it would tell the parent to stop.
    let subscribe = async {
        let (mut request, mut reply) = conn
            .open_bi()
            .await
            .context("could not open the control stream")?;
        write_control(&mut request, &Request::Subscribe { track, from }.encode()).await?;
        let body = read_control(&mut reply).await?;
        match Response::decode(&body).ok_or(Violation::Malformed)? {
            Response::Accepted => Ok((request, reply)),
            Response::Refused(refusal) => Err(SessionError::from(refusal)),
        }
    };
    let _control = timeout(SETUP_TIMEOUT, subscribe)
        .await
        .context("no answer to the request")??;
    info!("subscribed");

    let window = Arc::new(Mutex::new(GroupWindow::default()));
    let mut groups = JoinSet::new();
    loop {
        tokio::select! {
            stream = conn.accept_uni() => {
                let stream = stream.context("no more groups")?;
                groups.spawn(read_group(stream, track, window.clone(), verified.clone()));
            }
            Some(group) = groups.join_next() => group.context("a group reader crashed")??,
            error = unexpected_bi(conn) => return Err(error),
        }
    }
}

/// Reads one group stream. A reset is the parent skipping a late group, and no fault.
async fn read_group(
    mut stream: RecvStream,
    track: Track,
    window: Arc<Mutex<GroupWindow>>,
    verified: mpsc::Sender<Frame>,
) -> Result<(), SessionError> {
    match read_frames(&mut stream, track, &window, &verified).await {
        Err(SessionError::Lost(error))
            if matches!(error.downcast_ref(), Some(ReadError::Reset(_))) =>
        {
            debug!("the parent skipped a group");
            Ok(())
        }
        result => result,
    }
}

async fn read_frames(
    stream: &mut RecvStream,
    track: Track,
    window: &Mutex<GroupWindow>,
    verified: &mpsc::Sender<Frame>,
) -> Result<(), SessionError> {
    let mut raw = [0; GROUP_HEADER_LEN];
    read_exact(stream, &mut raw).await?;
    let (track_number, group) = decode_group_header(raw);
    if track_number != track.track {
        return Err(Violation::Malformed.into());
    }
    window
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .open(group)?;

    let mut reader = GroupReader::new(track, group);
    while !reader.ended() {
        let mut raw = [0; FRAME_HEADER_LEN];
        read_exact(stream, &mut raw).await?;
        let header = reader.accept_header(&raw, now_us())?;
        // Only now is the length signed for, bounded and worth allocating.
        let mut payload = vec![0; header.payload_len()];
        read_exact(stream, &mut payload).await?;
        let frame = header.with_payload(payload.into())?;
        verified
            .send(frame)
            .await
            .context("nobody wants frames any more")?;
    }
    match stream.read(&mut [0]).await {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(Violation::Position.into()),
        Err(error) => Err(SessionError::Lost(error.into())),
    }
}
