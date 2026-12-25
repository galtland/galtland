// SPDX-License-Identifier: AGPL-3.0-only

//! A connection this node opened: ask another node to stand by or to send the stream, and verify what it sends.

use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::Context;
use galtcore::frame::{FRAME_HEADER_LEN, Frame};
use galtcore::id::Track;
use galtcore::link::Candidate;
use galtcore::receive::{GroupReader, GroupWindow, Violation};
use galtcore::swarm::ParentId;
use galtcore::wire::{ALPN, GROUP_HEADER_LEN, Notice, Request, decode_group_header};
use iroh::endpoint::{Connection, ReadError, RecvStream};
use iroh::{Endpoint, EndpointAddr, EndpointId};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::debug;

use crate::net::{
    CLOSE_DONE, CLOSE_VIOLATION, SETUP_TIMEOUT, SessionError, now_us, read_control, read_exact,
    unexpected_bi, write_control,
};
use crate::node::Event;

/// Dials `to`, sends it every request, and reports its notices and verified frames. Ends with the connection, or when
/// `requests` closes.
pub async fn run(
    endpoint: Endpoint,
    id: ParentId,
    to: Candidate,
    mut requests: mpsc::UnboundedReceiver<Request>,
    events: mpsc::Sender<Event>,
) {
    let result = async {
        let first = requests.recv().await.context("nothing to ask")?;
        let conn = tokio::select! {
            conn = connect(&endpoint, &to) => conn?,
            _ = requests.recv() => return Err(anyhow::anyhow!("given up").into()),
        };
        let result = talk(&conn, id, first, requests, &events).await;
        match &result {
            Err(SessionError::Violation(violation)) => {
                conn.close(CLOSE_VIOLATION, violation.to_string().as_bytes());
            }
            _ => conn.close(CLOSE_DONE, b""),
        }
        result
    }
    .await;
    let ended = Event::ParentLeft {
        id,
        peer: to.peer,
        why: result.err(),
    };
    // Nobody is listening if the node has stopped.
    let _ = events.send(ended).await;
}

async fn connect(endpoint: &Endpoint, to: &Candidate) -> anyhow::Result<Connection> {
    let id = EndpointId::from_bytes(&to.peer.0).context("no such node can exist")?;
    let addrs = to.addrs.iter();
    let addr = addrs.fold(EndpointAddr::new(id), |addr, ip| addr.with_ip_addr(*ip));
    timeout(SETUP_TIMEOUT, endpoint.connect(addr, ALPN))
        .await
        .context("no answer in time")?
        .context("could not connect")
}

async fn talk(
    conn: &Connection,
    id: ParentId,
    first: Request,
    mut requests: mpsc::UnboundedReceiver<Request>,
    events: &mpsc::Sender<Event>,
) -> Result<(), SessionError> {
    let (mut asking, mut answers) = conn
        .open_bi()
        .await
        .context("could not open the control stream")?;
    let mut answers = pin!(read_notices(&mut answers, id, events));
    write_control(&mut asking, &first.encode()).await?;
    let mut subscription = first.ask.subscribe.then_some(first);
    let window = Arc::new(Mutex::new(GroupWindow::default()));
    let mut groups = JoinSet::new();
    loop {
        tokio::select! {
            request = requests.recv() => {
                let Some(request) = request else { return Ok(()) };
                write_control(&mut asking, &request.encode()).await?;
                subscription = request.ask.subscribe.then_some(request);
            }
            error = &mut answers => return Err(error),
            stream = conn.accept_uni() => {
                let stream = stream.context("no more groups")?;
                let subscription = subscription.as_ref().ok_or(Violation::UnexpectedStream)?;
                let reader = Reader {
                    id,
                    track: subscription.track,
                    resume: subscription.resume,
                    window: window.clone(),
                    events: events.clone(),
                };
                groups.spawn(reader.read_group(stream));
            }
            Some(group) = groups.join_next() => group.context("a group reader crashed")??,
            error = unexpected_bi(conn) => return Err(error),
        }
    }
}

/// Passes notices on until something goes wrong.
async fn read_notices(
    stream: &mut RecvStream,
    id: ParentId,
    events: &mpsc::Sender<Event>,
) -> SessionError {
    loop {
        let notice = read_control(stream).await.and_then(|body| {
            let notice = Notice::decode(&body);
            notice.ok_or(Violation::Malformed.into())
        });
        let sent = match notice {
            Ok(notice) => report(events, Event::Notice { id, notice }).await,
            Err(error) => return error,
        };
        if let Err(error) = sent {
            return error.into();
        }
    }
}

async fn report(events: &mpsc::Sender<Event>, event: Event) -> anyhow::Result<()> {
    events
        .send(event)
        .await
        .ok()
        .context("the node has stopped")
}

struct Reader {
    id: ParentId,
    track: Track,
    resume: Option<(u64, u32)>,
    window: Arc<Mutex<GroupWindow>>,
    events: mpsc::Sender<Event>,
}

impl Reader {
    /// Reads one group stream. A reset is the parent skipping a late group, and no fault.
    async fn read_group(self, mut stream: RecvStream) -> Result<(), SessionError> {
        match self.read_frames(&mut stream).await {
            Err(SessionError::Lost(error))
                if matches!(error.downcast_ref(), Some(ReadError::Reset(_))) =>
            {
                debug!("the parent skipped a group");
                Ok(())
            }
            Err(SessionError::Violation(violation)) if violation.is_publishers() => {
                debug!("ignoring the rest of a group: {violation}");
                Ok(())
            }
            result => result,
        }
    }

    async fn read_frames(&self, stream: &mut RecvStream) -> Result<(), SessionError> {
        let mut raw = [0; GROUP_HEADER_LEN];
        read_exact(stream, &mut raw).await?;
        let (track, group, first) = decode_group_header(raw).ok_or(Violation::Malformed)?;
        if track != self.track.track {
            return Err(Violation::Malformed.into());
        }
        let resume = self.resume.filter(|(resumed, _)| *resumed == group);
        if first != resume.map_or(0, |(_, frame)| frame) {
            return Err(Violation::Position.into());
        }
        self.window
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .open(group)?;

        let mut reader = GroupReader::new(self.track, group, first);
        while !reader.ended() {
            let mut raw = [0; FRAME_HEADER_LEN];
            read_exact(stream, &mut raw).await?;
            let header = reader.accept_header(&raw, now_us())?;
            // Only now is the length signed for, bounded and worth allocating.
            let mut payload = vec![0; header.payload_len()];
            read_exact(stream, &mut payload).await?;
            let frame: Frame = header.with_payload(payload.into())?;
            report(&self.events, Event::Frame { id: self.id, frame }).await?;
        }
        match stream.read(&mut [0]).await {
            Ok(None) => Ok(()),
            Ok(Some(_)) => Err(Violation::Position.into()),
            Err(error) => Err(SessionError::Lost(error.into())),
        }
    }
}
