// SPDX-License-Identifier: AGPL-3.0-only

//! A connection this node opened: ask another node to stand by or to send the stream, and verify what it sends.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use galtcore::frame::{FRAME_HEADER_LEN, Frame, Position};
use galtcore::id::Track;
use galtcore::link::Candidate;
use galtcore::receive::{FORWARD_AGE_US, GroupWindow, PartReader, Violation, clock_error_us};
use galtcore::swarm::ParentId;
use galtcore::wire::{
    ALPN, GROUP_HEADER_LEN, Notice, NoticeKind, Request, Want, decode_group_header,
};
use iroh::endpoint::{Connection, ReadError, RecvStream};
use iroh::{Endpoint, EndpointAddr, EndpointId};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing::debug;

use crate::net::{
    CLOSE_DONE, CLOSE_VIOLATION, SETUP_TIMEOUT, SessionError, becomes_direct, is_direct, now_us,
    peer_id, read_control, read_exact, stops_being_direct, unexpected_bi, write_control,
};
use crate::node::Event;
use crate::relays::Relays;

/// Dials `to`, sends it every request, and reports its notices and verified frames. Ends with the connection, or when
/// `requests` closes.
///
/// A relay may carry questions and answers. The node subscribes, and hears that a standby is ready, only over a direct
/// path.
pub async fn run(
    endpoint: Endpoint,
    relays: Arc<Relays>,
    id: ParentId,
    to: Candidate,
    mut requests: mpsc::UnboundedReceiver<Request>,
    events: mpsc::Sender<Event>,
) {
    let result = async {
        let first = requests.recv().await.context("nothing to ask")?;
        let conn = tokio::select! {
            conn = connect(&endpoint, &relays, &to) => conn?,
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

async fn connect(
    endpoint: &Endpoint,
    relays: &Relays,
    to: &Candidate,
) -> anyhow::Result<Connection> {
    let id = EndpointId::from_bytes(&to.peer.0).context("no such node can exist")?;
    let addrs = to.addrs.iter();
    let addr = addrs.fold(EndpointAddr::new(id), |addr, ip| addr.with_ip_addr(*ip));
    // A relay that is not in this node's list is not contacted, and could not be: only its hash is known.
    let relay = to.relay.and_then(|relay| relays.url(relay));
    let addr = relay
        .into_iter()
        .fold(addr, |addr, url| addr.with_relay_url(url.clone()));
    timeout(SETUP_TIMEOUT, endpoint.connect(addr, ALPN))
        .await
        .context("no answer in time")?
        .context("could not connect")
}

/// What has to wait for a direct path.
enum Waiting {
    Request(Request),
    Notice(Notice),
}

async fn talk(
    conn: &Connection,
    id: ParentId,
    mut first: Request,
    mut requests: mpsc::UnboundedReceiver<Request>,
    events: &mpsc::Sender<Event>,
) -> Result<(), SessionError> {
    /// A little less than the other side waits.
    const LINGER: Duration = Duration::from_millis(1_500);

    if !is_direct(conn) {
        debug!("a relay introduced this node to {:?}", peer_id(conn));
    }
    let (mut asking, answers) = conn
        .open_bi()
        .await
        .context("could not open the control stream")?;
    let (sender, mut notices) = mpsc::channel(1);
    let mut reading = Box::pin(read_notices(answers, sender));
    let mut waiting = None;
    if first.ask.want == Want::Stream && !is_direct(conn) {
        waiting = Some(Waiting::Request(first.clone()));
        first.ask.want = Want::Slot;
    }
    let mut asked_us = Some(now_us());
    write_control(&mut asking, &first.encode()).await?;
    let mut subscription = (first.ask.want == Want::Stream).then_some(first);
    let mut may_proceed = false;
    let mut was_direct = false;
    let window = Arc::new(watch::Sender::new(GroupWindow::default()));
    let mut parts = JoinSet::new();
    loop {
        tokio::select! {
            request = requests.recv() => {
                let Some(request) = request else {
                    if !is_direct(conn) {
                        // The next connection to this peer can use a path that is found now. If this one closed first,
                        // iroh would not look for a path again for 5 seconds. The other side leaves when the streams
                        // end, so they stay open as well.
                        let _ = timeout(LINGER, becomes_direct(conn)).await;
                    }
                    return Ok(());
                };
                write_control(&mut asking, &request.encode()).await?;
                // A second one only says where this node is.
                if subscription.is_none() && request.ask.want == Want::Stream {
                    subscription = Some(request);
                }
            }
            error = &mut reading => return Err(error),
            Some(notice) = notices.recv() => {
                let kind = notice.kind;
                let is_held = match (kind, &waiting) {
                    (NoticeKind::Free, Some(Waiting::Request(_))) => true,
                    (NoticeKind::Free, _) => return Err(Violation::Malformed.into()),
                    (NoticeKind::Ready, _) => !is_direct(conn),
                    // Anything else but a refusal comes too early.
                    (NoticeKind::Alive, Some(_)) => continue,
                    _ => false,
                };
                if let Some(asked_us) = asked_us.take() {
                    let ahead_us = clock_error_us(asked_us, notice.clock_us, now_us());
                    report(events, Event::Clock { id, ahead_us }).await?;
                }
                if is_held {
                    may_proceed = true;
                    report(events, Event::Punching(id)).await?;
                    if kind == NoticeKind::Ready {
                        waiting = Some(Waiting::Notice(notice));
                    }
                } else {
                    report(events, Event::Notice { id, notice }).await?;
                }
            }
            () = becomes_direct(conn), if !was_direct || may_proceed => {
                if !was_direct {
                    was_direct = true;
                    report(events, Event::Direct).await?;
                }
                if !may_proceed {
                    continue;
                }
                may_proceed = false;
                match waiting.take() {
                    Some(Waiting::Request(request)) => {
                        write_control(&mut asking, &request.encode()).await?;
                        subscription = Some(request);
                    }
                    Some(Waiting::Notice(notice)) => {
                        report(events, Event::Notice { id, notice }).await?;
                    }
                    None => {}
                }
            }
            () = stops_being_direct(conn), if was_direct => {
                return Err(anyhow::anyhow!("the direct path is gone").into());
            }
            // The first answer tells whether the clocks agree, by which frames are judged.
            stream = conn.accept_uni(), if asked_us.is_none() => {
                let stream = stream.context("no more groups")?;
                let subscription = subscription.as_ref().ok_or(Violation::UnexpectedStream)?;
                let reader = Reader {
                    id,
                    track: subscription.track,
                    resume: subscription.resume,
                    window: window.clone(),
                    events: events.clone(),
                };
                parts.spawn(reader.read_part(stream));
            }
            Some(part) = parts.join_next() => part.context("a stream reader crashed")??,
            error = unexpected_bi(conn) => return Err(error),
        }
    }
}

/// Passes notices on until something goes wrong.
async fn read_notices(mut stream: RecvStream, notices: mpsc::Sender<Notice>) -> SessionError {
    loop {
        let notice = read_control(&mut stream).await.and_then(|body| {
            let notice = Notice::decode(&body);
            notice.ok_or(Violation::Malformed.into())
        });
        match notice {
            Ok(notice) => {
                if notices.send(notice).await.is_err() {
                    return anyhow::anyhow!("nobody listens").into();
                }
            }
            Err(error) => return error,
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
    window: Arc<watch::Sender<GroupWindow>>,
    events: mpsc::Sender<Event>,
}

impl Reader {
    /// Reads one stream. A reset is the parent giving up frames that are late, and no fault.
    async fn read_part(self, mut stream: RecvStream) -> Result<(), SessionError> {
        match self.read_stream(&mut stream).await {
            Err(SessionError::Lost(error))
                if matches!(error.downcast_ref(), Some(ReadError::Reset(_))) =>
            {
                debug!("the parent gave up a part of a group");
                Ok(())
            }
            Err(SessionError::Violation(violation)) if violation.is_publishers() => {
                debug!("ignoring the rest of a group: {violation}");
                Ok(())
            }
            result => result,
        }
    }

    async fn read_stream(&self, stream: &mut RecvStream) -> Result<(), SessionError> {
        let mut raw = [0; GROUP_HEADER_LEN];
        read_exact(stream, &mut raw).await?;
        let (track, group, first) = decode_group_header(raw).ok_or(Violation::Malformed)?;
        if track != self.track.track {
            return Err(Violation::Malformed.into());
        }
        let resume = self.resume.filter(|(resumed, _)| *resumed == group);
        let start = resume.map_or(0, |(_, frame)| frame);
        let mut opened = Ok(());
        self.window
            .send_modify(|window| opened = window.open(group, first, start));
        opened?;
        if !self.wait_for_turn(group, first).await {
            debug!("ignoring a part of a group with a hole before it");
            return Ok(());
        }
        let read = self.read_frames(stream, group, first).await;
        let next = read.as_ref().ok().copied().flatten();
        self.window.send_modify(|window| window.pass(group, next));
        read?;
        match stream.read(&mut [0]).await {
            Ok(None) => Ok(()),
            Ok(Some(_)) => Err(Violation::Position.into()),
            Err(error) => Err(SessionError::Lost(error.into())),
        }
    }

    /// Waits until the frames before `first` were passed on. Returns whether they were.
    async fn wait_for_turn(&self, group: u64, first: u32) -> bool {
        let mut window = self.window.subscribe();
        let turn = window.wait_for(|window| window.turn(group, first).is_some());
        // No honest parent still sends what is older than this part by the end of this time.
        let turn = timeout(Duration::from_micros(FORWARD_AGE_US), turn).await;
        matches!(turn, Ok(Ok(window)) if window.turn(group, first) == Some(true))
    }

    /// Reads and reports the frames of a part. Returns the number of the one after it, if the group has more.
    async fn read_frames(
        &self,
        stream: &mut RecvStream,
        group: u64,
        first: u32,
    ) -> Result<Option<u32>, SessionError> {
        let mut reader = PartReader::new(self.track, group, first);
        let mut next = Some(first);
        while !reader.ended() {
            let mut raw = [0; FRAME_HEADER_LEN];
            read_exact(stream, &mut raw).await?;
            let header = reader.accept_header(&raw, now_us())?;
            // Only now is the length signed for, bounded and worth allocating.
            let mut payload = vec![0; header.payload_len()];
            read_exact(stream, &mut payload).await?;
            let frame: Frame = header.with_payload(payload.into())?;
            let Position {
                frame: number,
                flags,
                ..
            } = frame.position();
            next = (!flags.ends_group()).then_some(number + 1);
            report(&self.events, Event::Frame { id: self.id, frame }).await?;
        }
        Ok(next)
    }
}
