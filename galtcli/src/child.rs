// SPDX-License-Identifier: AGPL-3.0-only

//! A connection another node opened: pass on its requests, answer them, and send it groups.

use std::collections::BTreeSet;
use std::future::pending;
use std::mem;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use galtcore::browser;
use galtcore::id::PeerId;
use galtcore::receive::{FORWARD_AGE_US, Violation};
use galtcore::swarm::{ChildId, HEARTBEAT};
use galtcore::wire::{Notice, NoticeKind, Request, encode_group_header};
use iroh::endpoint::{Connection, Incoming, RecvStream, SendStream, WriteError};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep_until, timeout, timeout_at};
use tracing::debug;

use crate::cache::{GroupFrames, InVain, LiveCache};
use crate::line::{Line, Owed};
use crate::net::{
    CLOSE_DONE, CLOSE_VIOLATION, Quiet, SETUP_TIMEOUT, SessionError, becomes_direct, direct_addr,
    now_us, peer_id, read_control, stops_being_direct, unexpected_bi, unexpected_uni,
    write_control,
};
use crate::node::Event;
use crate::setups::Setup;

pub enum Command {
    Notify(Notice),
    /// Send the notice, then every group from `resume` on, or from where a new viewer should start. With `begin`, send
    /// nothing before that group exists.
    Serve {
        notice: Notice,
        resume: Option<(u64, u32)>,
        begin: Option<u64>,
    },
    /// Send the notice and no more frames, and close when the child had time to read it.
    Dismiss(Notice),
    /// Send no group from this one on, and close when the child has the earlier ones.
    EndBefore(u64),
    /// The peer is barred.
    Bar,
}

/// Sends one group. The only place where a node handles media it is about to pass on.
pub type GroupSender =
    Arc<dyn Fn(GroupJob) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>> + Send + Sync>;

/// One group to send to one child.
pub struct GroupJob {
    pub conn: Connection,
    pub track: u8,
    pub group: u64,
    /// Number of the first frame the child wants.
    pub first: u32,
    pub frames: GroupFrames,
    /// What the child did not get yet.
    pub owed: Arc<Owed>,
}

/// What every child connection of a node shares.
#[derive(Clone)]
pub struct Shared {
    pub track: u8,
    pub cache: Arc<LiveCache>,
    pub send_group: GroupSender,
    /// This node's current path.
    pub path: watch::Receiver<Vec<PeerId>>,
    pub events: mpsc::Sender<Event>,
    pub line: Arc<Line>,
    /// Where connections from browsers go.
    pub browsers: Option<mpsc::Sender<Connection>>,
}

/// The place is held until the child is taken in, to bound the number of strangers.
pub async fn run(id: ChildId, incoming: Incoming, shared: Shared, setup: Setup) {
    let Setup { place, mut evicted } = setup;
    if evicted.try_recv().is_ok() {
        // Dropping it would refuse it.
        return incoming.ignore();
    }
    let mut evicted = pin!(async {
        if evicted.await.is_err() {
            // It was taken in.
            pending::<()>().await;
        }
    });
    let accepted = timeout(SETUP_TIMEOUT, async {
        anyhow::Ok(incoming.accept()?.await?)
    });
    let accepted = tokio::select! {
        accepted = accepted => accepted,
        () = &mut evicted => return debug!("others need the place"),
    };
    let conn = match accepted {
        Ok(Ok(conn)) => conn,
        Ok(Err(error)) => return debug!("handshake failed: {error:#}"),
        Err(_) => return debug!("handshake timed out"),
    };
    if conn.alpn() == browser::ALPN {
        if let Some(browsers) = &shared.browsers {
            // If there are too many, this one is closed.
            let _ = browsers.try_send(conn);
        }
        return;
    }
    let peer = peer_id(&conn);
    let (commands, receiver) = mpsc::unbounded_channel();
    let heard_us = Arc::new(AtomicU64::new(now_us()));
    let connected = Event::ChildConnected {
        id,
        peer,
        commands,
        heard_us: heard_us.clone(),
    };
    if shared.events.send(connected).await.is_err() {
        return;
    }
    let result = tokio::select! {
        result = talk(&conn, id, receiver, &heard_us, &shared, place) => result,
        () = &mut evicted => Ok(()),
    };
    match &result {
        Err(SessionError::Violation(violation)) => {
            conn.close(CLOSE_VIOLATION, violation.to_string().as_bytes());
        }
        _ => conn.close(CLOSE_DONE, b""),
    }
    let left = Event::ChildLeft {
        id,
        peer,
        why: result.err(),
    };
    // Nobody is listening if the node has stopped.
    let _ = shared.events.send(left).await;
}

async fn talk(
    conn: &Connection,
    id: ChildId,
    mut commands: mpsc::UnboundedReceiver<Command>,
    heard_us: &AtomicU64,
    shared: &Shared,
    place: Arc<()>,
) -> Result<(), SessionError> {
    /// How long a refused or dismissed peer may take to read the answer and leave.
    const LINGER: Duration = Duration::from_secs(2);

    let events = &shared.events;
    // A barred peer is told so without having to ask anything.
    let streams = timeout(SETUP_TIMEOUT, conn.accept_bi());
    let (mut answers, mut requests) = tokio::select! {
        streams = streams => streams.context("no request in time")?.context("no request")?,
        _ = commands.recv() => return Err(barred(conn)),
        // A stranger could leave a lot of it unread.
        error = unexpected_uni(conn) => return Err(error),
    };
    let mut requests = pin!(read_requests(conn, &mut requests, id, events));
    let mut path = shared.path.clone();
    let mut heartbeat = interval(Duration::from_millis(HEARTBEAT));
    let mut place = Some(place);
    // A peer that asks for nothing is a stranger that does not leave.
    let mut leave_at = Instant::now() + SETUP_TIMEOUT;
    let (end, end_before) = watch::channel(u64::MAX);
    let mut serving = pin!(None);
    let mut is_dismissed = false;
    let mut received = 0;
    let mut quiet = Quiet::new(conn);
    loop {
        tokio::select! {
            command = commands.recv() => match command {
                None => return Ok(()),
                Some(Command::Bar) => return Err(barred(conn)),
                Some(Command::EndBefore(group)) => { end.send_replace(group); }
                Some(Command::Notify(notice)) => {
                    match notice.kind {
                        // Still a stranger, that has to come up with a direct path.
                        NoticeKind::Free if place.is_some() => {}
                        // The node hears no more requests from it.
                        NoticeKind::Refused | NoticeKind::UnknownTrack | NoticeKind::Free => {
                            if !mem::replace(&mut is_dismissed, true) {
                                leave_at = Instant::now() + LINGER;
                            }
                        }
                        _ => place = None,
                    }
                    answer(&mut answers, notice).await?;
                }
                Some(Command::Dismiss(notice)) => {
                    // Resets the groups under way.
                    serving.set(None);
                    if !mem::replace(&mut is_dismissed, true) {
                        leave_at = Instant::now() + LINGER;
                    }
                    answer(&mut answers, notice).await?;
                }
                Some(Command::Serve { notice, resume, begin }) => {
                    place = None;
                    answer(&mut answers, notice).await?;
                    if serving.is_none() {
                        serving.set(Some(serve(conn, shared, resume, begin, end_before.clone())));
                    }
                }
            },
            error = &mut requests => return Err(error),
            _ = heartbeat.tick(), if place.is_none() => {
                quiet.look(conn);
                // It confirms every heartbeat, if nothing else.
                let datagrams = conn.stats().udp_rx.datagrams;
                if datagrams != received {
                    received = datagrams;
                    heard_us.store(now_us(), Ordering::Relaxed);
                }
                let alive = Notice {
                    kind: NoticeKind::Alive,
                    path: path.borrow_and_update().clone(),
                    candidates: Vec::new(),
                    complete_us: shared.cache.complete_us(),
                    clock_us: 0,
                };
                answer(&mut answers, alive).await?;
            }
            Ok(()) = path.changed(), if place.is_none() => heartbeat.reset_immediately(),
            result = async { serving.as_mut().as_pin_mut().expect("checked below").await }, if serving.is_some() => {
                return result;
            }
            () = sleep_until(leave_at), if place.is_some() || is_dismissed => return Ok(()),
            error = unexpected_bi(conn) => return Err(error),
            error = unexpected_uni(conn) => return Err(error),
        }
    }
}

/// Sends a notice with the time of sending.
async fn answer(stream: &mut SendStream, mut notice: Notice) -> anyhow::Result<()> {
    notice.clock_us = now_us();
    write_control(stream, &notice.encode()).await
}

/// Passes requests on until something goes wrong. If many come, about 20 a second are read.
async fn read_requests(
    conn: &Connection,
    stream: &mut RecvStream,
    id: ChildId,
    events: &mpsc::Sender<Event>,
) -> SessionError {
    let mut pace = interval(Duration::from_millis(50));
    pace.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        pace.tick().await;
        let request = read_control(stream).await.and_then(|body| {
            let request = Request::decode(&body);
            request.ok_or(Violation::Malformed.into())
        });
        let sent = match request {
            Ok(request) => {
                let addr = direct_addr(conn);
                events.send(Event::Request { id, request, addr }).await
            }
            Err(error) => return error,
        };
        if sent.is_err() {
            return anyhow::anyhow!("the node has stopped").into();
        }
    }
}

/// Sends the groups for as long as the path is direct. A relay is somebody else's, and gets no media.
async fn serve(
    conn: &Connection,
    shared: &Shared,
    resume: Option<(u64, u32)>,
    begin: Option<u64>,
    end_before: watch::Receiver<u64>,
) -> Result<(), SessionError> {
    // The child saw a direct path before it asked. This side may see it a moment later.
    let direct = timeout(SETUP_TIMEOUT, becomes_direct(conn));
    direct.await.context("no direct path")?;
    let owed = Arc::new(Owed::default());
    tokio::select! {
        // First, because each packet that is sent afterwards may go through the relay.
        biased;
        () = stops_being_direct(conn) => Err(anyhow::anyhow!("the direct path is gone").into()),
        sent = send_groups(conn, shared, resume, begin, end_before, &owed) => sent,
        () = report(conn, &shared.line, &owed) => Ok(()),
    }
}

/// Tells the line all the time how far this copy got.
async fn report(conn: &Connection, line: &Arc<Line>, owed: &Owed) {
    let mut copy = line.begin();
    let mut ticks = interval(Duration::from_millis(100));
    let (mut heard, mut arrived) = (0, 0);
    loop {
        ticks.tick().await;
        let stats = conn.stats();
        // What was sent since the child was last heard counts as lost only when it is heard again.
        if mem::replace(&mut heard, stats.udp_rx.datagrams) != stats.udp_rx.datagrams {
            arrived = stats.udp_tx.bytes.saturating_sub(stats.lost_bytes);
        }
        copy.report(owed.oldest(), arrived);
    }
}

/// Sends every group from the requested one on, all at once, until the broadcast or the subscription ends.
async fn send_groups(
    conn: &Connection,
    shared: &Shared,
    resume: Option<(u64, u32)>,
    begin: Option<u64>,
    mut end_before: watch::Receiver<u64>,
    owed: &Arc<Owed>,
) -> Result<(), SessionError> {
    let mut updates = shared.cache.updates();
    let begin = match begin {
        Some(begin) => Some(updates.wait_for(begin).await),
        None => None,
    };
    let start = resume.map_or_else(
        || begin.unwrap_or_else(|| updates.entry()),
        |(group, _)| group,
    );
    // Groups that left the cache do not come back, so only held ones have to be remembered.
    let mut opened = BTreeSet::new();
    let mut sending = JoinSet::new();
    let mut in_vain = InVain::new(updates.newest(), Instant::now());
    loop {
        let end = *end_before.borrow_and_update();
        let (mut groups, newest, finished) = updates.groups(start);
        let is_last = finished || newest.is_some_and(|newest| newest >= end);
        in_vain.see(newest, Instant::now());
        if newest.is_some_and(|newest| newest >= start) {
            in_vain.end(Instant::now());
        } else if in_vain.is_over() {
            return Err(anyhow::anyhow!("it wants nothing of what comes").into());
        }
        groups.retain(|(group, _)| *group < end);
        opened.retain(|group| groups.iter().any(|(held, _)| held == group));
        for (group, frames) in groups {
            if opened.insert(group) {
                let resume = resume.filter(|(resumed, _)| *resumed == group);
                let job = GroupJob {
                    conn: conn.clone(),
                    track: shared.track,
                    group,
                    first: resume.map_or(0, |(_, frame)| frame),
                    frames,
                    owed: owed.clone(),
                };
                sending.spawn((shared.send_group)(job));
            }
        }
        tokio::select! {
            () = updates.changed(), if !is_last => {}
            Ok(()) = end_before.changed(), if !is_last => {}
            sent = sending.join_next(), if !sending.is_empty() => {
                if let Some(sent) = sent {
                    sent.context("a group sender crashed")??;
                }
            }
            else => return Ok(()),
        }
    }
}

/// A stream with a part of a group. Dropping an unfinished stream would finish it, which claims that the part is
/// complete and gets the sender barred. This one resets it, which only says that no more will come.
struct PartStream(SendStream);

impl Drop for PartStream {
    fn drop(&mut self) {
        // Also discards what is buffered or awaits retransmission. Fails if the child has everything.
        let _ = self.0.reset(CLOSE_DONE);
    }
}

/// Sends a group as its frames arrive, each part on its own stream. Gives up a part when a frame in it gets so old that
/// the child could take it for a replay, and the rest of the group with the first frame that is too old to send.
pub async fn send_group(job: GroupJob) -> anyhow::Result<()> {
    let evicted = {
        let mut frames = job.frames.clone();
        async move { while frames.changed().await.is_ok() {} }
    };
    let (group, conn) = (job.group, job.conn.clone());
    let sent = tokio::select! {
        sent = write_group(job) => sent?,
        () = evicted => None,
    };
    if sent.is_none() {
        debug!("gave up group {group} for {:?}", peer_id(&conn));
    }
    Ok(())
}

/// Returns `None` if a frame got too old before it was written, or if the child wants no more of the group.
async fn write_group(job: GroupJob) -> anyhow::Result<Option<()>> {
    let GroupJob {
        conn,
        track,
        group,
        first,
        mut frames,
        owed,
    } = job;
    let age = Duration::from_micros(FORWARD_AGE_US);
    let mut deadline = Instant::now() + age;
    let mut stream = None;
    let mut debt = None;
    // Parts the child has yet to acknowledge. They are reset if this future is dropped.
    let mut written = JoinSet::new();
    for next in first as usize.. {
        let frame = timeout_at(deadline, frames.wait_for(|frames| frames.len() > next));
        let Ok(Ok(frame)) = frame
            .await
            .map(|held| held.map(|frames| frames[next].clone()))
        else {
            return Ok(None);
        };
        // The oldest frame in the stream decides, since any of them may still wait for a retransmission.
        let position = frame.position();
        debt.get_or_insert_with(|| owed.add());
        deadline = deadline.min(send_deadline(position.timestamp_us));
        let write = async {
            let stream = match &mut stream {
                Some(stream) => stream,
                None => {
                    let mut opened = PartStream(conn.open_uni().await?);
                    // The oldest group is due first, and in it the oldest part.
                    opened.0.set_incremental(false)?;
                    opened
                        .0
                        .set_priority(i32::try_from(group).map_or(i32::MIN, |group| -group))?;
                    opened
                        .0
                        .write_all(&encode_group_header(track, group, position.frame))
                        .await?;
                    stream.insert(opened)
                }
            };
            let mut chunks = [frame.header().clone(), frame.payload().clone()];
            stream.0.write_all_chunks(&mut chunks).await?;
            anyhow::Ok(())
        };
        if deadline <= Instant::now() {
            return Ok(None);
        }
        match timeout_at(deadline, write).await {
            Ok(Err(error)) if matches!(error.downcast_ref(), Some(WriteError::Stopped(_))) => {
                return Ok(None);
            }
            Ok(result) => result?,
            Err(_) => return Ok(None),
        }
        if position.ends_part()
            && let Some(mut part) = stream.take()
        {
            part.0.finish()?;
            let debt = debt.take();
            written.spawn(async move {
                let _debt = debt;
                let _ = timeout_at(deadline, part.0.stopped()).await;
            });
            deadline = Instant::now() + age;
        }
        if position.flags.ends_group() {
            break;
        }
    }
    while written.join_next().await.is_some() {}
    Ok(Some(()))
}

/// When a frame gets too old to be sent on.
fn send_deadline(timestamp_us: u64) -> Instant {
    let left = timestamp_us
        .saturating_add(FORWARD_AGE_US)
        .saturating_sub(now_us());
    // A frame from the future gets no more time than one published now.
    Instant::now() + Duration::from_micros(left.min(FORWARD_AGE_US))
}

fn barred(conn: &Connection) -> SessionError {
    conn.close(CLOSE_VIOLATION, b"barred");
    anyhow::anyhow!("barred").into()
}
