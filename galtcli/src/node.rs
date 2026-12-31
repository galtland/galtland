// SPDX-License-Identifier: AGPL-3.0-only

//! A node: publisher, viewer or relay. One task owns all state and turns events into the actions [`Swarm`] decides on.

use std::collections::HashMap;
use std::mem;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use galtcore::frame::{Frame, Position};
use galtcore::id::{PeerId, Track};
use galtcore::link::Candidate;
use galtcore::media::Media;
use galtcore::receive::{FORWARD_AGE_US, Timeline, Violation, WRONG_CLOCK_US};
use galtcore::swarm::{Action, ChildId, Millis, ParentId, SILENT, Swarm};
use galtcore::wire::{Notice, NoticeKind, Request};
use iroh::endpoint::{Connection, Incoming};
use iroh::{Endpoint, Watcher};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep_until, timeout};
use tracing::{debug, info, warn};

use crate::cache::LiveCache;
use crate::child::{self, Command, GroupSender, Shared, send_group};
use crate::line::{Finding, Judge, MAX_BROWSERS, Upload};
use crate::net::{SessionError, home_relay, is_located, now_us, reach};
use crate::parent;
use crate::relays::Relays;
use crate::setups::Setups;
use crate::silence::{Link, Silence};

/// Media track of a broadcast. The only one so far.
pub const MEDIA_TRACK: u8 = 0;

/// What a connection tells the node.
pub enum Event {
    Notice {
        id: ParentId,
        notice: Notice,
    },
    /// By how much this node's clock is ahead of the parent's, at the very least.
    Clock {
        id: ParentId,
        ahead_us: i64,
    },
    /// The parent can take this node, but their path is not direct yet.
    Punching(ParentId),
    /// The path to a parent is direct.
    Direct(ParentId),
    Frame {
        id: ParentId,
        frame: Frame,
    },
    ParentLeft {
        id: ParentId,
        peer: PeerId,
        why: Option<SessionError>,
    },
    ChildConnected {
        id: ChildId,
        peer: PeerId,
        commands: mpsc::UnboundedSender<Command>,
        /// By [`now_us`], when anything last came from it.
        heard_us: Arc<AtomicU64>,
    },
    Request {
        id: ChildId,
        request: Request,
        /// Where the child is, if the path to it is direct.
        addr: Option<SocketAddr>,
    },
    ChildLeft {
        id: ChildId,
        peer: PeerId,
        why: Option<SessionError>,
    },
}

/// What a node tells its user.
#[derive(Clone, Copy, Debug)]
pub enum Observed<'a> {
    /// The node takes part under this name.
    Started(PeerId),
    /// A verified frame, once.
    Frame(&'a Frame),
    /// Media that goes to the player.
    Played(Position, &'a Media),
    Parent(PeerId),
    Barred(PeerId, Violation),
}

pub struct Config {
    pub track: Track,
    /// Where to look for the stream. `None` for the publisher, whose frames come from the cache.
    pub root: Option<Candidate>,
    pub upload: Arc<Upload>,
    /// Those that the endpoint was bound with.
    pub relays: Relays,
    pub send_group: GroupSender,
    /// Takes the connections of browsers, if the endpoint listens for them.
    pub browsers: Option<mpsc::Sender<Connection>>,
}

impl Config {
    /// Serves so many nodes at once, and no browsers.
    pub fn new(track: Track, root: Option<Candidate>, slots: u8) -> Self {
        /// Counts only if the node had to find out what its line carries.
        const BITRATE: u32 = 4_000_000;

        Self {
            track,
            root,
            upload: Arc::new(Upload::new(BITRATE, slots, true, Some((slots, 0)))),
            relays: Relays::default(),
            send_group: Arc::new(|job| Box::pin(send_group(job))),
            browsers: None,
        }
    }
}

/// Takes part in a broadcast until its signed end, and until the children have what is left of it.
///
/// Fails when no node is left that could have the stream, when none can be reached directly, or when this node's clock is
/// wrong.
pub async fn run(
    endpoint: &Endpoint,
    config: Config,
    cache: Arc<LiveCache>,
    mut observe: impl FnMut(Observed<'_>),
) -> anyhow::Result<()> {
    const TICK: Duration = Duration::from_millis(50);
    /// How long to wait for groups still in flight once the last frame is here.
    const LAST_GROUPS: Duration = Duration::from_secs(5);
    /// How long to wait for relays to say where this node is before asking for the stream. Nodes that know can name it to
    /// others from the start. It mostly takes less, but 3 s if one of them is slow, so whatever comes later is told later.
    const LOCATE: Duration = Duration::from_millis(700);
    /// Relays that have not answered by then are out of reach.
    const NO_RELAY: Duration = Duration::from_secs(5);
    /// Long enough to be sent from node to node a few times.
    const NO_PATH: Duration = Duration::from_secs(30);

    let is_publisher = config.root.is_none();
    let mut needs_relay = !config.relays.is_empty();
    if needs_relay {
        // It goes on in the background.
        let _ = timeout(LOCATE, is_located(endpoint)).await;
    }
    let mut addrs = endpoint.watch_addr();
    let mut reports = endpoint.net_report();
    let (mut node, mut events) = Node::new(endpoint, config, cache.clone());
    observe(Observed::Started(PeerId(*endpoint.id().as_bytes())));
    let mut updates = cache.updates();
    let mut ticks = interval(TICK);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last: Option<(u64, Instant)> = None;
    let relays = node.relays.clone();
    let mut home = pin!(relays.keep_home(endpoint));
    node.locate();
    loop {
        needs_relay = needs_relay && home_relay(endpoint).is_none();
        if needs_relay && node.started.elapsed() > NO_RELAY {
            needs_relay = false;
            // A publisher heard it before the link was made.
            if !is_publisher {
                warn!(
                    "no server that introduces nodes answers. Those on other networks may be out of reach"
                );
            }
        }
        node.decide(&mut observe);
        if let Some(ahead_us) = node.clock_error_us {
            let (seconds, way) = (
                ahead_us.unsigned_abs() as f64 / 1e6,
                if ahead_us > 0 { "ahead of" } else { "behind" },
            );
            anyhow::bail!(
                "this computer's clock is {seconds:.1} s {way} the publisher's. Set the clock and try again"
            );
        }
        if !is_publisher && !node.was_direct && node.started.elapsed() > NO_PATH {
            anyhow::ensure!(
                node.silence.was_answered(),
                "nobody who passes this broadcast on answered within 30 seconds. Perhaps it is over, or this computer has \
                 no internet"
            );
            anyhow::bail!(
                "no direct connection to anybody came about within 30 seconds. Video needs one: servers only introduce \
                 people to each other. Perhaps a router or network does not let it through. Try another network, or \
                 again later"
            );
        }
        if node.swarm.is_unknown() {
            anyhow::bail!("the publisher does not know this broadcast");
        }
        if node.swarm.is_stuck() {
            anyhow::bail!("no usable parent left");
        }
        if last.is_some_and(|(group, _)| node.timeline.is_complete(group)) {
            info!("the broadcast ended");
            break;
        }
        let deadline = last.map(|(_, deadline)| deadline);
        tokio::select! {
            Some(event) = events.recv() => {
                if let Some(end) = node.handle(event, &mut observe) {
                    last.get_or_insert((end.group, Instant::now() + LAST_GROUPS));
                }
            }
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };
                node.welcome(incoming);
            }
            Some(_) = node.tasks.join_next() => {}
            Ok(_) = addrs.updated() => node.locate(),
            Ok(_) = reports.updated() => node.locate(),
            () = &mut home => {}
            _ = ticks.tick() => {
                node.look_at_line();
                node.look_at_silence();
                node.look_at_turned_away();
            }
            () = updates.finished(), if is_publisher => break,
            () = async { sleep_until(deadline.unwrap_or_else(Instant::now)).await }, if deadline.is_some() => {
                warn!("the broadcast ended with groups missing");
                break;
            }
        }
    }
    node.drain(&mut events).await;
    Ok(())
}

struct Node {
    endpoint: Endpoint,
    relays: Arc<Relays>,
    track: Track,
    upload: Arc<Upload>,
    judge: Judge,
    /// Whether the user knows that the line carries less than they said, and that the only child gets too little.
    knows_full: bool,
    knows_only_one: bool,
    /// Whether the user knows that every slot was taken when somebody asked.
    knows_turned_away: bool,
    swarm: Swarm,
    timeline: Timeline,
    cache: Arc<LiveCache>,
    shared: Shared,
    path: watch::Sender<Vec<PeerId>>,
    parent: Option<PeerId>,
    parents: HashMap<ParentId, (PeerId, mpsc::UnboundedSender<Request>)>,
    children: HashMap<ChildId, Child>,
    next_child: u64,
    setups: Setups,
    /// Every connection. They end when this is dropped.
    tasks: JoinSet<()>,
    started: Instant,
    root: Option<PeerId>,
    /// Whether any path to another node was ever direct.
    was_direct: bool,
    /// How far this node's clock is ahead of the publisher's, if that is too far.
    clock_error_us: Option<i64>,
    silence: Silence,
    /// Could have a slot for this node, which waits for a direct path to it.
    held: Option<ParentId>,
}

struct Child {
    peer: PeerId,
    commands: mpsc::UnboundedSender<Command>,
    heard_us: Arc<AtomicU64>,
    resume: Option<(u64, u32)>,
    /// Whether it is a child or a standby, and no stranger any more.
    is_settled: bool,
    is_served: bool,
    /// Whether it was told to go. What it asks for then is not heard.
    is_leaving: bool,
}

impl Node {
    fn new(
        endpoint: &Endpoint,
        config: Config,
        cache: Arc<LiveCache>,
    ) -> (Self, mpsc::Receiver<Event>) {
        let Config {
            track,
            root,
            upload,
            relays,
            send_group,
            browsers,
        } = config;
        let publisher = root.as_ref().map(|root| root.peer);
        let me = PeerId(*endpoint.id().as_bytes());
        let (events, receiver) = mpsc::channel(256);
        let path = watch::Sender::default();
        let shared = Shared {
            track: track.track,
            cache: cache.clone(),
            send_group,
            path: path.subscribe(),
            events,
            line: upload.line.clone(),
            browsers,
        };
        let judge = upload.judge();
        let node = Self {
            endpoint: endpoint.clone(),
            relays: Arc::new(relays),
            track,
            swarm: Swarm::new(me, root, judge.slots(), now_us()),
            upload,
            judge,
            knows_full: false,
            knows_only_one: false,
            knows_turned_away: false,
            timeline: Timeline::default(),
            cache,
            shared,
            path,
            parent: None,
            parents: HashMap::new(),
            children: HashMap::new(),
            next_child: 0,
            setups: Setups::default(),
            tasks: JoinSet::new(),
            started: Instant::now(),
            root: publisher,
            was_direct: false,
            clock_error_us: None,
            silence: Silence::default(),
            held: None,
        };
        (node, receiver)
    }

    /// Never 0, which the swarm takes for "not yet".
    fn now(&self) -> Millis {
        self.started.elapsed().as_millis() as Millis + 1
    }

    fn welcome(&mut self, incoming: Incoming) {
        self.next_child += 1;
        let id = ChildId(self.next_child);
        let Some((incoming, setup)) = self.setups.admit(id, incoming) else {
            return;
        };
        self.tasks
            .spawn(child::run(id, incoming, self.shared.clone(), setup));
    }

    /// Takes in what the relays found out about this node.
    fn locate(&mut self) {
        let report = self.endpoint.net_report().get();
        let reach = report.as_ref().map(reach);
        self.swarm.locate(home_relay(&self.endpoint), reach);
    }

    /// Finds out whether this node promised more than its line carries.
    fn look_at_line(&mut self) {
        let Some(finding) = self.upload.look(&mut self.judge, self.cache.rate()) else {
            return;
        };
        let (slots, need) = (self.judge.slots(), self.cache.rate() as f64 / 1e6);
        match finding {
            Finding::Full(carries) if !self.upload.is_told() => info!(
                "the upload is full at {:.1} Mbit/s, so {slots} at a time get the stream from here now",
                carries as f64 / 1e6
            ),
            Finding::Full(carries) if !mem::replace(&mut self.knows_full, true) => warn!(
                "the upload is full at {:.1} Mbit/s, which is less than --upload-kbit says. Everyone who watches gets \
                 the stream late. Give a lower number, or none, and galt finds out by itself",
                carries as f64 / 1e6
            ),
            Finding::OnlyOne(carries)
                if self.root.is_none() && !mem::replace(&mut self.knows_only_one, true) =>
            {
                warn!(
                    "the only one who gets the stream from here gets {:.1} Mbit/s, and it takes {need:.1}. Their line may be \
                 slow. If others see it stop and jump too, it is your upload. Then set a lower video bitrate in OBS, under \
                 Settings > Output: {:.0} Kbps or less",
                    carries as f64 / 1e6,
                    // Some room for the sound, and for what is lost on the way.
                    ((carries as f64 / 1e5 / 1.2).floor() - 2.0).max(3.0) * 100.0
                );
            }
            _ => {}
        }
    }

    /// Tells whoever watches what is known while nothing comes.
    fn look_at_silence(&mut self) {
        if self.root.is_none() {
            return;
        }
        let link = if self.parent.is_some() {
            Link::Parent
        } else if self.held.is_some_and(|id| self.parents.contains_key(&id)) {
            Link::Relayed
        } else {
            Link::Nobody
        };
        if let Some(seen) = self.silence.look(self.now(), link) {
            warn!("{}", seen.text());
        }
    }

    /// Tells the publisher that somebody was refused for lack of a slot.
    fn look_at_turned_away(&mut self) {
        let by_browser = self.upload.has_turned_browser_away();
        let is_new = by_browser || self.swarm.has_turned_away();
        if self.root.is_some() || !is_new || mem::replace(&mut self.knows_turned_away, true) {
            return;
        }
        if let Some(most) = self.upload.most_browsers().filter(|_| by_browser) {
            return warn!(
                "a browser asked for the stream, and there was no place for it here: {most} at a time can watch from this \
                 computer. --browsers can set another number, up to {MAX_BROWSERS}, if there is upload for them"
            );
        }
        let hint = if self.judge.is_full() {
            "Your line carries no more copies now"
        } else {
            "If your line has upload to spare, start galt with a higher --upload-kbit"
        };
        warn!(
            "somebody asked for the stream, and the upload that galt plans with had no room for them. They can still get \
             in if somebody who watches with galt has a place. {hint}. A lower bitrate makes room, too: set it in OBS, \
             and start galt with a --bitrate that fits"
        );
    }

    /// Carries out what is due.
    fn decide(&mut self, observe: &mut impl FnMut(Observed<'_>)) {
        let served = u8::try_from(self.swarm.served()).unwrap_or(u8::MAX);
        let slots = self.upload.divide(self.judge.slots(), served);
        self.swarm.set_slots(slots);
        let actions = self.swarm.poll(self.now());
        // Children hear of a new path before they get anything over it.
        let path = self.swarm.path();
        let hops = path.len() - 1;
        self.path.send_if_modified(|sent| {
            let is_new = *sent != path;
            *sent = path;
            is_new
        });
        for action in actions {
            self.perform(action);
        }
        let parent = self.swarm.parent();
        if let Some(parent) = parent.filter(|_| parent != self.parent) {
            info!("parent is {parent:?}, {hops} from the publisher");
            observe(Observed::Parent(parent));
        }
        self.parent = parent;
    }

    fn perform(&mut self, action: Action) {
        match action {
            Action::Connect { session, to, ask } => {
                debug!("asking {:?}: {:?}", to.peer, ask.want);
                let (sender, requests) = mpsc::unbounded_channel();
                let _ = sender.send(self.request(ask));
                self.parents.insert(session, (to.peer, sender));
                let (endpoint, events) = (self.endpoint.clone(), self.shared.events.clone());
                let relays = self.relays.clone();
                self.tasks
                    .spawn(parent::run(endpoint, relays, session, to, requests, events));
            }
            Action::Subscribe { session, ask } | Action::Tell { session, ask } => {
                debug!("asking {session:?} over an open connection");
                let request = self.request(ask);
                if let Some((_, parent)) = self.parents.get(&session) {
                    // If the connection has just ended, its last event says so.
                    let _ = parent.send(request);
                }
            }
            Action::Leave(session) => {
                self.parents.remove(&session);
            }
            Action::Notify(child, notice) => self.notify(child, notice),
            Action::Dismiss(child, notice) => {
                if let Some(entry) = self.children.get_mut(&child) {
                    entry.is_leaving = true;
                }
                self.command(child, Command::Dismiss(notice));
            }
            Action::Serve {
                child,
                notice,
                replacing,
            } => {
                let begin = replacing.map(|_| self.cache.handover_group());
                if let (Some(old), Some(begin)) = (replacing, begin) {
                    self.command(old, Command::EndBefore(begin));
                }
                let Some(entry) = self.children.get_mut(&child) else {
                    return;
                };
                info!("serving {:?}", entry.peer);
                entry.is_served = true;
                entry.is_settled = true;
                self.setups.settle(child);
                let resume = entry.resume;
                self.command(
                    child,
                    Command::Serve {
                        notice,
                        resume,
                        begin,
                    },
                );
            }
            Action::Drop(child) => {
                self.children.remove(&child);
            }
        }
    }

    fn request(&self, ask: galtcore::wire::Ask) -> Request {
        Request {
            track: self.track,
            ask,
            resume: self.timeline.resume(now_us()),
        }
    }

    fn notify(&mut self, id: ChildId, notice: Notice) {
        let Some(child) = self.children.get_mut(&id) else {
            return;
        };
        match notice.kind {
            // Still a stranger, that has to come up with a direct path.
            NoticeKind::Free if !child.is_settled => {}
            // A former standby counts nowhere, so it must not stay.
            NoticeKind::Refused | NoticeKind::UnknownTrack | NoticeKind::Free => {
                child.is_leaving = true;
            }
            _ => {
                child.is_settled = true;
                self.setups.settle(id);
            }
        }
        self.command(id, Command::Notify(notice));
    }

    fn command(&self, child: ChildId, command: Command) {
        if let Some(child) = self.children.get(&child) {
            // If the connection has just ended, its last event says so.
            let _ = child.commands.send(command);
        }
    }

    /// Returns the position of the broadcast's last frame when it arrives.
    fn handle(&mut self, event: Event, observe: &mut impl FnMut(Observed<'_>)) -> Option<Position> {
        let now = self.now();
        match event {
            Event::Frame { id, frame } => return self.receive(id, frame, now, observe),
            Event::Notice { id, notice } => {
                // Whatever comes from a connection that this node left counts for nothing.
                let is_root = Some(self.parents.get(&id)?.0) == self.root;
                let is_refusal = is_root && notice.kind == NoticeKind::Refused;
                if let Err(violation) = self.swarm.notice(id, notice, now) {
                    let (peer, _) = self.parents.remove(&id)?;
                    self.bar(peer, violation, observe);
                } else {
                    self.silence.answer(now, is_refusal);
                    self.held.take_if(|held| *held == id);
                }
            }
            // The publisher's clock is the one that frames are judged by. Whoever else is wrong only harms itself.
            Event::Clock { id, ahead_us } => {
                let (peer, _) = self.parents.get(&id)?;
                if Some(*peer) == self.root && ahead_us.unsigned_abs() > WRONG_CLOCK_US {
                    self.clock_error_us = Some(ahead_us);
                }
            }
            Event::Punching(id) => {
                self.silence.answer(now, false);
                self.held = Some(id);
                self.swarm.punching(id, now);
            }
            Event::Direct(id) => {
                self.was_direct = true;
                self.held.take_if(|held| *held == id);
            }
            Event::ParentLeft { id, peer, why } => {
                self.parents.remove(&id);
                if let Some(SessionError::Violation(violation)) = why {
                    self.bar(peer, violation, observe);
                } else if let Some(why) = why {
                    debug!("parent {peer:?}: {why}");
                }
                self.swarm.parent_left(id, now);
            }
            Event::ChildConnected {
                id,
                peer,
                commands,
                heard_us,
            } => {
                if self.swarm.is_barred(&peer) {
                    let _ = commands.send(Command::Bar);
                }
                let child = Child {
                    peer,
                    commands,
                    heard_us,
                    resume: None,
                    is_settled: false,
                    is_served: false,
                    is_leaving: false,
                };
                self.children.insert(id, child);
            }
            Event::Request { id, request, addr } => {
                for (id, child) in &self.children {
                    let silent_us = now_us().saturating_sub(child.heard_us.load(Ordering::Relaxed));
                    self.swarm.child_silent(*id, silent_us > SILENT * 1000);
                }
                let child = self.children.get_mut(&id)?;
                // Whoever lost its place must not take over a slot from somebody else now.
                if child.is_leaving || !child.is_settled && !self.setups.holds(id) {
                    return None;
                }
                let Request { track, ask, resume } = request;
                if child.is_served {
                    self.swarm.child_moved(id, addr, &ask);
                    return None;
                }
                if track == self.track {
                    child.resume = resume;
                    self.swarm.request(id, child.peer, addr, &ask, now);
                } else {
                    let notice = Notice {
                        kind: NoticeKind::UnknownTrack,
                        path: Vec::new(),
                        candidates: Vec::new(),
                        complete_us: 0,
                        clock_us: 0,
                    };
                    self.notify(id, notice);
                }
            }
            Event::ChildLeft { id, peer, why } => {
                self.children.remove(&id);
                self.swarm.child_left(id);
                match why {
                    Some(SessionError::Violation(violation)) => {
                        self.bar(peer, violation, observe);
                    }
                    Some(why) => debug!("child {peer:?}: {why}"),
                    None => {}
                }
            }
        }
        None
    }

    fn receive(
        &mut self,
        id: ParentId,
        frame: Frame,
        now: Millis,
        observe: &mut impl FnMut(Observed<'_>),
    ) -> Option<Position> {
        let position = frame.position();
        let is_new = self.timeline.insert(position);
        // Media too old to pass on is no reason to stay with a parent.
        let is_useful = is_new && now_us() <= position.timestamp_us.saturating_add(FORWARD_AGE_US);
        if is_new {
            // While the publisher has nothing to send, its frames are empty. So is the last one.
            if !is_useful || position.flags.ends_broadcast() {
                self.silence.answer(now, false);
            } else if frame.payload().is_empty() {
                self.silence.pause(now);
            } else if self.silence.end(now) {
                info!("the broadcast is coming in");
            }
            observe(Observed::Frame(&frame));
            self.cache.push(frame);
        }
        let complete_us = is_useful.then(|| self.cache.complete_us());
        self.swarm.frame(id, complete_us, now);
        position.flags.ends_broadcast().then_some(position)
    }

    fn bar(&mut self, peer: PeerId, violation: Violation, observe: &mut impl FnMut(Observed<'_>)) {
        warn!("dropped and barred {peer:?}: {violation}");
        self.swarm.bar(peer);
        // The swarm knows only those that asked for something.
        for child in self.children.values().filter(|child| child.peer == peer) {
            let _ = child.commands.send(Command::Bar);
        }
        observe(Observed::Barred(peer, violation));
    }

    /// Lets the children finish.
    async fn drain(&mut self, events: &mut mpsc::Receiver<Event>) {
        const DRAIN: Duration = Duration::from_secs(5);

        self.parents.clear();
        self.children.retain(|_, child| child.is_served);
        let deadline = Instant::now() + DRAIN;
        while !self.children.is_empty() {
            tokio::select! {
                Some(event) = events.recv() => {
                    if let Event::ChildLeft { id, .. } = event {
                        self.children.remove(&id);
                    }
                }
                () = sleep_until(deadline) => {
                    let left = self.children.len();
                    return warn!("{left} viewers did not get the end of the broadcast in time");
                }
            }
        }
    }
}
