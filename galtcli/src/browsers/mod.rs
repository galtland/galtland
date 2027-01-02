// SPDX-License-Identifier: AGPL-3.0-only

//! Serves browsers. They come through a relay, which only carries the introduction, and get the stream over WebRTC.
//!
//! One task and one UDP socket serve all of them. A browser is a stranger: everything it sends is bounded before it is
//! read, and so is what all of them together can take.

pub mod client;
mod directory;
pub mod discovery;
mod introduction;
mod router;
pub mod rtc;

use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use galtcore::browser::{
    Ask, CONFIRM_EVERY, Chunks, Description, Down, Gateway, MAX_CANDIDATES, MAX_CHUNK, MAX_HELPERS,
    Reply, Up, WINDOW,
};
use galtcore::id::{PeerId, Track};
use galtcore::link::Candidate;
use galtcore::random::Random;
use galtcore::stun;
use iroh::endpoint::Connection;
use iroh::{Endpoint, SecretKey};
use is::stun::StunMessage;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::{Instant, sleep_until};
use tracing::{debug, info, warn};

use self::directory::{Directory, Helper, Known, Source};
use self::discovery::Located;
use self::introduction::{Asked, Event, MAX_INTRODUCTIONS};
pub use self::router::Router;
use self::rtc::{BATCH, End, Identity, Rtc};
use crate::cache::{InVain, LiveCache};
use crate::line::{Copy, Line, Upload};
use crate::net::{is_own, now_us};
use crate::relays::Relays;

/// Browsers that may be looking for a path at once. They take no slot yet. With [`MAX_OFFERS`], each has over a second
/// before others can push it out.
const MAX_OPENING: usize = 128;
/// How long that may take, and then until the browser says where to start.
const OPENING: Duration = Duration::from_secs(8);
/// How long a browser may leave what it got unconfirmed.
const UNCONFIRMED: Duration = Duration::from_secs(8);
/// How much waits in the queue of a connection. Frames that wait here cannot be given up any more.
const QUEUE: usize = 64 * 1024;
/// Browsers per second that may begin to look for a path.
const MAX_OFFERS: u32 = 100;
/// Packets per second that this gateway reads. Ten times what [`MAX_BROWSERS`](crate::line::MAX_BROWSERS) send to confirm 4 Mbit/s.
const MAX_PACKETS: u32 = 60_000;
/// Requests per second for somebody's own address that get an answer. A browser makes one or two. Anybody can make them in
/// the name of somebody else, and the answers take upload.
const MAX_ANSWERS: u32 = 500;
/// Announced helpers per second that are asked whether they are there. Many announcements at once can use up what there is
/// for a tenth of a second. Then a helper has to wait for its next announcement.
const MAX_TRIALS: u32 = 100;
/// Addresses that a browser can name for itself.
const MAX_NAMED: usize = 16;
/// How often gateways tell the publisher and their browsers what they know.
const TELL: Duration = Duration::from_secs(30);

/// How long a gateway that has just started may take to learn its address. A page gives up after six seconds.
const FIND_ADDRESS: Duration = Duration::from_secs(3);

pub struct Config {
    pub track: Track,
    /// Says how many browsers are served at once.
    pub upload: Arc<Upload>,
    /// Listen only here instead of on every interface.
    pub bind: Option<Ipv4Addr>,
    /// Those that the endpoint was bound with.
    pub relays: Relays,
    /// Who knows other gateways. `None` for the publisher, to whom they announce themselves.
    pub root: Option<Candidate>,
    /// Asked to let browsers in, or `None` to leave it alone. Whoever made it closes it.
    pub router: Option<Router>,
    /// Changes what is sent, to simulate a hostile gateway.
    pub spoil: Option<fn(Bytes) -> Bytes>,
}

/// Serves the browsers that come on `connections` until the broadcast has ended and they have it.
pub async fn run(
    endpoint: &Endpoint,
    config: Config,
    cache: Arc<LiveCache>,
    mut connections: mpsc::Receiver<Connection>,
) -> anyhow::Result<()> {
    let socket =
        Arc::new(UdpSocket::bind((config.bind.unwrap_or(Ipv4Addr::UNSPECIFIED), 0)).await?);
    let (for_quic, quic) = mpsc::channel(2 * BATCH);
    let (found, mut located) = watch::channel(Located::default());
    let known_by = Instant::now() + FIND_ADDRESS;
    let mut tasks = JoinSet::new();
    let discovery = discovery::run(socket.clone(), quic, config.relays.clone(), found.clone());
    tasks.spawn(async move {
        if let Err(error) = discovery.await {
            warn!("browsers may not find a path to this gateway: {error:#}");
        }
    });
    // A socket that listens only to this computer has nothing to gain.
    let is_outside = config.bind.is_none_or(|ip| !ip.is_loopback());
    if let Some(router) = config.router.clone().filter(|_| is_outside) {
        let port = socket.local_addr()?.port();
        let port = NonZeroU16::new(port).context("a socket without a port")?;
        tasks.spawn(discovery::watch_way_out(endpoint.clone(), found.clone()));
        tasks.spawn(async move { router.keep_open(port, found).await });
    }
    let (events, mut asked) = mpsc::channel(MAX_INTRODUCTIONS);
    let mut slots = config.upload.for_browsers();
    let (has_slot, is_free) = watch::channel(*slots.borrow() > 0);
    if let Some(root) = config.root.clone() {
        let announcing = introduction::announce(
            endpoint.clone(),
            config.relays.clone(),
            root,
            config.track,
            located.clone(),
            is_free,
            events.clone(),
        );
        tasks.spawn(announcing);
    }
    let mut arrivals = cache.arrivals();
    let mut finished = cache.updates();
    let mut is_finished = false;
    let mut gateway = Browsers::new(endpoint, config, cache, socket.clone(), for_quic)?;
    let mut introductions = JoinSet::new();
    let mut introduced = VecDeque::new();
    let mut buffer = [0; 2048];
    let mut packets = Meter::new(MAX_PACKETS / 10, Duration::from_millis(100));
    loop {
        let now = Instant::now();

        gateway.keep_to(usize::from(*slots.borrow_and_update()));
        gateway.serve(now).await;
        gateway.config.upload.browsers_take(gateway.taken());
        has_slot.send_replace(gateway.has_slot());
        if is_finished && gateway.is_done() {
            return Ok(());
        }
        let may_read = packets.has_room(now);
        let due = gateway.due().min(if may_read {
            now + TELL
        } else {
            packets.renewed()
        });
        tokio::select! {
            Some(connection) = connections.recv() => {
                introduced.retain(|task: &AbortHandle| !task.is_finished());
                if introduced.len() == MAX_INTRODUCTIONS
                    && let Some(first) = introduced.pop_front()
                {
                    first.abort();
                }
                let introduction =
                    introduction::run(connection, events.clone(), located.clone(), known_by);
                introduced.push_back(introductions.spawn(introduction));
            }
            Some(_) = introductions.join_next() => {}
            Some(event) = asked.recv() => {
                // An offer that waited for the address comes at the same moment.
                if located.has_changed().unwrap_or(false) {
                    gateway.locate(*located.borrow_and_update());
                }
                gateway.handle(event, Instant::now());
            }
            received = socket.recv_from(&mut buffer), if may_read => {
                let mut received = received;
                let now = Instant::now();
                for _ in 0..BATCH {
                    // An error here is about an earlier packet, to somebody who is gone.
                    if let Ok((len, source)) = received {
                        packets.count();
                        gateway.receive(&buffer[..len], source, now);
                    }
                    received = match socket.try_recv_from(&mut buffer) {
                        Ok(packet) => Ok(packet),
                        Err(_) => break,
                    };
                }
            }
            Ok(()) = arrivals.changed(), if gateway.is_serving() => gateway.wake_all(),
            Ok(()) = slots.changed() => {}
            Ok(()) = located.changed() => gateway.locate(*located.borrow_and_update()),
            () = finished.finished(), if !is_finished => {
                is_finished = true;
                gateway.wake_all();
            }
            () = sleep_until(due) => {}
        }
    }
}

/// Counts what happens in a time span, to stop at a limit.
struct Meter {
    limit: u32,
    span: Duration,
    count: u32,
    since: Instant,
}

impl Meter {
    fn new(limit: u32, span: Duration) -> Self {
        Self {
            limit,
            span,
            count: 0,
            since: Instant::now(),
        }
    }

    fn has_room(&mut self, now: Instant) -> bool {
        if now >= self.renewed() {
            (self.since, self.count) = (now, 0);
        }
        self.count < self.limit
    }

    fn renewed(&self) -> Instant {
        self.since + self.span
    }

    fn count(&mut self) {
        self.count += 1;
    }
}

struct Browsers {
    endpoint: Endpoint,
    me: PeerId,
    config: Config,
    slots: usize,
    cache: Arc<LiveCache>,
    identity: Identity,
    socket: Arc<UdpSocket>,
    port: u16,
    for_quic: mpsc::Sender<(Vec<u8>, SocketAddr)>,
    located: Located,
    /// Where anybody can send packets.
    open: Option<SocketAddr>,
    browsers: BTreeMap<u64, Browser>,
    next: u64,
    sources: Sources,
    /// Which browser a check of ICE is for.
    users: HashMap<String, u64>,
    directory: Directory,
    /// Of whom the publisher told.
    helpers: Vec<SocketAddr>,
    offers: Meter,
    answers: Meter,
    tried: Meter,
    random: Random,
}

/// Which browser sends from an address.
#[derive(Default)]
struct Sources(HashMap<SocketAddr, u64>);

impl Sources {
    /// Returns whether the address belongs to this browser now. Anybody can pretend to send from somewhere else, but not
    /// hear the answer, so only a path that was tried both ways can take an address from another browser.
    fn claim(&mut self, source: SocketAddr, id: u64, has_path: bool) -> bool {
        let owner = self.0.entry(source).or_insert(id);
        if has_path {
            *owner = id;
        }
        *owner == id
    }

    /// Unless the address belongs to another browser by now.
    fn forget(&mut self, source: SocketAddr, id: u64) {
        if self.0.get(&source) == Some(&id) {
            self.0.remove(&source);
        }
    }
}

struct Browser {
    peer: PeerId,
    rtc: Rtc,
    /// Which addresses belong to it.
    sources: Vec<SocketAddr>,
    /// How many it named.
    named: usize,
    /// When it has to have come this far, and when it is due for something else.
    deadline: Instant,
    due: Instant,
    /// Whether it gets the stream once the channel is open, without asking for it again.
    begins: bool,
    /// Since it asked for the stream.
    serving: Option<Serving>,
    /// Packets that it may still send. It gets one more for each that it is sent.
    allowance: f32,
    counted: Instant,
}

struct Serving {
    /// The group and the frame that it wants first.
    start: (u64, u32),
    /// Nothing can be sent to it if no group is for it, or if it takes nothing in.
    in_vain: InVain,
    taken: BTreeMap<u64, u32>,
    chunks: Option<Chunks>,
    sent: u64,
    confirmed: u64,
    /// How much of that was confirmed when it last got more time.
    timely: u64,
    tell_at: Instant,
    copy: Copy,
    /// Since when something waits to be sent.
    waits_since: Option<Instant>,
}

/// Where a browser is. All that did not show it yet count as one place.
type Place = Option<IpAddr>;

enum Room {
    Free,
    /// The slot of this browser.
    Of(u64),
}

fn count(browsers: &[(u64, Place)], place: Place) -> usize {
    browsers.iter().filter(|(_, at)| *at == place).count()
}

/// The last one at the place with the most slots.
fn last_of_most(serving: &[(u64, Place)]) -> Option<(u64, Place)> {
    let most = |(id, at): &&(u64, Place)| (count(serving, *at), *id);
    serving.iter().max_by_key(most).copied()
}

/// Which of those with a slot leaves for one more at `place`. Keys are free and addresses are not, so whichever place
/// has the most gives one up, but never to have fewer than the other. People who share an address can have all slots
/// until somebody else comes.
fn gives_way(serving: &[(u64, Place)], place: Place) -> Option<u64> {
    let (last, at) = last_of_most(serving)?;
    (count(serving, at) > count(serving, place) + 1).then_some(last)
}

impl Browser {
    const ALLOWANCE: f32 = 1000.0;
    const PER_SECOND: f32 = 100.0;

    fn place(&self) -> Place {
        let remote = self.rtc.remote().filter(|addr| self.rtc.is_at(*addr));
        remote.map(|addr| addr.ip().to_canonical())
    }

    /// Whether it may send another packet, which costs time to decrypt.
    fn may_send(&mut self, now: Instant) -> bool {
        let earned = (now - self.counted).as_secs_f32() * Self::PER_SECOND;
        self.allowance = (self.allowance + earned).min(Self::ALLOWANCE);
        self.counted = now;
        let may_send = self.allowance >= 1.0;
        if may_send {
            self.allowance -= 1.0;
        }
        may_send
    }

    fn hear(
        &mut self,
        message: &[u8],
        cache: &LiveCache,
        line: &Arc<Line>,
        now: Instant,
    ) -> anyhow::Result<()> {
        match (Up::decode(message), &mut self.serving) {
            (Some(Up::Start(resume)), serving @ None) => {
                // Nobody depends on a browser, so it does not matter to others if it starts in the middle of a group.
                let newest = || (cache.updates().newest().unwrap_or(0), 0);
                let start = resume.unwrap_or_else(newest);
                *serving = Some(Serving {
                    start,
                    in_vain: InVain::new(cache.newest(), now),
                    taken: BTreeMap::new(),
                    chunks: None,
                    sent: 0,
                    confirmed: 0,
                    timely: 0,
                    tell_at: now,
                    copy: line.begin(),
                    waits_since: None,
                });
                self.deadline = now + UNCONFIRMED;
            }
            (Some(Up::Confirm(bytes)), Some(serving))
                if (serving.confirmed..=serving.sent).contains(&bytes) =>
            {
                serving.confirmed = bytes;
                // To say the same again, or nearly, is no reason to keep the slot.
                if bytes - serving.timely >= CONFIRM_EVERY || !serving.owes() {
                    serving.timely = bytes;
                    self.deadline = now + UNCONFIRMED;
                }
            }
            _ => anyhow::bail!("it broke the protocol"),
        }
        Ok(())
    }

    /// Queues as much of the stream as there is room for.
    fn feed(
        &mut self,
        cache: &LiveCache,
        spoil: Option<fn(Bytes) -> Bytes>,
        now: Instant,
    ) -> anyhow::Result<()> {
        let Some(serving) = &mut self.serving else {
            return Ok(());
        };
        let before = serving.sent;
        while self.rtc.queued() < QUEUE
            && serving.sent - serving.confirmed <= WINDOW - MAX_CHUNK as u64
        {
            let Some(chunk) = serving.chunks.as_mut().and_then(Iterator::next) else {
                let frame = cache.take(serving.start, &mut serving.taken);
                serving.chunks = frame.map(Chunks::new);
                if serving.chunks.is_none() {
                    break;
                }
                continue;
            };
            if !serving.owes() {
                self.deadline = now + UNCONFIRMED;
            }
            serving.send(
                &mut self.rtc,
                match spoil {
                    Some(spoil) => spoil(chunk),
                    None => chunk,
                },
            )?;
        }
        serving.in_vain.see(cache.newest(), now);
        if serving.sent > before {
            serving.in_vain.end(now);
        }
        Ok(())
    }

    /// Tells the line how far this copy got.
    fn report(&mut self, now: Instant) {
        let Some(serving) = &mut self.serving else {
            return;
        };
        let queued = self.rtc.queued() as u64;
        if queued == 0 {
            serving.waits_since = None;
        } else {
            serving.waits_since.get_or_insert(now);
        }
        let sent = serving.sent.saturating_sub(queued);
        serving.copy.report(serving.waits_since, sent);
    }

    /// Why it has to be left, if it has to.
    fn fails(&self, now: Instant) -> Option<&'static str> {
        let is_late = now >= self.deadline;
        match &self.serving {
            _ if self.rtc.is_lost() => Some("it does not answer"),
            None if is_late => Some("it did not get through"),
            Some(serving) if is_late && serving.owes() => Some("it does not confirm what it got"),
            _ => None,
        }
    }

    fn has_everything(&self) -> bool {
        let mut serving = self.serving.iter();
        serving.all(|serving| serving.sent == serving.confirmed)
    }
}

impl Serving {
    /// Whether the browser had enough to confirm some of it.
    fn owes(&self) -> bool {
        self.sent - self.confirmed >= CONFIRM_EVERY
    }

    fn send(&mut self, rtc: &mut Rtc, message: Bytes) -> anyhow::Result<()> {
        self.sent += message.len() as u64;
        rtc.send(message)
    }
}

impl Browsers {
    fn new(
        endpoint: &Endpoint,
        config: Config,
        cache: Arc<LiveCache>,
        socket: Arc<UdpSocket>,
        for_quic: mpsc::Sender<(Vec<u8>, SocketAddr)>,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            endpoint: endpoint.clone(),
            me: PeerId(*endpoint.id().as_bytes()),
            config,
            slots: 0,
            cache,
            identity: Identity::generate()?,
            port: socket.local_addr()?.port(),
            socket,
            for_quic,
            located: Located::default(),
            open: None,
            browsers: BTreeMap::new(),
            next: 0,
            sources: Sources::default(),
            users: HashMap::new(),
            directory: Directory::default(),
            helpers: Vec::new(),
            offers: Meter::new(MAX_OFFERS, Duration::from_secs(1)),
            answers: Meter::new(MAX_ANSWERS / 10, Duration::from_millis(100)),
            tried: Meter::new(MAX_TRIALS / 10, Duration::from_millis(100)),
            random: Random(now_us()),
        })
    }

    fn is_serving(&self) -> bool {
        self.browsers
            .values()
            .any(|browser| browser.serving.is_some())
    }

    fn is_done(&self) -> bool {
        self.browsers.values().all(Browser::has_everything)
    }

    fn wake_all(&mut self) {
        let now = Instant::now();
        for browser in self.browsers.values_mut() {
            browser.due = now;
        }
    }

    fn due(&self) -> Instant {
        let due = self.browsers.values().map(|browser| browser.due);
        due.min().unwrap_or_else(|| Instant::now() + TELL)
    }

    /// Does what is due for each browser.
    async fn serve(&mut self, now: Instant) {
        let due = self
            .browsers
            .iter()
            .filter(|(_, browser)| browser.due <= now);
        for id in due.map(|(id, _)| *id).collect::<Vec<_>>() {
            if let Err(why) = self.serve_one(id, now).await {
                self.leave(id, &why);
            }
        }
    }

    async fn serve_one(&mut self, id: u64, now: Instant) -> anyhow::Result<()> {
        let Some(browser) = self.browsers.get(&id) else {
            return Ok(());
        };
        let place = browser.place();
        // Before the handshake, which takes a few signatures.
        let room = (browser.serving.is_none()).then(|| self.room(place));
        if matches!(room, Some(None)) {
            self.config.upload.turn_browser_away();
            anyhow::bail!("no slot for it");
        }
        let room = room.flatten();
        let others = (browser.serving.as_ref())
            .is_some_and(|serving| now >= serving.tell_at)
            .then(|| Down::others(&self.directory.free(&mut self.random, browser.peer)));
        let Some(browser) = self.browsers.get_mut(&id) else {
            return Ok(());
        };
        if let Some(why) = browser.fails(now) {
            anyhow::bail!(why);
        }
        if let (Some(others), Some(serving)) = (others, &mut browser.serving) {
            serving.tell_at = now + TELL;
            if !serving.owes() {
                browser.deadline = now + UNCONFIRMED;
            }
            serving.send(&mut browser.rtc, others)?;
        }
        let line = &self.config.upload.line;
        // Messages can make room for more to send, and that makes more packets.
        loop {
            browser.feed(&self.cache, self.config.spoil, now)?;
            let progress = browser.rtc.poll(now.into_std())?;
            for message in &progress.messages {
                browser.hear(message, &self.cache, line, now)?;
            }
            let begins = browser.begins && browser.rtc.is_open();
            if begins {
                browser.begins = false;
                browser.hear(&Up::Start(None).encode(), &self.cache, line, now)?;
            }
            for (to, packet) in &progress.packets {
                browser.allowance += 1.0;
                // Whatever cannot be sent now is lost, like any other packet.
                let _ = self.socket.send_to(packet, to).await;
            }
            if progress.messages.is_empty() && progress.packets.is_empty() && !begins {
                break;
            }
        }
        // Only now, since what it just said may have made room.
        let is_in_vain =
            (browser.serving.as_ref()).is_some_and(|serving| serving.in_vain.is_over());
        anyhow::ensure!(!is_in_vain, "nothing can be sent to it");
        browser.report(now);
        let (rtc, sources) = (&browser.rtc, &mut self.sources);
        for old in (browser.sources).extract_if(.., |old| !rtc.sources().contains(old)) {
            sources.forget(old, id);
        }
        for source in rtc.sources() {
            if !browser.sources.contains(source) && sources.claim(*source, id, rtc.is_at(*source)) {
                browser.sources.push(*source);
            }
        }
        // A timer that is overdue waits for a moment, so that none can keep this busy.
        let soon = now + Duration::from_millis(1);
        browser.due = Instant::from(browser.rtc.due()).max(soon);
        if browser.deadline > now {
            browser.due = browser.due.min(browser.deadline);
        }
        if let Some(room) = room.filter(|_| browser.serving.is_some()) {
            info!("serving browser {:?} at {place:?}", browser.peer);
            if let Room::Of(last) = room {
                self.leave(last, &anyhow::anyhow!("its address has the most slots"));
            }
        }
        Ok(())
    }

    fn leave(&mut self, id: u64, why: &anyhow::Error) {
        if let Some(browser) = self.browsers.remove(&id) {
            info!("browser {:?} is gone: {why:#}", browser.peer);
            self.users.remove(&browser.rtc.description().user);
            for source in browser.sources {
                self.sources.forget(source, id);
            }
        }
    }

    fn taken(&self) -> usize {
        let browsers = self.browsers.values();
        browsers.filter(|browser| browser.serving.is_some()).count()
    }

    /// Lets browsers go until there are only so many.
    fn keep_to(&mut self, slots: usize) {
        self.slots = slots;
        while self.taken() > slots
            && let Some((last, _)) = last_of_most(&self.places(true))
        {
            self.leave(last, &anyhow::anyhow!("there is no upload left for it"));
        }
    }

    /// Of the browsers that have a slot, or of those that do not.
    fn places(&self, is_serving: bool) -> Vec<(u64, Place)> {
        let browsers = self.browsers.iter();
        browsers
            .filter(|(_, browser)| browser.serving.is_some() == is_serving)
            .map(|(id, browser)| (*id, browser.place()))
            .collect()
    }

    /// What slot a browser at `place` would get.
    fn room(&self, place: Place) -> Option<Room> {
        if self.taken() < self.slots {
            return Some(Room::Free);
        }
        gives_way(&self.places(true), place).map(Room::Of)
    }

    /// Whether a slot is free. Somebody else is better while this node looks for the stream itself.
    fn has_slot(&self) -> bool {
        self.taken() < self.slots && !self.cache.is_stalled()
    }

    /// Takes a packet to the browser it is from.
    fn receive(&mut self, packet: &[u8], source: SocketAddr, now: Instant) {
        const QUIC: u8 = 0x40;

        let first = packet.first().copied().unwrap_or_default();
        // No browser sends any on a direct path. A path of one can seem to begin where these come from, which anybody can pretend.
        if first & QUIC != 0 {
            let _ = self.for_quic.try_send((packet.to_vec(), source));
            return;
        }
        let id = if first < 4 {
            if self.open.is_some()
                && let Some(answer) = stun::answer(packet, source)
            {
                if self.answers.has_room(now) {
                    self.answers.count();
                    let _ = self.socket.try_send_to(&answer, source);
                }
                return;
            }
            if let Some(transaction) = stun::answered(packet)
                && self.directory.prove(source, transaction, now)
            {
                return;
            }
            self.asked_by(packet)
        } else {
            self.sources.0.get(&source).copied()
        };
        let Some((id, browser)) = id.and_then(|id| Some((id, self.browsers.get_mut(&id)?))) else {
            return;
        };
        if browser.may_send(now) {
            browser.due = now;
            if let Err(why) = browser.rtc.receive(packet, source, now.into_std()) {
                self.leave(id, &why);
            }
        }
    }

    /// Which browser a check of ICE belongs to.
    fn asked_by(&self, packet: &[u8]) -> Option<u64> {
        let message = StunMessage::parse(packet).ok()?;
        if message.is_binding_request() {
            let (user, _) = message.split_username()?;
            return self.users.get(user).copied();
        }
        let mut browsers = self.browsers.iter();
        browsers
            .find(|(_, browser)| browser.rtc.accepts(&message))
            .map(|(id, _)| *id)
    }

    fn locate(&mut self, located: Located) {
        let open = located.open();
        if open != self.open {
            match open {
                Some(addr) => info!("browsers can reach you from anywhere, at {addr}"),
                None => info!("only browsers in some networks can reach you now"),
            }
        }
        (self.located, self.open) = (located, open);
    }

    fn handle(&mut self, event: Event, now: Instant) {
        let Asked { peer, ask, reply } = match event {
            Event::Asked(asked) => asked,
            Event::Told { others, helpers } => {
                for gateway in others {
                    self.learn(gateway, Source::Publisher, true, None, now);
                }
                self.helpers = helpers;
                return;
            }
            Event::Announced { ask, peer, source } => {
                let source = source.map_or(Source::Relayed, Source::at);
                if let Ask::Announce {
                    track,
                    has_slot,
                    relay,
                    helper,
                } = ask
                    && track == self.config.track
                {
                    let helper = helper.and_then(|addr| self.try_helper(addr, now));
                    self.learn(Gateway { peer, relay }, source, has_slot, helper, now);
                }
                return;
            }
        };
        let answer = match ask {
            Ask::Hello(track) | Ask::Announce { track, .. } if track != self.config.track => {
                Some(Reply::UnknownTrack)
            }
            Ask::Hello(_) => {
                let may_open = self.may_open(peer);
                if !may_open {
                    self.config.upload.turn_browser_away();
                }
                let may_come = may_open && !self.cache.is_stalled();
                Some(self.welcome(peer, None, may_come, now))
            }
            Ask::Announce { .. } => Some(self.welcome(peer, self.open, self.has_slot(), now)),
            Ask::Offer(offer, begins) => Some(match self.open(peer, offer, begins, now) {
                Ok(answer) => Reply::Answer(answer),
                Err(why) => {
                    debug!("turned browser {peer:?} away: {why:#}");
                    self.welcome(peer, None, false, now)
                }
            }),
            Ask::Addr(addr) => {
                let mut browsers = self.browsers.values_mut();
                if let Some(browser) = browsers.find(|browser| browser.peer == peer)
                    && browser.named < MAX_NAMED
                {
                    browser.named += 1;
                    browser.due = now;
                    if let Err(why) = browser.rtc.add_remote(addr) {
                        debug!("cannot use an address of browser {peer:?}: {why:#}");
                    }
                }
                None
            }
        };
        // Nobody is listening if the browser has left.
        let _ = reply.send(answer);
    }

    fn learn(
        &mut self,
        gateway: Gateway,
        source: Source,
        has_slot: bool,
        helper: Option<Helper>,
        now: Instant,
    ) {
        if gateway.peer != self.me {
            let known = Known {
                gateway,
                source,
                has_slot,
                helper,
            };
            self.directory.learn(known, now);
        }
    }

    /// What to make of a helper that a gateway announced. Browsers send packets to helpers, so a stranger must not name
    /// anybody who does not answer such packets, or a device in the network of whoever watches.
    fn try_helper(&mut self, addr: SocketAddr, now: Instant) -> Option<Helper> {
        // As the socket names those that packets come from.
        let addr = SocketAddr::new(addr.ip().to_canonical(), addr.port());
        if !is_public(addr.ip()) {
            return None;
        }
        let mut trial = None;
        if self.tried.has_room(now) {
            self.tried.count();
            let random = SecretKey::generate().to_bytes();
            let transaction = std::array::from_fn(|index| random[index]);
            // If this gets lost, the next announcement brings another one.
            let sent = self.socket.try_send_to(&stun::request(transaction), addr);
            trial = sent.is_ok().then_some((transaction, now));
        }
        Some(Helper {
            addr,
            trial,
            proven_until: None,
        })
    }

    /// Names this gateway as a helper only to other gateways. A browser that asks an address for its own takes nothing
    /// else from there: Chromium drops the rest.
    fn welcome(
        &mut self,
        to: PeerId,
        own: Option<SocketAddr>,
        has_slot: bool,
        now: Instant,
    ) -> Reply {
        let mut helpers = self.directory.helpers(&mut self.random, to, now);
        helpers.extend_from_slice(&self.helpers);
        helpers.retain(|helper| Some(*helper) != self.open);
        helpers.splice(..0, own);
        helpers.truncate(MAX_HELPERS);
        Reply::Welcome {
            has_slot,
            clock_us: now_us(),
            helpers,
            others: self.directory.free(&mut self.random, to),
        }
    }

    /// Whether there is a slot for it, as far as one can tell before it is known where it is. If it is back, its old
    /// one is free for it.
    fn may_open(&self, peer: PeerId) -> bool {
        let mut browsers = self.browsers.values();
        self.room(None).is_some()
            || browsers.any(|browser| browser.peer == peer && browser.serving.is_some())
    }

    /// Prepares a connection to a browser and says how it finds this gateway.
    fn open(
        &mut self,
        peer: PeerId,
        offer: Description,
        begins: bool,
        now: Instant,
    ) -> anyhow::Result<Description> {
        if !self.may_open(peer) {
            // Another one was quicker.
            self.config.upload.turn_browser_away();
            anyhow::bail!("no slot");
        }
        anyhow::ensure!(self.offers.has_room(now), "too many in a second");
        self.offers.count();
        let named = offer.addrs.len();
        let addrs = self.addrs();
        // Where packets arrive makes no difference here, but ICE wants to know.
        let local = *addrs.last().context("no address yet")?;
        let random = SecretKey::generate().to_bytes();
        let rtc = Rtc::new(
            End::Gateway,
            &self.identity,
            offer,
            local,
            random,
            self.config.upload.bitrate,
            now.into_std(),
        )?;
        let description = Description {
            addrs,
            ..rtc.description().clone()
        };
        // Nobody has to leave before this, since the offer could have been of no use.
        let mut browsers = self.browsers.iter();
        if let Some((&old, _)) = browsers.find(|(_, browser)| browser.peer == peer) {
            self.leave(old, &anyhow::anyhow!("it came back"));
        }
        let opening = self.places(false);
        if opening.len() >= MAX_OPENING {
            let most = |(id, at): &&(u64, Place)| (count(&opening, *at), Reverse(*id));
            if let Some((first, _)) = opening.iter().max_by_key(most) {
                self.leave(*first, &anyhow::anyhow!("too many look for a path"));
            }
        }
        self.next += 1;
        self.users.insert(description.user.clone(), self.next);
        let browser = Browser {
            peer,
            rtc,
            sources: Vec::new(),
            named,
            deadline: now + OPENING,
            due: now,
            begins,
            serving: None,
            allowance: Browser::ALLOWANCE,
            counted: now,
        };
        self.browsers.insert(self.next, browser);
        Ok(description)
    }

    /// Where browsers can reach this gateway: what its router opened, its public address, and those in its own network.
    fn addrs(&self) -> Vec<SocketAddr> {
        let addr = self.endpoint.addr();
        let own = addr.ip_addrs().map(|addr| addr.ip().to_canonical());
        let own = own.filter(|ip| ip.is_ipv4() && !ip.is_loopback() && is_own(*ip));
        let own = own.map(|ip| SocketAddr::new(ip, self.port));
        let outside = [self.located.forwarded, self.located.public];
        let mut addrs: Vec<SocketAddr> = outside.into_iter().flatten().chain(own).collect();
        addrs.dedup();
        addrs.truncate(MAX_CANDIDATES);
        addrs
    }
}

/// Whether an address can belong to somebody on the internet. Only IPv4, like the socket. Those for tests of networks,
/// 198.18.0.0/15, count as well: the simulator has no others.
fn is_public(ip: IpAddr) -> bool {
    let IpAddr::V4(ip) = ip.to_canonical() else {
        return false;
    };
    let [first, second, third, _] = ip.octets();
    let is_shared = first == 100 && second & 0xc0 == 64;
    let is_local = ip.is_private() || ip.is_loopback() || ip.is_link_local() || is_shared;
    let is_special = [first, second, third] == [192, 0, 0] || ip.is_documentation();
    // From 224 on they are for groups or reserved.
    !is_local && !is_special && (1..224).contains(&first)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn devices_in_somebodys_network_are_not_public() {
        let is_public = |ip: &str| is_public(ip.parse().expect("an address"));
        let local = "10.0.0.1 172.16.0.1 192.168.1.1 169.254.1.1 100.64.0.1 100.127.0.1 127.0.0.1 0.0.0.1 ::1 \
                     192.0.0.1 192.0.2.1 198.51.100.1 203.0.113.1 224.0.0.1 240.0.0.1 255.255.255.255 ::ffff:10.0.0.1";
        for ip in local.split(' ') {
            assert!(!is_public(ip), "{ip}");
        }
        for ip in [
            "100.128.0.1",
            "100.63.0.1",
            "172.32.0.1",
            "192.0.1.1",
            "223.0.0.1",
        ] {
            assert!(is_public(ip), "{ip}");
        }
    }

    #[test]
    fn nobody_takes_the_address_of_another_browser() {
        let source = ([192, 0, 2, 1], 9).into();
        let (liar, honest) = (1, 2);
        let mut sources = Sources::default();
        assert!(sources.claim(source, liar, false));
        assert!(!sources.claim(source, honest, false));
        assert!(sources.claim(source, honest, true));
        assert!(!sources.claim(source, liar, false));
        sources.forget(source, liar);
        assert_eq!(sources.0.get(&source), Some(&honest));
    }
}
