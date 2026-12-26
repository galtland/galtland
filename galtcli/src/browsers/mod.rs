// SPDX-License-Identifier: AGPL-3.0-only

//! Serves browsers. They come through a relay, which only carries the introduction, and get the stream over WebRTC.
//!
//! One task and one UDP socket serve all of them. A browser is a stranger: everything it sends is bounded before it is
//! read, and so is what all of them together can take.

pub mod client;
mod discovery;
mod introduction;
pub mod rtc;

use std::collections::{BTreeMap, HashMap};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use galtcore::browser::{
    Ask, CONFIRM_EVERY, Chunks, Description, Down, Gateway, MAX_CANDIDATES, MAX_CHUNK,
    MAX_GATEWAYS, MAX_HELPERS, Reply, Up, WINDOW,
};
use galtcore::id::{PeerId, Track};
use galtcore::link::Candidate;
use galtcore::random::Random;
use iroh::endpoint::Connection;
use iroh::{Endpoint, SecretKey};
use is::stun::StunMessage;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until};
use tracing::{debug, info, warn};

use self::introduction::{Asked, Event, MAX_INTRODUCTIONS};
use self::rtc::{BATCH, End, Identity, Rtc};
use crate::cache::LiveCache;
use crate::net::{is_own, now_us};
use crate::relays::Relays;

/// Most browsers of one gateway, whatever its upload.
pub const MAX_BROWSERS: u8 = 32;
/// Browsers that may be looking for a path at once. They take no slot yet.
const MAX_OPENING: usize = 16;
/// How long that may take, and then until the browser says where to start.
const OPENING: Duration = Duration::from_secs(8);
/// How long a browser may leave what it got unconfirmed.
const UNCONFIRMED: Duration = Duration::from_secs(8);
/// How much waits in the queue of a connection. Frames that wait here cannot be given up any more.
const QUEUE: usize = 64 * 1024;
/// Handshakes per second, each of which takes a few signatures.
const MAX_OFFERS: u32 = 30;
/// Packets per second that this gateway reads. Ten times what [`MAX_BROWSERS`] send to confirm 4 Mbit/s.
const MAX_PACKETS: u32 = 60_000;
/// How often gateways tell the publisher and their browsers what they know.
const TELL: Duration = Duration::from_secs(30);

pub struct Config {
    pub track: Track,
    /// Browsers served at once.
    pub slots: u8,
    /// Listen only here instead of on every interface.
    pub bind: Option<Ipv4Addr>,
    /// Those that the endpoint was bound with.
    pub relays: Relays,
    /// Who knows other gateways. `None` for the publisher, to whom they announce themselves.
    pub root: Option<Candidate>,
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
    let (for_quic, quic) = mpsc::channel(16);
    let (found, mut public) = watch::channel(None);
    let mut tasks = JoinSet::new();
    let discovery = discovery::run(socket.clone(), quic, config.relays.clone(), found);
    tasks.spawn(async move {
        if let Err(error) = discovery.await {
            warn!("browsers may not find a path to this gateway: {error:#}");
        }
    });
    let (events, mut asked) = mpsc::channel(MAX_INTRODUCTIONS);
    let (has_slot, is_free) = watch::channel(config.slots > 0);
    if let Some(root) = config.root.clone() {
        let announcing = introduction::announce(
            endpoint.clone(),
            config.relays.clone(),
            root,
            config.track,
            public.clone(),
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
    let mut buffer = [0; 2048];
    let mut packets = Meter::new(MAX_PACKETS / 10, Duration::from_millis(100));
    loop {
        let now = Instant::now();

        gateway.serve(now).await;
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
                if introductions.len() < MAX_INTRODUCTIONS {
                    introductions.spawn(introduction::run(connection, events.clone()));
                }
            }
            Some(_) = introductions.join_next() => {}
            Some(event) = asked.recv() => gateway.handle(event, now),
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
            Ok(()) = public.changed() => gateway.locate(*public.borrow_and_update()),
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
    cache: Arc<LiveCache>,
    identity: Identity,
    socket: Arc<UdpSocket>,
    port: u16,
    for_quic: mpsc::Sender<(Vec<u8>, SocketAddr)>,
    /// How others see the socket.
    public: Option<SocketAddr>,
    /// Whether anybody can send packets there.
    is_open: bool,
    browsers: BTreeMap<u64, Browser>,
    next: u64,
    sources: Sources,
    /// Which browser a check of ICE is for.
    users: HashMap<String, u64>,
    /// Gateways that announced themselves here, or that the publisher told of.
    known: Vec<Known>,
    /// Of whom the publisher told.
    helpers: Vec<SocketAddr>,
    offers: Meter,
    random: Random,
}

struct Known {
    gateway: Gateway,
    /// By its own account, when it was last heard of.
    has_slot: bool,
    helper: Option<SocketAddr>,
    until: Instant,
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
    source: Option<SocketAddr>,
    /// When it has to have come this far, and when it is due for something else.
    deadline: Instant,
    due: Instant,
    /// Since it asked for the stream.
    serving: Option<Serving>,
    /// Packets that it may still send. It gets one more for each that it is sent.
    allowance: f32,
    counted: Instant,
}

struct Serving {
    start: u64,
    taken: BTreeMap<u64, u32>,
    chunks: Option<Chunks>,
    sent: u64,
    confirmed: u64,
    tell_at: Instant,
}

impl Browser {
    const ALLOWANCE: f32 = 1000.0;
    const PER_SECOND: f32 = 100.0;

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

    fn hear(&mut self, message: &[u8], cache: &LiveCache, now: Instant) -> anyhow::Result<()> {
        match (Up::decode(message), &mut self.serving) {
            (Some(Up::Start(resume)), serving @ None) => {
                // Nobody depends on a browser, so it does not matter to others if it starts in the middle of a group.
                let newest = || cache.updates().newest().unwrap_or(0);
                let start = resume.map_or_else(newest, |(group, _)| group);
                *serving = Some(Serving {
                    start,
                    taken: resume.into_iter().collect(),
                    chunks: None,
                    sent: 0,
                    confirmed: 0,
                    tell_at: now,
                });
                self.deadline = now + UNCONFIRMED;
            }
            (Some(Up::Confirm(bytes)), Some(serving))
                if (serving.confirmed..=serving.sent).contains(&bytes) =>
            {
                serving.confirmed = bytes;
                self.deadline = now + UNCONFIRMED;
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
        Ok(())
    }

    /// Whether it has to be left: it did not get through, or does not confirm what it got.
    fn is_overdue(&self, now: Instant) -> bool {
        let is_late = now >= self.deadline;
        is_late && self.serving.as_ref().is_none_or(Serving::owes) || self.rtc.is_lost()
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
            cache,
            identity: Identity::generate()?,
            port: socket.local_addr()?.port(),
            socket,
            for_quic,
            public: None,
            is_open: false,
            browsers: BTreeMap::new(),
            next: 0,
            sources: Sources::default(),
            users: HashMap::new(),
            known: Vec::new(),
            helpers: Vec::new(),
            offers: Meter::new(MAX_OFFERS, Duration::from_secs(1)),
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
        let is_full = self.taken() >= usize::from(self.config.slots);
        let Some(browser) = self.browsers.get(&id) else {
            return Ok(());
        };
        let others = (browser.serving.as_ref())
            .is_some_and(|serving| now >= serving.tell_at)
            .then(|| Down::others(&self.others(browser.peer)));
        let Some(browser) = self.browsers.get_mut(&id) else {
            return Ok(());
        };
        anyhow::ensure!(!browser.is_overdue(now), "it does not answer");
        if let (Some(others), Some(serving)) = (others, &mut browser.serving) {
            serving.tell_at = now + TELL;
            serving.send(&mut browser.rtc, others)?;
        }
        // Messages can make room for more to send, and that makes more packets.
        loop {
            browser.feed(&self.cache, self.config.spoil, now)?;
            let progress = browser.rtc.poll(now.into_std())?;
            for message in &progress.messages {
                let is_new = browser.serving.is_none();
                anyhow::ensure!(!is_new || !is_full, "there is no slot any more");
                browser.hear(message, &self.cache, now)?;
                if is_new {
                    info!("serving browser {:?} at {:?}", browser.peer, browser.source);
                }
            }
            for (to, packet) in &progress.packets {
                browser.allowance += 1.0;
                // Whatever cannot be sent now is lost, like any other packet.
                let _ = self.socket.send_to(packet, to).await;
            }
            if progress.messages.is_empty() && progress.packets.is_empty() {
                break;
            }
        }
        if let Some(source) = browser.rtc.remote()
            && browser.source != Some(source)
            && self.sources.claim(source, id, browser.rtc.has_path())
            && let Some(old) = browser.source.replace(source)
        {
            self.sources.forget(old, id);
        }
        // A timer that is overdue waits for a moment, so that none can keep this busy.
        let soon = now + Duration::from_millis(1);
        browser.due = Instant::from(browser.rtc.due()).max(soon);
        if browser.deadline > now {
            browser.due = browser.due.min(browser.deadline);
        }
        Ok(())
    }

    fn leave(&mut self, id: u64, why: &anyhow::Error) {
        if let Some(browser) = self.browsers.remove(&id) {
            info!("browser {:?} is gone: {why:#}", browser.peer);
            self.users.remove(&browser.rtc.description().user);
            if let Some(source) = browser.source {
                self.sources.forget(source, id);
            }
        }
    }

    fn taken(&self) -> usize {
        let browsers = self.browsers.values();
        browsers.filter(|browser| browser.serving.is_some()).count()
    }

    /// Whether to come here. Somebody else is better while this node looks for the stream itself.
    fn has_slot(&self) -> bool {
        self.taken() < usize::from(self.config.slots) && !self.cache.is_stalled()
    }

    /// Takes a packet to the browser it is from.
    fn receive(&mut self, packet: &[u8], source: SocketAddr, now: Instant) {
        const QUIC: u8 = 0x40;

        let is_stun = packet.first().is_some_and(|first| *first < 4);
        let id = if is_stun {
            if self.is_open
                && let Some(answer) = discovery::answer_stun(packet, source)
            {
                let _ = self.socket.try_send_to(&answer, source);
                return;
            }
            self.asked_by(packet)
        } else if let Some(id) = self.sources.0.get(&source) {
            Some(*id)
        } else {
            if packet.first().is_some_and(|first| first & QUIC != 0) {
                let _ = self.for_quic.try_send((packet.to_vec(), source));
            }
            None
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

    fn locate(&mut self, public: Option<SocketAddr>) {
        self.public = public;
        self.is_open = public.is_some_and(|addr| addr.port() == self.port && is_own(addr.ip()));
    }

    fn handle(&mut self, event: Event, now: Instant) {
        let Asked { peer, ask, reply } = match event {
            Event::Asked(asked) => asked,
            Event::Told { others, helpers } => {
                for gateway in others {
                    self.know(gateway, true, None, now);
                }
                self.helpers = helpers;
                return;
            }
        };
        let answer = match ask {
            Ask::Hello(track) | Ask::Announce { track, .. } if track != self.config.track => {
                Some(Reply::UnknownTrack)
            }
            Ask::Hello(_) => Some(self.welcome(peer, None)),
            Ask::Announce {
                has_slot,
                relay,
                helper,
                ..
            } => {
                self.know(Gateway { peer, relay }, has_slot, helper, now);
                Some(self.welcome(peer, self.public.filter(|_| self.is_open)))
            }
            Ask::Offer(offer) => Some(match self.open(peer, offer, now) {
                Ok(answer) => Reply::Answer(answer),
                Err(why) => {
                    debug!("turned browser {peer:?} away: {why:#}");
                    self.welcome(peer, None)
                }
            }),
            Ask::Addr(addr) => {
                let mut browsers = self.browsers.values_mut();
                if let Some(browser) = browsers.find(|browser| browser.peer == peer) {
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

    fn know(&mut self, gateway: Gateway, has_slot: bool, helper: Option<SocketAddr>, now: Instant) {
        /// Longer than two announcements.
        const VALID: Duration = Duration::from_secs(75);
        const MAX_KNOWN: usize = 64;

        self.known
            .retain(|known| known.gateway.peer != gateway.peer && now < known.until);
        if gateway.peer != self.me {
            self.known.push(Known {
                gateway,
                has_slot,
                helper,
                until: now + VALID,
            });
        }
        let excess = self.known.len().saturating_sub(MAX_KNOWN);
        self.known.drain(..excess);
    }

    /// Some of the other gateways that have a slot, chosen anew each time.
    fn others(&self, but: PeerId) -> Vec<Gateway> {
        let free = self.known.iter().filter(|known| known.has_slot);
        let known = free.map(|known| known.gateway);
        let mut others: Vec<Gateway> = known.filter(|gateway| gateway.peer != but).collect();
        Random(now_us()).shuffle(&mut others);
        others.truncate(MAX_GATEWAYS);
        others
    }

    /// Names this gateway as a helper only to other gateways. A browser that asks an address for its own takes nothing
    /// else from there: Chromium drops the rest.
    fn welcome(&mut self, to: PeerId, own: Option<SocketAddr>) -> Reply {
        let known = self.known.iter().filter(|known| known.gateway.peer != to);
        let known = known.filter_map(|known| known.helper);
        let mut helpers: Vec<SocketAddr> = known.chain(self.helpers.iter().copied()).collect();
        self.random.shuffle(&mut helpers);
        helpers.retain(|helper| Some(*helper) != self.public);
        helpers.splice(..0, own);
        helpers.truncate(MAX_HELPERS);
        Reply::Welcome {
            has_slot: self.has_slot(),
            clock_us: now_us(),
            helpers,
            others: self.others(to),
        }
    }

    /// Prepares a connection to a browser and says how it finds this gateway.
    fn open(
        &mut self,
        peer: PeerId,
        offer: Description,
        now: Instant,
    ) -> anyhow::Result<Description> {
        // It is back, so its old connection is dead or pointless.
        let mut old = self.browsers.iter();
        if let Some(id) = old.find(|(_, old)| old.peer == peer).map(|(id, _)| *id) {
            self.leave(id, &anyhow::anyhow!("it came back"));
        }
        let taken = self.taken();
        anyhow::ensure!(taken < usize::from(self.config.slots), "no slot");
        anyhow::ensure!(
            self.browsers.len() - taken < MAX_OPENING,
            "too many at once"
        );
        anyhow::ensure!(self.offers.has_room(now), "too many in a second");
        self.offers.count();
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
            now.into_std(),
        )?;
        let description = Description {
            addrs,
            ..rtc.description().clone()
        };
        self.next += 1;
        self.users.insert(description.user.clone(), self.next);
        let browser = Browser {
            peer,
            rtc,
            source: None,
            deadline: now + OPENING,
            due: now,
            serving: None,
            allowance: Browser::ALLOWANCE,
            counted: now,
        };
        self.browsers.insert(self.next, browser);
        Ok(description)
    }

    /// Where browsers can reach this gateway: its public address, and those in its own network.
    fn addrs(&self) -> Vec<SocketAddr> {
        let addr = self.endpoint.addr();
        let own = addr.ip_addrs().map(|addr| addr.ip().to_canonical());
        let own = own.filter(|ip| ip.is_ipv4() && !ip.is_loopback() && is_own(*ip));
        let own = own.map(|ip| SocketAddr::new(ip, self.port));
        let mut addrs: Vec<SocketAddr> = self.public.into_iter().chain(own).collect();
        addrs.dedup();
        addrs.truncate(MAX_CANDIDATES);
        addrs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
