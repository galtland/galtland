// SPDX-License-Identifier: AGPL-3.0-only

//! One data channel to a browser: ICE, DTLS and SCTP put together. No I/O: callers pass packets and the time.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use data_encoding::BASE64;
use dcsctp::api::{
    DcSctpSocket, Message, Options, PpId, SendOptions, SocketEvent, SocketTime, StreamId,
};
use dimpl::{Dtls, DtlsCertificate, Output};
use galtcore::browser::{Description, MAX_CHUNK, WINDOW};
use is::stun::{StunMessage, StunPacket};
use is::{Candidate, IceAgent, IceAgentEvent, IceConnectionState, IceCreds, Protocol};
use rcgen::{CertificateParams, KeyPair};
use sha2::{Digest, Sha256};

/// The largest packet that is sent, without the headers of IP and UDP.
const MTU: usize = 1200;
/// What encryption adds to a packet.
const DTLS_OVERHEAD: usize = 37;
/// The largest packet inside the encryption.
const PACKET: usize = MTU - DTLS_OVERHEAD;
/// How many packets [`Rtc::receive`] may get before [`Rtc::poll`].
pub const BATCH: usize = 32;
/// Packets that may always be on the way to a browser. By default the window halves whenever a loss is noticed, and 1% of
/// loss leaves an eighth of what a stream needs. A node takes a browser only if it has the upload for it, as with other children.
const MIN_WINDOW: u64 = 100;
/// How soon everything on the way may count as lost, in round trips. A phone's line often holds packets back that long, and
/// repeating them all makes it worse.
const PATIENCE: u32 = 3;
/// The longest pause between repeats while nothing is confirmed, unless the first one is longer. Without a limit they get
/// twice as long each time, and a line that is back has to wait for the next.
const MAX_PAUSE: Duration = Duration::from_secs(1);
/// A round trip counts as no longer than this. Whoever answers late to look far away gets no more than that.
const FARTHEST: Duration = Duration::from_millis(500);
/// How many ways to a browser are remembered.
const MAX_PATHS: usize = 16;
/// What both sides agree on beforehand for the only channel.
const CHANNEL: StreamId = StreamId(0);
const BINARY: PpId = PpId(53);

/// The certificate that the gateway shows to browsers, which know its fingerprint.
pub struct Identity {
    certificate: DtlsCertificate,
    fingerprint: [u8; 32],
    config: Arc<dimpl::Config>,
}

impl Identity {
    pub fn generate() -> anyhow::Result<Self> {
        let key = KeyPair::generate()?;
        let certificate = CertificateParams::default().self_signed(&key)?;
        // Over two round trips of a slow path. By default a lost packet costs a whole second.
        let first_repeat = Duration::from_millis(400);
        let config = dimpl::Config::builder().mtu(MTU);
        let config = config.flight_start_rto(first_repeat).flight_retries(5);
        let config = config.max_queue_rx(2 * BATCH);
        Ok(Self {
            fingerprint: Sha256::digest(certificate.der()).into(),
            certificate: DtlsCertificate {
                certificate: certificate.der().to_vec(),
                private_key: key.serialize_der(),
            },
            config: Arc::new(config.build()?),
        })
    }

    /// What the other end has to know. `random` must be new each time and impossible to guess.
    pub fn describe(&self, random: &[u8; 32]) -> Description {
        // Lengths that BASE64 does not pad, since a description allows no other characters.
        let (user, password) = random[..30].split_at(6);
        Description {
            user: BASE64.encode(user),
            password: BASE64.encode(password),
            fingerprint: self.fingerprint,
            addrs: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum End {
    Gateway,
    Browser,
}

pub struct Rtc {
    end: End,
    ice: IceAgent,
    dtls: Dtls,
    sctp: Box<dyn DcSctpSocket>,
    description: Description,
    /// Of the browser's certificate.
    expected: [u8; 32],
    local: SocketAddr,
    /// Where the browser is, as far as its checks tell.
    remote: Option<SocketAddr>,
    /// Wherever a check came from that knew the password. With a VPN, for one, there are several, and the browser may
    /// send by another than this end does.
    sources: VecDeque<SocketAddr>,
    created: Instant,
    is_secure: bool,
    is_open: bool,
    dtls_due: Instant,
    /// Bits per second that the browser should get.
    bitrate: u32,
}

/// What came of [`Rtc::poll`].
#[derive(Default)]
pub struct Progress {
    pub messages: Vec<Bytes>,
    /// Packets to send.
    pub packets: Vec<(SocketAddr, Vec<u8>)>,
}

impl Rtc {
    /// `random` is what this end was described with. A browser comes with a WebRTC of its own, so that end is only for
    /// tests.
    pub fn new(
        end: End,
        identity: &Identity,
        remote: Description,
        local: SocketAddr,
        random: [u8; 32],
        bitrate: u32,
        now: Instant,
    ) -> anyhow::Result<Self> {
        let description = identity.describe(&random);
        let mut ice = IceAgent::new(IceCreds {
            ufrag: description.user.clone(),
            pass: description.password.clone(),
        });
        ice.set_controlling(end == End::Browser);
        ice.set_max_candidate_pairs(MAX_PATHS);
        ice.add_local_candidate(Candidate::host(local, "udp")?);
        ice.set_remote_credentials(IceCreds {
            ufrag: remote.user,
            pass: remote.password,
        });
        for addr in remote.addrs {
            ice.add_remote_candidate(Candidate::host(addr, "udp")?);
        }
        let mut dtls = Dtls::new_12(identity.config.clone(), identity.certificate.clone(), now);
        dtls.set_active(end == End::Gateway);
        Ok(Self {
            end,
            ice,
            dtls,
            sctp: channel(end, MIN_WINDOW, Duration::ZERO),
            description,
            expected: remote.fingerprint,
            local,
            remote: None,
            sources: VecDeque::new(),
            created: now,
            is_secure: false,
            is_open: false,
            dtls_due: now,
            bitrate,
        })
    }

    pub fn description(&self) -> &Description {
        &self.description
    }

    /// Tries this address of the browser as well.
    pub fn add_remote(&mut self, addr: SocketAddr) -> anyhow::Result<()> {
        self.ice.add_remote_candidate(Candidate::host(addr, "udp")?);
        Ok(())
    }

    /// Whether messages can go both ways.
    pub fn is_open(&self) -> bool {
        self.is_open
    }

    pub fn is_lost(&self) -> bool {
        self.ice.state() == IceConnectionState::Disconnected
    }

    /// Where the browser says it is, with a check that only it could make.
    pub fn remote(&self) -> Option<SocketAddr> {
        self.remote
    }

    /// Wherever the browser may send from.
    pub fn sources(&self) -> &VecDeque<SocketAddr> {
        &self.sources
    }

    /// Whether it is really there, since it heard what was sent to it.
    pub fn is_at(&self, source: SocketAddr) -> bool {
        self.ice.has_viable_remote_candidate(source)
    }

    /// Bytes that wait to be sent for the first time.
    pub fn queued(&self) -> usize {
        self.sctp.buffered_amount(CHANNEL)
    }

    /// Only once it is open. What is given before may never arrive.
    pub fn send(&mut self, message: Bytes) -> anyhow::Result<()> {
        let message = Message::new(CHANNEL, BINARY, message);
        let sent = self.sctp.send(message, &SendOptions::default());
        sent.map_err(|error| anyhow::anyhow!("could not send: {error:?}"))
    }

    pub fn receive(
        &mut self,
        packet: &[u8],
        source: SocketAddr,
        now: Instant,
    ) -> anyhow::Result<()> {
        match packet.first() {
            Some(0..=3) => {
                let Ok(message) = StunMessage::parse(packet) else {
                    return Ok(());
                };
                self.ice.handle_packet(
                    now,
                    StunPacket {
                        proto: Protocol::Udp,
                        source,
                        destination: self.local,
                        message,
                    },
                );
            }
            // Only from where ICE found the browser, since anybody can send these.
            Some(20..=63) if self.remote.is_some() && self.sources.contains(&source) => {
                self.dtls.handle_packet(packet)?
            }
            _ => {}
        }
        Ok(())
    }

    /// Does what is due, and returns what came of it. Call it after everything else.
    pub fn poll(&mut self, now: Instant) -> anyhow::Result<Progress> {
        let mut progress = Progress::default();
        self.ice.handle_timeout(now);
        while let Some(packet) = self.ice.poll_transmit() {
            let packet = (packet.destination, packet.contents.to_vec());
            progress.packets.push(packet);
        }
        while let Some(event) = self.ice.poll_event() {
            match event {
                IceAgentEvent::NominatedSend { destination, .. } => self.remote = Some(destination),
                IceAgentEvent::DiscoveredRecv { source, .. } => {
                    if self.sources.len() == MAX_PATHS {
                        self.sources.pop_front();
                    }
                    self.sources.push_back(source);
                    // Chromium takes its time to choose a path.
                    if self.end == End::Gateway {
                        self.remote.get_or_insert(source);
                    }
                }
                _ => {}
            }
        }
        // Nothing is encrypted for somebody who is not there yet.
        let Some(remote) = self.remote else {
            return Ok(progress);
        };
        self.dtls.handle_timeout(now)?;
        self.sctp
            .advance_time(SocketTime::zero() + (now - self.created));
        let mut buffer = [0; 2048];
        loop {
            match self.dtls.poll_output(&mut buffer) {
                Output::Packet(packet) => progress.packets.push((remote, packet.to_vec())),
                Output::PeerCert(certificate) => {
                    let fingerprint: [u8; 32] = Sha256::digest(certificate).into();
                    anyhow::ensure!(
                        fingerprint == self.expected,
                        "another certificate than announced"
                    );
                    self.is_secure = true;
                }
                Output::Connected => {
                    anyhow::ensure!(self.is_secure, "no certificate");
                    // Too much does little harm, and with too little there is no picture.
                    let round_trip = self.ice.nominated_pair_rtt().unwrap_or(FARTHEST);
                    let round_trip = round_trip.min(FARTHEST);
                    let window = window(self.bitrate, round_trip);
                    self.sctp = channel(self.end, window, round_trip);
                    self.sctp
                        .advance_time(SocketTime::zero() + (now - self.created));
                    // A browser does the same, but repeats a lost packet only after a second. Both at once need no repeat.
                    self.sctp.connect();
                }
                Output::ApplicationData(data) => {
                    self.sctp.handle_input(Bytes::copy_from_slice(data))
                }
                Output::CloseNotify => anyhow::bail!("closed"),
                Output::BufferTooSmall { .. } => anyhow::bail!("a packet over the limit"),
                Output::Timeout(due) => {
                    self.dtls_due = due;
                    if !self.flush()? {
                        break;
                    }
                }
                _ => {}
            }
        }
        while let Some(message) = self.sctp.get_next_message() {
            progress.messages.push(message.payload);
        }
        Ok(progress)
    }

    /// Whether a check of ICE, or the answer to one, is for this connection.
    pub fn accepts(&self, message: &StunMessage<'_>) -> bool {
        self.ice.accepts_message(message)
    }

    /// Hands the next packet of SCTP to DTLS, which has room for few. Returns whether there was one.
    fn flush(&mut self) -> anyhow::Result<bool> {
        while let Some(event) = self.sctp.poll_event() {
            match event {
                SocketEvent::SendPacket(packet) => {
                    self.dtls.send_application_data(&packet)?;
                    return Ok(true);
                }
                SocketEvent::OnConnected() => self.is_open = true,
                SocketEvent::OnClosed() => anyhow::bail!("closed"),
                SocketEvent::OnAborted(_, why) => anyhow::bail!("aborted: {why}"),
                SocketEvent::OnConnectionRestarted() => anyhow::bail!("restarted"),
                _ => {}
            }
        }
        Ok(false)
    }

    /// When [`Rtc::poll`] has to be called at the latest.
    pub fn due(&mut self) -> Instant {
        let ice = self.ice.poll_timeout();
        let far = self.created + Duration::from_secs(24 * 3600);
        let ice = ice.unwrap_or(far);
        if self.remote.is_none() {
            return ice;
        }
        let sctp = self.sctp.poll_timeout() - SocketTime::zero();
        let sctp = self.created.checked_add(sctp).unwrap_or(far);
        ice.min(self.dtls_due).min(sctp)
    }
}

/// How many packets have to be on the way for a browser to get the stream, whatever is lost.
fn window(bitrate: u32, round_trip: Duration) -> u64 {
    /// Of the stream. For headers and repeats, to catch up, and for a round trip that gets longer, as on phones.
    const PERCENT: u64 = 200;

    let bytes = u64::from(bitrate) * PERCENT / 100 * round_trip.as_millis() as u64 / 8_000;
    // More than the browser has to confirm is never on the way.
    let most = WINDOW.div_ceil(PACKET as u64);
    bytes.div_ceil(PACKET as u64).clamp(MIN_WINDOW, most)
}

/// The part that repeats what is lost. At least `window` packets may be on the way, as soon as the first ones arrived.
fn channel(end: End, window: u64, round_trip: Duration) -> Box<dyn DcSctpSocket> {
    let options = Options {
        mtu: PACKET,
        max_message_size: MAX_CHUNK,
        max_receiver_window_buffer_size: match end {
            End::Gateway => 64 * 1024,
            // As Chromium has it.
            End::Browser => 5 * 1024 * 1024,
        },
        cwnd_mtus_initial: MIN_WINDOW as usize,
        cwnd_mtus_min: window as usize,
        max_burst: 32,
        rto_initial: (PATIENCE * round_trip).max(Duration::from_millis(500)),
        rto_min: (PATIENCE * round_trip).max(Duration::from_millis(400)),
        max_timer_backoff_duration: Some(MAX_PAUSE),
        max_retransmissions: None,
        max_init_retransmits: None,
        ..Options::default()
    };
    dcsctp::new_socket("browser", &options)
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use anyhow::Context;
    use galtcore::random::Random;

    use super::*;

    const BITRATE: u32 = 4_000_000;

    /// Two ends, and what is on the way between them. No time passes but what is simulated.
    struct Route {
        ends: [Rtc; 2],
        addrs: [SocketAddr; 2],
        way: Duration,
        /// How long nothing goes to the browser from the begin of every two seconds on. It arrives afterwards.
        hold: Duration,
        on_the_way: VecDeque<(Instant, usize, Vec<u8>)>,
        begin: Instant,
        now: Instant,
        sent: usize,
    }

    impl Route {
        fn new(way: Duration) -> anyhow::Result<Self> {
            let begin = Instant::now();
            let identities = [Identity::generate()?, Identity::generate()?];
            let addrs = [1, 2].map(|port| SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), port)));
            let make = |own: usize, end| {
                let mut remote = identities[1 - own].describe(&[2 - own as u8; 32]);
                remote.addrs.push(addrs[1 - own]);
                let random = [1 + own as u8; 32];
                Rtc::new(
                    end,
                    &identities[own],
                    remote,
                    addrs[own],
                    random,
                    BITRATE,
                    begin,
                )
            };
            Ok(Self {
                ends: [make(0, End::Gateway)?, make(1, End::Browser)?],
                addrs,
                way,
                hold: Duration::ZERO,
                on_the_way: VecDeque::new(),
                begin,
                now: begin,
                sent: 0,
            })
        }

        /// Lets both do what is due. Returns the messages that the browser got.
        fn poll(&mut self, is_lost: &mut impl FnMut(usize) -> bool) -> anyhow::Result<Vec<Bytes>> {
            let mut messages = Vec::new();
            let held = self.held();
            for (own, end) in self.ends.iter_mut().enumerate() {
                let progress = end.poll(self.now)?;
                for (_, packet) in progress.packets {
                    if !is_lost(self.sent) {
                        let mut arrives = self.now + self.way;
                        if own == 0 {
                            arrives += held;
                        }
                        let later = |(at, ..): &(Instant, usize, Vec<u8>)| *at <= arrives;
                        let place = self.on_the_way.partition_point(later);
                        self.on_the_way.insert(place, (arrives, 1 - own, packet));
                    }
                    self.sent += 1;
                }
                if own == 1 {
                    messages = progress.messages;
                }
            }
            Ok(messages)
        }

        fn held(&self) -> Duration {
            let at = (self.now - self.begin).as_millis() % 2_000;
            self.hold.saturating_sub(Duration::from_millis(at as u64))
        }

        /// Goes on to the next thing that happens, `until` at the latest.
        fn wait(&mut self, until: Instant) -> anyhow::Result<()> {
            let due = self.ends.iter_mut().map(Rtc::due).min();
            let due = due.context("two ends")?.min(until);
            self.now = match self.on_the_way.pop_front_if(|(at, ..)| *at <= due) {
                Some((at, to, packet)) => {
                    self.ends[to].receive(&packet, self.addrs[1 - to], at)?;
                    at
                }
                None => due.max(self.now + Duration::from_millis(1)),
            };
            Ok(())
        }

        /// Returns how long it took to open the channel.
        fn open(&mut self, mut is_lost: impl FnMut(usize) -> bool) -> anyhow::Result<Duration> {
            let until = self.begin + Duration::from_secs(10);
            while self.now < until {
                self.poll(&mut is_lost)?;
                if self.ends.iter().all(Rtc::is_open) {
                    return Ok(self.now - self.begin);
                }
                self.wait(until)?;
            }
            anyhow::bail!("it does not open")
        }
    }

    #[test]
    fn no_lost_packet_holds_the_opening_up_for_long() -> anyhow::Result<()> {
        const WAY: Duration = Duration::from_millis(50);

        let mut route = Route::new(WAY)?;
        let (usual, sent) = (route.open(|_| false)?, route.sent);
        for lost in 0..sent {
            let took = Route::new(WAY)?.open(|packet| packet == lost)?;
            assert!(
                took < usual + Duration::from_millis(600),
                "{lost} of {sent}: {took:?}, not {usual:?}"
            );
        }
        Ok(())
    }

    /// Sends a stream to the browser for `time`. Returns how far behind it was at worst, and how far in the end.
    fn stream(
        route: &mut Route,
        time: Duration,
        mut is_lost: impl FnMut(Duration) -> bool,
    ) -> anyhow::Result<(Duration, Duration)> {
        const EVERY: Duration = Duration::from_millis(25);

        let begin = route.now;
        let size = BITRATE as usize / 8 * EVERY.as_millis() as usize / 1_000;
        let (mut made, mut arrived) = (0, 0);
        let mut waiting = VecDeque::new();
        let (mut worst, mut behind) = (Duration::ZERO, Duration::ZERO);
        while route.now < begin + time {
            while begin + EVERY * made <= route.now {
                waiting.push_back(Bytes::from(vec![0; size]));
                made += 1;
            }
            // Like the gateway, which keeps the rest for itself.
            while route.ends[0].queued() < 64 * 1024
                && let Some(message) = waiting.pop_front()
            {
                route.ends[0].send(message)?;
            }
            let elapsed = route.now - begin;
            arrived += route.poll(&mut |_| is_lost(elapsed))?.len() as u32;
            behind = route.now - (begin + EVERY * arrived).min(route.now);
            worst = worst.max(behind);
            route.wait(begin + EVERY * made)?;
        }
        Ok((worst, behind))
    }

    /// As measured between a home and a data centre on another continent: 330 ms there and back, and 1.5% lost.
    #[test]
    fn a_long_route_that_loses_some_carries_the_stream() -> anyhow::Result<()> {
        for seed in 1..=3 {
            let mut random = Random(seed);
            let mut route = Route::new(Duration::from_millis(165))?;
            route.open(|_| random.below(1_000) < 15)?;
            let is_lost = |_| random.below(1_000) < 15;
            let (behind, _) = stream(&mut route, Duration::from_secs(30), is_lost)?;
            assert!(behind < Duration::from_millis(1_500), "{seed}: {behind:?}");
        }
        Ok(())
    }

    /// A phone's line now and then carries nothing at all for a moment.
    #[test]
    fn the_stream_catches_up_after_outages() -> anyhow::Result<()> {
        for way in [25, 50, 100, 165] {
            let mut route = Route::new(Duration::from_millis(way))?;
            route.open(|_| false)?;
            let is_lost =
                |elapsed: Duration| (1_000..1_800).contains(&(elapsed.as_millis() % 5_000));
            let (behind, last) = stream(&mut route, Duration::from_secs(25), is_lost)?;
            assert!(behind < Duration::from_secs(3), "{way}: {behind:?}");
            assert!(last < Duration::from_millis(way + 50), "{way}: {last:?}");
        }
        Ok(())
    }

    /// The line of a home was dead for some seconds, and the stream stayed away for several more.
    #[test]
    fn the_stream_is_back_soon_after_the_line() -> anyhow::Result<()> {
        for way in [25, 50, 100, 165, 250] {
            for outage in 1..=8 {
                let outage = Duration::from_secs(outage);
                let way = Duration::from_millis(way);
                let mut route = Route::new(way)?;
                route.open(|_| false)?;
                let dead = Duration::from_secs(3)..Duration::from_secs(3) + outage;
                let is_lost = |elapsed: Duration| dead.contains(&elapsed);
                let time = dead.end + Duration::from_secs(30);
                let (behind, last) = stream(&mut route, time, is_lost)?;
                let pause = MAX_PAUSE.max(PATIENCE * 2 * way);
                // What it measured at the start can ask for a little more than three round trips.
                let soon = outage + pause + 2 * way + Duration::from_millis(500);
                assert!(behind < soon, "{way:?}, {outage:?}: {behind:?}");
                assert!(last < way + Duration::from_millis(50), "{way:?}: {last:?}");
            }
        }
        Ok(())
    }

    /// Sends the browser something small every now and then. Returns how many packets were repeated since the start.
    fn send_little(route: &mut Route, time: Duration, every: Duration) -> anyhow::Result<u64> {
        let (until, mut next) = (route.now + time, route.now);
        while route.now < until {
            if route.now >= next {
                // With its headers two packets. The browser confirms the second at once, and would wait after a third.
                route.ends[0].send(Bytes::from(vec![0; PACKET]))?;
                next += every;
            }
            route.poll(&mut |_| false)?;
            route.wait(until.min(next))?;
        }
        let metrics = route.ends[0].sctp.get_metrics().context("it is open")?;
        Ok(metrics.rtx_packets_count as u64)
    }

    /// The route became longer since the start, as on phones, and what is confirmed late was not lost.
    #[test]
    fn nothing_is_repeated_too_soon_on_a_route_that_got_longer() -> anyhow::Result<()> {
        const OFTEN: Duration = Duration::from_millis(50);

        let mut route = Route::new(Duration::from_millis(50))?;
        route.open(|_| false)?;
        for way in (50..=700).step_by(25) {
            route.way = Duration::from_millis(way);
            send_little(&mut route, Duration::from_secs(3), OFTEN)?;
        }
        // By now it knows that a round trip takes 1.4 seconds, which is more than the limit.
        let before = send_little(&mut route, Duration::from_secs(10), OFTEN)?;
        let after = send_little(&mut route, Duration::from_secs(20), Duration::from_secs(4))?;
        // Five messages. Without any limit, too, the first that is confirmed later than all before is repeated.
        assert!(after <= before + 1, "{}", after - before);
        Ok(())
    }

    /// It also holds everything back for a moment, and then lets it all through at once.
    #[test]
    fn the_stream_keeps_up_on_a_line_that_holds_it_back() -> anyhow::Result<()> {
        let mut route = Route::new(Duration::from_millis(195))?;
        route.open(|_| false)?;
        route.hold = Duration::from_millis(500);
        let (behind, _) = stream(&mut route, Duration::from_secs(30), |_| false)?;
        assert!(behind < Duration::from_millis(1_500), "{behind:?}");
        // Nothing was lost, so nothing has to be repeated.
        let metrics = route.ends[0].sctp.get_metrics().context("it is open")?;
        assert_eq!(metrics.rtx_packets_count, 0);
        Ok(())
    }

    /// The first packets take longer than the time after which the transport repeats them.
    #[test]
    fn the_stream_gets_going_far_away() -> anyhow::Result<()> {
        let mut route = Route::new(Duration::from_millis(250))?;
        route.open(|_| false)?;
        let (behind, last) = stream(&mut route, Duration::from_secs(15), |_| false)?;
        assert!(behind < Duration::from_millis(1_500), "{behind:?}");
        assert!(last < Duration::from_millis(300), "{last:?}");
        Ok(())
    }

    #[test]
    fn the_window_has_bounds() {
        let far = Duration::from_millis(330);
        assert_eq!(window(4_000_000, far), 284);
        assert_eq!(window(0, far), MIN_WINDOW);
        assert!(window(u32::MAX, FARTHEST) * PACKET as u64 <= WINDOW + PACKET as u64);
    }
}
