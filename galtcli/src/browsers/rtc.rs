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
use galtcore::browser::{Description, MAX_CHUNK};
use is::stun::{StunMessage, StunPacket};
use is::{Candidate, IceAgent, IceAgentEvent, IceConnectionState, IceCreds, Protocol};
use rcgen::{CertificateParams, KeyPair};
use sha2::{Digest, Sha256};

/// The largest packet that is sent, without the headers of IP and UDP.
const MTU: usize = 1200;
/// What encryption adds to a packet.
const DTLS_OVERHEAD: usize = 37;
/// How many packets [`Rtc::receive`] may get before [`Rtc::poll`].
pub const BATCH: usize = 32;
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
        let options = Options {
            mtu: MTU - DTLS_OVERHEAD,
            max_message_size: MAX_CHUNK,
            max_receiver_window_buffer_size: 64 * 1024,
            // By default, each lost packet halves the rate, and 1% of loss leaves an eighth of what a stream needs. A
            // node takes a browser only if it has the upload for it, as with other children.
            cwnd_mtus_initial: 100,
            cwnd_mtus_min: 100,
            max_burst: 32,
            rto_initial: Duration::from_millis(500),
            max_retransmissions: None,
            max_init_retransmits: None,
            ..Options::default()
        };
        Ok(Self {
            end,
            ice,
            dtls,
            sctp: dcsctp::new_socket("browser", &options),
            description,
            expected: remote.fingerprint,
            local,
            remote: None,
            sources: VecDeque::new(),
            created: now,
            is_secure: false,
            is_open: false,
            dtls_due: now,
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

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use anyhow::Context;

    use super::*;

    const WAY: Duration = Duration::from_millis(50);

    /// How long two ends that are [`WAY`] apart need to open the channel if packet `lost` is lost, and how many are sent.
    fn open(lost: usize) -> anyhow::Result<(Duration, usize)> {
        let begin = Instant::now();
        let identities = [Identity::generate()?, Identity::generate()?];
        let addrs = [1, 2].map(|port| SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), port)));
        let make = |own: usize, end| {
            let mut remote = identities[1 - own].describe(&[2 - own as u8; 32]);
            remote.addrs.push(addrs[1 - own]);
            let random = [1 + own as u8; 32];
            Rtc::new(end, &identities[own], remote, addrs[own], random, begin)
        };
        let mut ends = [make(0, End::Gateway)?, make(1, End::Browser)?];
        let mut on_the_way = VecDeque::<(Instant, usize, Vec<u8>)>::new();
        let (mut now, mut sent) = (begin, 0);
        while now < begin + Duration::from_secs(10) {
            for (own, end) in ends.iter_mut().enumerate() {
                for (_, packet) in end.poll(now)?.packets {
                    if sent != lost {
                        on_the_way.push_back((now + WAY, 1 - own, packet));
                    }
                    sent += 1;
                }
            }
            if ends.iter().all(Rtc::is_open) {
                return Ok((now - begin, sent));
            }
            let due = ends.iter_mut().map(Rtc::due).min().context("two ends")?;
            now = match on_the_way.pop_front_if(|(at, ..)| *at <= due) {
                Some((at, to, packet)) => {
                    ends[to].receive(&packet, addrs[1 - to], at)?;
                    at
                }
                None => due.max(now + Duration::from_millis(1)),
            };
        }
        anyhow::bail!("it does not open")
    }

    #[test]
    fn no_lost_packet_holds_the_opening_up_for_long() -> anyhow::Result<()> {
        let (usual, sent) = open(usize::MAX)?;
        for lost in 0..sent {
            let (took, _) = open(lost)?;
            assert!(
                took < usual + Duration::from_millis(600),
                "{lost} of {sent}: {took:?}, not {usual:?}"
            );
        }
        Ok(())
    }
}
