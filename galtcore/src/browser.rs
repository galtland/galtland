// SPDX-License-Identifier: AGPL-3.0-only

//! What a browser and a gateway say to each other, and what a browser checks.
//!
//! A gateway is a node that serves browsers. They meet over a connection through a relay, which carries [`Ask`]s and
//! [`Reply`]s, each a two-byte length followed by the body. The stream follows on a WebRTC data channel, as messages of
//! at most [`MAX_CHUNK`] bytes that arrive in order: [`Down`] to the browser and [`Up`] to the gateway.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;

use bytes::{Bytes, BytesMut};
use data_encoding::BASE64URL_NOPAD;

use crate::frame::{FRAME_HEADER_LEN, Frame, MAX_PAYLOAD, VerifiedHeader};
use crate::id::{BroadcastId, ChannelId, PeerId, RelayId, Track};
use crate::link::InvalidLink;
use crate::receive::{GROUP_WINDOW, PartReader, Violation};
use crate::wire::{Reader, encode_addrs, encode_relay};

pub const ALPN: &[u8] = b"galtland/browser/2";
/// Longest message on the data channel. Every browser takes this much.
pub const MAX_CHUNK: usize = 16 * 1024;
/// How much a gateway sends before the browser confirms any of it. A page that cannot keep up would otherwise pile it up
/// in memory. Larger than any frame.
pub const WINDOW: u64 = 2 * MAX_PAYLOAD as u64;
/// How much a browser takes in before it confirms it. It confirms the end of the broadcast at once.
pub const CONFIRM_EVERY: u64 = WINDOW / 16;
/// Most gateways named in one message or link.
pub const MAX_GATEWAYS: usize = 8;
/// Most helpers named in one message.
pub const MAX_HELPERS: usize = 3;
/// Most addresses of either side.
pub const MAX_CANDIDATES: usize = 8;

/// Where to ask for a gateway. Without IP addresses, of which a browser could make no use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Gateway {
    pub peer: PeerId,
    pub relay: Option<RelayId>,
}

/// What a browser needs to watch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebLink {
    pub channel: ChannelId,
    pub broadcast: BroadcastId,
    pub gateways: Vec<Gateway>,
}

/// One end of a WebRTC connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description {
    pub user: String,
    pub password: String,
    /// SHA-256 of the certificate.
    pub fingerprint: [u8; 32],
    pub addrs: Vec<SocketAddr>,
}

/// What a browser asks a gateway, or one gateway another.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ask {
    Hello(Track),
    /// With `true`, the gateway sends the stream from where it sees fit as soon as the channel is open. Otherwise the
    /// browser says then where to start.
    Offer(Description, bool),
    /// Another address of the browser, found after the offer.
    Addr(SocketAddr),
    /// The sender is a gateway for this broadcast. If it has a public address, browsers can learn theirs from it.
    Announce {
        track: Track,
        has_slot: bool,
        relay: Option<RelayId>,
        helper: Option<SocketAddr>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    Welcome {
        has_slot: bool,
        /// The sender's clock.
        clock_us: u64,
        /// Who tells a browser its own address. They answer STUN.
        helpers: Vec<SocketAddr>,
        others: Vec<Gateway>,
    },
    Answer(Description),
    UnknownTrack,
}

/// What a browser sends on the data channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Up {
    /// Send the stream from this frame on, or from where the gateway sees fit.
    Start(Option<(u64, u32)>),
    /// How many bytes of messages the browser has taken in so far.
    Confirm(u64),
}

/// What a gateway sends on the data channel. The rest of a payload that does not fit follows as [`Down::More`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Down<'a> {
    Frame {
        group: u64,
        header: &'a [u8; FRAME_HEADER_LEN],
        payload: &'a [u8],
    },
    More(&'a [u8]),
    /// Gateways to turn to if this one fails.
    Others(Vec<Gateway>),
}

fn encode_track(out: &mut Vec<u8>, track: &Track) {
    out.extend_from_slice(&track.channel.0);
    out.extend_from_slice(&track.broadcast.0.to_be_bytes());
    out.push(track.track);
}

fn encode_gateways(out: &mut Vec<u8>, gateways: &[Gateway]) {
    let gateways = &gateways[..gateways.len().min(MAX_GATEWAYS)];
    out.push(gateways.len() as u8);
    for gateway in gateways {
        out.extend_from_slice(&gateway.peer.0);
        encode_relay(out, gateway.relay);
    }
}

fn encode_text(out: &mut Vec<u8>, text: &str) {
    out.push(text.len() as u8);
    out.extend_from_slice(text.as_bytes());
}

impl Reader<'_> {
    fn track(&mut self) -> Option<Track> {
        Some(Track {
            channel: ChannelId(self.array()?),
            broadcast: BroadcastId(self.u64()?),
            track: self.u8()?,
        })
    }

    fn gateways(&mut self) -> Option<Vec<Gateway>> {
        let count = usize::from(self.u8()?);
        let gateway = |_| {
            Some(Gateway {
                peer: PeerId(self.array()?),
                relay: self.relay()?,
            })
        };
        (count <= MAX_GATEWAYS)
            .then(|| (0..count).map(gateway).collect())
            .flatten()
    }

    /// A user name or password of ICE. Only its characters, because the text becomes a part of a session description,
    /// where anything else could pass for more lines of it.
    fn ice_text(&mut self, shortest: usize) -> Option<String> {
        /// The standard allows more, and nobody uses it.
        const LONGEST: usize = 64;

        let len = usize::from(self.u8()?);
        if !(shortest..=LONGEST).contains(&len) {
            return None;
        }
        let bytes = (0..len).map(|_| self.u8()).collect::<Option<Vec<u8>>>()?;
        let is_plain = |byte: &u8| byte.is_ascii_alphanumeric() || b"+/".contains(byte);
        bytes
            .iter()
            .all(is_plain)
            .then(|| String::from_utf8(bytes).ok())
            .flatten()
    }

    fn description(&mut self) -> Option<Description> {
        Some(Description {
            user: self.ice_text(4)?,
            password: self.ice_text(22)?,
            fingerprint: self.array()?,
            addrs: self.usable_addrs(MAX_CANDIDATES)?,
        })
    }

    /// Addresses that a packet can be sent to.
    fn usable_addrs(&mut self, max: usize) -> Option<Vec<SocketAddr>> {
        let addrs = self.addrs()?;
        let is_usable = |addr: &SocketAddr| {
            let ip = addr.ip().to_canonical();
            addr.port() != 0 && !ip.is_unspecified() && !ip.is_loopback() && !ip.is_multicast()
        };
        (addrs.len() <= max && addrs.iter().all(is_usable)).then_some(addrs)
    }
}

impl Description {
    fn encode(&self, out: &mut Vec<u8>) {
        encode_text(out, &self.user);
        encode_text(out, &self.password);
        out.extend_from_slice(&self.fingerprint);
        encode_addrs(out, &self.addrs, MAX_CANDIDATES);
    }
}

impl Ask {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Hello(track) => {
                out.push(1);
                encode_track(&mut out, track);
            }
            Self::Offer(description, begins) => {
                out.push(2);
                out.push((*begins).into());
                description.encode(&mut out);
            }
            Self::Addr(addr) => {
                out.push(3);
                encode_addrs(&mut out, &[*addr], 1);
            }
            Self::Announce {
                track,
                has_slot,
                relay,
                helper,
            } => {
                out.push(4);
                encode_track(&mut out, track);
                out.push((*has_slot).into());
                encode_relay(&mut out, *relay);
                encode_addrs(&mut out, helper.as_slice(), 1);
            }
        }
        out
    }

    pub fn decode(body: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(body);
        let ask = match reader.u8()? {
            1 => Self::Hello(reader.track()?),
            2 => {
                let begins = reader.bool()?;
                Self::Offer(reader.description()?, begins)
            }
            3 => Self::Addr(*reader.usable_addrs(1)?.first()?),
            4 => Self::Announce {
                track: reader.track()?,
                has_slot: reader.bool()?,
                relay: reader.relay()?,
                helper: reader.usable_addrs(1)?.first().copied(),
            },
            _ => return None,
        };
        reader.finish(ask)
    }
}

impl Reply {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Welcome {
                has_slot,
                clock_us,
                helpers,
                others,
            } => {
                out.extend_from_slice(&[1, (*has_slot).into()]);
                out.extend_from_slice(&clock_us.to_be_bytes());
                encode_addrs(&mut out, helpers, MAX_HELPERS);
                encode_gateways(&mut out, others);
            }
            Self::Answer(description) => {
                out.push(2);
                description.encode(&mut out);
            }
            Self::UnknownTrack => out.push(3),
        }
        out
    }

    pub fn decode(body: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(body);
        let reply = match reader.u8()? {
            1 => Self::Welcome {
                has_slot: reader.bool()?,
                clock_us: reader.u64()?,
                helpers: reader.usable_addrs(MAX_HELPERS)?,
                others: reader.gateways()?,
            },
            2 => Self::Answer(reader.description()?),
            3 => Self::UnknownTrack,
            _ => return None,
        };
        reader.finish(reply)
    }
}

impl Up {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Start(resume) => {
                let (group, frame) = resume.unwrap_or_default();
                out.extend_from_slice(&[1, resume.is_some().into()]);
                out.extend_from_slice(&group.to_be_bytes());
                out.extend_from_slice(&frame.to_be_bytes());
            }
            Self::Confirm(bytes) => {
                out.push(2);
                out.extend_from_slice(&bytes.to_be_bytes());
            }
        }
        out
    }

    pub fn decode(body: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(body);
        let up = match reader.u8()? {
            1 => match (reader.bool()?, reader.u64()?, reader.u32()?) {
                (false, 0, 0) => Self::Start(None),
                (true, group, frame) => Self::Start(Some((group, frame))),
                _ => return None,
            },
            2 => Self::Confirm(reader.u64()?),
            _ => return None,
        };
        reader.finish(up)
    }
}

impl<'a> Down<'a> {
    pub fn decode(message: &'a [u8]) -> Option<Self> {
        if message.len() > MAX_CHUNK {
            return None;
        }
        let mut reader = Reader::new(message);
        match reader.u8()? {
            1 => Some(Self::Frame {
                group: reader.u64()?,
                header: reader.array_ref()?,
                payload: reader.rest(),
            }),
            2 => Some(Self::More(reader.rest())),
            3 => {
                let others = reader.gateways()?;
                reader.finish(Self::Others(others))
            }
            _ => None,
        }
    }

    pub fn others(gateways: &[Gateway]) -> Bytes {
        let mut out = vec![3];
        encode_gateways(&mut out, gateways);
        out.into()
    }
}

/// The messages that carry a frame, one after the other.
pub struct Chunks {
    group: u64,
    frame: Frame,
    /// How much of the payload is sent. `None` before the first message.
    sent: Option<usize>,
}

impl Chunks {
    pub fn new(frame: Frame) -> Self {
        Self {
            group: frame.position().group,
            frame,
            sent: None,
        }
    }
}

impl Iterator for Chunks {
    type Item = Bytes;

    fn next(&mut self) -> Option<Bytes> {
        let payload = self.frame.payload();
        let mut out = BytesMut::new();
        let from = match self.sent {
            Some(sent) if sent == payload.len() => return None,
            Some(sent) => {
                out.extend_from_slice(&[2]);
                sent
            }
            None => {
                out.extend_from_slice(&[1]);
                out.extend_from_slice(&self.group.to_be_bytes());
                out.extend_from_slice(self.frame.header());
                0
            }
        };
        let to = payload.len().min(from + MAX_CHUNK - out.len());
        out.extend_from_slice(&payload[from..to]);
        self.sent = Some(to);
        Some(out.freeze())
    }
}

/// Checks what one gateway sends. Every error ends the connection. Most also bar the gateway: see [`Violation`].
///
/// Frames of a group come in order. Groups may take turns, since a gateway can have the start of one before the end of
/// the last.
pub struct Receiver {
    track: Track,
    start: Option<(u64, u32)>,
    groups: BTreeMap<u64, Group>,
    /// Groups up to this one are over.
    over: Option<u64>,
    arriving: Option<Arriving>,
}

struct Group {
    part: PartReader,
    next: u32,
    rest: Rest,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rest {
    Expected,
    /// The publisher's clock and this one disagree. An honest gateway does not know, and sends the rest as well.
    Ignored,
    /// The last frame came.
    Ended,
}

enum Arriving {
    Payload(VerifiedHeader, BytesMut),
    /// The payload of a frame that is not wanted, of which this much can still come.
    Ignored(usize),
}

/// What a message from a gateway brought.
#[derive(Clone, Debug)]
pub enum Received {
    Frame(Frame),
    Others(Vec<Gateway>),
    /// More has to come first.
    Nothing,
}

/// How many groups from the future a receiver bears with.
const MAX_IGNORED: usize = 2 * GROUP_WINDOW as usize;

impl Receiver {
    /// `start` is what the gateway was asked to begin with.
    pub fn new(track: Track, start: Option<(u64, u32)>) -> Self {
        Self {
            track,
            start,
            groups: BTreeMap::new(),
            over: None,
            arriving: None,
        }
    }

    pub fn receive(&mut self, message: &[u8], now_us: u64) -> Result<Received, Violation> {
        match Down::decode(message).ok_or(Violation::Malformed)? {
            Down::Others(others) => Ok(Received::Others(others)),
            Down::Frame {
                group,
                header,
                payload,
            } => {
                if matches!(self.arriving, Some(Arriving::Payload(..))) {
                    return Err(Violation::Truncated);
                }
                self.arriving = Some(self.begin(group, header, now_us)?);
                self.take(payload)
            }
            Down::More(payload) if !payload.is_empty() => self.take(payload),
            Down::More(_) => Err(Violation::Malformed),
        }
    }

    /// Checks a header before there is any room for its payload.
    fn begin(
        &mut self,
        number: u64,
        header: &[u8; FRAME_HEADER_LEN],
        now_us: u64,
    ) -> Result<Arriving, Violation> {
        let is_past = self.over.is_some_and(|over| number <= over)
            || self.start.is_some_and(|(start, _)| number < start);
        if is_past {
            return Err(Violation::Repeated);
        }
        let first = self.start.filter(|(start, _)| *start == number);
        let first = first.map_or(0, |(_, frame)| frame);
        let track = self.track;
        let group = self.groups.entry(number).or_insert_with(|| Group {
            part: PartReader::new(track, number, first),
            next: first,
            rest: Rest::Expected,
        });
        match group.rest {
            Rest::Expected => {}
            Rest::Ignored => return Ok(Arriving::Ignored(MAX_PAYLOAD as usize)),
            Rest::Ended => return Err(Violation::Position),
        }
        if group.part.ended() {
            group.part = PartReader::new(track, number, group.next);
        }
        let verified = match group.part.accept_header(header, now_us) {
            Err(violation) if violation.is_publishers() => {
                group.rest = Rest::Ignored;
                // These do not move the window, and a publisher can sign any number of them.
                let groups = self.groups.values();
                if groups.filter(|group| group.rest == Rest::Ignored).count() > MAX_IGNORED {
                    return Err(violation);
                }
                return Ok(Arriving::Ignored(MAX_PAYLOAD as usize));
            }
            verified => verified?,
        };
        group.next += 1;
        // Only now is the group's number signed for.
        self.over = self.over.max(number.checked_sub(GROUP_WINDOW));
        if let Some(over) = self.over {
            self.groups.retain(|number, _| *number > over);
        }
        let payload = BytesMut::with_capacity(verified.payload_len());
        Ok(Arriving::Payload(verified, payload))
    }

    fn take(&mut self, bytes: &[u8]) -> Result<Received, Violation> {
        match self.arriving.take() {
            None => Err(Violation::Position),
            Some(Arriving::Ignored(left)) => {
                let left = left.checked_sub(bytes.len()).ok_or(Violation::Oversized)?;
                self.arriving = Some(Arriving::Ignored(left));
                Ok(Received::Nothing)
            }
            Some(Arriving::Payload(header, mut payload)) => {
                if bytes.len() > header.payload_len() - payload.len() {
                    return Err(Violation::Oversized);
                }
                payload.extend_from_slice(bytes);
                if payload.len() < header.payload_len() {
                    self.arriving = Some(Arriving::Payload(header, payload));
                    return Ok(Received::Nothing);
                }
                let frame = header.with_payload(payload.freeze())?;
                let position = frame.position();
                if position.flags.ends_group()
                    && let Some(group) = self.groups.get_mut(&position.group)
                {
                    group.rest = Rest::Ended;
                }
                Ok(Received::Frame(frame))
            }
        }
    }
}

impl WebLink {
    const VERSION: u8 = 1;

    fn decode(body: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(body);
        if reader.u8()? != Self::VERSION {
            return None;
        }
        let link = Self {
            channel: ChannelId(reader.array()?),
            broadcast: BroadcastId(reader.u64()?),
            gateways: reader.gateways()?,
        };
        // Without a gateway there is nobody to ask.
        let link = reader.finish(link)?;
        (!link.gateways.is_empty()).then_some(link)
    }
}

impl fmt::Display for WebLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut body = vec![Self::VERSION];
        body.extend_from_slice(&self.channel.0);
        body.extend_from_slice(&self.broadcast.0.to_be_bytes());
        encode_gateways(&mut body, &self.gateways);
        f.write_str(&BASE64URL_NOPAD.encode(&body))
    }
}

impl FromStr for WebLink {
    type Err = InvalidLink;

    fn from_str(link: &str) -> Result<Self, InvalidLink> {
        let body = BASE64URL_NOPAD.decode(link.as_bytes()).ok();
        body.and_then(|body| Self::decode(&body)).ok_or(InvalidLink)
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use super::*;
    use crate::frame::{Flags, Position};
    use crate::id::ChannelKey;
    use crate::wire::MAX_CONTROL_LEN;

    const NOW: u64 = 1_800_000_000_000_000;

    fn key() -> ChannelKey {
        ChannelKey::from_bytes(&[1; 32])
    }

    fn track() -> Track {
        Track {
            channel: key().id(),
            broadcast: BroadcastId(5),
            track: 0,
        }
    }

    /// Frames of 40 kB, three to a group.
    fn frame(group: u64, frame: u32, timestamp_us: u64) -> Frame {
        let flags = if frame == 2 {
            Flags::END_OF_GROUP
        } else {
            Flags::NONE
        };
        let position = Position {
            group,
            frame,
            timestamp_us,
            flags,
        };
        Frame::sign(&key(), &track(), position, vec![frame as u8; 40_000].into())
    }

    fn messages(group: u64, number: u32) -> Vec<Bytes> {
        Chunks::new(frame(group, number, NOW)).collect()
    }

    /// What the messages bring, as group and frame numbers.
    fn receive(
        receiver: &mut Receiver,
        messages: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Result<Vec<(u64, u32)>, Violation> {
        let mut frames = Vec::new();
        for message in messages {
            if let Received::Frame(frame) = receiver.receive(message.as_ref(), NOW)? {
                frames.push((frame.position().group, frame.position().frame));
            }
        }
        Ok(frames)
    }

    fn exact<T: PartialEq + Debug>(value: &T, mut body: Vec<u8>, decode: fn(&[u8]) -> Option<T>) {
        assert!(body.len() <= MAX_CONTROL_LEN);
        assert_eq!(decode(&body).as_ref(), Some(value));
        assert!((0..body.len()).all(|len| decode(&body[..len]).is_none()));
        body.push(0);
        assert_eq!(decode(&body), None);
    }

    fn description(user: &str, addr: &str) -> Description {
        Description {
            user: user.into(),
            password: "p".repeat(32),
            fingerprint: [3; 32],
            addrs: vec![addr.parse().expect("a test address"); MAX_CANDIDATES],
        }
    }

    #[test]
    fn messages_round_trip_and_no_other_length_does() {
        let gateway = Gateway {
            peer: PeerId([2; 32]),
            relay: Some(RelayId([4; 8])),
        };
        let helper = "[2001:db8::1]:9".parse().ok();
        for ask in [
            Ask::Hello(track()),
            Ask::Offer(description("ab+/", "[2001:db8::1]:9"), true),
            Ask::Addr(([192, 0, 2, 1], 9).into()),
            Ask::Announce {
                track: track(),
                has_slot: true,
                relay: None,
                helper,
            },
        ] {
            exact(&ask, ask.encode(), Ask::decode);
        }
        for reply in [
            Reply::Welcome {
                has_slot: true,
                clock_us: NOW,
                helpers: helper.into_iter().cycle().take(MAX_HELPERS).collect(),
                others: vec![gateway; MAX_GATEWAYS],
            },
            Reply::Answer(description("abcd", "192.0.2.1:9")),
            Reply::UnknownTrack,
        ] {
            exact(&reply, reply.encode(), Reply::decode);
        }
        for up in [Up::Start(None), Up::Start(Some((7, 8))), Up::Confirm(9)] {
            exact(&up, up.encode(), Up::decode);
        }
        let link = WebLink {
            channel: track().channel,
            broadcast: track().broadcast,
            gateways: vec![gateway; 2],
        };
        let text = link.to_string();
        assert_eq!(text.parse().as_ref(), Ok(&link));
        assert!((0..text.len()).all(|len| text[..len].parse::<WebLink>().is_err()));
        let empty = WebLink {
            gateways: Vec::new(),
            ..link
        };
        assert!(empty.to_string().parse::<WebLink>().is_err());
    }

    #[test]
    fn nothing_from_a_stranger_gets_into_a_session_description_or_back_to_this_host() {
        let decode = |description: Description| Reply::decode(&Reply::Answer(description).encode());
        assert!(decode(description("abcd", "192.0.2.1:9")).is_some());
        for user in ["ab\r\n", "a b c", "abc", "ab:cd", &"a".repeat(65)] {
            assert_eq!(decode(description(user, "192.0.2.1:9")), None, "{user:?}");
        }
        for addr in [
            "127.0.0.1:9",
            "[::ffff:127.0.0.1]:9",
            "0.0.0.0:9",
            "224.0.0.1:9",
            "192.0.2.1:0",
        ] {
            assert_eq!(decode(description("abcd", addr)), None, "{addr}");
        }
    }

    #[test]
    fn frames_arrive_whole_while_groups_take_turns() {
        let mut receiver = Receiver::new(track(), Some((3, 1)));
        let order = [(3, 1), (4, 0), (3, 2), (4, 1), (4, 2), (20, 0)];
        let sent = order
            .iter()
            .flat_map(|(group, frame)| messages(*group, *frame));
        assert_eq!(receive(&mut receiver, sent), Ok(order.to_vec()));
        // The first one is too far back by now, the second was never sent and still can be.
        assert_eq!(
            receive(&mut receiver, messages(4, 2)),
            Err(Violation::Repeated)
        );
        assert_eq!(receive(&mut receiver, messages(5, 0)), Ok(vec![(5, 0)]));
        assert!(receiver.groups.len() <= GROUP_WINDOW as usize);
    }

    #[test]
    fn whatever_a_gateway_must_not_send_is_a_violation() {
        let whole = messages(3, 0);
        let altered = |message: usize, byte: usize| {
            let mut messages: Vec<Vec<u8>> = whole.iter().map(|m| m.to_vec()).collect();
            messages[message][byte] ^= 1;
            messages
        };
        let bytes = |messages: Vec<Bytes>| messages.iter().map(|m| m.to_vec()).collect();
        let again = |frames: &[(u64, u32)]| {
            let sent = frames
                .iter()
                .flat_map(|(group, frame)| messages(*group, *frame));
            bytes(sent.collect())
        };
        let mut endless: Vec<Vec<u8>> = bytes(whole.clone());
        endless.pop();
        endless.push([vec![2], vec![0; 9_000]].concat());
        let cases: [(&str, Vec<Vec<u8>>, Violation); 13] = [
            ("another group", altered(0, 8), Violation::Signature),
            ("header", altered(0, 20), Violation::Signature),
            ("payload", altered(1, 99), Violation::Payload),
            ("replay", again(&[(3, 0), (3, 0)]), Violation::Position),
            ("gap", again(&[(3, 0), (3, 2)]), Violation::Position),
            ("middle of a group", again(&[(3, 1)]), Violation::Position),
            (
                "after the end",
                again(&[(3, 0), (3, 1), (3, 2), (3, 2)]),
                Violation::Position,
            ),
            ("before the start", again(&[(1, 0)]), Violation::Repeated),
            (
                "unfinished",
                [bytes(whole[..1].to_vec()), again(&[(3, 1)])].concat(),
                Violation::Truncated,
            ),
            ("too much", endless, Violation::Oversized),
            ("nothing to continue", vec![vec![2, 0]], Violation::Position),
            (
                "long message",
                vec![vec![2; MAX_CHUNK + 1]],
                Violation::Malformed,
            ),
            ("unknown message", vec![vec![9]], Violation::Malformed),
        ];
        for (name, messages, violation) in cases {
            let mut receiver = Receiver::new(track(), Some((2, 0)));
            assert_eq!(receive(&mut receiver, messages), Err(violation), "{name}");
        }
    }

    #[test]
    fn a_frame_from_the_future_costs_its_group_and_nobody_is_blamed() {
        let mut receiver = Receiver::new(track(), None);
        let future = Chunks::new(frame(3, 0, NOW + 3_000_000));
        let sent = future.chain(messages(3, 1)).chain(messages(4, 0));
        assert_eq!(receive(&mut receiver, sent), Ok(vec![(4, 0)]));
        let old = Chunks::new(frame(5, 0, NOW - 11_000_000));
        assert_eq!(receive(&mut receiver, old), Err(Violation::Stale));

        // It bears with some of them, and others go on meanwhile.
        let mut receiver = Receiver::new(track(), None);
        let future = |group| Chunks::new(frame(group, 0, NOW + 3_000_000));
        for number in 0..MAX_IGNORED as u64 {
            assert_eq!(receive(&mut receiver, future(100 + number)), Ok(Vec::new()));
            let group = number / 3;
            let next = (group, (number % 3) as u32);
            assert_eq!(
                receive(&mut receiver, messages(next.0, next.1)),
                Ok(vec![next])
            );
        }
        assert!(receiver.groups.len() <= MAX_IGNORED + GROUP_WINDOW as usize);
        assert_eq!(receive(&mut receiver, future(99)), Err(Violation::Future));
    }
}
