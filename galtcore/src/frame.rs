// SPDX-License-Identifier: AGPL-3.0-only

use bytes::Bytes;
use ed25519_dalek::{Signature, Signer, VerifyingKey};

use crate::id::{ChannelKey, Track};
use crate::receive::Violation;
use crate::wire::Reader;

/// Largest payload of one frame.
pub const MAX_PAYLOAD: u32 = 1024 * 1024;
/// Most frames in one group.
pub const MAX_FRAMES_PER_GROUP: u32 = 1024;
/// Frames in one part of a group. Each part travels on a stream of its own, so a frame is given up for its own age or
/// that of a frame at most this many places before it.
pub const PART_FRAMES: u32 = 5;
/// Encoded frame header: number, timestamp, flags, payload length, payload hash, signature.
pub const FRAME_HEADER_LEN: usize = 4 + 8 + 1 + 4 + 32 + 64;

const LABEL: &[u8; 18] = b"galtland frame v1\0";
const SIGNED_LEN: usize = LABEL.len() + 32 + 8 + 1 + 8 + 4 + 8 + 1 + 4 + 32;

/// Signed marks on a frame. They let a viewer tell a finished group or broadcast from a peer that stopped sending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Flags(u8);

impl Flags {
    pub const END_OF_BROADCAST: Self = Self(0b11);
    pub const END_OF_GROUP: Self = Self(0b01);
    pub const NONE: Self = Self(0);

    pub fn ends_group(self) -> bool {
        self.0 & 0b01 != 0
    }

    pub fn ends_broadcast(self) -> bool {
        self == Self::END_OF_BROADCAST
    }

    fn from_wire(bits: u8) -> Option<Self> {
        [Self::NONE, Self::END_OF_GROUP, Self::END_OF_BROADCAST]
            .into_iter()
            .find(|flags| flags.0 == bits)
    }
}

/// Where a frame belongs and when it was published.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position {
    pub group: u64,
    pub frame: u32,
    /// Publisher's clock, in microseconds since the Unix epoch.
    pub timestamp_us: u64,
    pub flags: Flags,
}

impl Position {
    /// Whether this is the last frame of its part. A group's last part may be shorter than the others.
    pub fn ends_part(self) -> bool {
        self.flags.ends_group() || self.frame % PART_FRAMES == PART_FRAMES - 1
    }
}

/// A frame header as claimed by a peer. Nothing in it is trusted before [`Header::verify`].
pub(crate) struct Header {
    pub(crate) position: Position,
    pub(crate) payload_len: u32,
    payload_hash: [u8; 32],
    signature: [u8; 64],
}

/// A header whose signature was checked. Only this gives access to a payload length worth allocating for.
pub struct VerifiedHeader(Header);

/// A signed frame. Exists only if this node signed it or verified both its signature and its payload.
#[derive(Clone, Debug)]
pub struct Frame {
    position: Position,
    header: Bytes,
    payload: Bytes,
}

impl Header {
    pub(crate) fn decode(group: u64, raw: &[u8; FRAME_HEADER_LEN]) -> Result<Self, Violation> {
        let mut reader = Reader::new(raw);
        let mut decode = || {
            let (frame, timestamp_us, flags) = (reader.u32()?, reader.u64()?, reader.u8()?);
            Some((
                frame,
                timestamp_us,
                flags,
                reader.u32()?,
                reader.array()?,
                reader.array()?,
            ))
        };
        let (frame, timestamp_us, flags, payload_len, payload_hash, signature) =
            decode().ok_or(Violation::Malformed)?;
        let flags = Flags::from_wire(flags).ok_or(Violation::Malformed)?;
        let position = Position {
            group,
            frame,
            timestamp_us,
            flags,
        };
        Ok(Self {
            position,
            payload_len,
            payload_hash,
            signature,
        })
    }

    fn encode(&self) -> Bytes {
        let mut out = Vec::with_capacity(FRAME_HEADER_LEN);
        out.extend_from_slice(&self.position.frame.to_be_bytes());
        out.extend_from_slice(&self.position.timestamp_us.to_be_bytes());
        out.push(self.position.flags.0);
        out.extend_from_slice(&self.payload_len.to_be_bytes());
        out.extend_from_slice(&self.payload_hash);
        out.extend_from_slice(&self.signature);
        out.into()
    }

    /// The signed message. Every field has a fixed width, so no two headers share an encoding.
    fn signed_bytes(&self, track: &Track) -> Vec<u8> {
        let mut out = Vec::with_capacity(SIGNED_LEN);
        out.extend_from_slice(LABEL);
        out.extend_from_slice(&track.channel.0);
        out.extend_from_slice(&track.broadcast.0.to_be_bytes());
        out.push(track.track);
        out.extend_from_slice(&self.position.group.to_be_bytes());
        out.extend_from_slice(&self.position.frame.to_be_bytes());
        out.extend_from_slice(&self.position.timestamp_us.to_be_bytes());
        out.push(self.position.flags.0);
        out.extend_from_slice(&self.payload_len.to_be_bytes());
        out.extend_from_slice(&self.payload_hash);
        out
    }

    pub(crate) fn verify(self, track: &Track) -> Result<VerifiedHeader, Violation> {
        let key = VerifyingKey::from_bytes(&track.channel.0).map_err(|_| Violation::Signature)?;
        key.verify_strict(
            &self.signed_bytes(track),
            &Signature::from_bytes(&self.signature),
        )
        .map_err(|_| Violation::Signature)?;
        Ok(VerifiedHeader(self))
    }
}

impl VerifiedHeader {
    pub fn payload_len(&self) -> usize {
        self.0.payload_len as usize
    }

    pub fn with_payload(self, payload: Bytes) -> Result<Frame, Violation> {
        if payload.len() != self.payload_len()
            || *blake3::hash(&payload).as_bytes() != self.0.payload_hash
        {
            return Err(Violation::Payload);
        }
        Ok(Frame {
            position: self.0.position,
            header: self.0.encode(),
            payload,
        })
    }
}

impl Frame {
    /// Signs a frame. Limits bind viewers, not this function: a publisher that breaks them is dropped.
    pub fn sign(key: &ChannelKey, track: &Track, position: Position, payload: Bytes) -> Self {
        let mut header = Header {
            position,
            payload_len: u32::try_from(payload.len()).unwrap_or(u32::MAX),
            payload_hash: *blake3::hash(&payload).as_bytes(),
            signature: [0; 64],
        };
        header.signature = key.0.sign(&header.signed_bytes(track)).to_bytes();
        Self {
            position,
            header: header.encode(),
            payload,
        }
    }

    pub fn position(&self) -> Position {
        self.position
    }

    /// The encoded header, followed on the wire by [`Frame::payload`].
    pub fn header(&self) -> &Bytes {
        &self.header
    }

    pub fn payload(&self) -> &Bytes {
        &self.payload
    }
}
