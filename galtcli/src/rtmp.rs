// SPDX-License-Identifier: AGPL-3.0-only

//! The part of RTMP that an encoder needs to send one stream to a server. No I/O: bytes go in, events come out.
//!
//! The libraries that were tried, `rml_rtmp` and `scuffle-rtmp`, both crash on a single malformed message from someone
//! who gave no key yet. Everything here has a limit: messages, chunk streams, and how deep values are nested.

use std::collections::BTreeMap;

use bytes::{Buf, Bytes, BytesMut};
use galtcore::frame::MAX_PAYLOAD;
use thiserror::Error;

/// Longest message. With what is added to it, a video frame has to fit in a frame of the broadcast.
const MAX_MESSAGE: usize = MAX_PAYLOAD as usize - 4 * 1024;
/// The same for anything but audio and video.
const MAX_COMMAND: usize = 16 * 1024;
/// Encoders use about four.
const MAX_CHUNK_STREAMS: usize = 16;
const HANDSHAKE_LEN: usize = 1536;
/// The only stream a client gets.
const STREAM: u32 = 1;

mod kind {
    pub const SET_CHUNK_SIZE: u8 = 1;
    pub const ACKNOWLEDGEMENT: u8 = 3;
    pub const WINDOW_SIZE: u8 = 5;
    pub const PEER_BANDWIDTH: u8 = 6;
    pub const AUDIO: u8 = 8;
    pub const VIDEO: u8 = 9;
    pub const COMMAND: u8 = 20;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum RtmpError {
    #[error("this is not RTMP")]
    NotRtmp,
    #[error("malformed RTMP: {0}")]
    Malformed(&'static str),
    #[error("an RTMP message is too large")]
    TooLarge,
    #[error("the client wants to play a stream, but this only takes one in")]
    Play,
}

/// What the client did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// It wants to publish with this stream key. Nothing it sends counts before [`Session::accept`].
    Publish(String),
    /// The body of an FLV video tag.
    Video {
        time_ms: u32,
        data: Bytes,
    },
    /// The body of an FLV audio tag.
    Audio {
        time_ms: u32,
        data: Bytes,
    },
    Stop,
}

/// One connection, seen from the server.
pub struct Session {
    stage: Stage,
    input: BytesMut,
    output: Vec<u8>,
    chunk_size: usize,
    /// The last header of each chunk stream, and its message so far.
    streams: BTreeMap<u32, (Header, BytesMut)>,
    received: u64,
    acknowledged: u64,
}

#[derive(PartialEq, Eq)]
enum Stage {
    Hello,
    /// The answer to our part of the handshake is still to come.
    Echo,
    Commands,
    Publishing,
}

/// What the next chunk of the same stream may leave out.
#[derive(Clone, Copy, Default)]
struct Header {
    time_ms: u32,
    delta_ms: u32,
    has_long_time: bool,
    length: usize,
    kind: u8,
}

impl Default for Session {
    fn default() -> Self {
        Self {
            stage: Stage::Hello,
            input: BytesMut::new(),
            output: Vec::new(),
            chunk_size: 128,
            streams: BTreeMap::new(),
            received: 0,
            acknowledged: 0,
        }
    }
}

impl Session {
    /// Takes in what the client sent. Call [`Session::next_event`] until there is none, before taking in more.
    pub fn receive(&mut self, bytes: &[u8]) {
        const ACKNOWLEDGE_EVERY: u64 = 1024 * 1024;

        self.input.extend_from_slice(bytes);
        self.received += bytes.len() as u64;
        if self.stage == Stage::Publishing && self.received > self.acknowledged + ACKNOWLEDGE_EVERY
        {
            self.acknowledged = self.received;
            self.send(
                kind::ACKNOWLEDGEMENT,
                0,
                &(self.received as u32).to_be_bytes(),
            );
        }
    }

    /// What is to be sent to the client.
    pub fn take_output(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.output)
    }

    pub fn next_event(&mut self) -> Result<Option<Event>, RtmpError> {
        const VERSION: u8 = 3;

        if self.stage == Stage::Hello {
            if self.input.first().is_some_and(|first| *first != VERSION) {
                return Err(RtmpError::NotRtmp);
            }
            if self.input.len() < 1 + HANDSHAKE_LEN {
                return Ok(None);
            }
            self.input.advance(1);
            let hello = self.input.split_to(HANDSHAKE_LEN);
            // Our part may hold anything. All zeros also says that this server knows no signed handshake.
            self.output.push(VERSION);
            self.output.extend_from_slice(&[0; HANDSHAKE_LEN]);
            self.output.extend_from_slice(&hello);
            self.stage = Stage::Echo;
        }
        if self.stage == Stage::Echo {
            if self.input.len() < HANDSHAKE_LEN {
                return Ok(None);
            }
            self.input.advance(HANDSHAKE_LEN);
            self.stage = Stage::Commands;
        }
        while let Some((kind, time_ms, data)) = self.next_message()? {
            let is_publishing = self.stage == Stage::Publishing;
            match kind {
                kind::SET_CHUNK_SIZE => {
                    let size = data.first_chunk().map(|size| u32::from_be_bytes(*size));
                    let size = size.ok_or(RtmpError::Malformed("chunk size"))? as usize;
                    if !(1..=MAX_MESSAGE).contains(&size) {
                        return Err(RtmpError::Malformed("chunk size"));
                    }
                    self.chunk_size = size;
                }
                kind::COMMAND => {
                    if let Some(event) = self.command(&data)? {
                        return Ok(Some(event));
                    }
                }
                kind::VIDEO if is_publishing => return Ok(Some(Event::Video { time_ms, data })),
                kind::AUDIO if is_publishing => return Ok(Some(Event::Audio { time_ms, data })),
                _ => {}
            }
        }
        Ok(None)
    }

    /// Lets the client publish.
    pub fn accept(&mut self) {
        self.stage = Stage::Publishing;
        self.status("status", "NetStream.Publish.Start", "Go ahead");
    }

    /// Tells the client that it may not. Close the connection afterwards.
    pub fn refuse(&mut self, why: &str) {
        self.status("error", "NetStream.Publish.BadName", why);
    }

    /// Reads chunks until a message is complete.
    fn next_message(&mut self) -> Result<Option<(u8, u32, Bytes)>, RtmpError> {
        loop {
            let Some((id, header, header_len)) = self.chunk_header()? else {
                return Ok(None);
            };
            let arrived = self
                .streams
                .get(&id)
                .map_or(0, |(_, message)| message.len());
            let missing = header.length - arrived;
            let len = missing.min(self.chunk_size);
            if self.input.len() < header_len + len {
                return Ok(None);
            }
            self.input.advance(header_len);
            let (known, message) = self.streams.entry(id).or_default();
            *known = header;
            message.extend_from_slice(&self.input.split_to(len));
            let message = (len == missing).then(|| message.split().freeze());
            if self.streams.len() > MAX_CHUNK_STREAMS {
                return Err(RtmpError::Malformed("too many chunk streams"));
            }
            if let Some(message) = message {
                return Ok(Some((header.kind, header.time_ms, message)));
            }
        }
    }

    /// The chunk stream and the header of the next chunk, with what it leaves out, and how many bytes it takes. `None` if
    /// it is not all there yet.
    fn chunk_header(&self) -> Result<Option<(u32, Header, usize)>, RtmpError> {
        /// A larger time follows in a field of its own.
        const LONG_TIME: u32 = 0xff_ffff;

        let mut input = &self.input[..];
        let Ok(first) = input.try_get_u8() else {
            return Ok(None);
        };
        let format = first >> 6;
        let id = match first & 0b11_1111 {
            0 => input.try_get_u8().map(|low| 64 + u32::from(low)),
            1 => input.try_get_u16_le().map(|low| 64 + u32::from(low)),
            id => Ok(id.into()),
        };
        let fields_len = [11, 7, 3, 0][usize::from(format)];
        let (Ok(id), true) = (id, input.len() >= fields_len) else {
            return Ok(None);
        };
        let (mut header, is_first) = match self.streams.get(&id) {
            Some((header, message)) => (*header, message.is_empty()),
            None if format == 0 => (Header::default(), true),
            None => return Err(RtmpError::Malformed("chunk without a header")),
        };
        if !is_first && format != 3 {
            return Err(RtmpError::Malformed("message cut short"));
        }
        let mut time = 0;
        if format <= 2 {
            time = input.get_uint(3) as u32;
            header.has_long_time = time == LONG_TIME;
        }
        if format <= 1 {
            header.length = input.get_uint(3) as usize;
            header.kind = input.get_u8();
            let max = match header.kind {
                kind::AUDIO | kind::VIDEO if self.stage == Stage::Publishing => MAX_MESSAGE,
                _ => MAX_COMMAND,
            };
            if header.length > max {
                return Err(RtmpError::TooLarge);
            }
        }
        if format == 0 {
            input.advance(4);
        }
        if header.has_long_time {
            let Ok(long) = input.try_get_u32() else {
                return Ok(None);
            };
            time = long;
        }
        match format {
            0 => (header.time_ms, header.delta_ms) = (time, time),
            1 | 2 => {
                header.delta_ms = time;
                header.time_ms = header.time_ms.wrapping_add(time);
            }
            // A new message with the header of the one before.
            _ if is_first => header.time_ms = header.time_ms.wrapping_add(header.delta_ms),
            _ => {}
        }
        Ok(Some((id, header, self.input.len() - input.len())))
    }

    fn command(&mut self, body: &[u8]) -> Result<Option<Event>, RtmpError> {
        let mut values = Values(body);
        let malformed = RtmpError::Malformed("command");
        let name = values.string().ok_or(malformed)?;
        let id = values.number().ok_or(malformed)?;
        match name {
            "connect" => {
                self.send(kind::WINDOW_SIZE, 0, &2_500_000u32.to_be_bytes());
                self.send(kind::PEER_BANDWIDTH, 0, &[0, 0x26, 0x25, 0xa0, 2]);
                // So that none of the answers has to be split.
                self.send(kind::SET_CHUNK_SIZE, 0, &(MAX_COMMAND as u32).to_be_bytes());
                let server = [("fmsVer", "FMS/3,0,1,123")];
                let status = [
                    ("level", "status"),
                    ("code", "NetConnection.Connect.Success"),
                    ("description", "Connected"),
                ];
                let answer = [
                    string("_result"),
                    number(id),
                    object(&server),
                    object(&status),
                ];
                self.send(kind::COMMAND, 0, &answer.concat());
            }
            "createStream" => {
                let answer = [
                    string("_result"),
                    number(id),
                    vec![NULL],
                    number(STREAM.into()),
                ];
                self.send(kind::COMMAND, 0, &answer.concat());
            }
            "publish" if self.stage == Stage::Commands => {
                values.skip(0).ok_or(malformed)?;
                let key = values.string().ok_or(malformed)?;
                return Ok(Some(Event::Publish(key.to_owned())));
            }
            "play" => return Err(RtmpError::Play),
            "FCUnpublish" | "deleteStream" | "closeStream" => return Ok(Some(Event::Stop)),
            _ => {}
        }
        Ok(None)
    }

    fn status(&mut self, level: &str, code: &str, description: &str) {
        let status = [
            ("level", level),
            ("code", code),
            ("description", description),
        ];
        let answer = [string("onStatus"), number(0.0), vec![NULL], object(&status)];
        self.send(kind::COMMAND, STREAM, &answer.concat());
    }

    /// Queues a message that fits in one chunk.
    fn send(&mut self, kind: u8, stream: u32, body: &[u8]) {
        let chunk_stream = if kind == kind::COMMAND { 3 } else { 2 };
        self.output.extend_from_slice(&[chunk_stream, 0, 0, 0]);
        self.output
            .extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
        self.output.push(kind);
        self.output.extend_from_slice(&stream.to_le_bytes());
        self.output.extend_from_slice(body);
    }
}

const NUMBER: u8 = 0;
const STRING: u8 = 2;
const OBJECT: u8 = 3;
const NULL: u8 = 5;
const OBJECT_END: &[u8] = &[0, 0, 9];

fn number(value: f64) -> Vec<u8> {
    [&[NUMBER], &value.to_be_bytes()[..]].concat()
}

fn string(value: &str) -> Vec<u8> {
    [&[STRING], &name(value)[..]].concat()
}

fn name(value: &str) -> Vec<u8> {
    [&(value.len() as u16).to_be_bytes(), value.as_bytes()].concat()
}

fn object(properties: &[(&str, &str)]) -> Vec<u8> {
    let properties = properties.iter();
    let properties = properties.flat_map(|(key, value)| [name(key), string(value)].concat());
    let mut out = vec![OBJECT];
    out.extend(properties);
    out.extend_from_slice(OBJECT_END);
    out
}

/// Reads the values of a command (AMF0) from the front.
struct Values<'a>(&'a [u8]);

impl<'a> Values<'a> {
    fn take(&mut self, len: usize) -> Option<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(len)?;
        self.0 = tail;
        Some(head)
    }

    fn marked(&mut self, marker: u8) -> Option<()> {
        (self.take(1)? == [marker]).then_some(())
    }

    fn number(&mut self) -> Option<f64> {
        self.marked(NUMBER)?;
        Some(f64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }

    fn string(&mut self) -> Option<&'a str> {
        self.marked(STRING)?;
        self.name()
    }

    fn name(&mut self) -> Option<&'a str> {
        let len = u16::from_be_bytes(self.take(2)?.try_into().ok()?);
        std::str::from_utf8(self.take(len.into())?).ok()
    }

    fn ends_object(&mut self) -> bool {
        let rest = self.0.strip_prefix(OBJECT_END);
        self.0 = rest.unwrap_or(self.0);
        rest.is_some()
    }

    /// Takes any value, `depth` levels down.
    fn skip(&mut self, depth: usize) -> Option<()> {
        const MAX_DEPTH: usize = 8;
        const BOOLEAN: u8 = 1;
        const UNDEFINED: u8 = 6;
        const NAMED_ARRAY: u8 = 8;
        const ARRAY: u8 = 10;
        const DATE: u8 = 11;
        const LONG_STRING: u8 = 12;

        if depth > MAX_DEPTH {
            return None;
        }
        let kind = self.take(1)?[0];
        let mut length = || Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?));
        match kind {
            NUMBER => self.take(8).map(|_| ()),
            BOOLEAN => self.take(1).map(|_| ()),
            STRING => self.name().map(|_| ()),
            DATE => self.take(10).map(|_| ()),
            LONG_STRING => {
                let len = length()? as usize;
                self.take(len).map(|_| ())
            }
            // Every value takes at least a byte, so this ends with the message, however many are announced.
            ARRAY => (0..length()?).try_for_each(|_| self.skip(depth + 1)),
            OBJECT | NAMED_ARRAY => {
                if kind == NAMED_ARRAY {
                    length()?;
                }
                while !self.ends_object() {
                    self.name()?;
                    self.skip(depth + 1)?;
                }
                Some(())
            }
            NULL | UNDEFINED => Some(()),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A chunk with a full header.
    fn chunk(id: u8, time_ms: u32, kind: u8, length: usize, data: &[u8]) -> Vec<u8> {
        let mut out = vec![id];
        out.extend_from_slice(&time_ms.min(0xff_ffff).to_be_bytes()[1..]);
        out.extend_from_slice(&(length as u32).to_be_bytes()[1..]);
        out.push(kind);
        out.extend_from_slice(&1u32.to_le_bytes());
        if time_ms >= 0xff_ffff {
            out.extend_from_slice(&time_ms.to_be_bytes());
        }
        out.extend_from_slice(data);
        out
    }

    fn message(kind: u8, body: &[u8]) -> Vec<u8> {
        chunk(3, 0, kind, body.len(), body)
    }

    fn command(parts: &[Vec<u8>]) -> Vec<u8> {
        message(kind::COMMAND, &parts.concat())
    }

    /// What an encoder sends until it may publish.
    fn setup() -> Vec<u8> {
        let app = object(&[("app", "live")]);
        let publish = [string("publish"), number(3.0), vec![NULL], string("key")];
        [
            vec![3; 1 + 2 * HANDSHAKE_LEN],
            message(kind::SET_CHUNK_SIZE, &4096u32.to_be_bytes()),
            command(&[string("connect"), number(1.0), app]),
            command(&[string("createStream"), number(2.0), vec![NULL]]),
            command(&publish),
        ]
        .concat()
    }

    /// Lets everyone publish.
    fn run(input: &[u8], piece: usize) -> Result<Vec<Event>, RtmpError> {
        let (mut session, mut events) = (Session::default(), Vec::new());
        for piece in input.chunks(piece) {
            session.receive(piece);
            while let Some(event) = session.next_event()? {
                if matches!(event, Event::Publish(_)) {
                    session.accept();
                }
                events.push(event);
            }
        }
        Ok(events)
    }

    fn after_setup(input: &[u8]) -> Result<Vec<Event>, RtmpError> {
        let events = run(&[&setup(), input].concat(), usize::MAX)?;
        assert_eq!(events[0], Event::Publish("key".into()));
        Ok(events[1..].to_vec())
    }

    #[test]
    fn audio_and_video_come_out_whole_however_they_are_cut() {
        const LATE: u32 = 0x0100_0000;
        let small = message(kind::SET_CHUNK_SIZE, &4u32.to_be_bytes());
        let input = [
            &setup()[..],
            &small,
            // A chunk of audio between two of video, which repeat the long time.
            &chunk(6, LATE, kind::VIDEO, 6, b"vide"),
            &chunk(4, 7, kind::AUDIO, 2, b"au"),
            &[0xc6],
            &LATE.to_be_bytes(),
            b"o1",
            // 33 ms later, and as much later again without a header.
            &[0x84, 0, 0, 33],
            b"b1",
            &[0xc4],
            b"b2",
        ]
        .concat();
        let audio = |time_ms, data: &'static str| Event::Audio {
            time_ms,
            data: data.into(),
        };
        let video = Event::Video {
            time_ms: LATE,
            data: "video1".into(),
        };
        let expected = [
            Event::Publish("key".into()),
            audio(7, "au"),
            video,
            audio(40, "b1"),
            audio(73, "b2"),
        ];
        for piece in [1, 5, usize::MAX] {
            assert_eq!(run(&input, piece).as_deref(), Ok(&expected[..]), "{piece}");
        }
    }

    /// Each of these brought a library down, or would fill the memory.
    #[test]
    fn hostile_messages_are_refused() {
        let malformed = RtmpError::Malformed;
        let size = |size: u32| message(kind::SET_CHUNK_SIZE, &size.to_be_bytes());
        let hello = [vec![3; 1 + 2 * HANDSHAKE_LEN], size(65536)].concat();
        // Whole values, so that nothing but their depth is wrong.
        let nested = |head: &[u8], tail: &[u8], depth| {
            let value = [head.repeat(depth), vec![NULL], tail.repeat(depth)].concat();
            let publish = [string("publish"), number(1.0), value, string("key")];
            run(&[&hello[..], &command(&publish)].concat(), 4096)
        };
        for (head, tail) in [
            (&[OBJECT, 0, 1, b'a'][..], OBJECT_END),
            (&[10, 0, 0, 0, 1], &[]),
        ] {
            assert_eq!(
                nested(head, tail, 8),
                Ok(vec![Event::Publish("key".into())])
            );
            assert_eq!(nested(head, tail, 9), Err(malformed("command")));
        }
        let endless = [&[10][..], &u32::MAX.to_be_bytes()].concat();
        let endless = command(&[string("publish"), number(1.0), endless]);
        let endless = [&hello[..], &endless].concat();
        assert_eq!(run(&endless, 4096), Err(malformed("command")));

        assert_eq!(run(b"GET / HTTP/1.1", 4096), Err(RtmpError::NotRtmp));
        assert_eq!(after_setup(&size(0)), Err(malformed("chunk size")));
        assert_eq!(after_setup(&size(1 << 30)), Err(malformed("chunk size")));
        assert_eq!(
            after_setup(&message(kind::WINDOW_SIZE, &[0; 4])),
            Ok(vec![])
        );
        assert_eq!(after_setup(&message(18, &[])), Ok(vec![]));
        assert_eq!(
            after_setup(&[0xc9]),
            Err(malformed("chunk without a header"))
        );
        let large = chunk(4, 0, kind::VIDEO, MAX_MESSAGE + 1, &[]);
        assert_eq!(after_setup(&large), Err(RtmpError::TooLarge));
        // Nobody sends so much before the key was checked.
        let early = chunk(4, 0, kind::VIDEO, MAX_COMMAND + 1, &[]);
        let early = [hello, early].concat();
        assert_eq!(run(&early, 4096), Err(RtmpError::TooLarge));
        let begun = |id| chunk(id, 0, kind::VIDEO, 5000, &[0; 4096]);
        let many: Vec<u8> = (4..40).flat_map(begun).collect();
        assert_eq!(after_setup(&many), Err(malformed("too many chunk streams")));
        let cut = [begun(4), begun(4)].concat();
        assert_eq!(after_setup(&cut), Err(malformed("message cut short")));
    }

    #[test]
    fn altered_input_never_panics() {
        let video = chunk(4, 0, kind::VIDEO, 3, b"abc");
        let input = [&setup()[..], &video, &[0xc4], b"def"].concat();
        for at in 1 + 2 * HANDSHAKE_LEN..input.len() {
            for value in 0..=u8::MAX {
                let mut altered = input.clone();
                altered[at] = value;
                let _ = run(&altered, usize::MAX);
            }
        }
    }
}
