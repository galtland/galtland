// SPDX-License-Identifier: AGPL-3.0-only

//! Shows a broadcast in the window of `mpv`, a process of its own.
//!
//! Decoders are large, and what they get comes from strangers. So `mpv` gets one pipe with checked media and nothing
//! else: no configuration, no scripts and no address to open.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use anyhow::Context;
use bytes::{BufMut, Bytes};
use galtcore::frame::{Frame, Position};
use galtcore::media::{Config, Media};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep_until};
use tracing::info;

/// Verified frames on their way to the player, back in order. It holds no more than a few seconds, however slow the
/// player is.
#[derive(Default)]
pub struct Queue {
    state: RefCell<State>,
    changed: Notify,
}

#[derive(Default)]
struct State {
    groups: BTreeMap<u64, Group>,
    bytes: usize,
    /// Group and number of the frame that is due.
    next: Option<(u64, u32)>,
    /// Whether something before that frame was left out.
    has_skipped: bool,
    is_closed: bool,
}

struct Group {
    frames: BTreeMap<u32, (Position, Bytes)>,
    /// When its first frame came.
    begun: Option<Instant>,
    /// Publisher's time of any of its frames.
    timestamp_us: u64,
}

/// A frame for the player.
struct Next {
    position: Position,
    payload: Bytes,
    /// Whether no frame is missing before it.
    follows: bool,
}

impl Queue {
    pub fn push(&self, frame: &Frame) {
        let (position, payload) = (frame.position(), frame.payload().clone());
        self.state
            .borrow_mut()
            .push(position, payload, Instant::now());
        self.changed.notify_one();
    }

    /// Nothing more will come.
    pub fn close(&self) {
        self.state.borrow_mut().is_closed = true;
        self.changed.notify_one();
    }

    /// `None` after the last frame.
    async fn next(&self) -> Option<Next> {
        loop {
            let due = match self.state.borrow_mut().take(Instant::now()) {
                Ok(next) => return Some(next),
                Err(due) => due,
            };
            if due.is_none() && self.state.borrow().is_closed {
                return None;
            }
            tokio::select! {
                () = self.changed.notified() => {}
                () = async { sleep_until(due.unwrap_or_else(Instant::now)).await }, if due.is_some() => {}
            }
        }
    }
}

impl State {
    /// A player that falls further behind goes on with the newest group.
    const MAX_BEHIND_US: u64 = 4_000_000;
    const MAX_BYTES: usize = 64 * 1024 * 1024;
    /// How long a missing frame may still come after the next group has begun.
    const PATIENCE: Duration = Duration::from_millis(1_500);

    fn push(&mut self, position: Position, payload: Bytes, now: Instant) {
        let at = (position.group, position.frame);
        if self.next.is_none() && position.frame == 0 {
            self.next = Some(at);
        }
        // Late, or the largest groups anyone could send.
        if self.next.is_none_or(|next| at < next) || self.bytes + payload.len() > Self::MAX_BYTES {
            return;
        }
        let group = self.groups.entry(position.group).or_insert_with(|| Group {
            frames: BTreeMap::new(),
            begun: None,
            timestamp_us: position.timestamp_us,
        });
        if position.frame == 0 {
            group.begun = Some(now);
        }
        self.bytes += payload.len();
        group.frames.insert(position.frame, (position, payload));
        let oldest_us = self
            .groups
            .first_key_value()
            .map(|(_, oldest)| oldest.timestamp_us);
        let mut begun = self.groups.iter().rev();
        let newest = begun.find(|(_, group)| group.begun.is_some());
        if let (Some(oldest_us), Some((number, newest))) = (oldest_us, newest)
            && newest.timestamp_us > oldest_us.saturating_add(Self::MAX_BEHIND_US)
        {
            self.skip_to(*number);
        }
    }

    /// The frame that is due, or else when to look again even if nothing comes.
    fn take(&mut self, now: Instant) -> Result<Next, Option<Instant>> {
        loop {
            let (number, frame) = self.next.ok_or(None)?;
            if let Some(group) = self.groups.get_mut(&number)
                && let Some((position, payload)) = group.frames.remove(&frame)
            {
                self.bytes -= payload.len();
                self.next = Some((number, frame.saturating_add(1)));
                if position.flags.ends_group() {
                    self.groups.remove(&number);
                    self.next = Some((number.saturating_add(1), 0));
                }
                return Ok(Next {
                    position,
                    payload,
                    follows: !std::mem::take(&mut self.has_skipped),
                });
            }
            let mut later = self.groups.range(number.saturating_add(1)..);
            let later = later.find_map(|(number, group)| Some((*number, group.begun?)));
            let (number, begun) = later.ok_or(None)?;
            let due = begun + Self::PATIENCE;
            if now < due && !self.is_closed {
                return Err(Some(due));
            }
            self.skip_to(number);
        }
    }

    fn skip_to(&mut self, number: u64) {
        self.groups = self.groups.split_off(&number);
        let left = self.groups.values().flat_map(|group| group.frames.values());
        self.bytes = left.map(|(_, payload)| payload.len()).sum();
        self.next = Some((number, 0));
        self.has_skipped = true;
    }
}

/// Fails with advice if there is no `mpv`.
pub async fn check() -> anyhow::Result<()> {
    let mut mpv = Command::new("mpv");
    let mpv = mpv.args(["--no-config", "--version"]).stdout(Stdio::null());
    mpv.status().await.context(
        "galt shows the picture with mpv, which could not be started. Install mpv, and try again",
    )?;
    Ok(())
}

/// Shows what is in the queue until that is closed and played, or until the user closes the window. `played` sees what
/// goes to the player.
pub async fn run(queue: &Queue, mut played: impl FnMut(Position, &Media)) -> anyhow::Result<()> {
    let mut window: Option<Window> = None;
    let mut can_decode = false;
    loop {
        let next = tokio::select! {
            next = queue.next() => next,
            status = async { window.as_mut().expect("checked below").child.wait().await }, if window.is_some() => {
                return judge(status?);
            }
        };
        let Some(next) = next else { break };
        let media = Media::decode(&next.payload)
            .context("this broadcast holds nothing that galt can play")?;
        can_decode &= next.follows;
        if let Media::Key(config, _) = &media {
            can_decode = true;
            if window
                .as_ref()
                .is_none_or(|window| window.config != *config)
            {
                window = Some(Window::open(config.clone())?);
            }
        }
        let Some(window) = window.as_mut().filter(|_| can_decode) else {
            continue;
        };
        let tag = window.tag(&media);
        let is_written = tokio::select! {
            written = window.input.write_all(&tag) => written.is_ok(),
            _ = window.child.wait() => false,
        };
        if !is_written {
            return judge(window.child.wait().await?);
        }
        if media != Media::Nothing {
            played(next.position, &media);
        }
    }
    if let Some(Window {
        mut child, input, ..
    }) = window
    {
        drop(input);
        return judge(child.wait().await?);
    }
    Ok(())
}

fn judge(status: ExitStatus) -> anyhow::Result<()> {
    anyhow::ensure!(status.success(), "mpv failed: {status}");
    Ok(())
}

/// A running player. It is killed when this is dropped.
struct Window {
    child: Child,
    input: ChildStdin,
    config: Config,
    clock: Clock,
    /// What is still to be sent before the first frame.
    head: Vec<u8>,
}

impl Window {
    fn open(config: Config) -> io::Result<Self> {
        const ARGS: &[&str] = &[
            "--no-config",
            "--load-scripts=no",
            "--osc=no",
            "--ytdl=no",
            "--input-terminal=no",
            "--quiet",
            "--msg-level=all=error",
            "--title=galt",
            "--force-window=yes",
            "--idle=no",
            "--keep-open=no",
            "--demuxer=lavf",
            "--demuxer-lavf-format=flv",
            "--demuxer-lavf-analyzeduration=1",
            // Enough to bridge small hiccups. What it does not take in waits here, where it can be skipped.
            "--cache=yes",
            "--cache-secs=2",
            "--cache-pause-initial=yes",
            "--cache-pause-wait=0.7",
            "--demuxer-max-bytes=32MiB",
            "--demuxer-max-back-bytes=0",
            // Four times 4K. A small stream can claim to be a huge picture.
            "--vd-lavc-o=max_pixels=33177600",
            "--",
            "-",
        ];

        let mut mpv = Command::new("mpv");
        let mpv = mpv.args(ARGS).stdin(Stdio::piped()).stdout(Stdio::null());
        let mut child = mpv.kill_on_drop(true).spawn()?;
        let input = child.stdin.take().expect("it is piped");
        info!("the picture is here. Close its window to stop");
        Ok(Self {
            child,
            input,
            head: head(&config),
            config,
            clock: Clock::default(),
        })
    }

    fn tag(&mut self, media: &Media) -> Vec<u8> {
        let mut out = std::mem::take(&mut self.head);
        match media {
            Media::Nothing => {}
            Media::Key(_, video) | Media::Video(video) => {
                let is_key = matches!(media, Media::Key(..));
                let [_, high, low] = u32::from(video.delay_ms).to_be_bytes()[1..] else {
                    unreachable!("three bytes are left of four")
                };
                let kind = if is_key { 0x17 } else { 0x27 };
                let time_ms = self.clock.time(video.time_ms);
                put_tag(
                    &mut out,
                    VIDEO,
                    time_ms,
                    &[kind, 1, 0, high, low],
                    &video.data,
                );
            }
            Media::Audio(audio) => {
                let time_ms = self.clock.time(audio.time_ms);
                put_tag(&mut out, AUDIO, time_ms, &[AAC, 1], &audio.data);
            }
        }
        out
    }
}

/// Keeps the player's time going when there is a hole in the broadcast's, so that it does not wait it out again.
#[derive(Default)]
struct Clock {
    /// The broadcast's time and the player's of the newest frame.
    newest: Option<(u32, u32)>,
}

impl Clock {
    fn time(&mut self, time_ms: u32) -> u32 {
        /// Audio and video may arrive in turns of about this length.
        const MAX_STEP_MS: i32 = 500;
        const NEXT_MS: u32 = 33;

        let Some((newest_ms, shown_ms)) = self.newest else {
            // Room for what belongs a little earlier.
            let begin_ms = MAX_STEP_MS.unsigned_abs();
            self.newest = Some((time_ms, begin_ms));
            return begin_ms;
        };
        let step = time_ms.wrapping_sub(newest_ms).cast_signed();
        let shown = if step.abs() <= MAX_STEP_MS {
            shown_ms.saturating_add_signed(step)
        } else {
            shown_ms.saturating_add(NEXT_MS)
        };
        if !(-MAX_STEP_MS..=0).contains(&step) {
            self.newest = Some((time_ms, shown));
        }
        shown
    }
}

const AUDIO: u8 = 8;
const VIDEO: u8 = 9;
/// AAC, and three fields that do not count for it.
const AAC: u8 = 0xaf;

/// The start of an FLV file, and what the decoders need.
fn head(config: &Config) -> Vec<u8> {
    let has_audio = u8::from(config.audio.is_some());
    let mut out = [b"FLV", &[1, 1 | has_audio << 2, 0, 0, 0, 9, 0, 0, 0, 0][..]].concat();
    put_tag(
        &mut out,
        VIDEO,
        0,
        &[0x17, 0, 0, 0, 0],
        config.video.as_bytes(),
    );
    if let Some(audio) = &config.audio {
        put_tag(&mut out, AUDIO, 0, &[AAC, 0], audio.as_bytes());
    }
    out
}

fn put_tag(out: &mut Vec<u8>, kind: u8, time_ms: u32, head: &[u8], data: &[u8]) {
    const TAG_HEADER_LEN: usize = 11;

    let len = head.len() + data.len();
    let [highest, time @ ..] = time_ms.to_be_bytes();
    out.put_u8(kind);
    out.put_uint(len as u64, 3);
    out.put_slice(&time);
    out.put_u8(highest);
    out.put_uint(0, 3);
    out.put_slice(head);
    out.put_slice(data);
    out.put_u32((TAG_HEADER_LEN + len) as u32);
}

#[cfg(test)]
mod tests {
    use galtcore::frame::Flags;

    use super::*;

    const LAST: u32 = 9;

    /// Groups of ten frames, one second long.
    fn push(state: &mut State, group: u64, frame: u32, len: usize, now: Instant) {
        let flags = if frame == LAST {
            Flags::END_OF_GROUP
        } else {
            Flags::NONE
        };
        let position = Position {
            group,
            frame,
            timestamp_us: group * 1_000_000 + u64::from(frame) * 100_000,
            flags,
        };
        state.push(position, vec![0; len].into(), now);
    }

    fn taken(state: &mut State, now: Instant) -> Vec<(u64, u32, bool)> {
        let frames = std::iter::from_fn(|| state.take(now).ok());
        frames
            .map(|next| (next.position.group, next.position.frame, next.follows))
            .collect()
    }

    #[test]
    fn frames_come_out_in_order_and_a_hole_is_skipped_after_a_while() {
        let (mut state, now) = (State::default(), Instant::now());
        for (group, frame) in [(5, 0), (6, 0), (5, 1), (5, 3)] {
            push(&mut state, group, frame, 1, now);
        }
        assert_eq!(taken(&mut state, now), [(5, 0, true), (5, 1, true)]);
        let due = state
            .take(now)
            .err()
            .flatten()
            .expect("there is a later group");
        push(&mut state, 5, 2, 1, now);
        assert_eq!(taken(&mut state, now), [(5, 2, true), (5, 3, true)]);
        assert!(taken(&mut state, due - Duration::from_millis(1)).is_empty());
        assert_eq!(taken(&mut state, due), [(6, 0, false)]);
        push(&mut state, 5, 4, 1, now);
        push(&mut state, 6, 1, 1, now);
        assert_eq!(taken(&mut state, now), [(6, 1, true)]);
        assert_eq!(state.bytes, 0);
    }

    #[test]
    fn a_player_that_takes_nothing_gets_the_newest_group_and_no_more_memory() {
        const LARGE: usize = 1024 * 1024;

        let (mut state, now) = (State::default(), Instant::now());
        for group in 0..60 {
            for frame in 0..=LAST {
                push(&mut state, group, frame, 1, now);
            }
        }
        assert!(state.groups.len() <= 5, "{}", state.groups.len());
        let groups: Vec<u64> = taken(&mut state, now).iter().map(|next| next.0).collect();
        assert!(groups[0] >= 55 && groups.ends_with(&[59]), "{groups:?}");

        let mut state = State::default();
        for frame in 0..1000 {
            push(&mut state, 0, 1000 - frame, LARGE, now);
            push(&mut state, 1, frame, LARGE, now);
        }
        assert!(state.bytes <= State::MAX_BYTES);
    }

    #[test]
    fn the_players_clock_leaves_out_pauses() {
        let mut clock = Clock::default();
        let times = [1000, 1033, 1020, 9000, 9010, 9033, 40, 80];
        let shown = times.map(|time_ms| clock.time(time_ms));
        assert_eq!(shown, [500, 533, 520, 566, 576, 599, 632, 672]);
    }
}
