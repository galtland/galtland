// SPDX-License-Identifier: AGPL-3.0-only

//! What to tell somebody who waits for a broadcast. No I/O and no clock: callers pass the time.
//!
//! A node knows only what others answer, so this says what it saw and not what must be the reason.

use galtcore::swarm::Millis;

/// How long nothing has to come before it is worth a message.
const LONG: Millis = 10_000;
/// While there is no parent the publisher is asked at least this often, with time for the answer.
const RECENT: Millis = 15_000;
/// While a publisher has nothing to send, its empty frames come several times a second.
const FLOWING: Millis = 3_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seen {
    /// Frames arrive, but there is nothing in them.
    Empty,
    /// The publisher answers that it has no slot for this node.
    Refused,
    /// Somebody has a slot, and there is no direct path to them yet.
    NoPath,
    /// Nobody answered lately.
    NoAnswer,
    /// None of these, for example refusals by others.
    Nothing,
}

impl Seen {
    pub fn text(self) -> &'static str {
        match self {
            Self::Empty => {
                "connected, but no picture is being sent. The broadcast seems to be paused. Waiting for it to go on"
            }
            Self::Refused => {
                "the publisher has no place for this computer now, and nobody else was found who has one. Still looking. \
                 There are more places if people who watch with galt give some of their upload, with --upload-kbit"
            }
            Self::NoPath => {
                "somebody has a place, but there is no direct connection to them yet. The router or network here, or \
                 theirs, may not let it through. Still trying"
            }
            Self::NoAnswer => {
                "nobody who passes this broadcast on has answered for a while. Perhaps it is over, or this computer has \
                 no internet. Still trying"
            }
            Self::Nothing => {
                "nothing of the broadcast arrives. Still looking for somebody who passes it on"
            }
        }
    }
}

/// Finds out what to say while nothing comes.
#[derive(Debug, Default)]
pub struct Silence {
    last_media: Millis,
    last_frame: Option<Millis>,
    answered: Option<Millis>,
    refused: Option<Millis>,
    /// Since the last picture or sound. Each is told once, however often they take turns.
    told: Vec<Seen>,
}

impl Silence {
    /// A new frame came, perhaps with nothing in it.
    pub fn frame(&mut self, now: Millis) {
        (self.last_frame, self.answered) = (Some(now), Some(now));
    }

    /// Live picture or sound came. Returns whether the user was told that there is none.
    pub fn end(&mut self, now: Millis) -> bool {
        self.last_media = now;
        self.refused = None;
        !std::mem::take(&mut self.told).is_empty()
    }

    /// Another node answered, perhaps the publisher that it has no slot.
    pub fn answer(&mut self, now: Millis, is_refusal: bool) {
        self.answered = Some(now);
        if is_refusal {
            self.refused = Some(now);
        }
    }

    pub fn was_answered(&self) -> bool {
        self.answered.is_some()
    }

    /// Returns what the user should hear now. `is_held` is whether a node with a slot waits for a direct path.
    pub fn look(&mut self, now: Millis, is_held: bool) -> Option<Seen> {
        if now < self.last_media + LONG {
            return None;
        }
        let within = |at: Option<Millis>, span| at.is_some_and(|at| now < at + span);
        let seen = if within(self.last_frame, FLOWING) {
            Seen::Empty
        } else if is_held {
            Seen::NoPath
        } else if within(self.refused, RECENT) {
            Seen::Refused
        } else if !within(self.answered, RECENT) {
            Seen::NoAnswer
        } else {
            Seen::Nothing
        };
        // The one that says least does not come after another.
        if self.told.contains(&seen) || seen == Seen::Nothing && !self.told.is_empty() {
            return None;
        }
        self.told.push(seen);
        Some(seen)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whoever_waits_hears_what_was_seen_and_only_once() {
        let mut silence = Silence::default();
        silence.answer(1_000, true);
        assert_eq!(silence.look(9_999, false), None);
        assert_eq!(silence.look(10_000, false), Some(Seen::Refused));
        assert_eq!(silence.look(10_050, false), None);
        silence.answer(20_000, false);
        assert_eq!(silence.look(20_000, false), None);
        assert_eq!(silence.look(20_050, true), Some(Seen::NoPath));
        assert_eq!(silence.look(35_000, false), Some(Seen::NoAnswer));
        silence.answer(36_000, true);
        assert_eq!(silence.look(36_000, false), None);

        silence.frame(40_000);
        assert!(silence.end(40_000));
        assert!(!silence.end(40_040));
        silence.frame(50_000);
        assert_eq!(silence.look(50_000, false), None);
        assert_eq!(silence.look(50_040, false), Some(Seen::Empty));
        assert!(silence.end(60_000));

        // A parent that says it is there, and brings nothing, does not mean a pause.
        silence.answer(69_000, false);
        assert_eq!(silence.look(70_000, false), Some(Seen::Nothing));
    }
}
