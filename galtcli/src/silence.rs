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

/// Whom the node has at the moment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Link {
    Parent,
    /// Nobody, but one who answered through a relay and could have a slot. There is no direct path to them yet.
    Relayed,
    Nobody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seen {
    /// Live frames arrive, and there is nothing in them.
    Empty,
    /// The publisher refused this node.
    Refused,
    NoPath,
    /// Nobody answered lately.
    NoAnswer,
    /// None of these, for example refusals by others, or media that is too old.
    Nothing,
}

impl Seen {
    pub fn text(self) -> &'static str {
        match self {
            Self::Empty => {
                "connected, but the publisher sends no picture or sound now. The broadcast seems to be paused. Waiting for \
                 it to go on"
            }
            Self::Refused => {
                "the publisher could not take this computer now. Still looking for somebody who can. There are more \
                 places if people who watch with galt give some of their upload, with --upload-kbit"
            }
            Self::NoPath => {
                "somebody answers through a server, but there is no direct connection to them yet, and video needs one. \
                 Still trying"
            }
            Self::NoAnswer => {
                "nobody who passes this broadcast on has answered for a while. Perhaps it is over, or this computer has \
                 no internet. Still trying"
            }
            Self::Nothing => "no live picture or sound arrives. Still trying",
        }
    }
}

/// Finds out what to say while nothing comes.
#[derive(Debug, Default)]
pub struct Silence {
    last_media: Millis,
    last_empty: Option<Millis>,
    answered: Option<Millis>,
    refused: Option<Millis>,
    /// Since the last picture or sound. Each is told once, however often they take turns.
    told: Vec<Seen>,
}

impl Silence {
    /// Live picture or sound came. Returns whether the user was told that there is none.
    pub fn end(&mut self, now: Millis) -> bool {
        self.last_media = now;
        self.last_empty = None;
        self.refused = None;
        !std::mem::take(&mut self.told).is_empty()
    }

    /// A live frame came with nothing in it, and the broadcast has not ended.
    pub fn pause(&mut self, now: Millis) {
        self.last_empty = Some(now);
        self.answered = Some(now);
    }

    /// Another node answered, perhaps the publisher with a refusal.
    pub fn answer(&mut self, now: Millis, is_refusal: bool) {
        self.answered = Some(now);
        if is_refusal {
            self.refused = Some(now);
        }
    }

    pub fn was_answered(&self) -> bool {
        self.answered.is_some()
    }

    /// Returns what the user should hear now.
    pub fn look(&mut self, now: Millis, link: Link) -> Option<Seen> {
        if now < self.last_media + LONG {
            return None;
        }
        let within = |at: Option<Millis>, span| at.is_some_and(|at| now < at + span);
        let seen = if within(self.last_empty, FLOWING) {
            Seen::Empty
        } else if link == Link::Relayed {
            Seen::NoPath
        } else if link == Link::Nobody && within(self.refused, RECENT) {
            Seen::Refused
        } else if link == Link::Nobody && !within(self.answered, RECENT) {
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
        use Link::{Nobody, Parent, Relayed};

        let mut silence = Silence::default();
        silence.answer(1_000, true);
        assert_eq!(silence.look(9_999, Nobody), None);
        assert_eq!(silence.look(10_000, Nobody), Some(Seen::Refused));
        assert_eq!(silence.look(10_050, Nobody), None);
        silence.answer(20_000, false);
        assert_eq!(silence.look(20_000, Nobody), None);
        assert_eq!(silence.look(20_050, Relayed), Some(Seen::NoPath));
        assert_eq!(silence.look(35_000, Nobody), Some(Seen::NoAnswer));
        silence.answer(36_000, true);
        assert_eq!(silence.look(36_000, Nobody), None);

        assert!(silence.end(40_000));
        assert!(!silence.end(40_040));
        silence.pause(50_000);
        assert_eq!(silence.look(50_000, Parent), None);
        assert_eq!(silence.look(50_040, Parent), Some(Seen::Empty));
        assert!(silence.end(60_000));

        // Whoever was refused and has a parent since then hears nothing of that, nor of a pause that nobody saw.
        silence.answer(69_000, true);
        assert_eq!(silence.look(70_000, Parent), Some(Seen::Nothing));
    }
}
