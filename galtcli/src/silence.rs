// SPDX-License-Identifier: AGPL-3.0-only

//! What to tell somebody who waits for a broadcast. No I/O and no clock: callers pass the time.

use galtcore::swarm::Millis;

/// How long nothing has to come before it is worth a message.
const LONG: Millis = 10_000;
/// The publisher is asked at least this often while there is no parent, with time for the answer.
const RECENT: Millis = 15_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Why {
    /// The publisher answers that it has no slot.
    Full,
    /// There is a parent, but no picture or sound.
    Paused,
    /// Somebody has a slot, but can only be reached through a relay.
    NoPath,
    NoAnswer,
}

impl Why {
    pub fn text(self) -> &'static str {
        match self {
            Self::Full => {
                "everybody who passes this broadcast on is busy. Waiting for a free place. There are more if people who \
                 watch with galt give some of their upload, with --upload-kbit"
            }
            Self::Paused => {
                "connected, but there is no picture. The broadcast may be paused. Waiting for it to go on"
            }
            Self::NoPath => {
                "no direct connection to anybody who passes this broadcast on so far. The router or network here may not \
                 let it through. Still trying"
            }
            Self::NoAnswer => {
                "nobody who passes this broadcast on answers. Perhaps it is over, or this computer has no internet. Still \
                 trying"
            }
        }
    }
}

/// Finds out why nothing comes.
#[derive(Debug, Default)]
pub struct Silence {
    last_media: Millis,
    answered: Option<Millis>,
    refused: Option<Millis>,
    punching: Option<Millis>,
    /// Since the last picture or sound. Each is told once, however often they take turns.
    told: Vec<Why>,
}

impl Silence {
    /// Picture or sound came. Returns whether the user was told that there is none.
    pub fn end(&mut self, now: Millis) -> bool {
        self.last_media = now;
        !std::mem::take(&mut self.told).is_empty()
    }

    /// Another node answered, perhaps the publisher that it has no slot.
    pub fn answer(&mut self, now: Millis, is_full: bool) {
        self.answered = Some(now);
        if is_full {
            self.refused = Some(now);
        }
    }

    /// Another node has a slot, and there is no direct path to it yet.
    pub fn punching(&mut self, now: Millis) {
        self.answered = Some(now);
        self.punching = Some(now);
    }

    pub fn was_answered(&self) -> bool {
        self.answered.is_some()
    }

    /// Returns what the user should hear now.
    pub fn look(&mut self, now: Millis, has_parent: bool) -> Option<Why> {
        if now < self.last_media + LONG {
            return None;
        }
        let is_recent = |at: Option<Millis>| at.is_some_and(|at| now < at + RECENT);
        let why = if has_parent {
            Why::Paused
        } else if is_recent(self.refused) {
            Why::Full
        } else if is_recent(self.punching) {
            Why::NoPath
        } else if is_recent(self.answered) {
            // Somebody else than the publisher, who may know of a slot.
            return None;
        } else {
            Why::NoAnswer
        };
        if self.told.contains(&why) {
            return None;
        }
        self.told.push(why);
        Some(why)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whoever_waits_hears_why_and_only_once() {
        let mut silence = Silence::default();
        silence.answer(1_000, true);
        assert_eq!(silence.look(9_999, false), None);
        assert_eq!(silence.look(10_000, false), Some(Why::Full));
        assert_eq!(silence.look(10_050, false), None);
        silence.answer(20_000, false);
        assert_eq!(silence.look(20_000, false), None);
        assert_eq!(silence.look(35_000, false), Some(Why::NoAnswer));
        silence.answer(36_000, true);
        assert_eq!(silence.look(36_000, false), None);

        assert!(silence.end(40_000));
        assert!(!silence.end(40_040));
        assert_eq!(silence.look(50_000, true), None);
        assert_eq!(silence.look(50_040, true), Some(Why::Paused));
        assert!(silence.end(60_000));
        silence.punching(69_000);
        assert_eq!(silence.look(70_000, false), Some(Why::NoPath));
    }
}
