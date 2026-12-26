// SPDX-License-Identifier: AGPL-3.0-only

//! The gateways that a gateway knows. Anybody can announce any number of them, since keys are free, and addresses are
//! not. So nobody gets more than a few places for each address.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use galtcore::browser::{Gateway, MAX_GATEWAYS};
use galtcore::id::PeerId;
use galtcore::random::Random;
use tokio::time::Instant;

/// Who said that a gateway is there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Publisher,
    /// The gateway itself, from this address.
    Address(IpAddr),
    /// The gateway itself, but only through the relay. All of these count as one.
    Relayed,
}

pub struct Known {
    pub gateway: Gateway,
    pub source: Source,
    /// By its own account, when it was last heard of.
    pub has_slot: bool,
    pub helper: Option<SocketAddr>,
}

#[derive(Default)]
pub struct Directory {
    /// Each until a certain time, in the order in which they were last heard of.
    known: Vec<(Known, Instant)>,
}

impl Directory {
    /// From one source.
    const MAX_EACH: usize = MAX_GATEWAYS;
    const MAX_KNOWN: usize = 64;

    pub fn learn(&mut self, new: Known, now: Instant) {
        /// Longer than two announcements.
        const VALID: Duration = Duration::from_secs(75);

        let peer = new.gateway.peer;
        self.known
            .retain(|(known, until)| known.gateway.peer != peer && now < *until);
        let crowded = if self.count(new.source) >= Self::MAX_EACH {
            Some(new.source)
        } else if self.known.len() >= Self::MAX_KNOWN {
            let sources = self.known.iter().map(|(known, _)| known.source);
            sources.max_by_key(|source| self.count(*source))
        } else {
            None
        };
        if let Some(crowded) = crowded {
            let mut known = self.known.iter();
            let oldest = known.position(|(known, _)| known.source == crowded);
            self.known.remove(oldest.unwrap_or(0));
        }
        self.known.push((new, now + VALID));
    }

    fn count(&self, source: Source) -> usize {
        let known = self.known.iter();
        known.filter(|(known, _)| known.source == source).count()
    }

    /// Those that pass a test, chosen anew each time. Every source gets its turn before any gets another.
    fn pick(&self, random: &mut Random, test: impl Fn(&Known) -> bool) -> Vec<&Known> {
        let mut picked: Vec<&Known> = self.known.iter().map(|(known, _)| known).collect();
        random.shuffle(&mut picked);
        picked.retain(|known| test(known));
        let turn = |index: usize, known: &Known| {
            let before = picked[..index].iter();
            before.filter(|other| other.source == known.source).count()
        };
        let turns = picked.iter().enumerate();
        let mut turns: Vec<_> = turns.map(|(i, known)| (turn(i, known), *known)).collect();
        turns.sort_by_key(|(turn, _)| *turn);
        turns.into_iter().map(|(_, known)| known).collect()
    }

    /// Some that have a slot.
    pub fn free(&self, random: &mut Random, but: PeerId) -> Vec<Gateway> {
        let free = self.pick(random, |known| known.has_slot && known.gateway.peer != but);
        let free = free.into_iter().map(|known| known.gateway);
        free.take(MAX_GATEWAYS).collect()
    }

    pub fn helpers(&self, random: &mut Random, but: PeerId) -> Vec<SocketAddr> {
        let helpers = self.pick(random, |known| known.gateway.peer != but);
        helpers
            .into_iter()
            .filter_map(|known| known.helper)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gateway(source: Source, number: u16) -> Known {
        let mut peer = [0; 32];
        peer[..2].copy_from_slice(&number.to_be_bytes());
        Known {
            gateway: Gateway {
                peer: PeerId(peer),
                relay: None,
            },
            source,
            has_slot: true,
            helper: None,
        }
    }

    #[test]
    fn whoever_announces_many_gateways_does_not_push_out_the_others() {
        let (mut directory, now) = (Directory::default(), Instant::now());
        let honest = Source::Address([192, 0, 2, 1].into());
        directory.learn(gateway(honest, 0), now);
        directory.learn(gateway(Source::Publisher, 1), now);
        // From twenty addresses, and as many as it likes from each and through the relay.
        for number in 2..5_000 {
            let source = match number % 21 {
                0 => Source::Relayed,
                host => Source::Address([198, 51, 100, host as u8].into()),
            };
            directory.learn(gateway(source, number), now);
        }
        assert!(directory.known.len() <= Directory::MAX_KNOWN);
        let holds = |number| {
            let mut known = directory.known.iter();
            known.any(|(known, _)| known.gateway == gateway(honest, number).gateway)
        };
        assert!(holds(0) && holds(1));
    }

    #[test]
    fn every_source_gets_its_turn_before_any_gets_another() {
        let (mut directory, now) = (Directory::default(), Instant::now());
        let honest = Source::Address([192, 0, 2, 1].into());
        for number in 0..100 {
            directory.learn(gateway(Source::Relayed, number), now);
        }
        directory.learn(gateway(honest, 200), now);
        let me = PeerId([9; 32]);
        for seed in 0..20 {
            let free = directory.free(&mut Random(seed), me);
            assert_eq!(free.len(), MAX_GATEWAYS);
            assert!(free[..2].contains(&gateway(honest, 200).gateway));
        }
        let later = now + Duration::from_secs(80);
        directory.learn(gateway(honest, 201), later);
        assert_eq!(directory.free(&mut Random(1), me).len(), 1);
    }
}
