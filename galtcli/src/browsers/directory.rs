// SPDX-License-Identifier: AGPL-3.0-only

//! The gateways that a gateway knows. Anybody can announce any number of them, since keys are free, and addresses are
//! not. So when it gets crowded, whichever address has the most places loses one.

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use galtcore::browser::{Gateway, MAX_GATEWAYS};
use galtcore::id::PeerId;
use galtcore::random::Random;
use tokio::time::Instant;

use crate::setups::network;

/// Who said that a gateway is there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Publisher,
    /// The gateway itself, from this address, or from this network with IPv6.
    Address(IpAddr),
    /// The gateway itself, but only through the relay. All of these count as one.
    Relayed,
}

impl Source {
    pub fn at(ip: IpAddr) -> Self {
        Self::Address(network(ip))
    }
}

pub struct Known {
    pub gateway: Gateway,
    pub source: Source,
    /// By its own account, when it was last heard of.
    pub has_slot: bool,
    pub helper: Option<Helper>,
}

/// Where browsers can learn their own address, by the account of a gateway.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Helper {
    pub addr: SocketAddr,
    /// What it has to repeat, and since when, until it does.
    pub trial: Option<([u8; 12], Instant)>,
    /// Until when it counts that somebody there answered. Nobody hears of a helper before and after that.
    pub proven_until: Option<Instant>,
}

#[derive(Default)]
pub struct Directory {
    /// Each until a certain time, in the order in which they were last heard of.
    known: Vec<(Known, Instant)>,
}

impl Directory {
    const MAX_KNOWN: usize = 64;
    /// How long an answer may take.
    const TRIAL: Duration = Duration::from_secs(20);
    /// Longer than two announcements.
    const VALID: Duration = Duration::from_secs(75);

    pub fn learn(&mut self, mut new: Known, now: Instant) {
        let peer = new.gateway.peer;
        if let Some(helper) = &mut new.helper {
            helper.proven_until = self.proven_until(peer, helper.addr);
        }
        self.known
            .retain(|(known, until)| known.gateway.peer != peer && now < *until);
        if self.known.len() >= Self::MAX_KNOWN {
            // Of several with as many, the one that was not heard of for longest, which `max_by_key` finds last.
            let sources = self.known.iter().rev().map(|(known, _)| known.source);
            let crowded = sources.max_by_key(|source| self.count(*source));
            let mut known = self.known.iter();
            let oldest = known.position(|(known, _)| Some(known.source) == crowded);
            self.known.remove(oldest.unwrap_or(0));
        }
        self.known.push((new, now + Self::VALID));
    }

    /// If this gateway named this address before, and it answered.
    fn proven_until(&self, peer: PeerId, addr: SocketAddr) -> Option<Instant> {
        let mut known = self.known.iter();
        let (known, _) = known.find(|(known, _)| known.gateway.peer == peer)?;
        known
            .helper
            .filter(|helper| helper.addr == addr)?
            .proven_until
    }

    /// Somebody at this address sent this answer. It counts once, and only if it was asked for: another copy that comes
    /// later says nothing about who is there by then.
    pub fn prove(&mut self, addr: SocketAddr, answer: [u8; 12], now: Instant) -> bool {
        let helpers = self.known.iter_mut();
        let helpers = helpers.filter_map(|(known, _)| known.helper.as_mut());
        let mut helpers: Vec<_> = helpers.filter(|helper| helper.addr == addr).collect();
        let asked = helpers.iter_mut().find_map(|helper| {
            helper.trial.take_if(|(transaction, since)| {
                *transaction == answer && now < *since + Self::TRIAL
            })
        });
        if asked.is_some() {
            for helper in helpers {
                helper.proven_until = Some(now + Self::VALID);
            }
        }
        asked.is_some()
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

    pub fn helpers(&self, random: &mut Random, but: PeerId, now: Instant) -> Vec<SocketAddr> {
        let helpers = self.pick(random, |known| known.gateway.peer != but);
        helpers
            .into_iter()
            .filter_map(|known| known.helper)
            .filter(|helper| helper.proven_until.is_some_and(|until| now < until))
            .map(|helper| helper.addr)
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
    fn a_whole_ipv6_network_counts_as_one_address() {
        let (mut directory, now) = (Directory::default(), Instant::now());
        let honest = Source::at("2001:db8:1::1".parse().unwrap());
        directory.learn(gateway(honest, 0), now);
        for number in 1..1_000 {
            let source = Source::at(format!("2001:db8:2::{number:x}").parse().unwrap());
            directory.learn(gateway(source, number), now);
        }
        assert_eq!(directory.known[0].0.gateway, gateway(honest, 0).gateway);
    }

    #[test]
    fn if_all_have_one_place_the_oldest_goes() {
        let (mut directory, now) = (Directory::default(), Instant::now());
        for number in 0..Directory::MAX_KNOWN as u16 + 2 {
            let source = Source::at([198, 51, 100, number as u8].into());
            directory.learn(gateway(source, number), now);
        }
        let known = directory
            .known
            .iter()
            .map(|(known, _)| known.gateway.peer.0[1]);
        assert!(known.eq(2..Directory::MAX_KNOWN as u8 + 2));
    }

    #[test]
    fn nobody_hears_of_a_helper_before_it_has_answered() {
        let (mut directory, now) = (Directory::default(), Instant::now());
        let [addr, elsewhere] = [1, 2].map(|port| ([198, 51, 100, 1], port).into());
        let announce = |directory: &mut Directory, number, addr, now| {
            let helper = Some(Helper {
                addr,
                trial: Some(([number as u8; 12], now)),
                proven_until: None,
            });
            let known = gateway(Source::Relayed, number);
            directory.learn(Known { helper, ..known }, now);
            directory.helpers(&mut Random(1), PeerId([9; 32]), now)
        };
        assert_eq!(announce(&mut directory, 1, addr, now), []);
        let late = now + Duration::from_secs(20);
        for (addr, answer, at) in [(elsewhere, 1, now), (addr, 2, now), (addr, 1, late)] {
            assert!(!directory.prove(addr, [answer; 12], at));
        }
        assert_eq!(announce(&mut directory, 1, addr, now), []);
        assert!(directory.prove(addr, [1; 12], now));
        // Another copy of the answer.
        assert!(!directory.prove(addr, [1; 12], now));
        assert_eq!(announce(&mut directory, 1, addr, now), [addr]);
        // Neither another gateway nor another address gains by that.
        assert_eq!(announce(&mut directory, 2, addr, now), [addr]);
        assert_eq!(announce(&mut directory, 1, elsewhere, now), []);
        // It has to answer again and again.
        assert!(directory.prove(elsewhere, [1; 12], now));
        for (seconds, helpers) in [(30, vec![elsewhere]), (60, vec![elsewhere]), (90, vec![])] {
            let now = now + Duration::from_secs(seconds);
            assert_eq!(announce(&mut directory, 1, elsewhere, now), helpers);
        }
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
