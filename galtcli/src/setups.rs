// SPDX-License-Identifier: AGPL-3.0-only

//! Places for connections that are setting up, which bound what strangers can make a node do.

use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Weak};

use galtcore::swarm::ChildId;
use iroh::EndpointId;
use iroh::endpoint::{Incoming, IncomingAddr};
use tokio::sync::oneshot;
use tracing::debug;

/// A place for a connection that is setting up.
pub struct Setup {
    /// Held for as long as this is kept.
    pub place: Arc<()>,
    /// Says that somebody else needs the place more.
    pub evicted: oneshot::Receiver<()>,
}

/// Those who come directly and those who come through a relay have places of their own, so that neither can keep the
/// others out.
#[derive(Default)]
pub struct Setups {
    direct: Places<IpAddr>,
    relayed: Places<EndpointId>,
}

impl Setups {
    pub fn admit(&mut self, id: ChildId, incoming: Incoming) -> Option<(Incoming, Setup)> {
        let setup = match incoming.remote_addr() {
            IncomingAddr::Ip(addr) => {
                let source = network(addr.ip());
                let room = self.direct.room(&source);
                // Addresses that may be forged get only half of the places.
                let has_to_prove = self.direct.0.len() >= Places::<IpAddr>::MAX / 2;
                if room != Room::None && has_to_prove && !incoming.remote_addr_validated() {
                    if let Err(error) = incoming.retry() {
                        debug!("could not ask for a proof of the address: {error}");
                    }
                    return None;
                }
                self.direct.take(id, source, room)
            }
            IncomingAddr::Relay { endpoint_id, .. } => {
                let room = self.relayed.room(&endpoint_id);
                self.relayed.take(id, endpoint_id, room)
            }
            _ => None,
        };
        let Some(setup) = setup else {
            // A refusal would also end the attempt over the peer's other paths. Without one it tries again.
            incoming.ignore();
            return None;
        };
        Some((incoming, setup))
    }

    /// Whether a connection still has its place. If not, it is about to end.
    pub fn holds(&self, id: ChildId) -> bool {
        self.direct.0.iter().any(|place| place.id == id)
            || self.relayed.0.iter().any(|place| place.id == id)
    }

    /// The connection is set up. From now on nobody can take its place.
    pub fn settle(&mut self, id: ChildId) {
        self.direct.0.retain(|place| place.id != id);
        self.relayed.0.retain(|place| place.id != id);
    }
}

/// From the oldest to the newest.
struct Places<S>(Vec<Place<S>>);

struct Place<S> {
    id: ChildId,
    source: S,
    held: Weak<()>,
    evict: oneshot::Sender<()>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Room {
    Free,
    /// All are taken. This one is the oldest of the source with the most.
    InsteadOf(usize),
    /// The source that asks has the most itself.
    None,
}

impl<S> Default for Places<S> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<S: PartialEq> Places<S> {
    const MAX: usize = 64;

    fn room(&mut self, source: &S) -> Room {
        self.0.retain(|place| place.held.strong_count() > 0);
        if self.0.len() < Self::MAX {
            return Room::Free;
        }
        let count = |source: &S| self.0.iter().filter(|p| p.source == *source).count();
        let counts: Vec<_> = self.0.iter().map(|place| count(&place.source)).collect();
        let most = counts.iter().copied().max().unwrap_or(0);
        let oldest = counts.iter().position(|count| *count == most);
        match oldest.filter(|_| count(source) < most) {
            Some(oldest) => Room::InsteadOf(oldest),
            None => Room::None,
        }
    }

    fn take(&mut self, id: ChildId, source: S, room: Room) -> Option<Setup> {
        match room {
            Room::Free => {}
            Room::InsteadOf(oldest) => {
                // If it has just ended, nobody listens any more.
                let _ = self.0.remove(oldest).evict.send(());
            }
            Room::None => return None,
        }
        let place = Arc::new(());
        let (evict, evicted) = oneshot::channel();
        self.0.push(Place {
            id,
            source,
            held: Arc::downgrade(&place),
            evict,
        });
        Some(Setup { place, evicted })
    }
}

/// Whoever has one IPv6 address has billions, so all with the same first 56 bits count as one.
pub fn network(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(ip) => Ipv6Addr::from_bits(ip.to_bits() >> 72 << 72).into(),
        ip => ip,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whoever_takes_the_most_places_loses_them_to_others() {
        let mut setups = Setups::default();
        let (honest, flood, late) = ([192, 0, 2, 1], [192, 0, 2, 2], [192, 0, 2, 3]);
        let take = |setups: &mut Setups, id, ip: [u8; 4]| {
            let room = setups.direct.room(&ip.into());
            setups.direct.take(ChildId(id), ip.into(), room)
        };
        let _honest = take(&mut setups, 0, honest).unwrap();
        let mut flooding: Vec<_> = (1..64)
            .map(|id| take(&mut setups, id, flood).unwrap())
            .collect();
        // It cannot have more, nor push anybody out.
        assert!(take(&mut setups, 64, flood).is_none());
        // Its oldest is taken in, so the next one has to go.
        setups.settle(ChildId(1));
        let _late = take(&mut setups, 65, late).unwrap();
        assert!(take(&mut setups, 66, late).is_some());
        assert!(flooding[0].evicted.try_recv().is_err());
        assert!(flooding[1].evicted.try_recv().is_ok());
        assert!(!setups.holds(ChildId(2)));
        assert!([0, 3, 65, 66].iter().all(|id| setups.holds(ChildId(*id))));
        // One of its own ends.
        flooding.pop();
        assert!(take(&mut setups, 67, flood).is_some());
    }

    #[test]
    fn ipv6_addresses_count_by_their_first_56_bits() {
        let ip = |ip: &str| network(ip.parse().unwrap());
        assert_eq!(ip("2001:db8:0:1::1"), ip("2001:db8:0:ff:2::"));
        assert_ne!(ip("2001:db8:0:1::1"), ip("2001:db8:0:100::1"));
        assert_eq!(ip("::ffff:192.0.2.1"), ip("192.0.2.1"));
    }
}
