// SPDX-License-Identifier: AGPL-3.0-only

//! How much each address may take, and all together. Everything here has a fixed size, however many addresses there are,
//! and none of it holds an address: only a number that is computed from it with a secret of this run.

use std::hash::{BuildHasher, RandomState};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde::Deserialize;

/// Addresses are spread over this many places. Two that share one also share its limits.
const PLACES: usize = 1 << 16;

/// So much at once, and then so much per second.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(from = "[f64; 2]")]
pub struct Rate {
    pub burst: f64,
    pub per_second: f64,
}

impl From<[f64; 2]> for Rate {
    fn from([burst, per_second]: [f64; 2]) -> Self {
        Self { burst, per_second }
    }
}

/// What was taken and has not grown back yet, and when that was true.
#[derive(Clone, Copy)]
struct Taken(f64, Instant);

impl Taken {
    fn at(self, rate: Rate, now: Instant) -> f64 {
        let grown = now.saturating_duration_since(self.1).as_secs_f64() * rate.per_second;
        (self.0 - grown).max(0.0)
    }
}

/// Which place an address has, or what it does for one purpose. Whoever has one IPv6 address has billions, so all of a
/// customer's count as one.
struct Places(RandomState);

impl Places {
    fn of(&self, ip: IpAddr, purpose: &[u8]) -> usize {
        let network = match ip.to_canonical() {
            IpAddr::V4(ip) => u64::from(ip.to_bits()),
            // The first 56 bits, which providers give to one customer.
            IpAddr::V6(ip) => ((ip.to_bits() >> 72) as u64) | 1 << 63,
        };
        self.0.hash_one((network, purpose)) as usize % PLACES
    }
}

/// Limits a rate, of bytes or of events.
pub struct Limit {
    each: Rate,
    all: Rate,
    places: Places,
    /// By place, with the sum of all at the end.
    taken: Mutex<Vec<Taken>>,
    refused: AtomicU64,
}

impl Limit {
    pub fn new(each: Rate, all: Rate) -> Self {
        Self {
            each,
            all,
            places: Places(RandomState::new()),
            taken: Mutex::new(vec![Taken(0.0, Instant::now()); PLACES + 1]),
            refused: AtomicU64::new(0),
        }
    }

    /// Takes `amount` for this address. If there is not enough, takes nothing and says how long to wait. More than a
    /// whole burst can be had only when nothing was taken before.
    pub fn take(&self, ip: IpAddr, amount: usize) -> Result<(), Duration> {
        self.take_for(ip, &[], amount)
    }

    /// The same where an address has a limit for each purpose.
    pub fn take_for(&self, ip: IpAddr, purpose: &[u8], amount: usize) -> Result<(), Duration> {
        let place = self.places.of(ip, purpose);
        self.take_at(place, amount as f64, Instant::now())
    }

    fn take_at(&self, place: usize, amount: f64, now: Instant) -> Result<(), Duration> {
        let mut taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        let both = [(place, self.each), (PLACES, self.all)];
        let mut wait: f64 = 0.0;
        for (place, rate) in both {
            let over = taken[place].at(rate, now) + amount.min(rate.burst) - rate.burst;
            wait = wait.max(over / rate.per_second);
        }
        // Less than the clock can tell.
        if wait > 1e-6 {
            self.refused.fetch_add(1, Ordering::Relaxed);
            return Err(Duration::try_from_secs_f64(wait).unwrap_or(Duration::MAX));
        }
        for (place, rate) in both {
            taken[place] = Taken(taken[place].at(rate, now) + amount, now);
        }
        Ok(())
    }

    /// How often there was not enough.
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }
}

/// Limits how many connections are open.
pub struct Seats {
    each: u32,
    all: u32,
    places: Places,
    /// By place, with the sum of all at the end.
    taken: Mutex<Vec<u32>>,
    refused: AtomicU64,
}

impl Seats {
    pub fn new(each: u32, all: u32) -> Arc<Self> {
        Arc::new(Self {
            each,
            all,
            places: Places(RandomState::new()),
            taken: Mutex::new(vec![0; PLACES + 1]),
            refused: AtomicU64::new(0),
        })
    }

    /// A seat until it is dropped, if this address may have one more. The fewer are left, the fewer an address may have,
    /// so that a few addresses cannot take them all.
    pub fn take(self: &Arc<Self>, ip: IpAddr) -> Option<Seat> {
        /// What an address may have even when hardly any are left.
        const ALWAYS: u32 = 4;
        /// An address may have as many as this part of those that are left.
        const PART: u32 = 8;

        let place = self.places.of(ip, &[]);
        let mut taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        let left = self.all.saturating_sub(taken[PLACES]);
        let most = self.each.min((left / PART).max(ALWAYS));
        if left == 0 || taken[place] >= most {
            self.refused.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        taken[place] += 1;
        taken[PLACES] += 1;
        Some(Seat(self.clone(), place))
    }

    pub fn taken(&self) -> u32 {
        self.taken.lock().unwrap_or_else(PoisonError::into_inner)[PLACES]
    }

    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }
}

pub struct Seat(Arc<Seats>, usize);

impl Drop for Seat {
    fn drop(&mut self) {
        let mut taken = self.0.taken.lock().unwrap_or_else(PoisonError::into_inner);
        taken[self.1] -= 1;
        taken[PLACES] -= 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(last: u32) -> IpAddr {
        IpAddr::V4((0xc633_6400 + last).into())
    }

    #[test]
    fn an_address_gets_its_burst_and_then_its_rate_and_others_still_theirs() {
        let rate = |burst, per_second| Rate { burst, per_second };
        let limit = Limit::new(rate(100.0, 10.0), rate(250.0, 20.0));
        let place = |last| limit.places.of(ip(last), &[]);
        let start = Instant::now();
        let after = |seconds| start + Duration::from_secs(seconds);
        assert!(limit.take_at(place(1), 100.0, start).is_ok());
        let wait = limit.take_at(place(1), 30.0, start).unwrap_err();
        assert!((wait.as_secs_f64() - 3.0).abs() < 1e-3, "{wait:?}");
        // Asking in vain costs nothing, and waiting as long as told is enough.
        assert!(limit.take_at(place(1), 30.0, after(3)).is_ok());
        assert!(limit.take_at(place(1), 1.0, after(3)).is_err());
        assert!(limit.take_at(place(2), 100.0, after(3)).is_ok());
        // 230 were taken by all, and 60 grew back.
        assert!(limit.take_at(place(3), 81.0, after(3)).is_err());
        assert!(limit.take_at(place(3), 79.0, after(3)).is_ok());
        // Larger than any burst, so that it would never fit.
        assert!(limit.take_at(place(4), 1_000.0, after(3_000)).is_ok());
        assert!(limit.take_at(place(4), 1.0, after(3_001)).is_err());
    }

    #[test]
    fn addresses_of_one_ipv6_customer_count_as_one() {
        let places = Places(RandomState::new());
        let of = |ip: &str| places.of(ip.parse().expect("an address"), &[]);
        assert_eq!(of("2001:db8:1:200::1"), of("2001:db8:1:2ff:5::9"));
        assert_ne!(of("2001:db8:1:200::1"), of("2001:db8:1:300::1"));
        assert_eq!(of("::ffff:198.51.100.7"), of("198.51.100.7"));
    }

    #[test]
    fn a_few_addresses_cannot_take_every_seat() {
        let seats = Seats::new(50, 200);
        let mut held = Vec::new();
        for attacker in 0..20 {
            held.extend(std::iter::from_fn(|| seats.take(ip(attacker))));
        }
        assert!(seats.taken() > 100);
        let mine: Vec<_> = (0..4).filter_map(|_| seats.take(ip(99))).collect();
        assert_eq!(mine.len(), 4);
        drop((held, mine));
        assert_eq!(seats.taken(), 0);
    }
}
