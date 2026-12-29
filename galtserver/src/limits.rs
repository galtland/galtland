// SPDX-License-Identifier: AGPL-3.0-only

//! How much each address may take, and all together. Everything here has a fixed size, however many addresses there are,
//! and none of it holds an address: only a number that is computed from it with a secret of this run.

use std::hash::{BuildHasher, RandomState};
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use serde::Deserialize;

/// Addresses are spread over this many places, and larger networks over as many after those. Two that share one also share
/// its limits.
const PLACES: usize = 1 << 16;
/// The place for the sum of all.
const ALL: usize = 2 * PLACES;

/// So much at once, and then so much per second.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(try_from = "[f64; 2]")]
pub struct Rate {
    pub burst: f64,
    pub per_second: f64,
}

impl TryFrom<[f64; 2]> for Rate {
    type Error = &'static str;

    fn try_from([burst, per_second]: [f64; 2]) -> Result<Self, Self::Error> {
        let is_amount = |number: f64| number.is_finite() && number >= 0.0;
        if !is_amount(burst) || !is_amount(per_second) {
            return Err("a limit is two numbers that are not negative");
        }
        Ok(Self { burst, per_second })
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
/// customer's count as one. Some have a larger network, which is easy to get, and that has a place of its own.
struct Places(RandomState);

impl Places {
    /// A larger network may take as much as this many customers.
    const CUSTOMERS: u32 = 4;

    /// The place of the customer, and that of the larger network for IPv6.
    fn of(&self, ip: IpAddr, purpose: &[u8]) -> (usize, Option<usize>) {
        let place =
            |bits: u32, network: u64| self.0.hash_one((bits, network, purpose)) as usize % PLACES;
        match ip.to_canonical() {
            IpAddr::V4(ip) => (place(32, ip.to_bits().into()), None),
            // Providers give the first 56 bits to one customer, and the first 48 to larger ones.
            IpAddr::V6(ip) => {
                let of = |bits: u32| place(128 + bits, (ip.to_bits() >> (128 - bits)) as u64);
                (of(56), Some(PLACES + of(48)))
            }
        }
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
            taken: Mutex::new(vec![Taken(0.0, Instant::now()); ALL + 1]),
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
        self.take_at(ip, purpose, amount as f64, Instant::now())
    }

    fn take_at(
        &self,
        ip: IpAddr,
        purpose: &[u8],
        amount: f64,
        now: Instant,
    ) -> Result<(), Duration> {
        let (place, larger) = self.places.of(ip, purpose);
        let customers = f64::from(Places::CUSTOMERS);
        let of_larger = Rate {
            burst: self.each.burst * customers,
            per_second: self.each.per_second * customers,
        };
        let larger = larger.map(|larger| (larger, of_larger));
        let limits = [Some((place, self.each)), larger, Some((ALL, self.all))];
        let mut taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        let mut wait: f64 = 0.0;
        for (place, rate) in limits.into_iter().flatten() {
            let over = taken[place].at(rate, now) + amount.min(rate.burst) - rate.burst;
            let is_closed = rate.burst == 0.0 && rate.per_second == 0.0;
            wait = wait.max(if is_closed {
                f64::INFINITY
            } else {
                over / rate.per_second
            });
        }
        // Less than the clock can tell.
        if wait > 1e-6 {
            self.refused.fetch_add(1, Ordering::Relaxed);
            return Err(Duration::try_from_secs_f64(wait).unwrap_or(Duration::MAX));
        }
        for (place, rate) in limits.into_iter().flatten() {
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
            taken: Mutex::new(vec![0; ALL + 1]),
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

        let (place, larger) = self.places.of(ip, &[]);
        let mut taken = self.taken.lock().unwrap_or_else(PoisonError::into_inner);
        let left = self.all.saturating_sub(taken[ALL]);
        let most = self.each.min((left / PART).max(ALWAYS));
        let is_crowded = larger.is_some_and(|larger| taken[larger] / Places::CUSTOMERS >= most);
        if left == 0 || taken[place] >= most || is_crowded {
            self.refused.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let seat = Seat(self.clone(), [Some(place), larger, Some(ALL)]);
        seat.places().for_each(|place| taken[place] += 1);
        Some(seat)
    }

    pub fn taken(&self) -> u32 {
        self.taken.lock().unwrap_or_else(PoisonError::into_inner)[ALL]
    }

    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }
}

pub struct Seat(Arc<Seats>, [Option<usize>; 3]);

impl Seat {
    fn places(&self) -> impl Iterator<Item = usize> + use<> {
        self.1.into_iter().flatten()
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        let mut taken = self.0.taken.lock().unwrap_or_else(PoisonError::into_inner);
        self.places().for_each(|place| taken[place] -= 1);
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
        let take = |last, amount, at| limit.take_at(ip(last), &[], amount, at);
        let start = Instant::now();
        let after = |seconds| start + Duration::from_secs(seconds);
        assert!(take(1, 100.0, start).is_ok());
        let wait = take(1, 30.0, start).unwrap_err();
        assert!((wait.as_secs_f64() - 3.0).abs() < 1e-3, "{wait:?}");
        // Asking in vain costs nothing, and waiting as long as told is enough.
        assert!(take(1, 30.0, after(3)).is_ok());
        assert!(take(1, 1.0, after(3)).is_err());
        assert!(take(2, 100.0, after(3)).is_ok());
        // 230 were taken by all, and 60 grew back.
        assert!(take(3, 81.0, after(3)).is_err());
        assert!(take(3, 79.0, after(3)).is_ok());
        // Larger than any burst, so that it would never fit.
        assert!(take(4, 1_000.0, after(3_000)).is_ok());
        assert!(take(4, 1.0, after(3_001)).is_err());
    }

    #[test]
    fn a_limit_of_nothing_lets_nothing_through() {
        let nothing = Rate {
            burst: 0.0,
            per_second: 0.0,
        };
        let limit = Limit::new(nothing, nothing);
        assert_eq!(limit.take(ip(1), 1), Err(Duration::MAX));
    }

    #[test]
    fn addresses_of_one_ipv6_customer_count_as_one() {
        let places = Places(RandomState::new());
        let of = |ip: &str| places.of(ip.parse().expect("an address"), &[]).0;
        assert_eq!(of("2001:db8:1:200::1"), of("2001:db8:1:2ff:5::9"));
        assert_ne!(of("2001:db8:1:200::1"), of("2001:db8:1:300::1"));
        assert_eq!(of("::ffff:198.51.100.7"), of("198.51.100.7"));
    }

    #[test]
    fn a_larger_ipv6_network_gets_as_much_as_a_few_customers() {
        let customer = |network: u128, customer: u128| {
            IpAddr::V6((0x2001_0db8 << 96 | network << 80 | customer << 72).into())
        };
        let rate = |burst| Rate {
            burst,
            per_second: 1.0,
        };
        let limit = Limit::new(rate(10.0), rate(1_000.0));
        let seats = Seats::new(10, 1_000);
        let now = Instant::now();
        let (mut taken, mut held) = (0, Vec::new());
        for number in 0..256 {
            let ip = customer(1, number);
            let takes = || limit.take_at(ip, &[], 1.0, now).is_ok();
            taken += (0..20).filter(|_| takes()).count();
            held.extend(std::iter::from_fn(|| seats.take(ip)));
        }
        assert_eq!((taken, held.len()), (40, 40));
        // Several, since any one could share a place with the first.
        let mut others = (2..6).map(|network| customer(network, 0));
        assert!(others.any(|ip| limit.take_at(ip, &[], 10.0, now).is_ok()));
        let mut others = (2..6).map(|network| customer(network, 0));
        assert!(others.any(|ip| seats.take(ip).is_some()));
        drop(held);
        assert_eq!(seats.taken(), 0);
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
