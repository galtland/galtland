// SPDX-License-Identifier: AGPL-3.0-only

//! Congestion control for a stream that has to cross links that lose a few packets for no reason.
//!
//! CUBIC takes every loss for congestion: at 0.5% random loss and 90 ms round trip it cannot sustain 4 Mbit/s however
//! fast the link is. A full queue loses far more than that, so loss below a threshold is not passed on to it.
//!
//! What is under that threshold can still fill the queue of a home router all the time. Then each part of the stream
//! waits there, and often for a repeat as well, at every hop: a tree that has to catch up falls further behind. So
//! a queue that gets long counts as congestion too.

use std::any::Any;
use std::sync::Arc;
use std::time::{Duration, Instant};

use iroh::endpoint::{Controller, ControllerFactory, ControllerMetrics, RttEstimator};
use noq_proto::congestion::CubicConfig;

#[derive(Debug)]
pub struct LossTolerantConfig {
    cubic: Arc<CubicConfig>,
    least: Least,
}

/// What a queue never slows the sender down below.
#[derive(Clone, Copy, Debug)]
struct Least {
    window: f64,
    /// Bytes per second of the round trip.
    rate: f64,
}

/// The stream that the numbers below were measured with. For others they grow and shrink with it: many small streams
/// with room for a large one each would fill any queue.
const USUAL_BITRATE: u32 = 4_000_000;
/// A quarter of a second of the stream, or two large first frames. A node takes a child only if its upload has room for
/// one more copy, so there is no rate to find out from next to nothing. Starting there put every new child about a second
/// behind, and its own children further.
const INITIAL_WINDOW: u64 = 128 * 1024;
/// Ten packets, which any connection may begin with.
const SMALLEST_WINDOW: u64 = 14_000;
/// How much longer than the shortest round trip one may take. More is time in a queue, which this sender does not have
/// to fill to use the link.
const LONGEST_QUEUE: Duration = Duration::from_millis(60);
/// What a queue never slows the sender down below, in bytes for each second of the round trip: the stream with its
/// overhead. A route can also get longer for good, which looks like a queue that nobody can shorten. Two children at
/// this rate still leave room on a link that has just enough for them, so that a real queue does get shorter.
const STREAM_RATE: f64 = 600_000.0;
/// What CUBIC keeps of its window when there is congestion.
const KEPT: f64 = 0.7;

impl LossTolerantConfig {
    /// For connections that carry a stream of so many bits per second.
    pub fn new(bitrate: u32) -> Self {
        /// Whatever a link says.
        const MAX_BITRATE: u32 = 32_000_000;

        let share = f64::from(bitrate.min(MAX_BITRATE)) / f64::from(USUAL_BITRATE);
        let window = ((INITIAL_WINDOW as f64 * share) as u64).max(SMALLEST_WINDOW);
        let mut cubic = CubicConfig::default();
        cubic.initial_window(window);
        Self {
            cubic: Arc::new(cubic),
            least: Least {
                window: KEPT * window as f64,
                rate: STREAM_RATE * share,
            },
        }
    }
}

impl ControllerFactory for LossTolerantConfig {
    fn build(self: Arc<Self>, now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        let cubic = self.cubic.clone().build(now, current_mtu);
        Box::new(LossTolerant {
            cubic,
            least: self.least,
            recent: RecentLoss::default(),
        })
    }
}

/// Does not forward spurious losses: CUBIC would undo its last reaction, which may have been to another, real one.
#[derive(Debug)]
struct LossTolerant {
    cubic: Box<dyn Controller>,
    least: Least,
    recent: RecentLoss,
}

/// Bytes acknowledged and lost lately, older ones counting less.
#[derive(Clone, Copy, Debug, Default)]
struct RecentLoss {
    acked: u64,
    lost: u64,
}

impl RecentLoss {
    /// About a second of the streams this is for, so that one unlucky round trip does not decide.
    const MEMORY: u64 = 512 * 1024;
    /// The same 2% that BBR tolerates.
    const TOLERATED: u64 = 50;

    fn on_ack(&mut self, bytes: u64) {
        self.acked += bytes;
        if self.acked > 2 * Self::MEMORY {
            self.acked /= 2;
            self.lost /= 2;
        }
    }

    /// Records a loss. Returns whether there is too much of it to be chance. That uses the evidence up: otherwise each
    /// of the chance losses right after a real one would slow the sender down again.
    fn on_loss(&mut self, bytes: u64) -> bool {
        self.lost += bytes;
        let is_heavy = self.lost > self.acked.max(Self::MEMORY) / Self::TOLERATED;
        if is_heavy {
            self.lost = 0;
        }
        is_heavy
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Pace {
    Faster,
    Same,
    Slower,
}

/// What to do about a window, given the shortest round trip and the one of now.
fn pace(least: Least, window: u64, shortest: Duration, trip: Duration) -> Pace {
    // Others may have filled the queue, and would take the whole link if this one always gave way.
    let least = least.window.max(least.rate * trip.as_secs_f64());
    if trip.saturating_sub(shortest) <= LONGEST_QUEUE || (window as f64) < least {
        Pace::Faster
    } else if KEPT * window as f64 > least {
        Pace::Slower
    } else {
        Pace::Same
    }
}

impl Controller for LossTolerant {
    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        pn: u64,
        app_limited: bool,
        rtt: &RttEstimator,
    ) {
        self.recent.on_ack(bytes);
        match pace(self.least, self.window(), rtt.min(), rtt.get()) {
            Pace::Faster => (self.cubic).on_ack(now, sent, bytes, pn, app_limited, rtt),
            Pace::Same => {}
            // Once for all that was sent before the last time.
            Pace::Slower => (self.cubic).on_congestion_event(now, sent, false, false, 0, 0),
        }
    }

    fn on_congestion_event(
        &mut self,
        now: Instant,
        sent: Instant,
        is_persistent_congestion: bool,
        is_ecn: bool,
        lost_bytes: u64,
        largest_lost_pn: u64,
    ) {
        if self.recent.on_loss(lost_bytes) || is_persistent_congestion || is_ecn {
            self.cubic.on_congestion_event(
                now,
                sent,
                is_persistent_congestion,
                is_ecn,
                lost_bytes,
                largest_lost_pn,
            );
        }
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.cubic.on_mtu_update(new_mtu);
    }

    fn window(&self) -> u64 {
        self.cubic.window()
    }

    fn metrics(&self) -> ControllerMetrics {
        self.cubic.metrics()
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(Self {
            cubic: self.cubic.clone_box(),
            least: self.least,
            recent: self.recent,
        })
    }

    fn initial_window(&self) -> u64 {
        self.cubic.initial_window()
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PACKET: u64 = 1400;

    /// Loses every `nth` packet for `packets` packets. Returns how many losses were taken for congestion.
    fn congestion_events(recent: &mut RecentLoss, nth: u64, packets: u64) -> usize {
        let lost = (1..=packets).filter(|packet| {
            if packet.is_multiple_of(nth) {
                return recent.on_loss(PACKET);
            }
            recent.on_ack(PACKET);
            false
        });
        lost.count()
    }

    #[test]
    fn only_heavy_loss_is_congestion() {
        let mut recent = RecentLoss::default();
        assert_eq!(congestion_events(&mut recent, 200, 20_000), 0);
        assert!(congestion_events(&mut recent, 20, 20_000) > 50);
        // A link that recovers is trusted again at once.
        assert_eq!(congestion_events(&mut recent, 200, 20_000), 0);
    }

    fn usual() -> Least {
        LossTolerantConfig::new(USUAL_BITRATE).least
    }

    /// Where the window of a sender ends up that begins with a large one.
    fn settled(shortest: Duration, trip: Duration) -> u64 {
        let begun = Instant::now();
        let mut cubic = CubicConfig::default();
        cubic.initial_window(8 * INITIAL_WINDOW);
        let mut cubic = Arc::new(cubic).build(begun, PACKET as u16);
        for round in 1..=20 {
            let sent = begun + trip * round;
            for packet in 1..=cubic.window() / PACKET {
                let sent = sent + Duration::from_micros(packet);
                if pace(usual(), cubic.window(), shortest, trip) == Pace::Slower {
                    cubic.on_congestion_event(sent + trip, sent, false, false, 0, 0);
                }
            }
        }
        cubic.window()
    }

    #[test]
    fn a_long_queue_slows_the_sender_down_but_not_below_a_stream() {
        let ms = Duration::from_millis;
        assert_eq!(settled(ms(100), ms(150)), 8 * INITIAL_WINDOW);
        let window = settled(ms(40), ms(120));
        assert!(
            (INITIAL_WINDOW / 2..=INITIAL_WINDOW).contains(&window),
            "{window}"
        );
        // Or the route got longer for good.
        for trip in [200, 300, 500] {
            let rate = settled(ms(40), ms(trip)) * 1000 / trip;
            assert!((600_000..=860_000).contains(&rate), "{rate} at {trip} ms");
        }
    }

    #[test]
    fn a_window_too_small_for_a_stream_grows_in_spite_of_a_queue() {
        let (shortest, trip) = (Duration::from_millis(40), Duration::from_millis(300));
        assert_eq!(pace(usual(), 100_000, shortest, trip), Pace::Faster);
        assert_eq!(pace(usual(), 200_000, shortest, trip), Pace::Same);
        // It is more than enough for a small one.
        let small = LossTolerantConfig::new(300_000).least;
        assert_eq!(pace(small, 100_000, shortest, trip), Pace::Slower);
    }

    #[test]
    fn a_burst_is_congestion_once() {
        let mut recent = RecentLoss::default();
        assert!(!recent.on_loss(PACKET));
        assert!(recent.on_loss(20 * PACKET));
        assert!(!recent.on_loss(PACKET));
        assert!(recent.on_loss(20 * PACKET));
    }
}
