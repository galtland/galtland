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
}

/// A tenth of a second at 10 Mbit/s, or two large first frames. A node takes a child only if its upload has room for one
/// more copy, so there is no rate to find out from next to nothing. Starting there put every new child about a second
/// behind, and its own children further.
const INITIAL_WINDOW: u64 = 128 * 1024;
/// How much longer than the shortest round trip one may take. More is time in a queue, which this sender does not have
/// to fill to use the link.
const LONGEST_QUEUE: Duration = Duration::from_millis(60);

impl Default for LossTolerantConfig {
    fn default() -> Self {
        let mut cubic = CubicConfig::default();
        cubic.initial_window(INITIAL_WINDOW);
        Self {
            cubic: Arc::new(cubic),
        }
    }
}

impl ControllerFactory for LossTolerantConfig {
    fn build(self: Arc<Self>, now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        let cubic = self.cubic.clone().build(now, current_mtu);
        Box::new(LossTolerant {
            cubic,
            recent: RecentLoss::default(),
        })
    }
}

/// Does not forward spurious losses: CUBIC would undo its last reaction, which may have been to another, real one.
#[derive(Debug)]
struct LossTolerant {
    cubic: Box<dyn Controller>,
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

impl LossTolerant {
    /// Lets a long queue get shorter, once for all that was sent before this did so the last time.
    fn give_way(&mut self, now: Instant, sent: Instant) {
        // Others may have filled it, and would take the whole link if this one always gave way.
        if self.window() > INITIAL_WINDOW {
            (self.cubic).on_congestion_event(now, sent, false, false, 0, 0);
        }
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
        if rtt.get().saturating_sub(rtt.min()) > LONGEST_QUEUE {
            self.give_way(now, sent);
        } else {
            self.cubic.on_ack(now, sent, bytes, pn, app_limited, rtt);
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

    #[test]
    fn a_long_queue_slows_the_sender_down_but_not_below_a_stream() {
        const TRIP: Duration = Duration::from_millis(100);

        let begun = Instant::now();
        let mut cubic = CubicConfig::default();
        cubic.initial_window(8 * INITIAL_WINDOW);
        let mut sender = LossTolerant {
            cubic: Arc::new(cubic).build(begun, PACKET as u16),
            recent: RecentLoss::default(),
        };
        let mut windows = Vec::new();
        for trip in 1..=20 {
            let sent = begun + TRIP * trip;
            for packet in 1..=sender.window() / PACKET {
                let sent = sent + Duration::from_micros(packet);
                sender.give_way(sent + TRIP, sent);
            }
            windows.push(sender.window());
        }
        assert!(windows[0] > 4 * INITIAL_WINDOW, "{windows:?}");
        assert!(windows[19] <= INITIAL_WINDOW, "{windows:?}");
        assert!(windows[19] > INITIAL_WINDOW / 2, "{windows:?}");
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
