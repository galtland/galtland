// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::BTreeMap;
use std::fmt;

use galtcore::frame::Position;
use iroh::Endpoint;

/// What a viewer got, in the words it is told when it ends.
#[derive(Debug, Default)]
pub struct Summary {
    /// Of each group, how many frames arrived and how many it has at least.
    groups: BTreeMap<u64, (u32, u32)>,
    in_time: u64,
    within_2s: u64,
    last_us: Option<u64>,
    longest_gap_us: u64,
    direct_bytes: u64,
    relayed_bytes: u64,
}

impl Summary {
    /// The publisher's delay and the network's. A player that buffers less would have to skip the frame.
    const IN_TIME_US: u64 = 5_000_000;

    /// Takes in a frame that arrived for the first time.
    pub fn frame(&mut self, position: Position, now_us: u64) {
        let (arrived, length) = self.groups.entry(position.group).or_default();
        *arrived += 1;
        *length = (*length).max(position.frame + 1);
        let delay = now_us.saturating_sub(position.timestamp_us);
        self.in_time += u64::from(delay <= Self::IN_TIME_US);
        self.within_2s += u64::from(delay <= 2_000_000);
        self.wait(now_us);
        self.last_us = Some(now_us);
    }

    /// The end counts too: a stream that stopped long ago has a long gap.
    pub fn finish(&mut self, endpoint: &Endpoint, now_us: u64) {
        self.wait(now_us);
        let received = &endpoint.metrics().socket;
        self.direct_bytes = received.recv_data_ipv4.get() + received.recv_data_ipv6.get();
        self.relayed_bytes = received.recv_data_relay.get();
    }

    fn wait(&mut self, now_us: u64) {
        let gap = self.last_us.map_or(0, |last| now_us.saturating_sub(last));
        self.longest_gap_us = self.longest_gap_us.max(gap);
    }

    /// How many frames there were since the first group. A group that is missing entirely counts like an average one.
    fn expected(&self) -> u64 {
        let known: u64 = self
            .groups
            .values()
            .map(|(_, length)| u64::from(*length))
            .sum();
        let ends = self
            .groups
            .first_key_value()
            .zip(self.groups.last_key_value());
        // The publisher chooses the numbers, so they may be as far apart as they like.
        let span = ends.map_or(0, |((first, _), (last, _))| u128::from(last - first) + 1);
        let groups = self.groups.len() as u128;
        let missing = (span - groups) * u128::from(known) / groups.max(1);
        known.saturating_add(u64::try_from(missing).unwrap_or(u64::MAX))
    }
}

impl fmt::Display for Summary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            in_time, within_2s, ..
        } = self;
        writeln!(
            f,
            "{in_time} of {} frames arrived within 5 s, {within_2s} of them within 2 s",
            self.expected()
        )?;
        writeln!(f, "longest gap: {:.2} s", self.longest_gap_us as f64 / 1e6)?;
        // Media is taken over nothing else.
        let path = if self.last_us.is_some() {
            "direct"
        } else {
            "none"
        };
        write!(
            f,
            "path: {path}, {:.3} MB received directly and {:.3} MB through relays",
            self.direct_bytes as f64 / 1e6,
            self.relayed_bytes as f64 / 1e6
        )
    }
}

#[cfg(test)]
mod tests {
    use galtcore::frame::Flags;

    use super::*;

    #[test]
    fn what_never_came_and_what_came_late_is_told() {
        const SECOND: u64 = 1_000_000;
        let mut summary = Summary::default();
        let mut frame = |group, frame, delay_us| {
            let timestamp_us = 100 * SECOND + group * SECOND + u64::from(frame) * SECOND / 10;
            let position = Position {
                group,
                frame,
                timestamp_us,
                flags: Flags::NONE,
            };
            summary.frame(position, timestamp_us + delay_us);
        };
        // Group 3 has a hole, 4 is missing, and the last frame of 5 is late.
        for number in (0..10).filter(|number| *number != 7) {
            frame(3, number, 1_000);
        }
        for number in 0..9 {
            frame(5, number, 1_000);
        }
        frame(5, 9, 6 * SECOND);
        let text = summary.to_string();
        assert!(
            text.starts_with("18 of 30 frames arrived within 5 s, 18 of them within 2 s"),
            "{text}"
        );
        assert!(text.contains("longest gap: 6.10 s"), "{text}");
    }

    #[test]
    fn a_publisher_may_skip_nearly_all_numbers() {
        let mut summary = Summary::default();
        for group in [0, u64::MAX] {
            let position = Position {
                group,
                frame: 1,
                timestamp_us: 0,
                flags: Flags::NONE,
            };
            summary.frame(position, 0);
        }
        assert_eq!(summary.expected(), u64::MAX);
    }
}
