// SPDX-License-Identifier: AGPL-3.0-only

//! Turns the nodes' frame logs into numbers. Only the publisher's own log says which frames existed.

use std::collections::BTreeMap;
use std::ops::Range;

use anyhow::Context;
use serde::Serialize;

/// A frame later than this no longer counts as received.
pub const DEADLINE_US: u64 = 5_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub logged_us: u64,
    pub published_us: u64,
    pub group: u64,
    pub frame: u32,
    pub payload: u64,
}

/// Parses a frame log. A last line cut short by killing the node is ignored.
pub fn parse_log(text: &str) -> anyhow::Result<Vec<Entry>> {
    let complete = text.rfind('\n').map_or("", |end| &text[..end]);
    complete
        .lines()
        .map(|line| parse_line(line).with_context(|| format!("bad log line {line:?}")))
        .collect()
}

fn parse_line(line: &str) -> Option<Entry> {
    let mut fields = line.split(',');
    let entry = Entry {
        logged_us: fields.next()?.parse().ok()?,
        published_us: fields.next()?.parse().ok()?,
        group: fields.next()?.parse().ok()?,
        frame: fields.next()?.parse().ok()?,
        payload: fields.next()?.parse().ok()?,
    };
    fields.next().is_none().then_some(entry)
}

/// What one viewer got of the frames published in the measured window.
#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct Delivery {
    pub expected: usize,
    pub on_time: usize,
    pub late: usize,
    pub missing: usize,
    /// Publisher-to-viewer delay of each expected frame. A missing frame has none and sorts last.
    #[serde(skip)]
    pub delays_us: Vec<Option<u64>>,
}

impl Delivery {
    pub fn is_full(&self) -> bool {
        self.expected > 0 && self.on_time == self.expected
    }
}

pub fn delivery(published: &[Entry], received: &[Entry], window_us: &Range<u64>) -> Delivery {
    let mut arrivals = BTreeMap::new();
    for entry in received {
        arrivals
            .entry((entry.group, entry.frame))
            .or_insert(entry.logged_us);
    }
    let mut delivery = Delivery::default();
    for entry in published
        .iter()
        .filter(|entry| window_us.contains(&entry.published_us))
    {
        let delay = arrivals
            .get(&(entry.group, entry.frame))
            .map(|arrived| arrived.saturating_sub(entry.published_us));
        delivery.expected += 1;
        match delay {
            Some(delay) if delay <= DEADLINE_US => delivery.on_time += 1,
            Some(_) => delivery.late += 1,
            None => delivery.missing += 1,
        }
        delivery.delays_us.push(delay);
    }
    delivery
}

/// Delay quantiles over every expected frame. `None` where the frame at that rank never arrived.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Delays {
    pub p50_us: Option<u64>,
    pub p95_us: Option<u64>,
    pub max_us: Option<u64>,
}

impl Delays {
    pub fn of<'a>(delays: impl IntoIterator<Item = &'a Option<u64>>) -> Self {
        let mut sorted: Vec<u64> = delays
            .into_iter()
            .map(|delay| delay.unwrap_or(u64::MAX))
            .collect();
        sorted.sort_unstable();
        let at = |q| quantile(&sorted, q).filter(|delay| *delay != u64::MAX);
        Self {
            p50_us: at(0.5),
            p95_us: at(0.95),
            max_us: at(1.0),
        }
    }
}

/// Nearest-rank quantile of sorted values.
pub fn quantile(sorted: &[u64], q: f64) -> Option<u64> {
    let rank = (q * sorted.len() as f64).ceil() as usize;
    sorted.get(rank.max(1) - 1).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(logged_us: u64, published_us: u64, frame: u32) -> Entry {
        Entry {
            logged_us,
            published_us,
            group: 1,
            frame,
            payload: 10,
        }
    }

    #[test]
    fn missing_and_late_frames_break_the_full_stream() {
        let published: Vec<Entry> = (0..4)
            .map(|frame| entry(0, 1_000 + u64::from(frame), frame))
            .collect();
        let window = 1_001..1_004;
        let mut received: Vec<Entry> = published
            .iter()
            .map(|p| entry(p.published_us + 50, p.published_us, p.frame))
            .collect();
        // Frame 0 is outside the window, so losing it changes nothing.
        received.remove(0);
        let full = delivery(&published, &received, &window);
        assert!(full.is_full());
        assert_eq!((full.expected, full.on_time), (3, 3));

        received[0].logged_us = 1_001 + DEADLINE_US + 1;
        received.pop();
        let partial = delivery(&published, &received, &window);
        assert!(!partial.is_full());
        assert_eq!((partial.on_time, partial.late, partial.missing), (1, 1, 1));
        assert_eq!(Delays::of(&partial.delays_us).p95_us, None);
        assert!(!delivery(&published, &received, &(0..1)).is_full());
    }

    #[test]
    fn quantiles_use_the_nearest_rank() {
        let values: Vec<u64> = (1..=100).collect();
        assert_eq!(
            [0.5, 0.95, 1.0].map(|q| quantile(&values, q)),
            [Some(50), Some(95), Some(100)]
        );
        assert_eq!(quantile(&[], 0.5), None);
    }

    #[test]
    fn a_line_cut_short_is_ignored_but_garbage_is_not() -> anyhow::Result<()> {
        assert_eq!(parse_log("5,4,1,2,10\n6,5,1")?, [entry(5, 4, 2)]);
        assert!(parse_log("5,4,1\n").is_err());
        Ok(())
    }
}
