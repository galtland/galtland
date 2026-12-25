// SPDX-License-Identifier: AGPL-3.0-only

//! Turns the nodes' frame logs into numbers. Only the publisher's own log says which frames existed.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use anyhow::Context;
use serde::Serialize;

/// A frame later than this no longer counts as received.
pub const DEADLINE_US: u64 = 5_000_000;

/// What a node logged.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct NodeLog {
    pub peer: String,
    pub frames: Vec<Entry>,
    /// When the node took which parent.
    pub parents: Vec<(u64, String)>,
    /// Which peers the node barred, and why.
    pub barred: Vec<(String, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Entry {
    pub logged_us: u64,
    pub published_us: u64,
    pub group: u64,
    pub frame: u32,
    pub payload: u64,
    /// Of the payload the node used.
    pub hash: u64,
}

impl NodeLog {
    /// A last line cut short by killing the node is ignored.
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let mut log = Self::default();
        let complete = text.rfind('\n').map_or("", |end| &text[..end]);
        for line in complete.lines() {
            log.add(line)
                .with_context(|| format!("bad log line {line:?}"))?;
        }
        Ok(log)
    }

    fn add(&mut self, line: &str) -> Option<()> {
        let fields: Vec<&str> = line.split(',').collect();
        match fields[..] {
            ["node", _, peer] => self.peer = peer.to_owned(),
            ["parent", at, peer] => self.parents.push((at.parse().ok()?, peer.to_owned())),
            ["barred", _, peer, why] => self.barred.push((peer.to_owned(), why.to_owned())),
            ["frame", logged, published, group, frame, payload, hash] => self.frames.push(Entry {
                logged_us: logged.parse().ok()?,
                published_us: published.parse().ok()?,
                group: group.parse().ok()?,
                frame: frame.parse().ok()?,
                payload: payload.parse().ok()?,
                hash: u64::from_str_radix(hash, 16).ok()?,
            }),
            _ => return None,
        }
        Some(())
    }

    pub fn parent_at(&self, time_us: u64) -> Option<&str> {
        let earlier = self.parents.iter().rfind(|(at, _)| *at <= time_us);
        earlier.map(|(_, parent)| parent.as_str())
    }

    /// Whether the node had this parent at any time within `span`.
    pub fn had_parent(&self, peer: &str, span: &Range<u64>) -> bool {
        let mut changes = self.parents.iter().filter(|(at, _)| span.contains(at));
        self.parent_at(span.start) == Some(peer) || changes.any(|(_, parent)| parent == peer)
    }

    /// The longest time within `span` without a new frame.
    pub fn longest_gap_us(&self, span: &Range<u64>) -> u64 {
        let arrivals = self.frames.iter().map(|entry| entry.logged_us);
        let mut last = span.start;
        let mut longest = 0;
        for arrival in arrivals.filter(|at| span.contains(at)).chain([span.end]) {
            longest = longest.max(arrival - last);
            last = arrival;
        }
        longest
    }
}

/// The longest run of frames within `span` that never arrived, as time on the publisher's clock.
pub fn longest_hole_us(published: &[Entry], received: &[Entry], span: &Range<u64>) -> u64 {
    let received: BTreeSet<(u64, u32)> = received.iter().map(|e| (e.group, e.frame)).collect();
    let mut last = None;
    let mut longest = 0;
    for entry in published.iter().filter(|e| span.contains(&e.published_us)) {
        if received.contains(&(entry.group, entry.frame)) {
            last = None;
        } else {
            let since = *last.get_or_insert(entry.published_us);
            longest = longest.max(entry.published_us - since + 1);
        }
    }
    longest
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
            hash: 0xab,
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
        let text =
            "node,1,me\nparent,2,a\nframe,5,4,1,2,10,ab\nparent,7,b\nbarred,8,a,why\nframe,6,5,1";
        let log = NodeLog::parse(text)?;
        assert_eq!(
            (log.peer.as_str(), &log.frames[..]),
            ("me", &[entry(5, 4, 2)][..])
        );
        assert_eq!(log.barred, [("a".to_owned(), "why".to_owned())]);
        let parents = [1, 2, 6, 7].map(|at| log.parent_at(at));
        assert_eq!(parents, [None, Some("a"), Some("a"), Some("b")]);
        assert!(NodeLog::parse("frame,5,4,1\n").is_err());
        Ok(())
    }

    #[test]
    fn gaps_and_holes_reach_the_end_of_the_span() {
        let published: Vec<Entry> = (0..10).map(|i| entry(0, u64::from(i) * 10, i)).collect();
        let received = [0, 1, 2, 6].map(|i| entry(u64::from(i) * 10 + 5, 0, i));
        let log = NodeLog {
            frames: received.to_vec(),
            ..NodeLog::default()
        };
        assert_eq!(log.longest_gap_us(&(0..70)), 40);
        assert_eq!(log.longest_gap_us(&(0..200)), 135);
        assert_eq!(longest_hole_us(&published, &received, &(0..70)), 21);
        assert_eq!(longest_hole_us(&published, &received, &(0..200)), 21);
        assert_eq!(longest_hole_us(&published, &[], &(0..100)), 91);
    }
}
