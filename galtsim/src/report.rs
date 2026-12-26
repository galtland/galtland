// SPDX-License-Identifier: AGPL-3.0-only

//! Judges a run by what the nodes logged and the interfaces counted.

use std::collections::BTreeMap;
use std::ops::Range;

use serde::Serialize;

use crate::Verdict;
use crate::host::HostReport;
use crate::limits::Limited;
use crate::measure::{Delays, Delivery, Entry, NodeLog, delivery, longest_hole_us};
use crate::network::{Access, Link};
use crate::swarm::{FRAMES_PER_SECOND, Node, Scenario};

const MAX_DELAY_P95_US: u64 = 2_000_000;
const MAX_UPLOAD_OVER_PAYLOAD: f64 = 3.0;
const MAX_GAP_US: u64 = 2_000_000;
const MAX_START_US: u64 = 10_000_000;
const MAX_ROAMING_GAP_US: u64 = 3_000_000;
/// What a viewer that shares nothing may receive and send, compared with the payload.
const MAX_RECEIVED: f64 = 1.15;
const MAX_SENT: f64 = 0.05;
/// What a viewer without children may use.
const MAX_CPU_PERCENT: f64 = 5.0;
const MAX_MEMORY_MB: f64 = 64.0;
/// What relays may carry of the payload that all viewers got. Finding a direct path takes 15 to 75 kB.
const MAX_RELAYED: f64 = 0.01;

pub struct Observations {
    pub host: HostReport,
    pub publisher: Node,
    pub viewers: Vec<Node>,
    /// Bytes on the publisher's interface over time.
    pub upload: Vec<(u64, u64)>,
    pub silenced: Vec<Silenced>,
    pub roamed: Option<Roamed>,
    /// If there are relays.
    pub relayed: Option<Relayed>,
}

/// A viewer, by index, that changed to another network.
#[derive(Clone, Copy)]
pub struct Roamed {
    pub at_us: u64,
    pub index: usize,
}

/// What the relays carried from node to node, by their own count.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Relayed {
    /// In the busiest second since the measured window opened. A stream through a relay would show here.
    pub peak_bytes_per_s: u64,
    /// From the start of the run to its end.
    pub total_bytes: u64,
    /// How often two nodes connected through a relay, by the nodes' count.
    pub introductions: usize,
}

/// Viewers that were cut off at the same moment, by index.
pub struct Silenced {
    pub at_us: u64,
    pub nodes: Vec<usize>,
    /// Everyone below them in the tree.
    pub below: Vec<usize>,
}

#[derive(Debug, Serialize)]
struct Report {
    checks: Vec<Check>,
    host: HostReport,
    publisher: PublisherReport,
    viewers_judged: usize,
    viewers_with_full_stream: usize,
    /// All judged viewers and frames together.
    delay: Delays,
    startup: Delays,
    /// How many judged viewers were how many hops from the publisher when the window opened.
    depth: BTreeMap<usize, usize>,
    silenced: Vec<SilencedReport>,
    /// The longest time without a new frame, or longest run of frames that never came, of the one that changed networks.
    roaming_gap_us: Option<u64>,
    attacks: Vec<AttackReport>,
    relayed: Option<Relayed>,
    viewers: Vec<ViewerReport>,
}

#[derive(Debug, Serialize)]
struct Check {
    name: &'static str,
    pass: bool,
    /// Whether the verdict depends on it.
    required: bool,
}

#[derive(Debug, Serialize)]
struct PublisherReport {
    link: Link,
    payload_kbit_per_s: f64,
    /// From interface counters.
    upload_kbit_per_s: f64,
    upload_peak_kbit_per_s: f64,
    upload_over_payload: f64,
    /// How far a frame was behind the publisher's own frame rate at worst, from its start on.
    schedule_lag_max_us: u64,
}

#[derive(Debug, Serialize)]
struct ViewerReport {
    name: String,
    peer: String,
    link: Link,
    access: Access,
    hostile: Option<&'static str>,
    was_silenced: bool,
    /// From starting the program to its first verified frame.
    startup_us: Option<u64>,
    depth: Option<usize>,
    is_phone: bool,
    limited: Option<Limited>,
    /// From interface counters, compared with the payload the publisher sent.
    received_over_payload: f64,
    sent_over_payload: f64,
    /// Of one core.
    cpu_percent: f64,
    wakeups_per_s: f64,
    peak_memory_mb: f64,
    /// Changes of parent within the window.
    moves: usize,
    /// How many others had their stream from it within the window, at some time.
    children: usize,
    #[serde(flatten)]
    delivery: Delivery,
    delay: Delays,
    longest_gap_us: u64,
    /// Frames that differ from what the publisher logged.
    bad_frames: usize,
    barred: Vec<(String, String)>,
}

#[derive(Debug, Serialize)]
struct SilencedReport {
    nodes: Vec<String>,
    below: usize,
    /// For each node below: the longest time without a new frame, or longest run of frames that never came.
    gaps_us: Vec<u64>,
    gap: Delays,
}

#[derive(Debug, Serialize)]
struct AttackReport {
    name: String,
    behaviour: &'static str,
    /// Honest children it attacked, and how many of them barred it, left it for another reason, or kept it.
    children: usize,
    barred: usize,
    left: usize,
    kept: usize,
}

pub fn judge(
    scenario: &Scenario,
    observations: &Observations,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    /// Allows for the shaper's burst and for sampling a second late.
    const LIMIT_TOLERANCE: f64 = 1.05;
    const SATURATED: f64 = 0.85;
    /// Longer than this, it was the publisher that froze. A stall while nodes join is felt long after.
    const MAX_SCHEDULE_LAG_US: u64 = 500_000;

    let Observations {
        host,
        publisher,
        viewers,
        upload,
        silenced,
        roamed,
        relayed,
    } = observations;
    let window_us = match &upload[..] {
        [(start, _), .., (end, _)] => *start..*end,
        _ => anyhow::bail!("no samples"),
    };
    let has_ended = viewers.iter().chain([publisher]).any(|node| node.has_ended);
    let publisher_log = publisher.log()?;
    let published = &publisher_log.frames;
    let logs = viewers.iter().map(Node::log);
    let logs = logs.collect::<anyhow::Result<Vec<_>>>()?;

    let was_silenced = |index| {
        let mut events = silenced.iter();
        events.any(|event| window_us.contains(&event.at_us) && event.nodes.contains(&index))
    };
    let judged: Vec<usize> = (0..viewers.len())
        .filter(|index| viewers[*index].hostile.is_none() && !was_silenced(*index))
        .collect();
    let publisher = publisher_report(publisher.link, published, upload, &window_us);
    let window_s = (window_us.end - window_us.start) as f64 / 1e6;
    let over_payload =
        |bytes| kbit_per_s(bytes, window_us.end - window_us.start) / publisher.payload_kbit_per_s;
    let reports: Vec<ViewerReport> = viewers
        .iter()
        .zip(&logs)
        .enumerate()
        .map(|(index, (viewer, log))| {
            let delivery = delivery(published, &log.frames, &window_us);
            let first = log.frames.first();
            let moves = log.parents.iter().filter(|(at, _)| window_us.contains(at));
            ViewerReport {
                name: viewer.name.clone(),
                peer: log.peer.clone(),
                link: viewer.link,
                access: viewer.access,
                hostile: viewer.hostile,
                was_silenced: was_silenced(index),
                startup_us: first.map(|first| first.logged_us - viewer.started_us),
                depth: depth(&logs, &publisher_log.peer, index, window_us.start),
                is_phone: viewer.is_phone,
                limited: viewer.limited.clone(),
                received_over_payload: over_payload(viewer.traffic.received),
                sent_over_payload: over_payload(viewer.traffic.sent),
                cpu_percent: viewer.usage.cpu_ms as f64 / 10.0 / window_s,
                wakeups_per_s: viewer.usage.wakeups as f64 / window_s,
                peak_memory_mb: viewer.usage.peak_memory_kb as f64 / 1024.0,
                children: logs
                    .iter()
                    .filter(|child| child.had_parent(&log.peer, &window_us))
                    .count(),
                moves: moves.count(),
                delay: Delays::of(&delivery.delays_us),
                delivery,
                longest_gap_us: log.longest_gap_us(&window_us),
                bad_frames: bad_frames(published, &log.frames),
                barred: log.barred.clone(),
            }
        })
        .collect();
    let of_judged = || judged.iter().map(|index| &reports[*index]);

    let delay = Delays::of(of_judged().flat_map(|viewer| &viewer.delivery.delays_us));
    let startup: Vec<Option<u64>> = of_judged().map(|viewer| viewer.startup_us).collect();
    let mut depths = BTreeMap::new();
    for depth in of_judged().filter_map(|viewer| viewer.depth) {
        *depths.entry(depth).or_default() += 1;
    }
    let full = of_judged().filter(|viewer| viewer.delivery.is_full());
    let viewers_with_full_stream = full.count();
    let silenced: Vec<SilencedReport> = silenced
        .iter()
        .map(|event| silenced_report(event, viewers, &logs, published))
        .collect();
    let roaming_gap_us =
        roamed.map(|roamed| gap_after(roamed.at_us, &logs[roamed.index], published));
    let phones = || reports.iter().filter(|viewer| viewer.is_phone);
    let has_phones = phones().next().is_some();
    let attacks = viewers.iter().zip(&reports);
    let attacks = attacks
        .filter_map(|(viewer, report)| attack_report(viewer, &report.peer, &reports).transpose())
        .collect::<anyhow::Result<Vec<_>>>()?;

    let is_honest = |peer: &str| {
        let hostile = reports.iter().filter(|viewer| viewer.hostile.is_some());
        !hostile
            .map(|viewer| &viewer.peer)
            .any(|hostile| hostile == peer)
    };
    let honest_logs = logs.iter().zip(viewers);
    let honest_logs = honest_logs.filter(|(_, viewer)| viewer.hostile.is_none());
    let mut honest_logs = honest_logs.map(|(log, _)| log).chain([&publisher_log]);
    let single = silenced.iter().filter(|event| event.nodes.len() == 1);
    let limit = f64::from(publisher.link.up_kbit);

    let full_stream = viewers_with_full_stream == judged.len();
    let is_control = scenario.is_control;
    let has_silence = !silenced.is_empty();
    let has_attacks = !attacks.is_empty();
    let check = |name, pass, required| Check {
        name,
        pass,
        required,
    };
    let valid = [
        publisher.upload_peak_kbit_per_s <= limit * LIMIT_TOLERANCE,
        host.kept_up() && publisher.schedule_lag_max_us <= MAX_SCHEDULE_LAG_US,
    ];
    let checks = vec![
        check("the publisher stayed within its link", valid[0], true),
        check("the host kept up", valid[1], true),
        check("every program ran to the end", !has_ended, !is_control),
        // While nodes vanish, the frame gap is judged instead.
        check(
            "full stream",
            full_stream != is_control,
            !scenario.disturbs_window(),
        ),
        check(
            "95% of frames within 2 s",
            delay.p95_us.is_some_and(|p95| p95 < MAX_DELAY_P95_US),
            scenario.judges_delay(),
        ),
        check(
            "all have a first frame within 10 s",
            startup
                .iter()
                .all(|start| start.is_some_and(|start| start <= MAX_START_US)),
            scenario.judges_start(),
        ),
        check(
            "publisher sent at most 3 copies",
            publisher.upload_over_payload <= MAX_UPLOAD_OVER_PAYLOAD,
            !is_control && scenario.viewers > 2,
        ),
        check(
            "the publisher's link was full",
            publisher.upload_kbit_per_s >= limit * SATURATED,
            is_control,
        ),
        check(
            "gap of 2 s at most below one silent node",
            single
                .flat_map(|event| &event.gaps_us)
                .all(|gap| *gap <= MAX_GAP_US),
            has_silence,
        ),
        check(
            "gap of 3 s at most after changing networks",
            roaming_gap_us.is_none_or(|gap| gap <= MAX_ROAMING_GAP_US),
            roamed.is_some(),
        ),
        check(
            "a viewer that shares nothing receives at most 1.15 times the payload and sends 5% of it",
            phones().all(|phone| {
                phone.received_over_payload <= MAX_RECEIVED && phone.sent_over_payload <= MAX_SENT
            }),
            has_phones,
        ),
        check(
            "a viewer without children takes at most 5% of a core and 64 MB",
            of_judged()
                .filter(|viewer| viewer.children == 0)
                .all(|viewer| {
                    viewer.cpu_percent <= MAX_CPU_PERCENT && viewer.peak_memory_mb <= MAX_MEMORY_MB
                }),
            has_phones,
        ),
        check(
            "no media went through a relay",
            relayed.is_none_or(|relayed| {
                let stream = publisher.payload_kbit_per_s * 1000.0 / 8.0;
                let frames = logs.iter().flat_map(|log| &log.frames);
                let received: u64 = frames.map(|frame| frame.payload).sum();
                (relayed.peak_bytes_per_s as f64) < stream
                    && (relayed.total_bytes as f64) < received as f64 * MAX_RELAYED
            }),
            relayed.is_some(),
        ),
        check(
            "no bad frame was played",
            of_judged().all(|viewer| viewer.bad_frames == 0),
            true,
        ),
        check(
            "no honest node was barred",
            honest_logs.all(|log| log.barred.iter().all(|(peer, _)| !is_honest(peer))),
            true,
        ),
        check(
            "every hostile peer had children to attack",
            attacks.iter().all(|attack| attack.children > 0),
            has_attacks,
        ),
        check(
            "nobody kept a peer that sent a bad frame",
            attacks.iter().all(|attack| {
                // A child may leave for another reason just before the first bad frame reaches it.
                attack.kept == 0 && (attack.behaviour == "stall" || attack.barred > 0)
            }),
            has_attacks,
        ),
    ];
    let verdict = if !valid.iter().all(|valid| *valid) {
        Verdict::Invalid
    } else if checks.iter().all(|check| check.pass || !check.required) {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    for check in checks.iter().filter(|check| !check.pass) {
        let weight = if check.required {
            "FAILED"
        } else {
            "not met, not required"
        };
        println!("{weight}: {}", check.name);
    }
    let report = Report {
        checks,
        host: host.clone(),
        publisher,
        viewers_judged: judged.len(),
        viewers_with_full_stream,
        delay,
        startup: Delays::of(&startup),
        depth: depths,
        silenced,
        roaming_gap_us,
        attacks,
        relayed: *relayed,
        viewers: reports,
    };
    println!(
        "full {}/{}, delay {:?}, upload {:.2}x, startup {:?}, depth {:?}",
        report.viewers_with_full_stream,
        report.viewers_judged,
        report.delay,
        report.publisher.upload_over_payload,
        report.startup,
        report.depth
    );
    for event in &report.silenced {
        println!(
            "{} silent, {} below: gap {:?}",
            event.nodes.len(),
            event.below,
            event.gap
        );
    }
    if let Some(gap) = report.roaming_gap_us {
        println!("changed networks: gap {gap} us");
    }
    if has_phones {
        print_usage(&report.viewers);
    }
    if let Some(relayed) = &report.relayed {
        println!("{relayed:?}");
    }
    for attack in &report.attacks {
        println!("{attack:?}");
    }
    Ok((verdict, serde_json::to_value(report)?))
}

/// The worst of each figure, for phones and for others by their number of children.
fn print_usage(viewers: &[ViewerReport]) {
    let mut groups: BTreeMap<(bool, usize), Vec<&ViewerReport>> = BTreeMap::new();
    for viewer in viewers {
        let group = (!viewer.is_phone, viewer.children);
        groups.entry(group).or_default().push(viewer);
    }
    for ((is_other, children), group) in groups {
        let worst = |figure: fn(&ViewerReport) -> f64| {
            let figures = group.iter().map(|viewer| figure(viewer));
            figures.fold(0.0, f64::max)
        };
        println!(
            "{} {} with {children} children: cpu {:.1}%, {:.0} wakeups/s, {:.1} MB, received {:.3}x, sent {:.3}x",
            group.len(),
            if is_other { "viewers" } else { "phones" },
            worst(|viewer| viewer.cpu_percent),
            worst(|viewer| viewer.wakeups_per_s),
            worst(|viewer| viewer.peak_memory_mb),
            worst(|viewer| viewer.received_over_payload),
            worst(|viewer| viewer.sent_over_payload),
        );
    }
}

/// Hops from the publisher at `time_us`. `None` if the chain of parents does not lead there.
fn depth(logs: &[NodeLog], publisher: &str, viewer: usize, time_us: u64) -> Option<usize> {
    let mut log = &logs[viewer];
    for depth in 1..=logs.len() {
        let parent = log.parent_at(time_us)?;
        if parent == publisher {
            return Some(depth);
        }
        log = logs.iter().find(|log| log.peer == parent)?;
    }
    None
}

fn bad_frames(published: &[Entry], played: &[Entry]) -> usize {
    let original = |entry: &Entry| (entry.group, entry.frame, entry.published_us, entry.hash);
    let published: std::collections::BTreeSet<_> = published.iter().map(original).collect();
    played
        .iter()
        .filter(|entry| !published.contains(&original(entry)))
        .count()
}

fn silenced_report(
    event: &Silenced,
    viewers: &[Node],
    logs: &[NodeLog],
    published: &[Entry],
) -> SilencedReport {
    let gap = |index: &usize| gap_after(event.at_us, &logs[*index], published);
    let mut gaps_us: Vec<u64> = event.below.iter().map(gap).collect();
    gaps_us.sort_unstable();
    SilencedReport {
        nodes: event
            .nodes
            .iter()
            .map(|index| viewers[*index].name.clone())
            .collect(),
        below: event.below.len(),
        gap: Delays::of(&gaps_us.iter().map(|gap| Some(*gap)).collect::<Vec<_>>()),
        gaps_us,
    }
}

/// The longest time without a new frame, or longest run of frames that never came, after something happened.
fn gap_after(at_us: u64, log: &NodeLog, published: &[Entry]) -> u64 {
    /// Long enough to include recovery, and to see frames that arrive late.
    const AFTER_US: u64 = 15_000_000;

    let span = at_us..at_us + AFTER_US;
    // The last frame before it starts the gap.
    let mut frames = log.frames.iter();
    let last = frames.rfind(|entry| entry.logged_us <= at_us);
    let start = last.map_or(at_us, |last| last.logged_us);
    log.longest_gap_us(&(start..span.end))
        .max(longest_hole_us(published, &log.frames, &span))
}

fn attack_report(
    viewer: &Node,
    peer: &str,
    reports: &[ViewerReport],
) -> anyhow::Result<Option<AttackReport>> {
    let Some(behaviour) = viewer.hostile else {
        return Ok(None);
    };
    let mut children = BTreeMap::new();
    for (child, how) in viewer.attacks()? {
        let honest = |report: &&ViewerReport| report.hostile.is_none() && report.peer == child;
        let Some(report) = reports.iter().find(honest) else {
            continue;
        };
        // The child's own log decides. The attacker may not see how the connection ended.
        let has_barred = report.barred.iter().any(|(barred, _)| barred == peer);
        children.insert(child, if has_barred { "barred".to_owned() } else { how });
    }
    let count = |how: &str| children.values().filter(|ended| *ended == how).count();
    Ok(Some(AttackReport {
        name: viewer.name.clone(),
        behaviour,
        children: children.len(),
        barred: count("barred"),
        left: count("left"),
        kept: count("kept"),
    }))
}

fn publisher_report(
    link: Link,
    published: &[Entry],
    upload: &[(u64, u64)],
    window_us: &Range<u64>,
) -> PublisherReport {
    let in_window = published
        .iter()
        .filter(|entry| window_us.contains(&entry.published_us));
    let payload: u64 = in_window.map(|entry| entry.payload).sum();
    let length_us = window_us.end - window_us.start;
    let payload_kbit_per_s = kbit_per_s(payload, length_us);
    let sent = upload.last().map_or(0, |(_, bytes)| *bytes) - upload[0].1;
    let upload_kbit_per_s = kbit_per_s(sent, length_us);
    let peaks = upload
        .windows(2)
        .map(|pair| kbit_per_s(pair[1].1 - pair[0].1, pair[1].0 - pair[0].0));
    PublisherReport {
        link,
        payload_kbit_per_s,
        upload_kbit_per_s,
        upload_peak_kbit_per_s: peaks.fold(0.0, f64::max),
        upload_over_payload: upload_kbit_per_s / payload_kbit_per_s,
        schedule_lag_max_us: schedule_lag_max_us(published),
    }
}

fn kbit_per_s(bytes: u64, us: u64) -> f64 {
    bytes as f64 * 8000.0 / us as f64
}

/// Compares publication times with a perfectly even frame rate anchored at the most punctual frame.
fn schedule_lag_max_us(published: &[Entry]) -> u64 {
    let offsets = published.iter().enumerate().map(|(index, entry)| {
        let due = index as u64 * 1_000_000 / u64::from(FRAMES_PER_SECOND);
        entry.published_us.saturating_sub(due)
    });
    let (first, last) = offsets.fold((u64::MAX, 0), |(first, last), at| {
        (first.min(at), last.max(at))
    });
    last.saturating_sub(first)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_pause_of_the_publisher_shows() {
        let entry = |published_us| Entry {
            logged_us: 0,
            published_us,
            group: 0,
            frame: 0,
            payload: 0,
            hash: 0,
        };
        let mut published: Vec<Entry> = (0..90).map(|i| entry(7 + i * 100_000 / 3)).collect();
        assert!(schedule_lag_max_us(&published) < 1_000);
        // It catches up at once.
        for late in &mut published[30..45] {
            late.published_us = 7 + 1_500_000;
        }
        assert_eq!(schedule_lag_max_us(&published), 500_000);
    }
}
