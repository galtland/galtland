// SPDX-License-Identifier: AGPL-3.0-only

//! Whether browsers really show and play what was published: every picture by its number, some of them point by point,
//! and each beep against the picture it belongs to.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use serde::Serialize;
use tokio::process::Command;
use tokio::time::{Instant, sleep, sleep_until};

use super::broadcast::{Broadcast, CLIP, FRAMES_PER_S, publisher};
use super::browser::{Browser, Kind, Picture, Report, View};
use super::home;
use super::remote::Remote;
use super::touch::UPRIGHT;
use crate::Verdict;
use crate::host::HostProbe;
use crate::limits::{Cgroups, Usage, anonymous_mb};
use crate::measure::{DEADLINE_US, Entry, delivery};
use crate::network::{Access, Network};
use crate::relay::Relay;
use crate::swarm::{PHONE, PHONE_CPU_PERCENT};

/// Who watches.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Viewers {
    /// Chromium and Firefox at home.
    Computers,
    /// Both on a phone's link behind a carrier's router, each with a quarter of one core for everything it does, and a
    /// Chromium with a phone's screen whose page runs at a quarter of the speed.
    Phones,
}

/// One of them.
struct Viewer {
    browser: Browser,
    remote: Option<Remote>,
    memory_mb: Vec<u64>,
}

/// A shorter run says nothing about memory.
const LONG_S: u64 = 1_500;

/// Of a piece of a picture: columns, rows and colors.
const PIECE: usize = 64 * 36 * 3;

#[derive(Debug, Serialize)]
struct Shown {
    name: String,
    kind: Kind,
    first_frame_ms: Option<u64>,
    /// Frames of all kinds that were published after its first, and those that came within the deadline.
    frames: usize,
    on_time_percent: f64,
    /// Pictures that it showed, of those that were published meanwhile, and of these the ones within the deadline.
    pictures: usize,
    shown_percent: f64,
    shown_percent_from_file: f64,
    shown_on_time_percent: f64,
    behind_ms_median: f64,
    behind_ms_worst: f64,
    /// The longest time that a picture stood still, and how often one did for more than a quarter of a second.
    longest_stop_ms: f64,
    stops: usize,
    /// At the end.
    last_picture_ms_ago: f64,
    /// Pictures that came before one that belongs before them, of those whose number was read.
    out_of_order: usize,
    /// How much some of them resemble the same picture of the clip, in dB, and the most that one resembles another.
    compared: usize,
    likeness_db_worst: f64,
    likeness_db_median: f64,
    likeness_db_to_others: f64,
    beeps: usize,
    beeps_expected: usize,
    /// How much later than its picture a beep was heard, and the median when the browser plays the clip from a file.
    sound_after_picture_ms_from_file: f64,
    sound_after_picture_ms_median: f64,
    sound_after_picture_ms_worst: f64,
    received_per_payload: f64,
    /// That the page did not expect.
    errors: Vec<String>,
    messages: BTreeSet<String>,
    /// Of one core.
    cpu_percent: f64,
    /// What all its processes hold, every ten seconds.
    memory_mb: Vec<u64>,
    /// From the middle third of the time to the last.
    memory_growth_percent: f64,
}

impl Shown {
    /// Lips are off when a file is not. Whatever the browser and this measurement add is in both.
    fn sound_ms_off(&self) -> f64 {
        self.sound_after_picture_ms_median - self.sound_after_picture_ms_from_file
    }

    fn is_right(&self, viewers: Viewers, seconds: u64) -> bool {
        let plays = match viewers {
            Viewers::Computers => {
                self.is_perfect() && (seconds < LONG_S || self.memory_growth_percent < 5.0)
            }
            Viewers::Phones => {
                self.on_time_percent >= 95.0
                    && self.shown_on_time_percent >= 95.0
                    && self.last_picture_ms_ago <= 2_000.0
            }
        };
        plays && self.errors.is_empty()
    }

    fn is_perfect(&self) -> bool {
        self.on_time_percent >= 99.9
            && self.shown_on_time_percent >= 99.9
            && self.shown_percent >= self.shown_percent_from_file - 10.0
            && self.longest_stop_ms <= 2_000.0
            && self.out_of_order == 0
            && self.compared > 0
            && self.likeness_db_worst >= 25.0
            && self.likeness_db_worst > self.likeness_db_to_others
            && self.beeps * 100 >= self.beeps_expected * 95
            && self.sound_ms_off().abs() <= 45.0
            // Less than one was not measured.
            && (1.0..=1.2).contains(&self.received_per_payload)
    }
}

/// `source` streams the clip in place of `ffmpeg`.
pub async fn run(
    who: Viewers,
    seconds: u64,
    source: Option<&Path>,
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let cgroups = Cgroups::new()?;
    let (link, access, cpu_percent) = match who {
        Viewers::Computers => (home(5_000, 20), Access::Home, 400),
        Viewers::Phones => (PHONE, Access::Carrier, PHONE_CPU_PERCENT),
    };
    let mut viewers = Vec::new();
    for (name, kind, cpu_percent) in [
        ("chromium", Kind::Chromium, cpu_percent),
        ("firefox", Kind::Firefox, cpu_percent),
        ("slowed", Kind::Chromium, 400),
    ] {
        let is_slowed = name == "slowed";
        if is_slowed && who == Viewers::Computers {
            continue;
        }
        let mut browser = Browser::new(&network, name, kind, link, access, dir).await?;
        browser.cgroup = Some(cgroups.limited(name, cpu_percent, 4_096)?);
        browser.is_slow = who == Viewers::Phones;
        let remote = if is_slowed {
            Some(browser.steer().await?)
        } else {
            None
        };
        viewers.push(Viewer {
            browser,
            remote,
            memory_mb: Vec::new(),
        });
    }
    let publisher = publisher(&network, dir).await?;
    let mut broadcast = Broadcast::start(publisher, &relay.args()?, 3, source, galt, dir).await?;
    // OBS takes a while to begin. Meanwhile the browsers play the clip from a file.
    for viewer in viewers.iter_mut().filter(|viewer| viewer.remote.is_none()) {
        let file = View::File(&broadcast.clip);
        viewer.browser.open(page, &[&relay], "", file).await?;
    }
    sleep(Duration::from_secs(18)).await;
    let mut from_file = Vec::new();
    for Viewer { browser, .. } in &mut viewers {
        from_file.push(Control::of(&browser.reports()));
        browser.stop().await?;
    }

    let host = HostProbe::start();
    let mut before = Vec::new();
    for viewer in &mut viewers {
        before.push(viewer.cpu_ms()?);
        viewer.watch(page, &relay, &broadcast.link).await?;
    }
    let begun = Instant::now();
    for second in 0..seconds {
        sleep_until(begun + Duration::from_secs(second + 1)).await;
        broadcast.is_on()?;
        for viewer in viewers.iter_mut().filter(|_| second % 10 == 9) {
            viewer.memory_mb.push(anonymous_mb(viewer.cgroup()?)?);
        }
    }
    let watched_ms = begun.elapsed().as_millis() as f64;
    let mut watched = Vec::new();
    for (viewer, before) in viewers.iter_mut().zip(before) {
        let cpu_percent = (viewer.cpu_ms()? - before) as f64 * 100.0 / watched_ms;
        watched.push((viewer.browser.reports(), cpu_percent));
    }
    for viewer in &mut viewers {
        viewer.browser.stop().await?;
    }
    let host = host.finish()?;
    let published = broadcast.publisher.log()?.frames;
    let mut shown = Vec::new();
    for ((viewer, (reports, cpu_percent)), from_file) in viewers.iter().zip(&watched).zip(from_file)
    {
        let judged = judge(viewer, reports, &published, &broadcast, from_file);
        shown.push(Shown {
            cpu_percent: *cpu_percent,
            ..judged.await?
        });
    }
    broadcast.stop().await?;
    for shown in &shown {
        println!("{shown:#?}");
    }
    let verdict = if !host.kept_up() {
        Verdict::Invalid
    } else if shown.iter().all(|shown| shown.is_right(who, seconds)) {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    let report = serde_json::json!({"seconds": seconds, "browsers": shown, "host": host});
    Ok((verdict, report))
}

impl Viewer {
    fn cgroup(&self) -> anyhow::Result<&Path> {
        self.browser.cgroup.as_deref().context("each has one")
    }

    fn cpu_ms(&self) -> anyhow::Result<u64> {
        Ok(Usage::of_cgroup(self.cgroup()?)?.cpu_ms)
    }

    async fn watch(&mut self, page: &Path, relay: &Relay, link: &str) -> anyhow::Result<()> {
        let Some(remote) = &mut self.remote else {
            return self.browser.open(page, &[relay], link, View::Page).await;
        };
        self.browser
            .open(page, &[relay], link, View::Steered)
            .await?;
        remote.attach().await?;
        remote.hold(UPRIGHT.0, UPRIGHT.1).await?;
        let slowly = serde_json::json!({"rate": 4});
        remote
            .call("Emulation.setCPUThrottlingRate", slowly)
            .await?;
        let url = serde_json::json!({"url": self.browser.url(link)});
        remote.call("Page.navigate", url).await?;
        let begun = Instant::now();
        while !self.browser.last().is_some_and(|r| r.sight.needs_press) {
            anyhow::ensure!(begun.elapsed().as_secs() < 30, "no button to begin");
            sleep(Duration::from_millis(100)).await;
        }
        remote.tap("begin").await
    }
}

/// From the middle third to the last one.
fn growth_percent(memory_mb: &[u64]) -> f64 {
    let third = memory_mb.len() / 3;
    let mean = |part: &[u64]| part.iter().sum::<u64>() as f64 / part.len() as f64;
    let (middle, last) = memory_mb[third..].split_at(third);
    (mean(last) / mean(middle) - 1.0) * 100.0
}

async fn judge(
    viewer: &Viewer,
    reports: &[Report],
    published: &[Entry],
    broadcast: &Broadcast,
    from_file: Control,
) -> anyhow::Result<Shown> {
    let sights = || reports.iter().map(|report| &report.sight);
    let received: Vec<Entry> = sights()
        .flat_map(|sight| &sight.arrivals)
        .map(|&(at, published, group, frame)| Entry {
            logged_us: (at * 1e3) as u64,
            published_us: (published * 1e3) as u64,
            group,
            frame,
            payload: 0,
            hash: 0,
        })
        .collect();
    let pictures = pictures(reports);
    let last = reports.iter().rfind(|report| report.error.is_none());
    let last = last.with_context(|| format!("{} reported nothing", viewer.browser.name))?;
    let first_us = received.first().map_or(0, |entry| entry.published_us);
    // What was published at the end may still have been on its way.
    let window = first_us..(last.now * 1_000).saturating_sub(DEADLINE_US);
    let delivered = delivery(published, &received, &window);

    let behind = |&(at, _, published): &Picture| at - published;
    let mut behinds: Vec<f64> = pictures.iter().map(behind).collect();
    behinds.sort_by(f64::total_cmp);
    let on_time = behinds.iter().filter(|ms| **ms * 1e3 <= DEADLINE_US as f64);
    let on_time = on_time.count();
    let stood = pictures.windows(2).map(|pair| pair[1].0 - pair[0].0);
    let ended = pictures.last().map(|picture| last.now as f64 - picture.0);
    let last_picture_ms_ago = ended.unwrap_or(f64::INFINITY);
    let stood: Vec<f64> = stood.chain(ended).collect();
    // Less than half a clip ahead is ahead.
    let is_back = |before: u32, after: u32| (after + CLIP - before) % CLIP > CLIP / 2;
    let numbered = numbered(&pictures);
    let steps = numbered.windows(2);
    let out_of_order = steps.filter(|pair| is_back(pair[0].1, pair[1].1)).count();
    let span_ms = match (pictures.first(), pictures.last()) {
        (Some(first), Some(last)) => last.0 - first.0,
        _ => 0.0,
    };

    let pieces = sights().flat_map(|sight| &sight.pieces);
    let (mut likeness, to_others) = likeness(pieces, broadcast).await?;
    likeness.sort_by(f64::total_cmp);
    let offsets = offsets(reports);
    let worst_offset = offsets
        .iter()
        .copied()
        .max_by(|a, b| a.abs().total_cmp(&b.abs()));

    Ok(Shown {
        name: viewer.browser.name.clone(),
        kind: viewer.browser.kind,
        first_frame_ms: last.first_ms,
        frames: delivered.expected,
        on_time_percent: percent(delivered.on_time, delivered.expected),
        pictures: pictures.len(),
        shown_percent: shown_percent(&pictures),
        shown_percent_from_file: from_file.shown_percent,
        shown_on_time_percent: percent(on_time, behinds.len()),
        behind_ms_median: median(&behinds),
        behind_ms_worst: behinds.last().copied().unwrap_or(f64::NAN),
        longest_stop_ms: stood.iter().copied().fold(0.0, f64::max),
        stops: stood.iter().filter(|ms| **ms > 250.0).count(),
        last_picture_ms_ago,
        out_of_order,
        compared: likeness.len(),
        likeness_db_worst: likeness.first().copied().unwrap_or(f64::NAN),
        likeness_db_median: median(&likeness),
        likeness_db_to_others: to_others,
        beeps: offsets.len(),
        beeps_expected: (span_ms / 1e3) as usize,
        sound_after_picture_ms_from_file: from_file.sound_after_picture_ms,
        sound_after_picture_ms_median: median(&offsets),
        sound_after_picture_ms_worst: worst_offset.unwrap_or(f64::NAN),
        received_per_payload: last.sight.received / last.sight.payload.max(1.0),
        errors: reports.iter().filter_map(|r| r.error.clone()).collect(),
        messages: sights().map(|sight| sight.message.clone()).collect(),
        cpu_percent: 0.0,
        memory_mb: viewer.memory_mb.clone(),
        memory_growth_percent: growth_percent(&viewer.memory_mb),
    })
}

/// How a browser plays the clip from a file, by the same measure.
struct Control {
    sound_after_picture_ms: f64,
    shown_percent: f64,
}

impl Control {
    fn of(reports: &[Report]) -> Self {
        Self {
            sound_after_picture_ms: median(&offsets(reports)),
            shown_percent: shown_percent(&pictures(reports)),
        }
    }
}

/// From when they begin to move. The first one is there before that, while the page waits for enough to play.
fn pictures(reports: &[Report]) -> Vec<Picture> {
    let pictures = reports.iter().flat_map(|report| &report.sight.pictures);
    let pictures: Vec<_> = pictures.copied().collect();
    let moving = pictures.windows(2).position(|pair| pair[0].2 != pair[1].2);
    pictures[moving.unwrap_or(0)..].to_vec()
}

/// When each showed whose number is known.
fn numbered(pictures: &[Picture]) -> Vec<(f64, u32)> {
    let numbered = pictures
        .iter()
        .map(|(at, number, _)| Some((*at, (*number)?)));
    numbered.flatten().collect()
}

/// Of the pictures between the first and the last.
fn shown_percent(pictures: &[Picture]) -> f64 {
    let ends = pictures.first().zip(pictures.last());
    let ms = ends.map_or(0.0, |(first, last)| last.2 - first.2);
    let published = (ms * f64::from(FRAMES_PER_S) / 1e3).round() as usize + 1;
    percent(pictures.len(), published)
}

/// How much later than its picture each beep was heard, sorted.
fn offsets(reports: &[Report]) -> Vec<f64> {
    let pictures = numbered(&pictures(reports));
    let beeps = reports.iter().flat_map(|report| &report.sight.beeps);
    let offsets = beeps.filter_map(|beep| offset(*beep, &pictures));
    let mut offsets: Vec<f64> = offsets.collect();
    offsets.sort_by(f64::total_cmp);
    offsets
}

fn percent(part: usize, whole: usize) -> f64 {
    part as f64 * 100.0 / whole.max(1) as f64
}

/// Of sorted values.
fn median(sorted: &[f64]) -> f64 {
    sorted.get(sorted.len() / 2).copied().unwrap_or(f64::NAN)
}

/// How much later than the picture that it belongs to a beep was heard. That picture may have been left out, so this
/// goes by the one that was shown at the time.
fn offset(beep: f64, pictures: &[(f64, u32)]) -> Option<f64> {
    let next = pictures.partition_point(|picture| picture.0 <= beep);
    let (at, number) = pictures[next.checked_sub(1)?];
    let frame_ms = 1e3 / f64::from(FRAMES_PER_S);
    let since_ms = f64::from(number % FRAMES_PER_S) * frame_ms;
    let offset = beep - (at - since_ms);
    // The next beep is as near as this one from half a second on.
    Some(if offset > 500.0 { offset - 1e3 } else { offset })
}

/// Signal to noise of each piece against the same picture of the clip, in dB, and the most against another one.
async fn likeness(
    pieces: impl Iterator<Item = &(u32, String)>,
    broadcast: &Broadcast,
) -> anyhow::Result<(Vec<f64>, f64)> {
    const EVERY: usize = 45;
    /// A mixer turns the picture into RGB and back, which smooths the edges between colors once. The stream has them so.
    const MIXED: &str = "scale=in_color_matrix=bt709:in_range=tv:sws_flags=bilinear+accurate_rnd+full_chroma_int,format=gbrp,scale=out_color_matrix=bt709:out_range=tv:sws_flags=bilinear+accurate_rnd+full_chroma_inp,format=yuv420p,";

    let mixed = if broadcast.is_mixed { MIXED } else { "" };
    let filter = format!(
        "select='not(mod(n,45))',{mixed}scale=in_color_matrix=bt709:in_range=tv,format=rgb24,crop=64:36"
    );
    let output = Command::new("ffmpeg")
        .args(["-v", "error", "-i"])
        .arg(&broadcast.clip)
        .args(["-vf", &filter, "-fps_mode", "passthrough"])
        .args(["-f", "rawvideo", "-pix_fmt", "rgb24", "-"])
        .stderr(Stdio::inherit())
        .output()
        .await?;
    let originals: Vec<&[u8]> = output.stdout.chunks_exact(PIECE).collect();
    let (mut to_same, mut to_others) = (Vec::new(), 0.0f64);
    for (number, pixels) in pieces {
        let shown = data_encoding::HEXLOWER.decode(pixels.as_bytes())?;
        anyhow::ensure!(shown.len() == PIECE, "a piece of another size");
        let to = |original: &&[u8]| {
            let squares = original.iter().zip(&shown);
            let squares = squares.map(|(a, b)| f64::from(a.abs_diff(*b)).powi(2));
            let mean = squares.sum::<f64>() / PIECE as f64;
            10.0 * (255.0 * 255.0 / mean.max(1e-9)).log10()
        };
        let index = *number as usize / EVERY;
        // No picture of the clip has such a number if there is none.
        to_same.push(originals.get(index).map_or(0.0, to));
        let next = &originals[(index + 1) % originals.len()];
        to_others = to_others.max(to(next));
    }
    Ok((to_same, to_others))
}
