// SPDX-License-Identifier: AGPL-3.0-only

//! People watch in a browser while the publisher's line is dead for some seconds, or for minutes, as when its router
//! starts again.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::Path;
use std::time::Duration;

use serde::Serialize;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio::time::sleep;

use super::broadcast::{Broadcast, publisher};
use super::browser::{Browser, Kind, View};
use super::home;
use crate::host::HostProbe;
use crate::network::{Access, Network, restore, silence};
use crate::relay::Relay;
use crate::server::judge;
use crate::{Verdict, now_us};

const BEFORE: Duration = Duration::from_secs(20);
const AFTER: Duration = Duration::from_secs(60);
const MAX_BACK_MS: f64 = 15_000.0;
/// How long the page may still show what it had when the line died, but never more than half of the outage.
const REST_MS: f64 = 15_000.0;
/// How long before the outage the picture has to move, and the longest that it may stand still then and after it is back.
const PROOF_MS: f64 = 5_000.0;
const MAX_GAP_MS: f64 = 3_000.0;

#[derive(Debug, Serialize)]
struct Viewer {
    kind: Kind,
    outage_s: u64,
    /// The longest time without a new picture just before.
    before_ms: f64,
    pictures_before: usize,
    /// Pictures shown although the line had been dead for a while.
    pictures_during: usize,
    /// From when the line was back until the next picture.
    back_ms: Option<f64>,
    /// The longest time without a new picture after that.
    gap_ms: Option<f64>,
    pictures_after: usize,
    messages: BTreeSet<String>,
}

pub async fn run(galt: &Path, page: &Path, dir: &Path) -> anyhow::Result<(Verdict, Value)> {
    let host = HostProbe::start();
    let mut measuring = JoinSet::new();
    // No more than two at a time, so that the computer keeps up.
    for outages in [vec![180], vec![60, 4]] {
        let (galt, page, dir) = (galt.to_owned(), page.to_owned(), dir.to_owned());
        measuring.spawn(async move {
            let mut viewers = Vec::new();
            for seconds in outages {
                let dir = dir.join(seconds.to_string());
                viewers.extend(measure(seconds, &galt, &page, &dir).await?);
            }
            anyhow::Ok(viewers)
        });
    }
    let mut viewers = Vec::new();
    while let Some(measured) = measuring.join_next().await {
        viewers.extend(measured??);
    }
    let host = host.finish()?;
    for viewer in &viewers {
        println!("{viewer:?}");
    }
    let all = |holds: fn(&Viewer) -> bool| viewers.iter().all(holds);
    let checks = BTreeMap::from([
        (
            "everybody watched before",
            all(|viewer| viewer.before_ms <= MAX_GAP_MS && viewer.pictures_before > 60),
        ),
        (
            "the picture is back within 15 s, and nobody has to do anything",
            all(|viewer| viewer.back_ms.is_some_and(|ms| ms <= MAX_BACK_MS)),
        ),
        (
            "the picture stood still during the outage",
            all(|viewer| viewer.pictures_during == 0),
        ),
        (
            "it goes on until the end",
            all(|viewer| {
                viewer.gap_ms.is_some_and(|ms| ms <= MAX_GAP_MS) && viewer.pictures_after > 600
            }),
        ),
    ]);
    let report = json!({ "checks": checks, "viewers": viewers, "host": host });
    Ok((judge(&checks, &host), report))
}

async fn measure(
    outage_s: u64,
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<Vec<Viewer>> {
    std::fs::create_dir_all(dir)?;
    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let mut browsers = Vec::new();
    for kind in [Kind::Chromium, Kind::Firefox] {
        let name = format!("{kind:?}").to_lowercase();
        let link = home(5_000, 20);
        browsers.push(Browser::new(&network, &name, kind, link, Access::Home, dir).await?);
    }
    let publisher = publisher(&network, dir).await?;
    let broadcast = Broadcast::start(publisher, &relay.args()?, 3, None, galt, dir).await?;
    for browser in &mut browsers {
        browser
            .open(page, &[&relay], &broadcast.link, View::Page)
            .await?;
    }
    sleep(BEFORE).await;
    let line = broadcast.publisher.link;
    let ms = || now_us() as f64 / 1e3;
    let died = ms();
    silence(&broadcast.publisher.device).await?;
    sleep(Duration::from_secs(outage_s)).await;
    restore(&broadcast.publisher.device, line).await?;
    let restored = ms();
    sleep(AFTER).await;
    let end = ms();
    let mut viewers = Vec::new();
    for browser in &mut browsers {
        browser.stop().await?;
        let reports = browser.reports();
        let pictures = reports.iter().flat_map(|report| &report.sight.pictures);
        let mut pictures: Vec<f64> = pictures.map(|picture| picture.0).collect();
        pictures.sort_by(f64::total_cmp);
        let back = pictures.iter().copied().find(|at| *at >= restored);
        // A short outage has to show that it stopped the picture, too.
        let rest = REST_MS.min(outage_s as f64 * 500.0);
        let dead = died + rest..restored;
        // The last second may not have been reported.
        let end = end - 2_000.0;
        let count = |span: Range<f64>| pictures.iter().filter(|at| span.contains(at)).count();
        viewers.push(Viewer {
            kind: browser.kind,
            outage_s,
            before_ms: longest_gap(&pictures, died - PROOF_MS..died),
            pictures_before: count(died - PROOF_MS..died),
            pictures_during: count(dead),
            back_ms: back.map(|at| at - restored),
            gap_ms: back.map(|at| longest_gap(&pictures, at..end)),
            pictures_after: count(restored..end),
            messages: reports.into_iter().map(|r| r.sight.message).collect(),
        });
    }
    broadcast.stop().await?;
    Ok(viewers)
}

/// The longest time within the span without any of these moments, which are in order.
fn longest_gap(moments: &[f64], span: Range<f64>) -> f64 {
    let within = moments.iter().copied().filter(|at| span.contains(at));
    let (mut last, mut longest) = (span.start, 0.0_f64);
    for at in within.chain([span.end]) {
        longest = longest.max(at - last);
        last = at;
    }
    longest
}
