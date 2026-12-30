// SPDX-License-Identifier: AGPL-3.0-only

//! People watch in a browser while the publisher's line is dead for a minute or more, as when its router starts again.

use std::collections::{BTreeMap, BTreeSet};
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

#[derive(Debug, Serialize)]
struct Viewer {
    kind: Kind,
    outage_s: u64,
    pictures_before: usize,
    /// From when the line was back until the next picture.
    back_ms: Option<f64>,
    pictures_after: usize,
    messages: BTreeSet<String>,
}

pub async fn run(galt: &Path, page: &Path, dir: &Path) -> anyhow::Result<(Verdict, Value)> {
    let host = HostProbe::start();
    let mut measuring = JoinSet::new();
    for seconds in [60, 180] {
        let dir = dir.join(seconds.to_string());
        let (galt, page) = (galt.to_owned(), page.to_owned());
        measuring.spawn(async move { measure(seconds, &galt, &page, &dir).await });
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
            all(|viewer| viewer.pictures_before > 100),
        ),
        (
            "the picture is back within 15 s, and nobody has to do anything",
            all(|viewer| viewer.back_ms.is_some_and(|ms| ms <= MAX_BACK_MS)),
        ),
        ("it goes on", all(|viewer| viewer.pictures_after > 600)),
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
    let mut viewers = Vec::new();
    for browser in &mut browsers {
        browser.stop().await?;
        let reports = browser.reports();
        let pictures = reports.iter().flat_map(|report| &report.sight.pictures);
        let pictures: Vec<f64> = pictures.map(|picture| picture.0).collect();
        let back = pictures.iter().find(|at| **at >= restored);
        viewers.push(Viewer {
            kind: browser.kind,
            outage_s,
            pictures_before: pictures.iter().filter(|at| **at < died).count(),
            back_ms: back.map(|at| at - restored),
            pictures_after: pictures.iter().filter(|at| **at >= restored).count(),
            messages: reports.into_iter().map(|r| r.sight.message).collect(),
        });
    }
    broadcast.stop().await?;
    Ok(viewers)
}
