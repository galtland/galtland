// SPDX-License-Identifier: AGPL-3.0-only

//! What happens on a line that is slower than the broadcast: to the viewer, and to everything else on it.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context;
use patchbay::Device;
use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::time::{Instant, interval, sleep};

use super::broadcast::{Broadcast, publisher};
use super::browser::{Browser, Kind, View};
use super::home;
use crate::Verdict;
use crate::host::HostProbe;
use crate::network::{Access, Link, Network, restore};
use crate::relay::Relay;

/// The broadcast has 4 Mbit/s.
const SLOW: Link = Link {
    up_kbit: 1_000,
    down_kbit: 3_000,
    delay_ms: 20,
    loss_pct: 0.0,
};
const BEFORE: Duration = Duration::from_secs(10);
/// Less than the page waits before it tries again.
const WATCHING: Duration = Duration::from_secs(40);
/// Then the line of the first browser is fast enough, and the page has to notice by itself.
const FAST: Link = Link {
    down_kbit: 20_000,
    ..SLOW
};
const RECOVERY: Duration = Duration::from_secs(30);
/// How soon the page has to say that the line is too slow.
const TOLD_MS: f64 = 30_000.0;

#[derive(Debug, Serialize)]
struct Viewer {
    kind: Kind,
    /// Whether a download goes on beside it.
    has_download: bool,
    /// From the first picture on.
    told_after_ms: Option<f64>,
    /// Longest times that the picture stood still until then.
    stops_ms: Vec<f64>,
    messages: BTreeSet<String>,
    /// Received by the page afterwards.
    kbit_per_s_afterwards: f64,
    before: Line,
    watching: Line,
    afterwards: Line,
}

/// How the rest of the line fared.
#[derive(Debug, Serialize)]
struct Line {
    /// Of a small packet every 100 ms. A lost one has none.
    round_trip_ms_median: Option<f64>,
    round_trip_ms_worst: Option<f64>,
    lost_percent: f64,
    download_kbit_per_s: f64,
}

pub async fn run(
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    let host = HostProbe::start();
    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let server = network.add("server", home(100_000, 10)).await?;
    let server = serve(&server).await?;
    let mut browsers = Vec::new();
    for (kind, has_download) in [(Kind::Chromium, false), (Kind::Firefox, true)] {
        let name = format!("{kind:?}").to_lowercase();
        let browser = Browser::new(&network, &name, kind, SLOW, Access::Home, dir).await?;
        browsers.push((browser, has_download));
    }
    let publisher = publisher(&network, dir).await?;
    let broadcast = Broadcast::start(publisher, &relay.args()?, 3, None, galt, dir).await?;
    let mut others = Vec::new();
    for (browser, has_download) in &browsers {
        others.push(Others::start(&browser.device, server, *has_download)?);
    }
    sleep(BEFORE).await;
    for (browser, _) in &mut browsers {
        browser
            .open(page, &[&relay], &broadcast.link, View::Page)
            .await?;
    }
    sleep(WATCHING).await;
    let mut viewers = Vec::new();
    for ((browser, has_download), others) in browsers.iter_mut().zip(&others) {
        viewers.push(judge(browser, *has_download, others)?);
    }
    let (first, _) = browsers.first_mut().context("there are two")?;
    restore(&first.device, FAST).await?;
    sleep(RECOVERY).await;
    let lately = now_ms() - 5_000.0;
    let reports = first.reports();
    let pictures = reports.iter().flat_map(|report| &report.sight.pictures);
    let last = pictures.filter(|picture| picture.0 > lately).count();
    println!("pictures in the last five seconds, on a line that got faster: {last}");
    for (browser, _) in &mut browsers {
        browser.stop().await?;
    }
    broadcast.stop().await?;
    let host = host.finish()?;
    for viewer in &viewers {
        println!("{viewer:#?}");
    }
    let is_right = |viewer: &Viewer| {
        viewer.told_after_ms.is_some_and(|ms| ms <= TOLD_MS) && viewer.kbit_per_s_afterwards < 50.0
    };
    let verdict = if !host.kept_up() {
        Verdict::Invalid
    } else if viewers.iter().all(is_right) && last > 100 {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    Ok((
        verdict,
        serde_json::json!({"viewers": viewers, "pictures_after_recovery": last, "host": host}),
    ))
}

fn judge(browser: &Browser, has_download: bool, others: &Others) -> anyhow::Result<Viewer> {
    let reports = browser.reports();
    let end = reports.last().context("the page reported nothing")?.now as f64;
    let begun = reports[0].now as f64;
    let pictures: Vec<f64> = reports
        .iter()
        .flat_map(|report| report.sight.pictures.iter().map(|picture| picture.0))
        .collect();
    let told = reports
        .iter()
        .find(|report| report.sight.message.contains("too slow"));
    let told_at = told.map_or(end, |report| report.now as f64);
    let first = pictures.first().copied();
    let stood = pictures.windows(2).map(|pair| pair[1] - pair[0]);
    let mut stops: Vec<f64> = stood.filter(|ms| *ms > 250.0).collect();
    stops.sort_by(|a, b| b.total_cmp(a));
    // Whatever was on its way when the page left is over soon.
    let quiet = told_at + 3_000.0;
    let mut late = reports.iter().filter(|report| report.now as f64 > quiet);
    let received = late.next().zip(reports.last()).map_or(0.0, |(from, to)| {
        let bytes = to.sight.payload - from.sight.payload;
        bytes * 8.0 / (to.now - from.now).max(1) as f64
    });
    Ok(Viewer {
        kind: browser.kind,
        has_download,
        told_after_ms: told.and(first).map(|first| told_at - first),
        stops_ms: stops,
        messages: reports.iter().map(|r| r.sight.message.clone()).collect(),
        kbit_per_s_afterwards: received,
        before: others.during(0.0..begun),
        watching: others.during(begun..told_at),
        afterwards: others.during(quiet..end),
    })
}

type Shared<T> = Arc<Mutex<Vec<T>>>;

/// Other traffic on the line of a browser.
struct Others {
    /// When a small packet left, and how long its answer took.
    echoes: Shared<(f64, Option<f64>)>,
    /// When how many bytes came.
    downloaded: Shared<(f64, usize)>,
}

impl Others {
    fn start(device: &Device, server: SocketAddr, has_download: bool) -> anyhow::Result<Self> {
        let others = Self {
            echoes: Arc::default(),
            downloaded: Arc::default(),
        };
        let echoes = others.echoes.clone();
        device.spawn(async move |_| {
            let socket = UdpSocket::bind("0.0.0.0:0").await?;
            socket.connect(server).await?;
            let mut every = interval(Duration::from_millis(100));
            let begun = Instant::now();
            let mut packet = [0; 8];
            loop {
                tokio::select! {
                    _ = every.tick() => {
                        let mut echoes = echoes.lock().unwrap_or_else(PoisonError::into_inner);
                        socket.try_send(&(echoes.len() as u64).to_be_bytes())?;
                        echoes.push((now_ms(), None));
                    }
                    received = socket.recv(&mut packet) => {
                        received?;
                        let mut echoes = echoes.lock().unwrap_or_else(PoisonError::into_inner);
                        if let Some(echo) = echoes.get_mut(u64::from_be_bytes(packet) as usize) {
                            echo.1 = Some(now_ms() - echo.0);
                        }
                    }
                }
                if begun.elapsed() > Duration::from_secs(600) {
                    return anyhow::Ok(());
                }
            }
        })?;
        if has_download {
            let downloaded = others.downloaded.clone();
            device.spawn(async move |_| {
                let mut stream = TcpStream::connect(server).await?;
                let mut buffer = vec![0; 1 << 16];
                loop {
                    let len = stream.read(&mut buffer).await?;
                    if len == 0 {
                        return anyhow::Ok(());
                    }
                    let mut downloaded = downloaded.lock().unwrap_or_else(PoisonError::into_inner);
                    downloaded.push((now_ms(), len));
                }
            })?;
        }
        Ok(others)
    }

    fn during(&self, span: Range<f64>) -> Line {
        let echoes = self.echoes.lock().unwrap_or_else(PoisonError::into_inner);
        let echoes = echoes.iter().filter(|(at, _)| span.contains(at));
        let answers: Vec<Option<f64>> = echoes.map(|(_, answer)| *answer).collect();
        let mut times: Vec<f64> = answers.iter().copied().flatten().collect();
        times.sort_by(f64::total_cmp);
        let downloaded = self
            .downloaded
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let within: Vec<_> = downloaded
            .iter()
            .filter(|(at, _)| span.contains(at))
            .collect();
        let bytes: usize = within.iter().map(|(_, len)| len).sum();
        let ends = within.first().zip(within.last());
        let ms = ends.map_or(1.0, |(first, last)| (last.0 - first.0).max(1.0));
        Line {
            round_trip_ms_median: times.get(times.len() / 2).copied(),
            round_trip_ms_worst: times.last().copied(),
            lost_percent: (answers.len() - times.len()) as f64 * 100.0
                / answers.len().max(1) as f64,
            download_kbit_per_s: bytes as f64 * 8.0 / ms,
        }
    }
}

/// Answers small packets, and sends whoever connects as much as fits.
async fn serve(device: &Device) -> anyhow::Result<SocketAddr> {
    const PORT: u16 = 7000;

    let addr = SocketAddr::from((device.ip().context("it has an address")?, PORT));
    device.spawn(async move |_| {
        let socket = UdpSocket::bind(addr).await?;
        let mut packet = [0; 1_500];
        loop {
            let (len, from) = socket.recv_from(&mut packet).await?;
            socket.send_to(&packet[..len], from).await?;
        }
        #[allow(unreachable_code)]
        anyhow::Ok(())
    })?;
    device.spawn(async move |_| {
        let listener = TcpListener::bind(addr).await?;
        loop {
            let (mut stream, _) = listener.accept().await?;
            tokio::spawn(async move { while stream.write_all(&[0; 1 << 14]).await.is_ok() {} });
        }
        #[allow(unreachable_code)]
        anyhow::Ok(())
    })?;
    Ok(addr)
}

fn now_ms() -> f64 {
    crate::now_us() as f64 / 1e3
}
