// SPDX-License-Identifier: AGPL-3.0-only

//! The page on a phone's screen: what a finger can press, turning the phone, putting it away, a line that breaks, a clock
//! that is wrong, and another network.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::time::{Instant, sleep};

use super::broadcast::{Broadcast, publisher};
use super::browser::{Browser, Kind, Picture, View};
use super::home;
use super::remote::Remote;
use crate::Verdict;
use crate::network::{Access, Link, Network, restore, silence};
use crate::relay::Relay;

/// What a phone shows of a page, in its own units.
pub const UPRIGHT: (u32, u32) = (390, 844);
const SIDEWAYS: (u32, u32) = (844, 390);
/// How soon there has to be a live picture after each touch.
const SOON: Duration = Duration::from_secs(5);
/// After three seconds without a line. The gateway sends what was missed first.
const SOON_AFTER_BREAK: Duration = Duration::from_secs(8);
const BREAK: &str = "broken line";
/// The page stops the download ten seconds after nobody watches any more.
const LONG: Duration = Duration::from_secs(14);

/// Everything to press is within the screen and as large as a finger, and nothing is wider than the screen.
const FITS: &str = "(() => {
  const all = [...document.querySelectorAll('main button')].filter((button) => button.offsetParent);
  const fits = all.every((button) => {
    const { left, right, top, bottom, height } = button.getBoundingClientRect();
    return left >= 0 && right <= innerWidth && top >= 0 && bottom <= innerHeight && height >= 44;
  });
  return all.length >= 3 && fits && document.documentElement.scrollWidth <= innerWidth;
})()";

/// Lets the page believe another clock, and lets nothing more come over the connections that it has, without telling it, as
/// a change of the network does.
const TRICKS: &str = "(() => {
  const { now } = Date;
  globalThis.lateMs = LATE;
  Date.now = () => now() - lateMs;
  const made = [];
  globalThis.RTCPeerConnection = class extends RTCPeerConnection {
    createDataChannel(...options) {
      const channel = super.createDataChannel(...options);
      made.push(channel);
      return channel;
    }
  };
  globalThis.cut = () => made.forEach((channel) => (channel.onmessage = channel.onclose = null));
})()";
const CHANGE: &str = "void (cut(), dispatchEvent(new Event('online')))";
/// More than a frame may be old.
const LATE_MS: u32 = 21_000;
const PAUSE: &str = "document.querySelector('video').pause()";
const TIME: &str = "document.querySelector('video').currentTime";
const BUTTON: &str = "document.getElementById('pause').textContent";
/// Counts jumps from here on.
const COUNT: &str = "void (globalThis.jumps = 0, document.querySelector('video').addEventListener('seeking', () => jumps++))";
const JUMPS: &str = "globalThis.jumps";
const PLAY: &str = "void document.querySelector('video').play()";

struct Phone {
    browser: Browser,
    remote: Remote,
    /// When a live picture was there again, after each step that has to bring one.
    waits_ms: BTreeMap<&'static str, Option<u64>>,
    checks: BTreeMap<&'static str, bool>,
}

impl Phone {
    /// Waits for pictures that move and were published from now on, and notes how long that took.
    async fn expect_picture(&mut self, after: &'static str) -> anyhow::Result<()> {
        const LIVE_MS: f64 = 3_000.0;

        let (begun, begun_ms) = (Instant::now(), now_ms());
        let mut waited = None;
        while waited.is_none() && begun.elapsed() < 2 * SOON {
            sleep(Duration::from_millis(100)).await;
            let reports = self.browser.reports();
            let pictures = reports.iter().flat_map(|report| &report.sight.pictures);
            // A single one is a still picture.
            let is_live =
                |picture: &&Picture| picture.2 > begun_ms && picture.0 - picture.2 < LIVE_MS;
            let moving = pictures.filter(is_live).nth(5);
            waited = moving.map(|picture| (picture.0 - begun_ms) as u64);
        }
        self.waits_ms.insert(after, waited);
        Ok(())
    }

    /// Opens the page with a clock that is late, and presses the button that a browser asks for.
    async fn open(&mut self, url: &str, late_ms: u32) -> anyhow::Result<bool> {
        let script = TRICKS.replace("LATE", &late_ms.to_string());
        let script = json!({"source": script});
        let script = self
            .remote
            .call("Page.addScriptToEvaluateOnNewDocument", script)
            .await?;
        let (begun, begun_ms) = (Instant::now(), now_ms());
        // The same address would not load it again.
        for url in ["about:blank", url] {
            self.remote
                .call("Page.navigate", json!({"url": url}))
                .await?;
        }
        let id = json!({"identifier": script["identifier"]});
        self.remote
            .call("Page.removeScriptToEvaluateOnNewDocument", id)
            .await?;
        while begun.elapsed() < Duration::from_secs(15) {
            sleep(Duration::from_millis(200)).await;
            let last = self.browser.last();
            if last.is_some_and(|last| last.sight.needs_press && last.begun > begun_ms) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn set_clock(&mut self, late_ms: u32) -> anyhow::Result<()> {
        let set = format!("void (globalThis.lateMs = {late_ms})");
        self.remote.ask(&set).await?;
        Ok(())
    }

    async fn message(&mut self) -> anyhow::Result<Value> {
        let message = "document.getElementById('message').textContent";
        self.remote.ask(message).await
    }

    fn payload(&self) -> f64 {
        self.browser.last().map_or(0.0, |last| last.sight.payload)
    }

    /// Bytes of the stream that come within three seconds.
    async fn downloads(&self) -> f64 {
        let before = self.payload();
        sleep(Duration::from_secs(3)).await;
        self.payload() - before
    }

    async fn pictures(&self) -> usize {
        let count = || {
            let reports = self.browser.reports();
            let counts = reports.iter().map(|report| report.sight.pictures.len());
            counts.sum::<usize>()
        };
        // What was seen until now is reported within a second.
        sleep(Duration::from_millis(1_500)).await;
        let before = count();
        sleep(Duration::from_secs(2)).await;
        count() - before
    }
}

pub async fn run(galt: &Path, page: &Path, dir: &Path) -> anyhow::Result<(Verdict, Value)> {
    let network = Network::new().await?;
    let relay = Relay::start(&network, "relay", 10, dir).await?;
    let link = home(5_000, 20);
    let mut browser =
        Browser::new(&network, "phone", Kind::Chromium, link, Access::Home, dir).await?;
    let publisher = publisher(&network, dir).await?;
    let mut broadcast = Broadcast::start(publisher, &relay.args()?, 3, None, galt, dir).await?;
    let mut remote = browser.steer().await?;
    browser
        .open(page, &[&relay], &broadcast.link, View::Steered)
        .await?;
    remote.attach().await?;
    remote.hold(UPRIGHT.0, UPRIGHT.1).await?;
    // Without this it runs no script before the page's own.
    remote.call("Page.enable", json!({})).await?;
    let url = browser.url(&broadcast.link);
    let mut phone = Phone {
        browser,
        remote,
        waits_ms: BTreeMap::new(),
        checks: BTreeMap::new(),
    };

    // A browser plays no sound until somebody has touched the page.
    let is_needed = |phone: &Phone| phone.browser.last().is_some_and(|r| r.sight.needs_press);
    let is_asked = phone.open(&url, 0).await?;
    phone
        .checks
        .insert("it offers a button when it may not play", is_asked);
    let fits = phone.remote.ask(FITS).await? == true;
    phone.checks.insert("it fits upright", fits);
    phone.remote.screenshot(&dir.join("upright.png")).await?;
    if is_asked {
        phone.remote.tap("begin").await?;
    }
    phone.expect_picture("play").await?;

    phone.remote.hold(SIDEWAYS.0, SIDEWAYS.1).await?;
    phone.expect_picture("turn").await?;
    let fits = phone.remote.ask(FITS).await? == true;
    phone.checks.insert("it fits sideways", fits);
    phone.remote.screenshot(&dir.join("sideways.png")).await?;

    phone.remote.tap("pause").await?;
    let still = phone.pictures().await == 0;
    phone.checks.insert("a touch pauses it", still);
    phone.remote.tap("pause").await?;
    phone.expect_picture("pause").await?;

    // Something else than the page's own button pauses it.
    phone.remote.ask(PAUSE).await?;
    sleep(Duration::from_secs(2)).await;
    let is_asked = is_needed(&phone);
    phone.checks.insert(
        "it offers the button when something else pauses it",
        is_asked,
    );
    if is_asked {
        phone.remote.tap("begin").await?;
    }
    phone.expect_picture("pause by something else").await?;
    phone.remote.ask(PAUSE).await?;
    sleep(Duration::from_secs(2)).await;
    let was_there = is_needed(&phone);
    phone.remote.ask(PLAY).await?;
    sleep(Duration::from_secs(2)).await;
    let is_gone = was_there && !is_needed(&phone);
    phone
        .checks
        .insert("the button goes when something else goes on", is_gone);

    // The page's own button pauses it, and something else goes on.
    phone.remote.tap("pause").await?;
    sleep(Duration::from_secs(1)).await;
    phone.remote.ask(PLAY).await?;
    sleep(LONG).await;
    let goes_on = phone.pictures().await > 0;
    let says_so = phone.remote.ask(BUTTON).await? == "Pause";
    phone.checks.insert(
        "it stays when something else goes on after its button",
        goes_on && says_so,
    );

    // Somebody listens while another tab is in front.
    phone.remote.hide().await?;
    sleep(LONG).await;
    let is_heard = phone.downloads().await > 1e6;
    phone
        .checks
        .insert("it goes on in the background with sound", is_heard);
    phone.remote.show().await?;
    phone.expect_picture("background with sound").await?;

    phone.remote.tap("sound").await?;
    phone.remote.hide().await?;
    sleep(LONG).await;
    let rests = phone.downloads().await == 0.0;
    phone.checks.insert(
        "it downloads nothing in the background without sound",
        rests,
    );
    phone.remote.show().await?;
    phone.expect_picture("background without sound").await?;
    phone.remote.tap("sound").await?;

    // A phone that is locked pauses the picture by itself.
    phone.remote.hide().await?;
    phone.remote.ask(PAUSE).await?;
    sleep(LONG).await;
    let rests = phone.downloads().await == 0.0;
    phone
        .checks
        .insert("it downloads nothing while the phone is locked", rests);
    phone.remote.show().await?;
    phone.expect_picture("lock").await?;

    silence(&phone.browser.device).await?;
    sleep(Duration::from_secs(3)).await;
    restore(&phone.browser.device, link).await?;
    phone.expect_picture(BREAK).await?;

    // A page that does not know of it notices after six seconds, at the soonest.
    phone.remote.ask(CHANGE).await?;
    phone.expect_picture("another network").await?;

    phone.set_clock(LATE_MS).await?;
    phone.expect_picture("a clock set back").await?;
    if phone.open(&url, LATE_MS).await? {
        phone.remote.tap("begin").await?;
    }
    phone.expect_picture("a clock that is late").await?;
    phone.set_clock(0).await?;
    phone.expect_picture("a clock set right").await?;

    // The line gets too slow, and whoever listens puts the page away. Nobody answers when it tries again after 30 s, for
    // longer than a page rests that nobody listens to.
    let slow = Link {
        down_kbit: 2_000,
        ..link
    };
    restore(&phone.browser.device, slow).await?;
    let mut says_so = false;
    for _ in 0..200 {
        sleep(Duration::from_millis(200)).await;
        let said = phone.message().await?;
        says_so = said.as_str().is_some_and(|said| said.contains("too slow"));
        if says_so {
            break;
        }
    }
    phone.remote.hide().await?;
    silence(&phone.browser.device).await?;
    sleep(Duration::from_secs(30) + LONG).await;
    restore(&phone.browser.device, link).await?;
    sleep(LONG + SOON).await;
    let is_heard = says_so && phone.downloads().await > 1e6;
    phone.checks.insert(
        "it tries again in the background after a slow connection",
        is_heard,
    );
    phone.remote.show().await?;
    phone.expect_picture("slow line").await?;

    // It ends while it is paused. The last seconds are still there for whoever goes on later.
    phone.remote.ask(PAUSE).await?;
    sleep(Duration::from_secs(4)).await;
    broadcast.publisher.interrupt().await?;
    sleep(LONG).await;
    let paused_at = phone.remote.ask(TIME).await?.as_f64();
    phone.remote.ask(COUNT).await?;
    phone.remote.tap("begin").await?;
    sleep(2 * SOON).await;
    let jumps = phone.remote.ask(JUMPS).await?;
    let ended_at = phone.remote.ask(TIME).await?.as_f64();
    println!("paused at {paused_at:?}, ended at {ended_at:?}, jumps: {jumps}");
    let is_long = paused_at
        .zip(ended_at)
        .is_some_and(|(paused, ended)| ended > paused + 4.0);
    // None of them is left out.
    let is_played = is_long && jumps == 0 && !is_needed(&phone);
    phone
        .checks
        .insert("the last seconds play after a pause", is_played);
    let ended = phone.message().await?;
    phone.remote.hide().await?;
    sleep(LONG).await;
    phone.remote.show().await?;
    sleep(Duration::from_secs(2)).await;
    let still = phone.message().await?;
    println!("in the end: {ended:?}, and after another tab: {still:?}");
    let says_so = [ended, still]
        .iter()
        .all(|said| said == "The broadcast has ended.");
    phone
        .checks
        .insert("it says that the broadcast has ended", says_so);
    let has_failed = phone.browser.reports().iter().any(|r| r.error.is_some());
    phone
        .checks
        .insert("no script of the page fails", !has_failed);
    phone.browser.stop().await?;
    broadcast.stop().await?;
    let is_soon = |(after, waited): (&&str, &Option<u64>)| {
        let limit = if *after == BREAK {
            SOON_AFTER_BREAK
        } else {
            SOON
        };
        waited.is_some_and(|ms| u128::from(ms) <= limit.as_millis())
    };
    let are_soon = phone.waits_ms.iter().all(is_soon);
    phone
        .checks
        .insert("a live picture soon after each", are_soon);
    println!("live picture after, ms: {:?}", phone.waits_ms);
    for (name, pass) in &phone.checks {
        println!("{}: {name}", if *pass { "ok" } else { "FAILED" });
    }
    let verdict = if phone.checks.values().all(|pass| *pass) {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    let report = json!({"live_picture_after_ms": phone.waits_ms, "checks": phone.checks});
    Ok((verdict, report))
}

fn now_ms() -> f64 {
    crate::now_us() as f64 / 1e3
}
