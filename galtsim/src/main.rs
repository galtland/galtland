// SPDX-License-Identifier: AGPL-3.0-only

//! Runs real `galt` processes on a simulated network and judges what they measured.
//!
//! Exit status: 0 if the scenario went as it must, 1 if not, 2 if the run is invalid and says nothing either way.

mod host;
mod limits;
mod links;
mod measure;
mod network;
mod outage;
mod pairs;
mod ports;
mod relay;
mod report;
mod server;
mod swarm;
mod ways;
mod web;

use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::{Parser, ValueEnum};
use serde::Serialize;

use crate::swarm::Scenario;

#[derive(Parser)]
struct Cli {
    scenario: Name,
    /// Fixes link delays, which links lose packets, and join times. Packet loss itself is random.
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// The `galt` program to run.
    #[arg(long)]
    galt: PathBuf,
    /// The built web page, for scenarios with browsers. They run `chromium` and `firefox` from the path.
    #[arg(long, default_value = "target/page")]
    page: PathBuf,
    /// How long `web-play` and `web-phone` watch.
    #[arg(long, default_value_t = 60)]
    seconds: u64,
    /// What streams the clip of these two instead of `ffmpeg`. It gets the clip, the RTMP server and the stream key.
    #[arg(long)]
    source: Option<PathBuf>,
    /// Results go to a new folder in here.
    #[arg(long, default_value = "results")]
    out: PathBuf,
}

#[derive(Clone, Copy, ValueEnum)]
enum Name {
    /// Checks the simulated links themselves: rate, delay, loss and interface counters.
    Links,
    /// Which routers let two nodes connect directly, and how long that takes.
    Pairs,
    /// Whether a gateway asks its router to let browsers in, keeps that up, and leaves nothing open.
    Ports,
    /// A publisher that can be reached in two ways, each of which dies in silence for a while.
    Ways,
    /// A line that is dead for 10 to 60 seconds, once the publisher's and once a viewer's.
    Outage,
    /// 50 viewers served by the publisher alone. Must fail the full-stream check.
    Control,
    /// 2 viewers served by the publisher. Must get the full stream in time.
    Small,
    /// 6 viewers that pass the stream on. Not an acceptance scenario, but quick.
    Tree,
    /// 50 viewers that pass the stream on.
    Base,
    /// One node with children goes silent, later five at once.
    Vanish,
    /// Which routers let two nodes connect directly. Then 20 viewers behind such routers, and one that goes silent.
    Nat,
    /// The same viewers, six of them phones: limited, on mobile links, and sharing nothing. One changes networks.
    Phone,
    /// 20 viewers behind routers, and a publisher whose upload is smaller than it assumes.
    Narrow,
    /// 10 of the 50 viewers have no upload to give and join first.
    Leeches,
    /// Routes get longer in mid-stream.
    Farther,
    /// 5 of the 50 viewers alter, reorder, replay, forge and withhold.
    Hostile,
    /// The same, with two of the 5 in the publisher's slots.
    HostileTop,
    /// Which routers let a browser reach a gateway, with and without another that has a public address.
    WebPairs,
    /// Whether the page shows the pictures of a clip and plays its sound, in time and together.
    WebPlay,
    /// The same on a phone's link behind a carrier's router, with a quarter of a computer's speed.
    WebPhone,
    /// The page on a phone's screen: touch, turning, putting it away, and a line that breaks.
    WebTouch,
    /// What a line that is slower than the broadcast does to the viewer, and to other traffic on that line.
    WebSlow,
    /// People watch in a browser while the publisher's line is dead for one and for three minutes.
    WebOutage,
    /// Browsers behind home and carrier routers watch through gateways behind home routers, two of which vanish.
    Web,
    /// The same, with gateways that forge and alter, and hostile browsers at the others.
    WebHostile,
    /// One computer that is fifty browsers, at a gateway with four slots, and people who come later.
    WebCrowd,
    /// A gateway with as many browsers as it takes at most, one of them real.
    WebFull,
    /// How long the first picture takes over relays as far away as the public ones, not all of which answer.
    WebFar,
    /// Two servers with the page. One is killed in mid-stream while people watch, and later the other one.
    WebServer,
    /// 200 viewers at home come within a minute, and each loads the page.
    ServerCrowd,
    /// Somebody sends media through the server, and then floods a node with introductions, while others come to watch.
    ServerAbuse,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Pass,
    Fail,
    /// The simulator, not the software under test, fell short.
    Invalid,
}

pub fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_micros() as u64)
}

fn main() -> anyhow::Result<ExitCode> {
    // Has to happen while the process has a single thread.
    patchbay::init_userns().context("could not enter a user namespace")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run(Cli::parse()))
}

async fn run(cli: Cli) -> anyhow::Result<ExitCode> {
    let Cli {
        scenario,
        seed,
        galt,
        page,
        seconds,
        source,
        out,
    } = cli;
    let name = scenario
        .to_possible_value()
        .context("every scenario has a name")?;
    let dir = out.join(format!(
        "{}-seed{seed}-{}",
        name.get_name(),
        now_us() / 1_000_000
    ));
    fs::create_dir_all(&dir)?;
    let (dir, galt) = (
        dir.canonicalize()?,
        galt.canonicalize().context("no galt program there")?,
    );
    let (verdict, report) = match scenario {
        Name::Links => links::run().await?,
        Name::Pairs => pairs::run(seed, &dir).await?,
        Name::Ports => ports::run(&galt, &dir).await?,
        Name::Ways => ways::run(&galt, &dir).await?,
        Name::Outage => outage::run(&galt, &dir).await?,
        Name::Control => swarm::run(&Scenario::control(), seed, &galt, &dir).await?,
        Name::Small => swarm::run(&Scenario::small(), seed, &galt, &dir).await?,
        Name::Tree => swarm::run(&Scenario::tree(), seed, &galt, &dir).await?,
        Name::Base => swarm::run(&Scenario::base(), seed, &galt, &dir).await?,
        Name::Vanish => swarm::run(&Scenario::vanish(), seed, &galt, &dir).await?,
        Name::Nat => {
            let (pairs_verdict, pairs) = pairs::run(seed, &dir).await?;
            let (verdict, swarm) = swarm::run(&Scenario::nat(), seed, &galt, &dir).await?;
            let verdict = if pairs_verdict == Verdict::Pass {
                verdict
            } else {
                pairs_verdict
            };
            (verdict, serde_json::json!({"pairs": pairs, "swarm": swarm}))
        }
        Name::Phone => swarm::run(&Scenario::phone(), seed, &galt, &dir).await?,
        Name::Narrow => swarm::run(&Scenario::narrow(), seed, &galt, &dir).await?,
        Name::Leeches => swarm::run(&Scenario::leeches(), seed, &galt, &dir).await?,
        Name::Farther => swarm::run(&Scenario::farther(), seed, &galt, &dir).await?,
        Name::Hostile => swarm::run(&Scenario::hostile(), seed, &galt, &dir).await?,
        Name::HostileTop => swarm::run(&Scenario::hostile_top(), seed, &galt, &dir).await?,
        Name::WebPlay | Name::WebPhone => {
            let source = source.map(|source| source.canonicalize()).transpose()?;
            let who = if matches!(scenario, Name::WebPhone) {
                web::Viewers::Phones
            } else {
                web::Viewers::Computers
            };
            web::play(who, seconds, source.as_deref(), &galt, &page, &dir).await?
        }
        Name::WebTouch => web::touch(&galt, &page, &dir).await?,
        Name::WebSlow => web::slow(&galt, &page, &dir).await?,
        Name::WebOutage => web::outage(&galt, &page, &dir).await?,
        Name::WebPairs => web::pairs(seed, &galt, &page, &dir).await?,
        Name::Web => web::run(web::Scenario::Vanish, seed, &galt, &page, &dir).await?,
        Name::WebCrowd => web::crowd(seed, &galt, &page, &dir).await?,
        Name::WebFull => web::full(seed, &galt, &page, &dir).await?,
        Name::WebFar => web::far(seed, &galt, &page, &dir).await?,
        Name::WebServer => web::server(seed, &galt, &page, &dir).await?,
        Name::ServerCrowd => server::crowd(seed, &galt, &page, &dir).await?,
        Name::ServerAbuse => server::abuse(seed, &galt, &dir).await?,
        Name::WebHostile => web::run(web::Scenario::Hostile, seed, &galt, &page, &dir).await?,
    };
    let result = serde_json::json!({
        "scenario": name.get_name(),
        "seed": seed,
        "verdict": verdict,
        "report": report,
    });
    let path = dir.join("result.json");
    fs::write(&path, serde_json::to_string_pretty(&result)?)?;
    println!("{}: {verdict:?}, see {}", name.get_name(), path.display());
    Ok(match verdict {
        Verdict::Pass => ExitCode::SUCCESS,
        Verdict::Fail => ExitCode::from(1),
        Verdict::Invalid => ExitCode::from(2),
    })
}
