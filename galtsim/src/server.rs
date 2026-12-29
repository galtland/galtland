// SPDX-License-Identifier: AGPL-3.0-only

//! What our server does with a crowd, and with somebody who abuses it.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::Duration;

use anyhow::Context;
use galtcore::random::Random;
use galtcore::stun;
use iroh_relay::tls::{CaTlsConfig, default_provider};
use patchbay::Device;
use serde_json::{Value, json};
use tokio::net::UdpSocket;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, sleep_until, timeout};

use crate::host::{HostProbe, HostReport};
use crate::limits::Usage;
use crate::measure::{DEADLINE_US, delivery, quantile};
use crate::network::{Access, Link, Network, traffic};
use crate::relay::Relay;
use crate::swarm::Node;
use crate::{Verdict, now_us};

const FIRST_FRAME_MS: u64 = 10_000;

fn home(random: &mut Random) -> Link {
    Link {
        up_kbit: 10_000,
        down_kbit: 50_000,
        delay_ms: 10 + random.below(41) as u32,
        loss_pct: 0.0,
    }
}

/// Watches as somebody who has only the link.
fn watch(viewer: &mut Node, galt: &Path, link: &str, server: &Relay) -> anyhow::Result<()> {
    let ca = server.ca.to_str().context("paths are plain text")?;
    viewer.start(
        galt,
        &["watch", link, "--upload-kbit", "2000", "--relay-ca", ca],
    )
}

/// How long after it was started the viewer had its first frame.
fn first_frame_ms(viewer: &Node) -> anyhow::Result<Option<u64>> {
    let log = viewer.log()?;
    let first = log.frames.first();
    Ok(first.map(|frame| (frame.logged_us - viewer.started_us) / 1_000))
}

pub fn judge(checks: &BTreeMap<&str, bool>, host: &HostReport) -> Verdict {
    for (name, pass) in checks {
        println!("{}: {name}", if *pass { "ok" } else { "FAILED" });
    }
    if !host.kept_up() {
        Verdict::Invalid
    } else if checks.values().all(|pass| *pass) {
        Verdict::Pass
    } else {
        Verdict::Fail
    }
}

/// What a browser does with the server besides being introduced: it loads the whole page and asks for its address.
fn visit(
    device: &Device,
    server: &Relay,
    files: Vec<String>,
) -> anyhow::Result<JoinHandle<anyhow::Result<()>>> {
    let (url, ip) = (server.url.clone(), server.ip);
    let ca = CaTlsConfig::custom_roots([fs::read(&server.ca)?.into()]);
    let tls = ca.client_config(default_provider())?;
    device.spawn(async move |_| {
        let client = reqwest::Client::builder().tls_backend_preconfigured(tls);
        let client = client.build()?;
        for file in files {
            let asked = client.get(format!("{url}{file}"));
            let answer = asked.header("accept-encoding", "gzip").send().await?;
            answer.error_for_status()?.bytes().await?;
        }
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        socket.connect((ip, 3478)).await?;
        let mut request = [7; 20];
        request[..8].copy_from_slice(&[0, 1, 0, 0, 0x21, 0x12, 0xa4, 0x42]);
        socket.send(&request).await?;
        let mut answer = [0; 100];
        let len = timeout(Duration::from_secs(3), socket.recv(&mut answer)).await??;
        let longest = stun::answer(&request, "192.0.2.1:1".parse()?).map_or(0, |told| told.len());
        anyhow::ensure!(len == longest, "a strange answer to STUN");
        anyhow::Ok(())
    })
}

/// 200 viewers at home come within a minute.
pub async fn crowd(
    seed: u64,
    galt: &Path,
    page: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, Value)> {
    const VIEWERS: usize = 200;
    const AT_HOME: usize = 20;
    const WITHIN_S: u64 = 60;
    const WATCHING: Duration = Duration::from_secs(30);

    let mut random = Random(seed);
    let network = Network::new().await?;
    let server = Relay::add(&network, "server", 10, dir).await?;
    let link = home(&mut random);
    let mut publisher = Node::new(&network, "publisher".into(), link, Access::Home, dir).await?;
    let mut viewers = Vec::new();
    // The kernel has one table of neighbours for the whole machine, and it is too small for a router each. So many behind
    // one address are also harder for the server, whose limits are by address.
    for index in 0..VIEWERS {
        let (name, link) = (format!("viewer{index:03}"), home(&mut random));
        let first = index - index % AT_HOME;
        viewers.push(if index == first {
            Node::new(&network, name, link, Access::Home, dir).await?
        } else {
            let first = format!("viewer{first:03}");
            let device = network.add_at_home_of(&first, &name, link).await?;
            Node::on(device, name, link, Access::Home, dir)
        });
    }
    let page = page.canonicalize().context("no page there")?;
    server.run(&format!("page = '{}'", page.display())).await?;
    let mut files = vec![String::new()];
    for file in fs::read_dir(&page)? {
        let name = file?.file_name().into_string();
        files.extend(name.ok().filter(|name| name != "index.html"));
    }
    let host = HostProbe::start();
    let (ip, ca) = (server.ip.to_string(), server.ca.display().to_string());
    // A small stream, since the server has nothing to do with its size. The publisher is not told that its line carries
    // less than it assumes, so it has far more copies to send than there is room for.
    let mut args = vec!["publish", "--bitrate", "300000"];
    args.extend(["--no-browsers", "--server", &ip, "--relay-ca", &ca]);
    publisher.start(galt, &args)?;
    let link = publisher.link().await?;
    let mut joins: Vec<u64> = (0..VIEWERS)
        .map(|_| random.below(WITHIN_S * 1_000_000))
        .collect();
    joins.sort_unstable();

    let process = server.process_id()?;
    let idle_mb = Usage::read(process)?.peak_memory_kb as f64 / 1024.0;
    let (start, before) = (Instant::now(), traffic(&server.device)?);
    let (mut visits, mut seconds) = (Vec::new(), Vec::new());
    let sample = || anyhow::Ok((Usage::read(process)?.cpu_ms, traffic(&server.device)?));
    let mut last = sample()?;
    let mut joining = joins.iter().zip(&mut viewers).peekable();
    let end = Duration::from_secs(WITHIN_S) + WATCHING;
    for second in 1..=end.as_secs() {
        let until = Duration::from_secs(second);
        while let Some((at, viewer)) =
            joining.next_if(|(at, _)| Duration::from_micros(**at) < until)
        {
            sleep_until(start + Duration::from_micros(*at)).await;
            watch(viewer, galt, &link, &server)?;
            visits.push(visit(&viewer.device, &server, files.clone())?);
        }
        sleep_until(start + until).await;
        let now = sample()?;
        seconds.push((
            now.0 - last.0,
            now.1.received - last.1.received,
            now.1.sent - last.1.sent,
        ));
        last = now;
    }
    let (usage, after) = (Usage::read(process)?, traffic(&server.device)?);
    let numbers = server.numbers()?;
    let ended_us = now_us();
    for visit in visits {
        visit.await?.context("somebody did not get the page")?;
    }
    sleep(Duration::from_micros(DEADLINE_US)).await;
    publisher.stop().await?;
    let published = publisher.log()?.frames;
    let window = ended_us - 15_000_000..ended_us;
    let (mut firsts, mut missed, mut not_full) = (Vec::new(), 0, 0);
    for viewer in &mut viewers {
        viewer.stop().await?;
        match first_frame_ms(viewer)? {
            Some(first) => firsts.push(first),
            None => missed += 1,
        }
        let got = delivery(&published, &viewer.log()?.frames, &window);
        not_full += usize::from(got.on_time * 1_000 < got.expected * 999 || got.expected == 0);
    }
    firsts.sort_unstable();
    let host = host.finish()?;
    let limited = numbers["limited"].as_object().context("no numbers")?;
    let checks = BTreeMap::from([
        (
            "all have a first frame within 10 s",
            missed == 0 && firsts.iter().all(|ms| *ms <= FIRST_FRAME_MS),
        ),
        ("all get 99.9% of the frames in time", not_full == 0),
        (
            "nobody honest meets a limit",
            limited.values().all(|count| *count == 0),
        ),
        (
            "all were at the server at the same time",
            numbers["relay_clients"].as_u64() >= Some(VIEWERS as u64),
        ),
    ]);
    let most = |of: fn(&(u64, u64, u64)) -> u64| seconds.iter().map(of).max().unwrap_or(0);
    let report = json!({
        "checks": checks,
        "host": host,
        "first_frame_ms": {
            "median": quantile(&firsts, 0.5),
            "p95": quantile(&firsts, 0.95),
            "worst": firsts.last(),
            "never": missed,
        },
        "viewers_without_full_stream": not_full,
        "server": {
            "cpu_percent_mean": usage.cpu_ms as f64 / start.elapsed().as_secs_f64() / 10.0,
            "cpu_percent_most_in_a_second": most(|s| s.0) as f64 / 10.0,
            "memory_mb_before": idle_mb,
            "memory_mb_peak": usage.peak_memory_kb as f64 / 1024.0,
            "received_bytes": after.received - before.received,
            "sent_bytes": after.sent - before.sent,
            "received_bytes_most_in_a_second": most(|s| s.1),
            "sent_bytes_most_in_a_second": most(|s| s.2),
            "relayed_bytes_per_viewer": numbers["relayed_bytes"].as_u64().unwrap_or(0) / VIEWERS as u64,
            "numbers": numbers,
        },
    });
    println!("{report:#}");
    Ok((judge(&checks, &host), report))
}

/// One address sends media through the server, and another one floods the publisher with introductions. Others watch
/// meanwhile, and more come.
pub async fn abuse(seed: u64, galt: &Path, dir: &Path) -> anyhow::Result<(Verdict, Value)> {
    const PAIRS: &str = "20";
    /// How long media is sent, and then how long the flood lasts. That one has to outlast what the publisher may answer
    /// at once.
    const PUSH: Duration = Duration::from_secs(40);
    const FLOOD: Duration = Duration::from_secs(80);
    /// The lowest rate at which people still call something video.
    const USEFUL_KBIT: f64 = 300.0;

    let mut random = Random(seed);
    let network = Network::new().await?;
    let server = Relay::add(&network, "server", 10, dir).await?;
    let mut node = async |name: String, access| {
        Node::new(&network, name, home(&mut random), access, dir).await
    };
    let mut publisher = node("publisher".into(), Access::Home).await?;
    let mut viewers = Vec::new();
    // Four are there before, and then five come during each attack.
    for index in 0..14 {
        viewers.push(node(format!("viewer{index:02}"), Access::Home).await?);
    }
    let mut taker = node("taker".into(), Access::Public).await?;
    let mut pusher = node("pusher".into(), Access::Public).await?;
    let mut flooder = node("flooder".into(), Access::Public).await?;
    server.run("").await?;
    let host = HostProbe::start();
    let (ip, ca) = (server.ip.to_string(), server.ca.display().to_string());
    let mut args = vec!["publish", "--bitrate", "1000000", "--upload-kbit", "10000"];
    args.extend(["--no-browsers", "--server", &ip, "--relay-ca", &ca]);
    publisher.start(galt, &args)?;
    let link = publisher.link().await?;
    for viewer in &mut viewers[..4] {
        watch(viewer, galt, &link, &server)?;
    }
    sleep(Duration::from_secs(10)).await;

    let hostile = std::env::current_exe()?.with_file_name("galtsim-hostile");
    let args = |how| {
        let args = [
            &link,
            "--upload-kbit",
            "0",
            "--relay",
            &server.url,
            "--relay-ca",
            &ca,
            how,
        ];
        args.map(str::to_owned)
    };
    let begun_us = now_us();
    let start = |node: &mut Node, how, count: Option<&str>| {
        let args = args(how);
        let args: Vec<&str> = args.iter().map(String::as_str).chain(count).collect();
        node.start(&hostile, &args)
    };
    let rates = dir.join("taken");
    let rates_path = rates.to_str().context("paths are plain text")?;
    let mut taking = args("--take").to_vec();
    taking.extend([PAIRS.into(), "--taken".into(), rates_path.into()]);
    taker.start(
        &hostile,
        &taking.iter().map(String::as_str).collect::<Vec<_>>(),
    )?;
    sleep(Duration::from_secs(1)).await;
    let mut newcomers = viewers[4..].iter_mut();
    let mut relayed = vec![server.relayed_bytes()?];
    for (attacker, how, count, lasts) in [
        (&mut pusher, "--push", Some(PAIRS), PUSH),
        (&mut flooder, "--knock", None, FLOOD),
    ] {
        let begun = Instant::now();
        start(attacker, how, count)?;
        for newcomer in newcomers.by_ref().take(5) {
            sleep(lasts / 7).await;
            watch(newcomer, galt, &link, &server)?;
        }
        sleep_until(begun + lasts).await;
        attacker.stop().await?;
        relayed.push(server.relayed_bytes()?);
    }
    let ended_us = now_us();
    sleep(Duration::from_micros(DEADLINE_US)).await;
    let numbers = server.numbers()?;
    publisher.stop().await?;
    taker.stop().await?;
    let published = publisher.log()?.frames;
    let (mut firsts, mut not_full) = (Vec::new(), 0);
    for (index, viewer) in viewers.iter_mut().enumerate() {
        viewer.stop().await?;
        firsts.push(first_frame_ms(viewer)?);
        if index < 4 {
            let got = delivery(&published, &viewer.log()?.frames, &(begun_us..ended_us));
            not_full += usize::from(got.on_time * 1_000 < got.expected * 999 || got.expected == 0);
        }
    }
    let taken = fs::read_to_string(&rates)?;
    let taken: Vec<u64> = taken
        .lines()
        .filter_map(|bytes| bytes.parse().ok())
        .collect();
    let push = &taken[1..PUSH.as_secs() as usize];
    let kbit = |bytes: &[u64]| bytes.iter().sum::<u64>() as f64 / 125.0 / bytes.len() as f64;
    // The best that it can keep up for ten seconds, and not what it gets at first.
    let kept = push[10..].windows(10).map(kbit).fold(0.0, f64::max);
    let host = host.finish()?;
    let in_time = |firsts: &[Option<u64>]| {
        firsts
            .iter()
            .all(|ms| ms.is_some_and(|ms| ms <= FIRST_FRAME_MS))
    };
    let checks = BTreeMap::from([
        (
            "media through the server is too slow to be useful",
            kept > 0.0 && kept < USEFUL_KBIT,
        ),
        (
            "who comes while media goes through gets in",
            in_time(&firsts[4..9]),
        ),
        (
            "who comes during a flood of introductions gets in",
            in_time(&firsts[9..]),
        ),
        ("nobody who watches notices", not_full == 0),
        ("the flood was one", relayed[2] - relayed[1] > 500_000),
    ]);
    let report = json!({
        "checks": checks,
        "host": host,
        "taken": { "kbit_per_s_after_10_s": kept, "bytes_by_second": push },
        "relayed_bytes": { "push": relayed[1] - relayed[0], "flood": relayed[2] - relayed[1] },
        "first_frame_ms": { "before": firsts[..4], "push": firsts[4..9], "flood": firsts[9..] },
        "numbers": numbers,
    });
    println!("{report:#}");
    Ok((judge(&checks, &host), report))
}
