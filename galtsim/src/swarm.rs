// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context;
use galtcore::random::Random;
use patchbay::Device;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep, sleep_until, timeout};

use crate::host::HostProbe;
use crate::limits::{Cgroups, Limited, Usage};
use crate::measure::{DEADLINE_US, NodeLog};
use crate::network::{Access, Link, Network, Traffic, restore, silence, traffic};
use crate::relay::Relay;
use crate::report::{Observations, Relayed, Roamed, Silenced, judge};
use crate::{Verdict, now_us};

pub const FRAMES_PER_SECOND: u32 = 30;
const BITRATE: u32 = 4_000_000;
const PUBLISHER: Link = Link {
    up_kbit: 12_000,
    down_kbit: 20_000,
    delay_ms: 10,
    loss_pct: 0.0,
};
const VIEWER_UP_KBIT: u32 = 10_000;
/// Enough to acknowledge what a leech receives, and nothing else.
const LEECH_UP_KBIT: u32 = 1_000;
/// A phone on a mobile network, which shares nothing.
pub const PHONE: Link = Link {
    up_kbit: 5_000,
    down_kbit: 20_000,
    delay_ms: 60,
    loss_pct: 1.0,
};
pub const PHONE_CPU_PERCENT: u32 = 25;
const PHONE_MEMORY_MB: u64 = 128;
const JOIN_WITHIN: Duration = Duration::from_secs(10);
const BEHAVIOURS: [&str; 5] = ["alter", "reorder", "replay", "forge", "stall"];

/// Which nodes go silent. All have at least two children.
#[derive(Clone, Copy)]
enum Silence {
    /// This many, wherever they are.
    Any(usize),
    /// One that has its stream from another viewer. Those below a child of the publisher take any pause for an attack,
    /// so they get away in time even if nobody notices silence as such.
    Deep,
}

pub struct Scenario {
    pub viewers: usize,
    /// Viewers start at random times within this span.
    join_within: Duration,
    measure_s: u64,
    publisher_up_kbit: u32,
    /// Upload that the publisher is told to give. Without it, it assumes as much as most scenarios have and has to find
    /// out whether that is true.
    publisher_claims_kbit: Option<u32>,
    /// Whether viewers pass the stream on.
    viewers_serve: bool,
    /// Viewers without upload to give. They join before all others.
    leeches: usize,
    /// Whether some peers turn hostile, one for each behaviour.
    hostile: bool,
    /// Whether two of those hold the publisher's slots, one of them the one that withholds.
    hostile_top: bool,
    /// How many seconds after the measured window opens which nodes go silent. If that is after the window, only the
    /// gaps are judged.
    silence: &'static [(u64, Silence)],
    /// What viewers are behind. If there is anything, the publisher is behind a home router, and there are two relays.
    routers: &'static [(Access, usize)],
    /// Whether viewers behind carrier-grade NAT are phones.
    phones: bool,
    /// How many seconds after the measured window opens one of the phones changes to another network.
    roams_at: Option<u64>,
    /// How much longer the way to and from each viewer gets in the middle of the window, as after a change of route.
    detour_ms: u32,
    /// Whether the full-stream check must fail instead.
    pub is_control: bool,
}

impl Scenario {
    pub fn control() -> Self {
        Self {
            publisher_claims_kbit: Some(1_000_000),
            viewers_serve: false,
            is_control: true,
            ..Self::base()
        }
    }

    pub fn small() -> Self {
        Self {
            viewers: 2,
            join_within: Duration::from_secs(1),
            viewers_serve: false,
            ..Self::base()
        }
    }

    pub fn tree() -> Self {
        Self {
            viewers: 6,
            join_within: Duration::from_secs(3),
            measure_s: 20,
            ..Self::base()
        }
    }

    pub fn base() -> Self {
        Self {
            viewers: 50,
            join_within: JOIN_WITHIN,
            measure_s: 60,
            publisher_up_kbit: PUBLISHER.up_kbit,
            publisher_claims_kbit: None,
            viewers_serve: true,
            leeches: 0,
            hostile: false,
            hostile_top: false,
            silence: &[],
            routers: &[],
            phones: false,
            roams_at: None,
            detour_ms: 0,
            is_control: false,
        }
    }

    /// `base` on routes that get longer. A round trip between two viewers then takes 100 ms more.
    pub fn farther() -> Self {
        Self {
            detour_ms: 25,
            ..Self::base()
        }
    }

    pub fn vanish() -> Self {
        Self {
            silence: &[(10, Silence::Deep), (35, Silence::Any(5))],
            ..Self::base()
        }
    }

    pub fn nat() -> Self {
        Self {
            viewers: 20,
            silence: &[(66, Silence::Any(1))],
            routers: &[
                (Access::Home, 12),
                (Access::Carrier, 4),
                (Access::Symmetric, 2),
                (Access::Public, 2),
            ],
            ..Self::base()
        }
    }

    /// `nat` with phones in place of the four viewers behind carrier-grade NAT and two of those at home.
    pub fn phone() -> Self {
        Self {
            silence: &[],
            routers: &[
                (Access::Home, 10),
                (Access::Carrier, 6),
                (Access::Symmetric, 2),
                (Access::Public, 2),
            ],
            phones: true,
            roams_at: Some(66),
            ..Self::nat()
        }
    }

    /// `nat` with a publisher whose line carries one copy of the stream, and who does not know that. People come while
    /// it finds out.
    pub fn narrow() -> Self {
        Self {
            publisher_up_kbit: 5_000,
            join_within: Duration::from_secs(20),
            silence: &[],
            ..Self::nat()
        }
    }

    pub fn leeches() -> Self {
        Self {
            leeches: 10,
            ..Self::base()
        }
    }

    /// Whether delay is judged. The owner's limit is for swarms where everyone does their part.
    pub fn judges_delay(&self) -> bool {
        !self.is_control
            && self.leeches == 0
            && !self.hostile
            && self.detour_ms == 0
            && !self.disturbs_window()
    }

    /// Whether the time to the first frame is judged.
    pub fn judges_start(&self) -> bool {
        self.publisher_up_kbit < PUBLISHER.up_kbit
    }

    /// Whether nodes go silent while the full stream is measured.
    pub fn disturbs_window(&self) -> bool {
        self.silence.iter().any(|(at, _)| *at <= self.measure_s)
    }

    pub fn hostile() -> Self {
        Self {
            hostile: true,
            ..Self::base()
        }
    }

    pub fn hostile_top() -> Self {
        Self {
            hostile_top: true,
            ..Self::hostile()
        }
    }
}

pub struct Node {
    pub name: String,
    pub link: Link,
    pub access: Access,
    /// Whether it is able to turn hostile, and what it did if so.
    can_turn: bool,
    pub hostile: Option<&'static str>,
    pub started_us: u64,
    pub is_phone: bool,
    /// If its process is limited, how that went.
    pub limited: Option<Limited>,
    /// What its interface carried and its process used within the measured window.
    pub traffic: Traffic,
    pub usage: Usage,
    /// Whether its program ended by itself.
    pub has_ended: bool,
    cgroup: Option<PathBuf>,
    pub device: Device,
    /// Where its files go, without an extension.
    path: PathBuf,
    stdout: Output,
    stderr: Output,
    // Kills the program when dropped.
    process: Option<Child>,
}

impl Node {
    pub async fn new(
        network: &Network,
        name: String,
        link: Link,
        access: Access,
        dir: &Path,
    ) -> anyhow::Result<Self> {
        let device = network.add_behind(&name, link, access).await?;
        Ok(Self::on(device, name, link, access, dir))
    }

    /// The same on a device that is there already.
    pub fn on(device: Device, name: String, link: Link, access: Access, dir: &Path) -> Self {
        let path = dir.join(&name);
        Self {
            name,
            link,
            access,
            can_turn: false,
            hostile: None,
            started_us: 0,
            is_phone: false,
            limited: None,
            traffic: Traffic::default(),
            usage: Usage::default(),
            has_ended: false,
            cgroup: None,
            device,
            path,
            stdout: Output::default(),
            stderr: Output::default(),
            process: None,
        }
    }

    pub fn start(&mut self, program: &Path, args: &[&str]) -> anyhow::Result<()> {
        let mut command = match &self.cgroup {
            None => Command::new(program),
            Some(cgroup) => {
                // It is limited before it begins.
                let mut command = Command::new("sh");
                command
                    .args(["-c", r#"echo $$ > "$0" && exec "$@""#])
                    .args([cgroup.join("cgroup.procs").as_path(), program]);
                command
            }
        };
        command.args(args);
        // Each publisher is another channel, and has a signal of its own if nothing else is to stream.
        if args.first() == Some(&"publish") {
            command.arg("--new-channel");
            if !args.iter().any(|arg| arg.starts_with("--rtmp")) {
                command.arg("--test-signal");
            }
        }
        command.arg("--no-offload").args(["--log", "/dev/stdout"]);
        command
            .env("RUST_LOG", "warn,galtcli=debug")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        self.started_us = now_us();
        let mut process = self.device.spawn_command(command)?;
        self.stdout = Output::of(process.stdout.take().context("stdout is piped")?);
        self.stderr = Output::of(process.stderr.take().context("stderr is piped")?);
        self.process = Some(process);
        Ok(())
    }

    /// The first line the publisher prints. Its log follows.
    pub async fn link(&self) -> anyhow::Result<String> {
        let printed = timeout(Duration::from_secs(15), async {
            loop {
                if let Some(link) = self.line(|line| line.starts_with("galt:")) {
                    return link;
                }
                sleep(Duration::from_millis(10)).await;
            }
        });
        printed.await.context("the publisher printed no link")
    }

    /// What a link for browsers has behind the address of its page.
    pub async fn web_link(&self) -> anyhow::Result<String> {
        let (_, link) = self.page_and_link().await?;
        Ok(link)
    }

    /// Both, and the address is empty if the program knows none.
    pub async fn page_and_link(&self) -> anyhow::Result<(String, String)> {
        let printed = timeout(Duration::from_secs(15), async {
            loop {
                if let Some(line) = self.line(|line| line.contains('#'))
                    && let Some((page, link)) = line.split_once('#')
                {
                    return (page.to_owned(), link.to_owned());
                }
                sleep(Duration::from_millis(10)).await;
            }
        });
        printed.await.context("a gateway printed no link")
    }

    fn line(&self, is_it: impl Fn(&str) -> bool) -> Option<String> {
        let text = self.stdout.text();
        let mut lines = text.split_inclusive('\n');
        let line = lines.find(|line| line.ends_with('\n') && is_it(line))?;
        Some(line.trim().to_owned())
    }

    /// What to enter in OBS, once the publisher listens.
    pub async fn stream_key(&self) -> anyhow::Result<String> {
        let printed = timeout(Duration::from_secs(15), async {
            loop {
                let text = self.stderr.text();
                if let Some((_, rest)) = text.split_once("Stream Key: ")
                    && let Some((key, _)) = rest.split_once('\n')
                {
                    return key.trim().to_owned();
                }
                sleep(Duration::from_millis(10)).await;
            }
        });
        printed.await.context("the publisher printed no stream key")
    }

    /// Asks the program to stop and waits until it has.
    pub async fn interrupt(&mut self) -> anyhow::Result<()> {
        let mut process = self.process.take().context("it does not run")?;
        let id = process.id().context("it has ended")?.to_string();
        Command::new("kill").args(["-INT", &id]).status().await?;
        let ended = timeout(Duration::from_secs(10), process.wait()).await;
        ended.context("the program does not stop")??;
        self.save()
    }

    /// Ends the program and keeps what it wrote.
    pub async fn stop(&mut self) -> anyhow::Result<()> {
        if let Some(mut process) = self.process.take() {
            process.kill().await?;
        }
        self.save()
    }

    pub fn log(&self) -> anyhow::Result<NodeLog> {
        NodeLog::parse(&self.log_text()).with_context(|| format!("bad log from {}", self.name))
    }

    /// The publisher's link comes before its log, and the summary of a viewer that ended by itself after it.
    fn log_text(&self) -> String {
        let text = self.stdout.text();
        let lines = text.split_inclusive('\n');
        lines
            .skip_while(|line| !line.starts_with("node,"))
            .take_while(|line| !line.contains(" frames arrived within "))
            .collect()
    }

    /// Whether its first line is here, which can take longer than the first frame when the computer is busy.
    fn has_log(&self) -> bool {
        self.log_text().contains('\n')
    }

    fn has_frames(&self) -> bool {
        self.stdout.contains(b"\nframe,")
    }

    /// Begins to count what it uses.
    pub fn start_counting(&mut self) -> anyhow::Result<()> {
        self.traffic = traffic(&self.device)?;
        self.usage = self.used()?;
        Ok(())
    }

    pub fn stop_counting(&mut self) -> anyhow::Result<()> {
        let (before, now) = (self.traffic, traffic(&self.device)?);
        self.traffic = Traffic {
            received: now.received - before.received,
            sent: now.sent - before.sent,
        };
        let (before, now) = (self.usage, self.used()?);
        self.usage = Usage {
            cpu_ms: now.cpu_ms.saturating_sub(before.cpu_ms),
            wakeups: now.wakeups.saturating_sub(before.wakeups),
            ..now
        };
        self.limited = self.cgroup.as_deref().map(Limited::read).transpose()?;
        Ok(())
    }

    fn used(&mut self) -> anyhow::Result<Usage> {
        self.look_after()?;
        self.process()
            .map_or_else(|| Ok(Usage::default()), Usage::read)
    }

    /// Its number, while the program runs.
    pub fn process(&self) -> Option<u32> {
        self.process.as_ref().and_then(Child::id)
    }

    /// Notices if the program ended by itself.
    fn look_after(&mut self) -> anyhow::Result<()> {
        if let Some(process) = &mut self.process
            && let Some(status) = process.try_wait()?
        {
            let text = self.stderr.text();
            let why = text.lines().last().unwrap_or_default();
            println!("{} ended by itself: {status}: {why}", self.name);
            self.has_ended = true;
            self.process = None;
        }
        Ok(())
    }

    /// Whether it told its user this.
    pub fn told(&self, text: &str) -> bool {
        self.stderr.text().contains(text)
    }

    /// How often a relay connected it to another node.
    pub fn introductions(&self) -> usize {
        self.stderr.text().matches("a relay introduced").count()
    }

    /// How many browsers got a slot here so far.
    pub fn browsers_served(&self) -> usize {
        self.stderr.text().matches("serving browser").count()
    }

    /// The frames that each of the stand-ins for browsers in this program got whole: its number, then the group, the
    /// number and the hash of each.
    pub fn taken(&self) -> BTreeSet<(usize, u64, u32, u64)> {
        let text = self.stdout.text();
        let taken = text.lines().filter_map(|line| {
            let fields: Vec<&str> = line.split(',').collect();
            let ["taken", viewer, group, frame, hash] = fields[..] else {
                return None;
            };
            let hash = u64::from_str_radix(hash, 16).ok()?;
            Some((
                viewer.parse().ok()?,
                group.parse().ok()?,
                frame.parse().ok()?,
                hash,
            ))
        });
        taken.collect()
    }

    /// How many of them left or were left so far.
    pub fn browsers_gone(&self) -> usize {
        let text = self.stderr.text();
        let gone = |line: &&str| line.contains("browser ") && line.contains(" is gone: ");
        text.lines().filter(gone).count()
    }

    fn save(&self) -> anyhow::Result<()> {
        fs::write(self.path.with_extension("csv"), self.log_text())?;
        fs::write(self.path.with_extension("err"), self.stderr.text())?;
        Ok(())
    }

    /// The file that makes the node hostile.
    fn turn(&self) -> PathBuf {
        self.path.with_extension("turn")
    }

    /// Where a hostile node writes how its children took it.
    fn attack_log(&self) -> PathBuf {
        self.path.with_extension("attacks")
    }

    /// The children a hostile node attacked, and what each did.
    pub fn attacks(&self) -> anyhow::Result<Vec<(String, String)>> {
        if self.hostile.is_none() {
            return Ok(Vec::new());
        }
        let text = fs::read_to_string(self.attack_log())?;
        let attacks = text.lines().filter_map(|line| line.split_once(','));
        Ok(attacks
            .map(|(child, how)| (child.to_owned(), how.to_owned()))
            .collect())
    }
}

impl Drop for Node {
    /// Keeps what it wrote even if the scenario itself fails.
    fn drop(&mut self) {
        if self.process.is_some()
            && let Err(error) = self.save()
        {
            eprintln!("the logs of {} are lost: {error:#}", self.name);
        }
    }
}

/// What a program printed so far, in memory. A node that writes to a busy disk stops forwarding meanwhile.
#[derive(Clone, Default)]
struct Output(Arc<Mutex<Vec<u8>>>);

impl Output {
    fn of(mut pipe: impl AsyncRead + Unpin + Send + 'static) -> Self {
        let output = Self::default();
        let copy = output.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0; 1 << 16];
            while let Ok(count @ 1..) = pipe.read(&mut buffer).await {
                copy.lock().extend_from_slice(&buffer[..count]);
            }
        });
        output
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<u8>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.lock()).into_owned()
    }

    fn contains(&self, part: &[u8]) -> bool {
        self.lock().windows(part.len()).any(|window| window == part)
    }
}

pub async fn run(
    scenario: &Scenario,
    seed: u64,
    galt: &Path,
    dir: &Path,
) -> anyhow::Result<(Verdict, serde_json::Value)> {
    /// A viewer without a frame this long after the last one started has failed to join.
    const JOIN_GRACE: Duration = Duration::from_secs(10);
    /// Second of the measured window in which peers turn hostile. Until then the swarm comes to depend on them.
    const TURN_AT: u64 = 5;
    const DETOUR_AT: u64 = 20;
    /// More than turn, because it takes children to attack. All are honest until then.
    const CAN_TURN: usize = 4 * BEHAVIOURS.len();
    /// The publisher's children are among the first to join.
    const EARLY: usize = 5;
    /// How long to watch the others after a node went silent.
    const RECOVERY_S: u64 = 20;

    let mut random = Random(seed);
    let network = Network::new().await?;
    let mut routers: Vec<Access> = scenario
        .routers
        .iter()
        .flat_map(|(access, count)| std::iter::repeat_n(*access, *count))
        .collect();
    random.shuffle(&mut routers);
    let mut relays = Vec::new();
    let mut access = Access::Public;
    if !routers.is_empty() {
        relays.push(Relay::start(&network, "relay0", 10, dir).await?);
        relays.push(Relay::start(&network, "relay1", 30, dir).await?);
        access = Access::Home;
    }
    let link = Link {
        up_kbit: scenario.publisher_up_kbit,
        ..PUBLISHER
    };
    let mut publisher = Node::new(&network, "publisher".into(), link, access, dir).await?;
    let mut viewers = Vec::new();
    let links = viewer_links(scenario, &mut random);
    let cgroups = scenario.phones.then(Cgroups::new).transpose();
    let cgroups = cgroups.context("could not limit a process from outside")?;
    for (index, link) in links.into_iter().enumerate() {
        let access = routers.get(index).copied().unwrap_or(Access::Public);
        let is_phone = scenario.phones && access == Access::Carrier;
        let link = if is_phone { PHONE } else { link };
        let name = format!("viewer{index:02}");
        let mut viewer = Node::new(&network, name, link, access, dir).await?;
        viewer.is_phone = is_phone;
        if let Some(cgroups) = cgroups.as_ref().filter(|_| is_phone) {
            let cgroup = cgroups.limited(&viewer.name, PHONE_CPU_PERCENT, PHONE_MEMORY_MB)?;
            viewer.cgroup = Some(cgroup);
        }
        viewers.push(viewer);
    }
    let mut order: Vec<usize> = (0..scenario.viewers).collect();
    random.shuffle(&mut order);
    if scenario.hostile_top {
        order.sort_by_key(|index| *index >= EARLY);
    }
    for index in order.into_iter().take(CAN_TURN) {
        viewers[index].can_turn = scenario.hostile;
    }
    let within_us = scenario.join_within.as_micros() as u64;
    let joins = viewers.iter().map(|_| random.below(within_us));
    let mut joins: Vec<Duration> = joins.map(Duration::from_micros).collect();
    joins.sort_unstable();

    let host = HostProbe::start();
    let bitrate = BITRATE.to_string();
    let rate = FRAMES_PER_SECOND.to_string();
    let claim = scenario.publisher_claims_kbit.map(|kbit| kbit.to_string());
    let mut relay_args = Vec::new();
    for relay in &relays {
        let ca = relay.ca.to_str().context("paths are plain text")?;
        relay_args.extend(["--relay", &relay.url, "--relay-ca", ca]);
    }
    if relays.is_empty() {
        relay_args.push("--no-relay");
    }
    let mut args = vec![
        "publish",
        "--bitrate",
        &bitrate,
        "--frames-per-second",
        &rate,
    ];
    if let Some(claim) = &claim {
        args.extend(["--upload-kbit", claim]);
    }
    args.extend(&relay_args);
    publisher.start(galt, &args)?;
    let link = publisher.link().await?;
    let start = Instant::now();
    let hostile_program = std::env::current_exe()?.with_file_name("galtsim-hostile");
    for (viewer, join) in viewers.iter_mut().zip(joins) {
        sleep_until(start + join).await;
        let serves = scenario.viewers_serve && viewer.link.up_kbit == VIEWER_UP_KBIT;
        let claim = if serves { VIEWER_UP_KBIT } else { 0 }.to_string();
        let mut args = vec![link.as_str(), "--upload-kbit", &claim];
        if viewer.can_turn {
            let (turn, attacks) = (viewer.turn(), viewer.attack_log());
            let turn = turn.to_str().context("paths are plain text")?;
            let attacks = attacks.to_str().context("paths are plain text")?;
            args.extend(["--turn", turn, "--attacks", attacks]);
            viewer.start(&hostile_program, &args)?;
        } else {
            args.insert(0, "watch");
            args.extend(&relay_args);
            viewer.start(galt, &args)?;
        }
    }
    let _ = timeout(JOIN_GRACE, async {
        while !viewers.iter().all(Node::has_frames) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    let _ = timeout(JOIN_GRACE, async {
        while !viewers.iter().all(Node::has_log) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await;

    // Everyone who joined owes every frame from now on.
    let mut upload = vec![(now_us(), traffic(&publisher.device)?.sent)];
    for viewer in &mut viewers {
        viewer.start_counting()?;
    }
    let relayed = || {
        relays
            .iter()
            .map(Relay::relayed_bytes)
            .sum::<anyhow::Result<u64>>()
    };
    let mut relayed_so_far = vec![relayed()?];
    let measuring = Instant::now();
    let mut silenced: Vec<Silenced> = Vec::new();
    let mut plans = scenario.silence.iter();
    let mut plan = plans.next();
    let mut roamed = None;
    let troubles = scenario.silence.iter().map(|(at, _)| *at);
    let last_trouble = troubles.chain(scenario.roams_at).max();
    let last_trouble = last_trouble.map_or(0, |at| at + RECOVERY_S);
    for second in 1..=scenario.measure_s.max(last_trouble) {
        sleep_until(measuring + Duration::from_secs(second)).await;
        if second <= scenario.measure_s {
            upload.push((now_us(), traffic(&publisher.device)?.sent));
        }
        relayed_so_far.push(relayed()?);
        if second == scenario.measure_s {
            for viewer in &mut viewers {
                viewer.stop_counting()?;
            }
        }
        if let Some((_, which)) = plan.filter(|(at, _)| *at <= second) {
            silenced.push(silence_parents(&viewers, &silenced, *which, &mut random).await?);
            plan = plans.next();
        }
        if scenario.detour_ms > 0 && second == DETOUR_AT {
            for viewer in &viewers {
                let delay_ms = viewer.link.delay_ms + scenario.detour_ms;
                let link = Link {
                    delay_ms,
                    ..viewer.link
                };
                restore(&viewer.device, link).await?;
            }
        }
        if scenario.roams_at == Some(second) {
            let phones = (0..viewers.len()).filter(|index| viewers[*index].is_phone);
            let phones: Vec<usize> = phones.collect();
            let index = phones[random.below(phones.len() as u64) as usize];
            let phone = &viewers[index];
            roamed = Some(Roamed {
                at_us: now_us(),
                index,
            });
            network
                .move_behind(&phone.name, &phone.device, phone.link, phone.access)
                .await?;
        }
        if scenario.hostile && second == TURN_AT {
            let top = scenario.hostile_top.then(|| publisher.log());
            if let Some(unfit) = turn_parents(&mut viewers, top.transpose()?, &mut random)? {
                // A computer that cannot keep up builds another tree than the one that the attack needs.
                let host = host.finish()?;
                anyhow::ensure!(!host.kept_up(), unfit);
                let report = serde_json::json!({ "error": unfit, "host": host });
                return Ok((Verdict::Invalid, report));
            }
        }
    }
    sleep(Duration::from_micros(DEADLINE_US)).await;
    for node in viewers.iter_mut().chain([&mut publisher]) {
        node.look_after()?;
    }
    for node in viewers.iter_mut().chain([&mut publisher]) {
        if let Some(mut process) = node.process.take() {
            process.kill().await?;
        }
        node.save()?;
    }
    let introductions = viewers.iter().map(Node::introductions).sum();
    judge(
        scenario,
        &Observations {
            host: host.finish()?,
            publisher,
            viewers,
            upload,
            silenced,
            roamed,
            relayed: (!relays.is_empty()).then_some(Relayed {
                peak_bytes_per_s: relayed_so_far
                    .windows(2)
                    .map(|pair| pair[1] - pair[0])
                    .max()
                    .unwrap_or(0),
                total_bytes: relayed()?,
                introductions,
            }),
        },
    )
}

/// Who takes the stream from whom right now, by index.
struct Tree {
    parents: Vec<Option<usize>>,
}

impl Tree {
    fn read(viewers: &[Node]) -> anyhow::Result<Self> {
        let logs = viewers.iter().map(Node::log);
        let logs = logs.collect::<anyhow::Result<Vec<_>>>()?;
        // Without its first line a log is lost, and says nothing about who takes the stream from whom.
        for (viewer, log) in viewers.iter().zip(&logs) {
            anyhow::ensure!(!log.peer.is_empty(), "{} has no log", viewer.name);
        }
        let index = |peer: &str| logs.iter().position(|log| log.peer == peer);
        let parents = logs.iter().map(|log| index(log.parent_at(u64::MAX)?));
        Ok(Self {
            parents: parents.collect(),
        })
    }

    fn children(&self, parent: usize) -> impl Iterator<Item = usize> {
        let nodes = self.parents.iter().enumerate();
        nodes
            .filter(move |(_, above)| **above == Some(parent))
            .map(|(index, _)| index)
    }
}

/// Turns nodes with children hostile, one for each behaviour. With the publisher's log, its children come first. If the
/// tree does not allow that, turns none and says why.
fn turn_parents(
    viewers: &mut [Node],
    publisher: Option<NodeLog>,
    random: &mut Random,
) -> anyhow::Result<Option<&'static str>> {
    let tree = Tree::read(viewers)?;
    let able = (0..viewers.len()).filter(|index| viewers[*index].can_turn);
    let mut able: Vec<usize> = able
        .filter(|index| tree.children(*index).next().is_some())
        .collect();
    if able.len() < BEHAVIOURS.len() {
        return Ok(Some("too few of the nodes that can turn have children"));
    }
    random.shuffle(&mut able);
    let mut behaviours = BEHAVIOURS;
    if let Some(publisher) = publisher {
        // The one that withholds, then any other.
        random.shuffle(&mut behaviours[..4]);
        behaviours.reverse();
        let logs = viewers.iter().map(Node::log);
        let logs = logs.collect::<anyhow::Result<Vec<_>>>()?;
        let is_top = |index: &usize| logs[*index].parent_at(u64::MAX) == Some(&*publisher.peer);
        able.sort_by_key(|index| !is_top(index));
        if able.iter().take_while(|index| is_top(index)).count() != 2 {
            return Ok(Some("the publisher's children cannot both turn"));
        }
    }
    for (index, behaviour) in able.into_iter().zip(behaviours) {
        let node = &mut viewers[index];
        // All at once, or a node might read half a name.
        let draft = node.path.with_extension("draft");
        fs::write(&draft, behaviour)?;
        fs::rename(&draft, node.turn())?;
        node.hostile = Some(behaviour);
    }
    Ok(None)
}

/// Cuts off random viewers that serve at least two others, and notes who hangs below them.
async fn silence_parents(
    viewers: &[Node],
    earlier: &[Silenced],
    which: Silence,
    random: &mut Random,
) -> anyhow::Result<Silenced> {
    let tree = Tree::read(viewers)?;
    let (count, is_deep) = match which {
        Silence::Any(count) => (count, false),
        Silence::Deep => (1, true),
    };
    let gone = |index: &usize| earlier.iter().any(|event| event.nodes.contains(index));
    let children = |parent| tree.children(parent).filter(|index| !gone(index));
    let mut parents: Vec<usize> = (0..viewers.len())
        .filter(|index| !gone(index) && children(*index).count() >= 2)
        .filter(|index| !is_deep || tree.parents[*index].is_some())
        .collect();
    random.shuffle(&mut parents);
    parents.truncate(count);
    anyhow::ensure!(
        parents.len() == count,
        "fewer than {count} such viewers have two children"
    );

    let mut below = Vec::new();
    let mut queue = parents.clone();
    while let Some(parent) = queue.pop() {
        for child in children(parent) {
            if !below.contains(&child) {
                below.push(child);
                queue.push(child);
            }
        }
    }
    below.retain(|index| !parents.contains(index));
    let at_us = now_us();
    for index in &parents {
        silence(&viewers[*index].device).await?;
    }
    Ok(Silenced {
        at_us,
        nodes: parents,
        below,
    })
}

/// Leeches come first. Everyone has a random delay, and every fourth, in random order, loses packets.
fn viewer_links(scenario: &Scenario, random: &mut Random) -> Vec<Link> {
    let count = scenario.viewers;
    let mut loses: Vec<bool> = (0..count).map(|index| index % 4 == 0).collect();
    random.shuffle(&mut loses);
    let link = |(index, loses)| Link {
        up_kbit: if index < scenario.leeches {
            LEECH_UP_KBIT
        } else {
            VIEWER_UP_KBIT
        },
        down_kbit: 20_000,
        delay_ms: 10 + random.below(41) as u32,
        loss_pct: if loses { 0.5 } else { 0.0 },
    };
    loses.into_iter().enumerate().map(link).collect()
}
