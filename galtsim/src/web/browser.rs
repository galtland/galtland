// SPDX-License-Identifier: AGPL-3.0-only

//! A real browser without a window, on a device of the simulated network, and the web server beside it.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use anyhow::Context;
use patchbay::Device;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::remote::{self, Remote};
use crate::network::{Access, Link, Network};
use crate::relay::Relay;

const PORT: u16 = 8080;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Chromium,
    Firefox,
}

/// What the browser opens.
#[derive(Clone, Copy)]
pub enum View<'a> {
    /// `probe.html`, which only receives. With `only`, it uses no other gateway than the first in the link.
    Probe { only: bool, stun: &'a [SocketAddr] },
    /// The real page, with `eyes.js` beside it.
    Page,
    /// The same with settings that name no relay, only these STUN servers.
    Unset(&'a [SocketAddr]),
    /// The same for whoever steers the browser, which begins empty and may not play before somebody touches the page.
    Steered,
    /// The real page from the first server itself, with nothing of the simulator.
    Served,
    /// This video by itself, with `eyes.js` beside it.
    File(&'a Path),
}

impl View<'_> {
    pub const PROBE: Self = Self::Probe {
        only: false,
        stun: &[],
    };
}

/// What `probe.html` and `eyes.js` report.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct Report {
    pub error: Option<String>,
    pub now: u64,
    /// From the start of loading the page to the first frame.
    pub first_ms: Option<u64>,
    /// When that was.
    pub begun: f64,
    pub attempts: Vec<Attempt>,
    /// The gateway that the last new frame came from.
    pub serving: Option<String>,
    /// When each new frame came, in milliseconds, and from whom.
    pub seen: Vec<(u64, String)>,
    pub barred: Vec<String>,
    pub total: Total,
    pub paths: Vec<PathReport>,
    pub ended: Option<bool>,
    #[serde(flatten)]
    pub sight: Sight,
}

pub type Picture = (f64, Option<u32>, f64);

/// What the page showed and played within a second. Times are in milliseconds by the clock.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub struct Sight {
    /// When each new frame came, when it was published, its group and its number.
    pub arrivals: Vec<(f64, f64, u64, u32)>,
    /// When each picture showed, its number, and when the page says that it was published. On a slow device, only some
    /// have a number.
    pub pictures: Vec<Picture>,
    /// The middle of some pictures by their number, as hexadecimal bytes.
    pub pieces: Vec<(u32, String)>,
    /// When each beep began.
    pub beeps: Vec<f64>,
    /// Bytes of all frames, and bytes received on all connections.
    pub payload: f64,
    pub received: f64,
    /// What the page tells the viewer.
    pub message: String,
    pub needs_press: bool,
}

impl Report {
    /// How long the browser took to load the page.
    pub fn ready_ms(&self) -> Option<u64> {
        let first = self.attempts.first()?.steps.get("begun")?;
        Some(first.saturating_sub(self.begun as u64))
    }
}

/// One gateway that the browser turned to, and when it got how far, by the clock.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Attempt {
    pub gateway: String,
    pub steps: BTreeMap<String, u64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
pub struct Total {
    pub frames: u64,
    pub checking_ms: f64,
    pub messages: u64,
    pub timers: u64,
    pub bytes: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PathReport {
    pub local: Option<String>,
    pub remote: Option<String>,
    pub bytes: Option<u64>,
}

pub struct Browser {
    pub kind: Kind,
    pub access: Access,
    pub name: String,
    pub device: Device,
    pub cgroup: Option<PathBuf>,
    reports: Arc<Mutex<Vec<Report>>>,
    profile: PathBuf,
    is_steered: bool,
    /// Whether measuring has to spare it.
    pub is_slow: bool,
    // These end when dropped.
    process: Option<Child>,
    sound: Option<Child>,
    server: Option<JoinHandle<anyhow::Result<()>>>,
}

impl Browser {
    pub async fn new(
        network: &Network,
        name: &str,
        kind: Kind,
        link: Link,
        access: Access,
        dir: &Path,
    ) -> anyhow::Result<Self> {
        let browser = Self {
            kind,
            access,
            name: name.to_owned(),
            device: network.add_behind(name, link, access).await?,
            cgroup: None,
            reports: Arc::default(),
            is_steered: false,
            is_slow: false,
            profile: dir.join(name).with_extension("profile"),
            process: None,
            sound: None,
            server: None,
        };
        browser.prepare().await?;
        Ok(browser)
    }

    /// Makes the profile. Chromium gets the empty certificate database that it would create, on disk, before its very first
    /// secure connection. That takes up to a second, but only once in the life of a profile.
    async fn prepare(&self) -> anyhow::Result<()> {
        let database = self.profile.join(".pki/nssdb");
        fs::create_dir_all(&database)?;
        if self.kind == Kind::Chromium {
            let status = Command::new("certutil")
                .args(["-N", "--empty-password", "-d"])
                .arg(format!("sql:{}", database.display()))
                .status()
                .await?;
            anyhow::ensure!(status.success(), "certutil: {status}");
        }
        Ok(())
    }

    /// Lets somebody steer it. Call it before each [`Browser::open`] that needs it.
    pub async fn steer(&mut self) -> anyhow::Result<Remote> {
        self.is_steered = true;
        Remote::prepare(&self.profile).await
    }

    pub fn url(&self, link: &str) -> String {
        format!("http://localhost:{PORT}/#{link}")
    }

    /// Opens the page of this link.
    pub async fn open(
        &mut self,
        page: &Path,
        servers: &[&Relay],
        link: &str,
        view: View<'_>,
    ) -> anyhow::Result<()> {
        if !self.profile.exists() {
            self.prepare().await?;
        }
        self.reports = Arc::default();
        let (path, stun, only, file) = match view {
            View::Probe { only, stun } => ("probe.html#link=", stun, only, None),
            View::Page => ("#", &[][..], false, None),
            View::Unset(stun) => ("#", stun, false, None),
            View::Steered | View::Served => ("", &[][..], false, None),
            View::File(file) => ("file.html", &[][..], false, Some(file.to_owned())),
        };
        let named = servers.iter().filter(|_| !matches!(view, View::Unset(_)));
        let urls: Vec<&String> = named.map(|server| &server.url).collect();
        let site = Arc::new(Site {
            page: page.to_owned(),
            settings: serde_json::json!({"relays": urls, "stun": stun}).to_string(),
            log: self.profile.with_extension(if file.is_some() {
                "file.jsonl"
            } else {
                "jsonl"
            }),
            file,
            is_steered: self.is_steered,
            is_slow: self.is_slow,
            reports: self.reports.clone(),
        });
        self.server = Some(self.device.spawn(async move |_| {
            let listener = TcpListener::bind(("127.0.0.1", PORT)).await?;
            loop {
                let (stream, _) = listener.accept().await?;
                let site = site.clone();
                tokio::spawn(async move { serve(stream, &site).await });
            }
        })?);
        if !matches!(view, View::Probe { .. }) {
            self.sound = Some(self.start_sound()?);
        }
        let profile = self.profile.to_str().context("paths are plain text")?;
        // The first rule that fits counts, but exceptions always do.
        let names = servers.iter().map(|server| match server.host {
            Some(host) => format!("MAP {host} {0}, EXCLUDE {0}, ", server.ip),
            None => format!("EXCLUDE {}, ", server.ip),
        });
        let names: Vec<String> = names.collect();
        let mut args = match self.kind {
            Kind::Chromium => vec![
                "chromium".to_owned(),
                "--headless=new".into(),
                // It needs privileges that a simulated network does not give. The only page is ours.
                "--no-sandbox".into(),
                "--disable-gpu".into(),
                "--disable-background-networking".into(),
                "--no-first-run".into(),
                "--ignore-certificate-errors".into(),
                if self.is_steered {
                    "--remote-debugging-pipe".into()
                } else {
                    // Nobody is there to press a button.
                    "--autoplay-policy=no-user-gesture-required".into()
                },
                // Nothing outside the simulation is even asked for by name.
                format!(
                    "--host-resolver-rules={}EXCLUDE localhost, MAP * ~NOTFOUND",
                    names.concat()
                ),
                format!("--user-data-dir={profile}"),
            ],
            Kind::Firefox => {
                let lines = servers.iter().map(|server| server.override_line());
                let lines = lines.collect::<anyhow::Result<Vec<_>>>()?;
                fs::write(self.profile.join("cert_override.txt"), lines.concat())?;
                let mut prefs = FIREFOX_PREFS.to_owned();
                if servers.iter().any(|server| server.host.is_some()) {
                    // The device knows these names, and no others.
                    prefs += "user_pref(\"network.dns.native-is-localhost\", false);\n";
                }
                fs::write(self.profile.join("user.js"), prefs)?;
                let args = ["firefox", "--headless", "--no-remote", "--profile", profile];
                args.map(str::to_owned).to_vec()
            }
        };
        let only = if only { "&only=1" } else { "" };
        args.push(match view {
            View::Steered => "about:blank".into(),
            View::Served => {
                let server = servers.first().context("no server")?;
                format!("{}#{link}", server.url)
            }
            _ => format!("http://localhost:{PORT}/{path}{link}{only}"),
        });
        let mut script = String::new();
        if self.is_steered {
            let [to, from] = remote::paths(&self.profile);
            script += &format!("exec 3<>'{}' 4<>'{}'; ", to.display(), from.display());
        }
        if let Some(cgroup) = &self.cgroup {
            // It is limited before it begins.
            script += &format!("echo $$ > '{}/cgroup.procs' && ", cgroup.display());
        }
        script += r#"exec "$@""#;
        let mut command = Command::new("sh");
        command.args(["-c", &script, "sh"]);
        let log = fs::File::create(self.profile.with_extension("err"))?;
        command
            .args(args)
            // Nothing of the user's: no desktop, no session, no profile.
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", profile)
            .env("XDG_RUNTIME_DIR", profile)
            .env("XDG_CONFIG_HOME", profile)
            .env("XDG_CACHE_HOME", profile)
            .env("MOZ_CRASHREPORTER_DISABLE", "1")
            .env("PULSE_SERVER", format!("unix:{}", self.socket().display()))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            // Its helpers have to end with it.
            .process_group(0)
            .kill_on_drop(true);
        self.process = Some(self.device.spawn_command(command)?);
        Ok(())
    }

    /// A sound server without any hardware, only for this browser.
    fn start_sound(&self) -> anyhow::Result<Child> {
        /// What the kernel takes for the name of a socket. With a longer one there would be no sound.
        const LONGEST: usize = 107;

        let len = self.socket().as_os_str().len();
        anyhow::ensure!(
            len <= LONGEST,
            "the folder's path is {} bytes too long",
            len.saturating_sub(LONGEST)
        );
        let mut command = Command::new("pulseaudio");
        let socket = format!(
            "module-native-protocol-unix socket={}",
            self.socket().display()
        );
        command
            .args([
                "-n",
                "--daemonize=no",
                "--exit-idle-time=-1",
                "--use-pid-file=no",
            ])
            .args(["-L", &format!("{socket} auth-anonymous=1")])
            .args(["-L", "module-null-sink sink_name=out"])
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &self.profile)
            .env("XDG_RUNTIME_DIR", &self.profile)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        self.device.spawn_command(command)
    }

    fn socket(&self) -> PathBuf {
        self.profile.join("sound")
    }

    pub fn reports(&self) -> Vec<Report> {
        let reports = self.reports.lock();
        reports.unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub fn last(&self) -> Option<Report> {
        let reports = self.reports();
        reports.into_iter().rfind(|report| report.error.is_none())
    }

    pub fn has_frames(&self) -> bool {
        self.last().is_some_and(|report| report.first_ms.is_some())
    }

    pub async fn stop(&mut self) -> anyhow::Result<()> {
        if let Some(server) = self.server.take() {
            server.abort();
        }
        self.sound = None;
        let Some(mut process) = self.process.take() else {
            return Ok(());
        };
        if let Some(group) = process.id() {
            let group = format!("-{group}");
            let mut kill = Command::new("kill");
            kill.args(["-KILL", "--", &group]).status().await?;
        }
        let _ = timeout(Duration::from_secs(5), process.wait()).await;
        // A helper may still be writing.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _ = fs::remove_dir_all(&self.profile);
        Ok(())
    }
}

/// No updates, no telemetry, no first page, all of which would look for the internet. No
/// name leads anywhere but to this device.
const FIREFOX_PREFS: &str = r#"
user_pref("app.update.enabled", false);
user_pref("browser.aboutwelcome.enabled", false);
user_pref("browser.shell.checkDefaultBrowser", false);
user_pref("datareporting.policy.dataSubmissionEnabled", false);
user_pref("media.autoplay.blocking_policy", 0);
user_pref("media.autoplay.default", 0);
user_pref("network.captive-portal-service.enabled", false);
user_pref("network.connectivity-service.enabled", false);
user_pref("network.dns.native-is-localhost", true);
user_pref("toolkit.telemetry.enabled", false);
"#;

/// What the web server beside the browser has.
struct Site {
    page: PathBuf,
    settings: String,
    file: Option<PathBuf>,
    is_steered: bool,
    is_slow: bool,
    log: PathBuf,
    reports: Arc<Mutex<Vec<Report>>>,
}

/// Answers one request, as little of HTTP as a browser needs.
async fn serve(stream: TcpStream, site: &Site) -> anyhow::Result<()> {
    let mut stream = BufReader::new(stream);
    let mut request = String::new();
    stream.read_line(&mut request).await?;
    let mut length = 0;
    loop {
        let mut header = String::new();
        stream.read_line(&mut header).await?;
        let header = header.trim().to_ascii_lowercase();
        if header.is_empty() {
            break;
        }
        if let Some(value) = header.strip_prefix("content-length:") {
            length = value.trim().parse()?;
        }
    }
    let path = request.split(' ').nth(1).unwrap_or_default();
    let mut body = Vec::new();
    let eyes = format!(
        r#"<script>needsTouch = {}; isSlow = {}</script><script type="module" src="eyes.js"></script>"#,
        site.is_steered, site.is_slow
    );
    match path {
        "/report" => {
            let mut report = vec![0; length];
            stream.read_exact(&mut report).await?;
            // For whoever wants to know more than the summary.
            let mut log = fs::File::options()
                .create(true)
                .append(true)
                .open(&site.log)?;
            log.write_all(&[&report[..], b"\n"].concat())?;
            let report: Report = serde_json::from_slice(&report)?;
            if let Some(error) = &report.error {
                println!("a page failed: {error}");
            }
            let mut reports = site.reports.lock().unwrap_or_else(PoisonError::into_inner);
            reports.push(report);
        }
        "/" => {
            let html = fs::read_to_string(site.page.join("index.html"))?;
            body = html
                .replacen("<script", &format!("{eyes}<script"), 1)
                .into();
        }
        "/file.html" => {
            let html = r#"<!doctype html><video src="file.mp4" autoplay></video><p id="message"></p>
                <button id="begin" hidden></button>"#;
            body = [html, &eyes].concat().into();
        }
        "/file.mp4" => body = fs::read(site.file.as_ref().context("no file")?)?,
        "/steps.js" => body.extend_from_slice(include_bytes!("steps.js")),
        "/eyes.js" => body.extend_from_slice(include_bytes!("eyes.js")),
        "/probe.html" => body.extend_from_slice(include_bytes!("probe.html")),
        "/settings.json" => body.extend_from_slice(site.settings.as_bytes()),
        _ => body = fs::read(site.page.join(path.trim_start_matches('/'))).unwrap_or_default(),
    }
    let kind = match path.rsplit('.').next() {
        Some("js") => "text/javascript",
        Some("wasm") => "application/wasm",
        Some("html" | "/") => "text/html",
        Some("css") => "text/css",
        Some("mp4") => "video/mp4",
        _ => "application/json",
    };
    let head = format!(
        "HTTP/1.1 200 OK\r\nDate: {}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        httpdate::fmt_http_date(SystemTime::now()),
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&body).await?;
    Ok(stream.shutdown().await?)
}
