// SPDX-License-Identifier: AGPL-3.0-only

//! A real browser without a window, on a device of the simulated network, and the web server beside it.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context;
use patchbay::Device;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

use crate::network::{Access, Link, Network};
use crate::relay::Relay;

const PORT: u16 = 8080;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Chromium,
    Firefox,
}

/// What `probe.html` reports.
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
    // Kills the browser when dropped.
    process: Option<Child>,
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
            profile: dir.join(name).with_extension("profile"),
            process: None,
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

    /// Opens the page of this link. With `only`, it uses no other gateway than the first in the link.
    pub fn open(
        &mut self,
        page: &Path,
        relay: &Relay,
        link: &str,
        only: bool,
    ) -> anyhow::Result<()> {
        let (page, reports) = (page.to_owned(), self.reports.clone());
        let relays = serde_json::to_string(&[&relay.url])?;
        self.device.spawn(async move |_| {
            let listener = TcpListener::bind(("127.0.0.1", PORT)).await?;
            loop {
                let (stream, _) = listener.accept().await?;
                let (page, relays, reports) = (page.clone(), relays.clone(), reports.clone());
                tokio::spawn(async move { serve(stream, &page, &relays, &reports).await });
            }
            #[allow(unreachable_code)]
            anyhow::Ok(())
        })?;
        let profile = self.profile.to_str().context("paths are plain text")?;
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
                // Nothing outside the simulation is even asked for by name.
                format!(
                    "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE localhost, EXCLUDE {}",
                    relay.ip
                ),
                format!("--user-data-dir={profile}"),
            ],
            Kind::Firefox => {
                fs::write(
                    self.profile.join("cert_override.txt"),
                    relay.override_line()?,
                )?;
                fs::write(self.profile.join("user.js"), FIREFOX_PREFS)?;
                let args = ["firefox", "--headless", "--no-remote", "--profile", profile];
                args.map(str::to_owned).to_vec()
            }
        };
        let only = if only { "&only=1" } else { "" };
        args.push(format!(
            "http://localhost:{PORT}/probe.html#link={link}{only}"
        ));
        let mut command = Command::new("sh");
        match &self.cgroup {
            // It is limited before it begins.
            Some(cgroup) => command
                .args(["-c", r#"echo $$ > "$0" && exec "$@""#])
                .arg(cgroup.join("cgroup.procs")),
            None => command.args(["-c", r#"exec "$@""#, "sh"]),
        };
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
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log)
            // Its helpers have to end with it.
            .process_group(0)
            .kill_on_drop(true);
        self.process = Some(self.device.spawn_command(command)?);
        Ok(())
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
user_pref("network.captive-portal-service.enabled", false);
user_pref("network.connectivity-service.enabled", false);
user_pref("network.dns.native-is-localhost", true);
user_pref("toolkit.telemetry.enabled", false);
"#;

/// Answers one request, as little of HTTP as a browser needs.
async fn serve(
    stream: TcpStream,
    page: &Path,
    relays: &str,
    reports: &Mutex<Vec<Report>>,
) -> anyhow::Result<()> {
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
    match path {
        "/report" => {
            let mut report = vec![0; length];
            stream.read_exact(&mut report).await?;
            let report: Report = serde_json::from_slice(&report)?;
            if let Some(error) = &report.error {
                println!("a page failed: {error}");
            }
            let mut reports = reports.lock().unwrap_or_else(PoisonError::into_inner);
            reports.push(report);
        }
        "/probe.html" => body.extend_from_slice(include_bytes!("probe.html")),
        "/relays.json" => body.extend_from_slice(relays.as_bytes()),
        _ => body = fs::read(page.join(path.trim_start_matches('/'))).unwrap_or_default(),
    }
    let kind = match path.rsplit('.').next() {
        Some("js") => "text/javascript",
        Some("wasm") => "application/wasm",
        Some("html") => "text/html",
        _ => "application/json",
    };
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&body).await?;
    Ok(stream.shutdown().await?)
}
