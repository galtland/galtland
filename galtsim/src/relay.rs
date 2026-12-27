// SPDX-License-Identifier: AGPL-3.0-only

use std::fs;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context;
use patchbay::Device;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep};

use crate::network::{Link, Network};

/// A real `galt-server` on a public address of the simulated network. The only server that there is.
pub struct Relay {
    pub device: Device,
    pub url: String,
    /// Certificate that nodes have to trust.
    pub ca: PathBuf,
    pub ip: Ipv4Addr,
    /// The name of a public relay that it stands in for.
    pub host: Option<&'static str>,
    config: PathBuf,
    /// Kills it when dropped.
    process: Mutex<Option<Child>>,
}

impl Relay {
    /// Adds the server and starts it, without a page.
    pub async fn start(
        network: &Network,
        name: &str,
        delay_ms: u32,
        dir: &Path,
    ) -> anyhow::Result<Self> {
        let relay = Self::add(network, name, delay_ms, dir).await?;
        relay.run("").await?;
        Ok(relay)
    }

    /// Adds the server's computer, and writes its certificate to `dir`.
    pub async fn add(
        network: &Network,
        name: &str,
        delay_ms: u32,
        dir: &Path,
    ) -> anyhow::Result<Self> {
        Self::stand_in(network, name, delay_ms, dir, None).await
    }

    /// The same under the name of a real server.
    pub async fn stand_in(
        network: &Network,
        name: &str,
        delay_ms: u32,
        dir: &Path,
        host: Option<&'static str>,
    ) -> anyhow::Result<Self> {
        let link = Link {
            up_kbit: 1_000_000,
            down_kbit: 1_000_000,
            delay_ms,
            loss_pct: 0.0,
        };
        let device = network.add(name, link).await?;
        let ip = device.ip().context("the relay has no address")?;
        if let Some(host) = host {
            network.name(host, ip)?;
        }
        let names = host
            .into_iter()
            .map(|host| host.trim_end_matches('.').to_owned());
        let names: Vec<String> = names.chain([ip.to_string()]).collect();
        let made = rcgen::generate_simple_self_signed(names)?;
        let path = dir.join(name);
        fs::write(path.with_extension("der"), made.cert.der())?;
        fs::write(path.with_extension("pem"), made.cert.pem())?;
        fs::write(path.with_extension("key"), made.signing_key.serialize_pem())?;
        Ok(Self {
            device,
            url: host.map_or_else(
                || format!("https://{ip}/"),
                |host| format!("https://{host}/"),
            ),
            host,
            ca: path.with_extension("der"),
            ip,
            config: path.with_extension("toml"),
            process: Mutex::default(),
        })
    }

    /// Starts the server with these settings besides its name and certificate, and waits until it answers.
    pub async fn run(&self, settings: &str) -> anyhow::Result<()> {
        const PATIENCE: Duration = Duration::from_secs(10);

        let (chain, key) = (self.ca.with_extension("pem"), self.ca.with_extension("key"));
        let config = format!(
            "host = '{}'\n{settings}\n[certificate]\nchain = '{}'\nkey = '{}'\n",
            // Whoever signs in to a relay signs its name too.
            self.name(),
            chain.display(),
            key.display()
        );
        fs::write(&self.config, config)?;
        let mut command = Command::new(std::env::current_exe()?.with_file_name("galt-server"));
        command
            .arg("run")
            .arg(&self.config)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(fs::File::create(self.config.with_extension("err"))?)
            .kill_on_drop(true);
        let process = self.device.spawn_command(command)?;
        *self.process() = Some(process);
        let until = Instant::now() + PATIENCE;
        while let Err(error) = self.numbers() {
            anyhow::ensure!(
                Instant::now() < until,
                "the server does not start: {error:#}"
            );
            sleep(Duration::from_millis(20)).await;
        }
        Ok(())
    }

    fn name(&self) -> String {
        self.host.map_or_else(
            || self.ip.to_string(),
            |host| host.trim_end_matches('.').to_owned(),
        )
    }

    fn process(&self) -> std::sync::MutexGuard<'_, Option<Child>> {
        self.process.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The server is gone from one moment to the next, and its computer says so to everybody who asks.
    pub async fn kill(&self) -> anyhow::Result<()> {
        let process = self.process().take();
        Ok(process.context("it does not run")?.kill().await?)
    }

    pub fn process_id(&self) -> anyhow::Result<u32> {
        let id = self.process().as_ref().and_then(Child::id);
        id.context("it does not run")
    }

    /// What to tell `galt` about it.
    pub fn args(&self) -> anyhow::Result<[String; 4]> {
        let ca = self.ca.to_str().context("paths are plain text")?;
        Ok(["--relay", &self.url, "--relay-ca", ca].map(str::to_owned))
    }

    /// The line that makes Firefox trust its certificate.
    pub fn override_line(&self) -> anyhow::Result<String> {
        const SHA256: &str = "OID.2.16.840.1.101.3.4.2.1";

        let digest = Sha256::digest(fs::read(&self.ca)?);
        let digest: Vec<String> = digest.iter().map(|byte| format!("{byte:02X}")).collect();
        let (ip, digest) = (self.ip, digest.join(":"));
        let names = self
            .host
            .map(str::to_owned)
            .into_iter()
            .chain([ip.to_string()]);
        Ok(names
            .map(|name| format!("{name}:443:\t{SHA256}\t{digest}\t\n"))
            .collect())
    }

    /// What the server counted, which it tells only on its own computer.
    pub fn numbers(&self) -> anyhow::Result<Value> {
        const REQUEST: &[u8] = b"GET /healthz HTTP/1.1\r\nHost: here\r\nConnection: close\r\n\r\n";

        let answer = self.device.run_sync(|| {
            let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, 80))?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            stream.write_all(REQUEST)?;
            let mut answer = String::new();
            stream.read_to_string(&mut answer)?;
            Ok(answer)
        })?;
        let (_, body) = answer.split_once("\r\n\r\n").context("no answer")?;
        let mut health: Value = serde_json::from_str(body)?;
        anyhow::ensure!(health["status"] == "ok", "{}", health["status"]);
        Ok(health["numbers"].take())
    }

    /// Bytes that nodes sent to each other through this relay so far, by its own count.
    pub fn relayed_bytes(&self) -> anyhow::Result<u64> {
        let bytes = &self.numbers()?["relayed_bytes"];
        bytes.as_u64().context("it did not count")
    }
}
