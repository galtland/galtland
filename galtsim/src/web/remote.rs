// SPDX-License-Identifier: AGPL-3.0-only

//! Steers Chromium over its debugging pipe, as somebody with a phone in hand would.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::pipe::{OpenOptions, Receiver, Sender};
use tokio::process::Command;
use tokio::time::timeout;

pub struct Remote {
    sender: Sender,
    receiver: Receiver,
    received: Vec<u8>,
    count: u32,
    target: String,
    session: String,
}

/// The pipes for a browser with this profile, to it and from it.
pub fn paths(profile: &Path) -> [PathBuf; 2] {
    ["to", "from"].map(|name| profile.join(name))
}

impl Remote {
    /// Makes the pipes, which has to happen before the browser starts.
    pub async fn prepare(profile: &Path) -> anyhow::Result<Self> {
        let [to, from] = paths(profile);
        let status = Command::new("mkfifo").args([&to, &from]).status().await?;
        anyhow::ensure!(status.success(), "mkfifo: {status}");
        let mut options = OpenOptions::new();
        // Otherwise there would have to be somebody at the other end already.
        options.read_write(true);
        Ok(Self {
            sender: options.open_sender(to)?,
            receiver: options.open_receiver(from)?,
            received: Vec::new(),
            count: 0,
            target: String::new(),
            session: String::new(),
        })
    }

    /// Takes hold of the only tab.
    pub async fn attach(&mut self) -> anyhow::Result<()> {
        let targets = self.call("Target.getTargets", json!({})).await?;
        let targets = targets["targetInfos"].as_array().context("no targets")?;
        let page = targets.iter().find(|target| target["type"] == "page");
        self.target = text(&page.context("no page")?["targetId"])?;
        let options = json!({"targetId": self.target, "flatten": true});
        let attached = self.call("Target.attachToTarget", options).await?;
        self.session = text(&attached["sessionId"])?;
        Ok(())
    }

    pub async fn call(&mut self, method: &str, params: Value) -> anyhow::Result<Value> {
        self.count += 1;
        let mut call = json!({"id": self.count, "method": method, "params": params});
        if !self.session.is_empty() && !method.starts_with("Target.") {
            call["sessionId"] = json!(self.session);
        }
        self.sender.write_all(call.to_string().as_bytes()).await?;
        self.sender.write_all(&[0]).await?;
        let answer = timeout(Duration::from_secs(20), async {
            loop {
                let message = self.next().await?;
                if message["id"] == self.count {
                    return anyhow::Ok(message);
                }
            }
        });
        let answer = answer
            .await
            .with_context(|| format!("{method}: no answer"))??;
        let error = &answer["error"];
        anyhow::ensure!(error.is_null(), "{method}: {error}");
        Ok(answer["result"].clone())
    }

    async fn next(&mut self) -> anyhow::Result<Value> {
        loop {
            if let Some(end) = self.received.iter().position(|byte| *byte == 0) {
                let message: Vec<u8> = self.received.drain(..=end).collect();
                return Ok(serde_json::from_slice(&message[..end])?);
            }
            self.receiver.read_buf(&mut self.received).await?;
        }
    }

    /// The value of a JavaScript expression in the page.
    pub async fn ask(&mut self, expression: &str) -> anyhow::Result<Value> {
        let options = json!({"expression": expression, "returnByValue": true});
        let answer = self.call("Runtime.evaluate", options).await?;
        let failed = &answer["exceptionDetails"];
        anyhow::ensure!(failed.is_null(), "{expression}: {failed}");
        Ok(answer["result"]["value"].clone())
    }

    /// A phone's screen of this size, with touch instead of a mouse.
    pub async fn hold(&mut self, width: u32, height: u32) -> anyhow::Result<()> {
        let screen =
            json!({"width": width, "height": height, "deviceScaleFactor": 3, "mobile": true});
        self.call("Emulation.setDeviceMetricsOverride", screen)
            .await?;
        let touch = json!({"enabled": true});
        self.call("Emulation.setTouchEmulationEnabled", touch)
            .await?;
        Ok(())
    }

    /// Touches the middle of an element.
    pub async fn tap(&mut self, id: &str) -> anyhow::Result<()> {
        let place = format!(
            "(() => {{ const r = document.getElementById('{id}').getBoundingClientRect(); \
             return {{ x: r.x + r.width / 2, y: r.y + r.height / 2 }}; }})()"
        );
        let place = self.ask(&place).await?;
        for (kind, points) in [("touchStart", json!([place])), ("touchEnd", json!([]))] {
            let touch = json!({"type": kind, "touchPoints": points});
            self.call("Input.dispatchTouchEvent", touch).await?;
        }
        Ok(())
    }

    /// Puts another tab in front of the page.
    pub async fn hide(&mut self) -> anyhow::Result<()> {
        let blank = json!({"url": "about:blank"});
        self.call("Target.createTarget", blank).await?;
        self.expect_hidden(true).await
    }

    pub async fn show(&mut self) -> anyhow::Result<()> {
        let page = json!({"targetId": self.target});
        self.call("Target.activateTarget", page).await?;
        self.expect_hidden(false).await
    }

    async fn expect_hidden(&mut self, is_hidden: bool) -> anyhow::Result<()> {
        for _ in 0..50 {
            if self.ask("document.hidden").await? == is_hidden {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        anyhow::bail!("the page does not notice whether it is hidden")
    }

    pub async fn screenshot(&mut self, path: &Path) -> anyhow::Result<()> {
        let shot = self.call("Page.captureScreenshot", json!({})).await?;
        let shot = data_encoding::BASE64.decode(text(&shot["data"])?.as_bytes())?;
        Ok(std::fs::write(path, shot)?)
    }
}

fn text(value: &Value) -> anyhow::Result<String> {
    Ok(value.as_str().context("not a text")?.to_owned())
}
