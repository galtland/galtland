// SPDX-License-Identifier: AGPL-3.0-only

//! A publisher at home that streams a clip with real picture and sound.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::process::{Child, Command};
use tokio::time::sleep;

use super::home;
use crate::network::{Access, Network};
use crate::swarm::Node;

/// The clip begins anew after this many pictures.
pub const CLIP: u32 = 1_800;
pub const FRAMES_PER_S: u32 = 30;

pub struct Broadcast {
    pub clip: PathBuf,
    /// Whether a program like OBS makes a new picture of the clip, instead of sending it as it is.
    pub is_mixed: bool,
    pub publisher: Node,
    /// For browsers.
    pub link: String,
    streaming: Child,
}

/// Nobody has a public address, and nobody helps. The publisher's router opens a port.
pub async fn publisher(network: &Network, dir: &Path) -> anyhow::Result<Node> {
    Node::new(
        network,
        "publisher".into(),
        home(20_000, 10),
        Access::Upnp,
        dir,
    )
    .await
}

impl Broadcast {
    /// `servers` is what to tell `galt` about them, and `slots` how many browsers the publisher serves itself.
    /// `source` streams the clip in place of `ffmpeg`. It gets the path of the clip, the RTMP server and the stream key.
    pub async fn start(
        mut publisher: Node,
        servers: &[String],
        slots: u8,
        source: Option<&Path>,
        galt: &Path,
        dir: &Path,
    ) -> anyhow::Result<Self> {
        const SERVER: &str = "rtmp://127.0.0.1:1935/live";

        let clip = dir.join("clip.mp4");
        make_clip(&clip).await?;
        let mut args = vec!["publish", "--rtmp=127.0.0.1:1935"];
        let slots = format!("--browsers={slots}");
        let upload = format!("--upload-kbit={}", publisher.link.up_kbit);
        args.extend([&upload, &slots].map(String::as_str));
        args.extend(servers.iter().map(String::as_str));
        publisher.start(galt, &args)?;
        let key = publisher.stream_key().await?;
        let link = publisher.web_link().await?;
        let mut command = Command::new(source.unwrap_or(Path::new("ffmpeg")));
        if source.is_some() {
            command.arg(&clip).args([SERVER, &key]);
        } else {
            command
                .args(["-v", "error", "-re", "-stream_loop", "-1", "-i"])
                .arg(&clip)
                .args(["-c", "copy", "-f", "flv"])
                .arg(format!("{SERVER}/{key}"));
        }
        command.stdin(Stdio::null()).stdout(Stdio::null());
        command.stderr(std::fs::File::create(dir.join("source.err"))?);
        // Its helpers have to end with it.
        command.process_group(0).kill_on_drop(true);
        let streaming = publisher.device.spawn_command(command)?;
        sleep(Duration::from_secs(2)).await;
        Ok(Self {
            clip,
            is_mixed: source.is_some(),
            publisher,
            link,
            streaming,
        })
    }

    pub fn is_on(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(self.streaming.try_wait()?.is_none(), "the source has ended");
        Ok(())
    }

    pub async fn stop(mut self) -> anyhow::Result<()> {
        if let Some(group) = self.streaming.id() {
            let group = format!("-{group}");
            let mut kill = Command::new("kill");
            kill.args(["-KILL", "--", &group]).status().await?;
        }
        self.publisher.stop().await?;
        Ok(std::fs::remove_file(self.clip)?)
    }
}

/// A minute of a picture that moves everywhere, with the number of each in 16 cells at the top, lowest bit first, and a
/// beep of a tenth of a second with every thirtieth.
async fn make_clip(clip: &Path) -> anyhow::Result<()> {
    let mut filter = String::from("drawbox=c=black:t=fill:h=40:y=0");
    for bit in 0..16 {
        filter += &format!(
            ",drawbox=c=white:t=fill:w=80:h=40:y=0:x={}:enable='gte(mod(n,{}),{})'",
            bit * 80,
            2u32 << bit,
            1u32 << bit
        );
    }
    let seconds = (CLIP / FRAMES_PER_S).to_string();
    let status = Command::new("ffmpeg")
        .args(["-v", "error", "-y", "-f", "lavfi", "-i"])
        .arg(format!(
            "testsrc2=size=1280x720:rate={FRAMES_PER_S},scroll=h=0.0078125,{filter},scale=out_color_matrix=bt709:out_range=tv"
        ))
        .args(["-f", "lavfi", "-i"])
        .arg("aevalsrc='if(lt(mod(t,1),0.1),0.5*sin(2*PI*1000*t),0)':s=48000:c=stereo")
        .args(["-t", &seconds, "-c:v", "libx264", "-preset", "veryfast"])
        .args(["-b:v", "3800k", "-maxrate", "3800k", "-bufsize", "3800k"])
        .args(["-g", "30", "-bf", "2", "-pix_fmt", "yuv420p"])
        // Otherwise a browser has to guess which colors these are.
        .args(["-colorspace", "bt709", "-color_primaries", "bt709", "-color_trc", "bt709"])
        .args(["-movflags", "+faststart"])
        .args(["-c:a", "aac", "-b:a", "128k"])
        .arg(clip)
        .status()
        .await?;
    anyhow::ensure!(status.success(), "ffmpeg: {status}");
    Ok(())
}
