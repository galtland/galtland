// SPDX-License-Identifier: AGPL-3.0-only

//! What a publisher reads at the start: what to do, what to send to whom, and what `galt` does here.
//!
//! The links go to the standard output, each on a line of its own, for programs. All else goes to the other one.

use std::net::SocketAddr;
use std::path::PathBuf;

use galtcore::link::Link;

pub struct Guide<'a> {
    pub link: &'a Link,
    pub pages: &'a [String],
    pub servers: &'a [String],
    pub asks_public_relays: bool,
    /// Where OBS connects, and with which stream key. Without it, there is a test signal.
    pub obs: Option<(SocketAddr, String)>,
    pub key_file: Option<PathBuf>,
    pub upload_kbit: u32,
    pub asks_router: bool,
}

impl Guide<'_> {
    pub fn print(&self) {
        eprintln!("\nTo stream:\n");
        if let Some((addr, stream_key)) = &self.obs {
            self.print_obs(*addr, stream_key);
        }
        self.print_links();
        if self.obs.is_some() {
            eprintln!(
                "\n4. In OBS, press Start Streaming. It may stop and start again: the links stay good until you stop galt, \
                 with Ctrl+C."
            );
        }
        self.print_what_it_does();
    }

    fn print_obs(&self, addr: SocketAddr, stream_key: &str) {
        let host = if addr.ip().is_unspecified() {
            "ADDRESS-OF-THIS-COMPUTER".into()
        } else {
            addr.ip().to_string()
        };
        let next_time = if self.key_file.is_some() {
            "It is the same next time."
        } else {
            "It is another one next time."
        };
        eprintln!(
            "1. In OBS, open Settings > Stream, and enter\n     Service:     Custom...\n     Server:      \
             rtmp://{host}:{}/live\n     Stream Key:  {stream_key}\n   Show the stream key to nobody. {next_time}\n\n\
             2. In OBS, open Settings > Output, set Output Mode to Advanced, and enter\n     Bitrate:            {} Kbps \
             or less\n     Keyframe Interval:  1 s\n",
            addr.port(),
            video_kbit(self.link.bitrate)
        );
        if !addr.ip().is_loopback() {
            eprintln!(
                "   What OBS sends here is not encrypted. Everybody on the way from there can read it, the stream key too.\n"
            );
        }
    }

    fn print_links(&self) {
        let number = if self.obs.is_some() { "3" } else { "1" };
        eprintln!(
            "{number}. Send a link to the people who should watch. Whoever has it can watch."
        );
        if self.pages.is_empty() {
            eprintln!(
                "   No link for browsers: that needs a server with the page, and none is public yet. Name one with --server."
            );
        } else {
            eprintln!("   In a browser, on any system:\n");
            for page in self.pages {
                println!("{page}");
            }
        }
        eprintln!("\n   With galt on Linux, by galt play 'LINK':\n");
        println!("{}", self.link);
    }

    fn print_what_it_does(&self) {
        eprintln!("\nWhat galt does here:");
        if self.asks_public_relays {
            eprintln!(
                "- The public relays of the iroh project introduce viewers to you. They see addresses, never the video."
            );
        }
        for server in self.servers {
            eprintln!("- {server} introduces viewers to you. It sees addresses, never the video.");
        }
        eprintln!(
            "- The video goes straight to people who watch, and some may pass it on. They see your IP address, and you theirs.\n- It takes up to {} \
             Mbit/s of your upload.",
            f64::from(self.upload_kbit) / 1000.0
        );
        eprintln!(
            "{}",
            if self.asks_router {
                "- It asks your router to open one UDP port for browsers until galt stops. Below it says what came of that."
            } else {
                "- It asks your router for nothing."
            }
        );
        if let Some(file) = &self.key_file {
            eprintln!(
                "- The key of your channel is in {}. Whoever has it can stream as you.",
                file.display()
            );
        }
        eprintln!();
    }
}

/// What to enter in OBS, for a stream of so many bits per second with its sound.
pub fn video_kbit(bitrate: u32) -> u32 {
    /// Sound at the highest setting of OBS that people use, and what surrounds both.
    const OTHER: u32 = 300_000;

    (bitrate.saturating_sub(OTHER) / 100_000).max(1) * 100
}
