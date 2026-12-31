// SPDX-License-Identifier: AGPL-3.0-only

//! Real browsers that watch through gateways.

mod broadcast;
mod browser;
mod crowd;
mod far;
mod full;
mod outage;
mod pairs;
mod play;
mod remote;
mod server;
mod slow;
mod touch;
mod watch;

pub use self::crowd::run as crowd;
pub use self::far::run as far;
pub use self::full::run as full;
pub use self::outage::run as outage;
pub use self::pairs::run as pairs;
pub use self::play::{Viewers, run as play};
pub use self::server::run as server;
pub use self::slow::run as slow;
pub use self::touch::run as touch;
pub use self::watch::{Scenario, run};
use crate::network::Link;

const BITRATE: &str = "4000000";

/// A home connection. Delay counts once in each direction.
fn home(up_kbit: u32, delay_ms: u32) -> Link {
    Link {
        up_kbit,
        down_kbit: 50_000,
        delay_ms,
        loss_pct: 0.0,
    }
}
