// SPDX-License-Identifier: AGPL-3.0-only

//! Real browsers that watch through gateways.

mod browser;
mod pairs;
mod watch;

pub use self::pairs::run as pairs;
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
