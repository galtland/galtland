// SPDX-License-Identifier: AGPL-3.0-only

//! The only place that ever writes an address.

use std::net::IpAddr;
use std::time::SystemTime;

use tracing::info;

/// Says nothing, unless whoever runs the server asked for it until a certain time that has not come yet.
#[derive(Clone, Copy)]
pub struct AddressLog(Option<SystemTime>);

impl AddressLog {
    pub fn new(until: Option<SystemTime>) -> Self {
        Self(until)
    }

    pub fn is_on(self) -> bool {
        self.0.is_some_and(|until| SystemTime::now() < until)
    }

    pub fn note(self, what: &str, ip: IpAddr) {
        if self.is_on() {
            info!("{what}: {ip}");
        }
    }
}
