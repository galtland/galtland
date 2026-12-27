// SPDX-License-Identifier: AGPL-3.0-only

//! Has the router in front of this computer let browsers in, over UPnP, NAT-PMP or PCP.

use std::num::NonZeroU16;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use portmapper::{Client, Config};
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::{info, warn};

use super::discovery::Located;

/// The router's door for one port. It closes by itself some time after nobody renews it, two hours at most.
#[derive(Clone, Default)]
pub struct Router {
    /// Whoever holds it open.
    client: Arc<Mutex<Option<Client>>>,
}

impl Router {
    /// Keeps `port` open, and says where that is outside, for as long as somebody polls this.
    pub(super) async fn keep_open(&self, port: NonZeroU16, located: watch::Sender<Located>) {
        /// When to ask again a router that did not answer, or refused.
        const RETRY: Duration = Duration::from_secs(30);

        // Whether anybody can get in, as the user heard it last.
        let mut told = None;
        loop {
            // PCP comes last, by itself. This client renews with another nonce, for which a router opens another port
            // and leaves the one before until its time is over.
            for enable_pcp in [false, true] {
                let config = Config {
                    enable_pcp,
                    enable_upnp: !enable_pcp,
                    enable_nat_pmp: !enable_pcp,
                    ..Config::default()
                };
                while self.hold(config.clone(), port, &located, &mut told).await {}
            }
            // One with a public address needs none.
            if told != Some(false) && located.borrow().open().is_none() {
                told = Some(false);
                warn!(
                    "no router here opened a port. Browsers in some networks cannot reach you, and without --server \
                     hardly any can. Turning on UPnP or NAT-PMP in the settings of your router helps"
                );
            }
            let mut way = located.subscribe();
            // Also when the way out is there again.
            let renewals = way.borrow_and_update().renewals;
            let renewed = way.wait_for(|located| located.renewals != renewals);
            let _ = timeout(RETRY, renewed).await;
        }
    }

    /// Opens the port, and returns when it is not open any more. Returns false if it never was.
    async fn hold(
        &self,
        config: Config,
        port: NonZeroU16,
        located: &watch::Sender<Located>,
        told: &mut Option<bool>,
    ) -> bool {
        /// For a relay to say from where packets come.
        const LOCATE: Duration = Duration::from_secs(5);
        /// For everything the client tries, if a router said that it opens ports, and if none did.
        const PATIENCE: Duration = Duration::from_secs(10);
        const LITTLE_PATIENCE: Duration = Duration::from_secs(3);

        // A client remembers for minutes that nobody answered it, so each attempt gets its own.
        let client = Client::new(config);
        self.set(Some(client.clone()));
        let mut outside = client.watch_external_address();
        let mut way = located.subscribe();
        let renewals = way.borrow_and_update().renewals;
        // Without knowing what the router speaks, the client would try only UPnP.
        let found = client
            .probe()
            .await
            .is_ok_and(|found| found.is_ok_and(|found| found.upnp || found.nat_pmp || found.pcp));
        client.update_local_port(port);
        let patience = if found { PATIENCE } else { LITTLE_PATIENCE };
        let opened = timeout(patience, outside.wait_for(Option::is_some));
        let is_open = opened.await.is_ok_and(|opened| opened.is_ok());
        let follow = async {
            loop {
                let Some(addr) = *outside.borrow_and_update() else {
                    return;
                };
                located.send_modify(|located| located.forwarded = Some(addr.into()));
                let mut way = located.subscribe();
                let _ = timeout(LOCATE, way.wait_for(|located| located.public.is_some())).await;
                let gets_in = {
                    let located = located.borrow();
                    located.public.is_none() || located.open().is_some()
                };
                match (told.replace(gets_in), gets_in) {
                    (Some(before), now) if before == now => {}
                    (_, true) => info!(
                        "your router opened UDP port {} for browsers, and closes it when galt stops",
                        addr.port()
                    ),
                    (_, false) => warn!(
                        "your router opened UDP port {} for browsers, but another router is in front of it, perhaps your \
                         provider's. Browsers in some networks cannot reach you, and without --server hardly any can",
                        addr.port()
                    ),
                }
                if outside.changed().await.is_err() {
                    return;
                }
            }
        };
        tokio::select! {
            () = follow => {}
            // Perhaps the router started anew and forgot, or this computer is behind another one.
            _ = way.wait_for(|located| located.renewals != renewals) => {}
        }
        located.send_modify(|located| located.forwarded = None);
        self.clone().close().await;
        is_open
    }

    /// Closes the port if it is open. A program that is killed cannot do this.
    pub async fn close(self) {
        const PATIENCE: Duration = Duration::from_secs(2);
        /// For the answer to a request that is on its way.
        const ANSWER: Duration = Duration::from_millis(500);

        // It stays there until this is done, in case that this is given up for the last close.
        let client = self
            .client
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some(client) = client else {
            return;
        };
        let mut outside = client.watch_external_address();
        let opened = timeout(ANSWER, outside.wait_for(Option::is_some));
        let is_open = opened.await.is_ok_and(|opened| opened.is_ok());
        if is_open {
            client.deactivate();
            // The client does one thing after the other, so this answer comes after the port is closed.
            let _ = timeout(PATIENCE, client.probe()).await;
        }
        self.set(None);
    }

    fn set(&self, client: Option<Client>) {
        *self.client.lock().unwrap_or_else(PoisonError::into_inner) = client;
    }
}
