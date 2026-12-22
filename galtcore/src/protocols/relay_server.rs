// SPDX-License-Identifier: AGPL-3.0-only

use libp2p::{relay, Swarm};

use super::ComposedBehaviour;

pub(crate) fn handle(event: relay::Event, _swarm: &mut Swarm<ComposedBehaviour>) {
    log::debug!("relay::Event {:?}", event);
}
