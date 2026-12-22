// SPDX-License-Identifier: AGPL-3.0-only

use libp2p::{dcutr, Swarm};

use super::ComposedBehaviour;

pub(crate) fn handle(event: dcutr::Event, _swarm: &mut Swarm<ComposedBehaviour>) {
    match event.result {
        Ok(connection_id) => {
            log::debug!(
                "dcutr::Event succeeded for {} ({:?})",
                event.remote_peer_id,
                connection_id
            );
        }
        Err(error) => {
            log::debug!(
                "dcutr::Event failed for {}: {}",
                event.remote_peer_id,
                error
            );
        }
    }
}
