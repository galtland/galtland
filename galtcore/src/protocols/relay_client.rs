// SPDX-License-Identifier: AGPL-3.0-only

use libp2p::relay::client;
use libp2p::Swarm;

use super::ComposedBehaviour;

pub(crate) fn handle(event: client::Event, _swarm: &mut Swarm<ComposedBehaviour>) {
    match event {
        client::Event::ReservationReqAccepted {
            relay_peer_id,
            renewal,
            limit,
        } => log::info!(
            "relay client::Event::ReservationReqAccepted {relay_peer_id} {renewal} {limit:?}"
        ),
        client::Event::OutboundCircuitEstablished {
            relay_peer_id,
            limit,
        } => {
            log::info!("relay client::Event::OutboundCircuitEstablished {relay_peer_id} {limit:?}")
        }
        client::Event::InboundCircuitEstablished { src_peer_id, limit } => {
            log::info!("relay client::Event::InboundCircuitEstablished {src_peer_id} {limit:?}")
        }
    }
}
