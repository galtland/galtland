// SPDX-License-Identifier: AGPL-3.0-only

// TODO: add gossip again after https://github.com/libp2p/rust-libp2p/issues/2497 has been solved
// use libp2p::gossipsub::{GossipsubEvent, IdentTopic, Topic};

use libp2p::floodsub::{Event, Topic};
use libp2p::Swarm;

use super::ComposedBehaviour;
use crate::daemons::internal_network_events::BroadcastableNetworkEvent;


// pub(crate) fn rtmp_keys_gossip() -> IdentTopic {
//     Topic::new("new_rtmp_keys")
// }

// pub(crate) fn handle_gossip(event: SubEvent, swarm: &mut Swarm<ComposedBehaviour>) {
//     match event {
//         SubEvent::Message {
//             propagation_source,
//             message_id,
//             message,
//         } => {
//             log::debug!("GossipsubEvent::Message {propagation_source} {message_id} {message:?}");
//             if let Err(e) = swarm
//                 .behaviour_mut()
//                 .event_sender
//                 .send(InternalNetworkEvent::ReceivedGossip { message })
//             {
//                 log::warn!("Error sending ReceivedGossip: {}", e);
//             }
//         }
//         GossipsubEvent::Subscribed { peer_id, topic } => {
//             log::debug!("GossipsubEvent::Subscribed {peer_id} {topic}")
//         }
//         GossipsubEvent::Unsubscribed { peer_id, topic } => {
//             log::debug!("GossipsubEvent::Unsubscribed {peer_id} {topic}")
//         }
//         GossipsubEvent::GossipsubNotSupported { peer_id } => {
//             log::debug!("GossipsubEvent::GossipsubNotSupported {peer_id}")
//         }
//     }
// }


pub(crate) fn streaming_keys_gossip() -> Topic {
    Topic::new("new_media_streaming_keys")
}

pub(crate) fn handle_gossip(event: Event, swarm: &mut Swarm<ComposedBehaviour>) {
    match event {
        Event::Message(message) => {
            log::debug!("Event::Message {message:?}");
            if let Err(e) = swarm
                .behaviour_mut()
                .broadcast_event_sender
                .send(BroadcastableNetworkEvent::ReceivedGossip { message })
            {
                log::warn!("Error sending ReceivedGossip: {}", e);
            }
        }
        Event::Subscribed { peer_id, topic } => {
            log::debug!("Event::Subscribed {peer_id} {topic:?}")
        }
        Event::Unsubscribed { peer_id, topic } => {
            log::debug!("Event::Unsubscribed {peer_id} {topic:?}")
        }
    }
}
