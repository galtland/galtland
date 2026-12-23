// SPDX-License-Identifier: AGPL-3.0-only

use std::time::Duration;

// use libp2p::gossipsub::{self, MessageAuthenticity, ValidationMode};
use libp2p::identify;
use libp2p::kad::store::MemoryStore;
use libp2p::rendezvous::{self};
use libp2p::request_response::{self, ProtocolSupport};
use libp2p::{dcutr, floodsub, kad, ping, relay, swarm, PeerId, Swarm};

use crate::configuration::Configuration;
use crate::daemons::internal_network_events::{BroadcastableNetworkEvent, InternalNetworkEvent};
use crate::protocols::delegated_streaming::{
    self, DelegatedStreamingCodec, DelegatedStreamingProtocol,
};
use crate::protocols::galt_identify::{GaltIdentifyCodec, GaltIdentifyProtocol};
use crate::protocols::media_streaming::{StreamingCodec, StreamingProtocol};
use crate::protocols::payment_info::{PaymentInfoCodec, PaymentInfoProtocol};
use crate::protocols::simple_file_exchange::{SimpleFileExchangeCodec, SimpleFileExchangeProtocol};
use crate::protocols::webrtc_signaling::{WebRtcSignalingCodec, WebRtcSignalingProtocol};
use crate::protocols::{self, webrtc_signaling, ComposedBehaviour, NodeIdentity};
use crate::utils;

type OurTransport = libp2p::core::transport::Boxed<(PeerId, libp2p::core::muxing::StreamMuxerBox)>;

pub async fn build(
    configuration: Configuration,
    identity: NodeIdentity,
    event_sender: tokio::sync::mpsc::UnboundedSender<InternalNetworkEvent>,
    broadcast_event_sender: tokio::sync::broadcast::Sender<BroadcastableNetworkEvent>,
    webrtc_signaling_sender: tokio::sync::mpsc::UnboundedSender<webrtc_signaling::RequestEvent>,
    delegated_streaming_sender: tokio::sync::mpsc::UnboundedSender<
        delegated_streaming::RequestEvent,
    >,
    transport: OurTransport,
    relay_client: relay::client::Behaviour,
) -> Swarm<ComposedBehaviour> {
    let my_peer_id = identity.peer_id;

    let rr_cfg = request_response::Config::default().with_request_timeout(Duration::from_secs(20));
    let kademlia_config = {
        let mut c = kad::Config::default();
        c.set_record_filtering(kad::StoreInserts::FilterBoth);
        c
    };

    // let gossipsub_config = gossipsub::GossipsubConfigBuilder::default()
    //     .heartbeat_interval(Duration::from_secs(10)) // This is set to aid debugging by not cluttering the log space
    //     .validation_mode(ValidationMode::Strict) // This sets the kind of message validation. The default is Strict (enforce message signing)
    //     .message_id_fn(|m| m.data.to_vec().into()) // content-address messages. No two messages of the
    //     // same content will be propagated.
    //     .build()
    //     .expect("Valid config");
    // let mut gossip = gossipsub::Gossipsub::new(
    //     MessageAuthenticity::Signed(keypair.clone()),
    //     gossipsub_config,
    // )
    // .expect("Correct configuration");

    let mut gossip = floodsub::Behaviour::new(my_peer_id);

    // gossip
    //     .subscribe(&protocols::gossip::streaming_keys_gossip())
    //     .expect("to work");
    gossip.subscribe(protocols::gossip::streaming_keys_gossip());

    let streaming_protocol_support = if configuration.disable_streaming {
        ProtocolSupport::Outbound // Won't be able to receive streaming requests
    } else {
        ProtocolSupport::Full
    };

    Swarm::new(
        transport,
        protocols::ComposedBehaviour {
            simple_file_exchange: request_response::Behaviour::with_codec(
                SimpleFileExchangeCodec(),
                std::iter::once((SimpleFileExchangeProtocol(), ProtocolSupport::Full)),
                rr_cfg.clone(),
            ),
            media_streaming: request_response::Behaviour::with_codec(
                StreamingCodec {
                    broadcast_event_sender: broadcast_event_sender.clone(),
                },
                std::iter::once((StreamingProtocol(), streaming_protocol_support)),
                rr_cfg.clone(),
            ),
            webrtc_signaling: request_response::Behaviour::with_codec(
                WebRtcSignalingCodec {},
                std::iter::once((WebRtcSignalingProtocol(), ProtocolSupport::Full)),
                rr_cfg.clone(),
            ),
            delegated_streaming: request_response::Behaviour::with_codec(
                DelegatedStreamingCodec {},
                std::iter::once((DelegatedStreamingProtocol(), ProtocolSupport::Full)),
                rr_cfg.clone(),
            ),
            galt_identify: request_response::Behaviour::with_codec(
                GaltIdentifyCodec {},
                std::iter::once((GaltIdentifyProtocol(), ProtocolSupport::Full)),
                rr_cfg.clone(),
            ),
            payment_info: request_response::Behaviour::with_codec(
                PaymentInfoCodec {},
                std::iter::once((PaymentInfoProtocol(), ProtocolSupport::Full)),
                rr_cfg,
            ),
            // mdns: Mdns::new(MdnsConfig::default()).await.unwrap(),
            kademlia: kad::Behaviour::with_config(
                my_peer_id,
                MemoryStore::new(my_peer_id),
                kademlia_config,
            ),
            identify: identify::Behaviour::new(
                identify::Config::new("galtland/1.0.0".to_string(), identity.keypair.public())
                    .with_push_listen_addr_updates(false),
            ),
            ping: ping::Behaviour::new(ping::Config::new()),
            rendezvous_server: rendezvous::server::Behaviour::new(
                rendezvous::server::Config::default(),
            ),
            rendezvous_client: rendezvous::client::Behaviour::new(
                identity.keypair.as_ref().to_owned(),
            ),
            gossip,
            relay_server: relay::Behaviour::new(my_peer_id, Default::default()),
            dcutr: dcutr::Behaviour::new(my_peer_id),
            state: Default::default(),
            event_sender: protocols::NoopBehaviour(event_sender),
            broadcast_event_sender: protocols::NoopBehaviour(broadcast_event_sender),
            webrtc_signaling_sender: protocols::NoopBehaviour(webrtc_signaling_sender),
            delegated_streaming_sender: protocols::NoopBehaviour(delegated_streaming_sender),
            relay_client,
        },
        my_peer_id,
        swarm::Config::with_executor(|fut| {
            utils::spawn(fut);
        })
        .with_idle_connection_timeout(Duration::from_secs(60))
        .with_dial_concurrency_factor(10_u8.try_into().unwrap()),
    )
}
