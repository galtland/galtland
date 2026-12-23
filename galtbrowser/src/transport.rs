// SPDX-License-Identifier: AGPL-3.0-only

use galtcore::libp2p::{identity, PeerId};

pub(crate) fn our_transport(
    keypair: &identity::Keypair,
) -> std::io::Result<(
    galtcore::libp2p::core::transport::Boxed<(
        PeerId,
        galtcore::libp2p::core::muxing::StreamMuxerBox,
    )>,
    galtcore::libp2p::relay::client::Behaviour,
)> {
    use libp2p::Transport;

    #[cfg(target_arch = "wasm32")]
    let transport = libp2p::websocket_websys::Transport::default();

    #[cfg(not(target_arch = "wasm32"))]
    let transport = libp2p::core::transport::MemoryTransport::default();

    let yamux = galtcore::libp2p::yamux::Config::default();

    let (relay_transport, relay_client) =
        galtcore::libp2p::relay::client::new(keypair.public().to_peer_id());

    let noise = galtcore::libp2p::noise::Config::new(keypair)
        .expect("Signing libp2p-noise static DH keypair failed.");

    let transport = galtcore::libp2p::core::transport::OrTransport::new(relay_transport, transport)
        .upgrade(galtcore::libp2p::core::upgrade::Version::V1)
        .authenticate(noise)
        .multiplex(yamux)
        .timeout(std::time::Duration::from_secs(20))
        .boxed();

    Ok((transport, relay_client))
}
