// SPDX-License-Identifier: AGPL-3.0-only

// Carries out what the WebAssembly part decides: opens and closes WebRTC connections, and hands it every message.

import init, { Watch } from "./galtweb.js";

const LINGER_MS = 2_000;

// Watches the broadcast of a link. Calls `changed` with the state, and true for a new frame or false for anything else.
// Returns the state, and functions that stop it, or let it rest and wake it. The settings name relays, and STUN servers
// to ask beside the gateways.
export async function watch(link, { relays, stun }, changed) {
  // Only to learn this browser's own address. No TURN: no media goes through a relay.
  const ask = (servers) => ({ iceServers: servers.length ? [{ urls: servers.map((server) => `stun:${server}`) }] : [] });
  // Looks up the relays and checks their certificates while the WebAssembly loads.
  for (const href of relays) document.head.append(Object.assign(document.createElement("link"), { rel: "preconnect", href }));
  await init();
  const state = new Watch(link, relays);
  const connections = new Map();
  let timer;
  let dueAt = Infinity;

  // Whoever has just left a gateway, or was failed by it at once, asks another one. The way to the relay stays that long.
  const hangUp = (talk) => {
    talk.close();
    setTimeout(() => talk.release(), LINGER_MS);
  };

  // Handles everything that is to do now. Every event ends here.
  const run = () => {
    let hasChanged = false;
    for (let step; (step = state.step()); step.free()) {
      const { id, message } = step;
      hasChanged ||= !message;
      if (step.gateway) {
        const connection = { pc: new RTCPeerConnection(ask(stun)) };
        connections.set(id, connection);
        connect(id, connection, step).catch((error) => {
          console.debug("gateway", id, error);
          state.fail(id, Date.now());
          run();
        });
      } else if (message) {
        const { channel } = connections.get(id) ?? {};
        if (channel?.readyState === "open") channel.send(message);
      } else {
        const connection = connections.get(id);
        connections.delete(id);
        if (connection?.talk) hangUp(connection.talk);
        connection?.pc.close();
      }
    }
    const now = Date.now();
    const due = state.due(now);
    // The timer mostly has to go off later than it was set for. It is set anew when it does, not for every frame.
    if (due !== undefined && now + due < dueAt) {
      clearTimeout(timer);
      dueAt = now + due;
      timer = setTimeout(tick, due);
    }
    if (hasChanged) changed(state, false);
  };

  const tick = () => {
    dueAt = Infinity;
    state.tick(Date.now());
    run();
  };

  const connect = async (id, connection, step) => {
    const talk = state.talk(step);
    connection.talk = talk;
    const { pc } = connection;
    const channel = pc.createDataChannel("", { negotiated: true, id: 0 });
    const description = pc.createOffer();
    const helpers = await talk.hello(Date.now());
    if (!state.greet(id, talk, Date.now())) return run();
    if (helpers.length) pc.setConfiguration(ask([...helpers, ...stun]));
    channel.binaryType = "arraybuffer";
    channel.onopen = () => {
      connection.channel = channel;
      hangUp(talk);
      state.open(id, Date.now());
      run();
    };
    channel.onmessage = ({ data }) => {
      const isNew = state.receive(id, new Uint8Array(data), Date.now());
      if (isNew) changed(state, true);
      run();
    };
    channel.onclose = () => {
      state.fail(id, Date.now());
      run();
    };
    let offered;
    const offer = new Promise((resolve) => (offered = resolve));
    pc.onicecandidate = async ({ candidate }) => {
      await offer;
      // The talk is over if the connection is there by now.
      if (candidate?.candidate) await talk.address(candidate.candidate).catch(() => {});
    };
    await pc.setLocalDescription(await description);
    const answer = talk.offer(pc.localDescription.sdp);
    offered();
    await pc.setRemoteDescription({ type: "answer", sdp: await answer });
  };

  tick();
  return {
    state,
    stop() {
      state.rest();
      run();
      clearTimeout(timer);
    },
    rest() {
      state.rest();
      run();
    },
    wake() {
      state.wake();
      tick();
    },
  };
}
