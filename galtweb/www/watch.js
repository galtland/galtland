// SPDX-License-Identifier: AGPL-3.0-only

// Carries out what the WebAssembly part decides: opens and closes WebRTC connections, and hands it every message.

import init, { Watch } from "./galtweb.js";

const LINGER_MS = 2_000;

// Loads the WebAssembly part. It has to be there before `watch`.
export async function load({ relays }) {
  // Looks up the relays and checks their certificates meanwhile.
  for (const href of relays) document.head.append(Object.assign(document.createElement("link"), { rel: "preconnect", href }));
  await init();
}

// Watches the broadcast of a link. Calls `changed` with the state, and true for a new frame or false for anything else.
// Returns the state, and functions that stop it, let it rest and wake it, or tell it of another network. The
// settings name relays, and STUN servers to ask beside the gateways. `clock` tells the right time, if this device does not.
export async function watch(link, { relays, stun }, changed, clock = Date.now) {
  // Only to learn this browser's own address. No TURN: no media goes through a relay.
  const ask = (servers) => ({ iceServers: servers.length ? [{ urls: servers.map((server) => `stun:${server}`) }] : [] });
  const state = new Watch(link, relays);
  const connections = new Map();
  // Those that a gateway named last. They matter if the settings name none, or none that answers.
  let helpers = [];
  // Whether this browser found no address of its own at the last try. Some never do, so that nobody learns it.
  let hasNoAddress = false;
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
        const connection = { pc: new RTCPeerConnection(ask([...helpers, ...stun])) };
        connections.set(id, connection);
        connect(id, connection, step).catch((error) => {
          console.debug("gateway", id, error);
          state.fail(id, clock());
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
    const now = clock();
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
    state.tick(clock());
    run();
  };

  const connect = async (id, connection, step) => {
    const talk = state.talk(step);
    connection.talk = talk;
    const { pc } = connection;
    const channel = pc.createDataChannel("", { negotiated: true, id: 0 });
    channel.binaryType = "arraybuffer";
    channel.onopen = () => {
      connection.channel = channel;
      hangUp(talk);
      state.open(id, clock());
      run();
    };
    channel.onmessage = ({ data }) => {
      const isNew = state.receive(id, new Uint8Array(data), clock());
      if (isNew) changed(state, true);
      run();
    };
    channel.onclose = () => {
      state.fail(id, clock());
      run();
    };
    const description = pc.createOffer();
    const meeting = talk.meet();
    const greeting = meeting.then(() => talk.hello(clock()));
    let offered;
    const isOffered = new Promise((resolve) => (offered = resolve));
    let hasAddress = false;
    pc.onicegatheringstatechange = () => {
      if (pc.iceGatheringState === "complete") hasNoAddress = !hasAddress;
    };
    pc.oniceconnectionstatechange = () => {
      if (["connected", "completed"].includes(pc.iceConnectionState)) state.reach(id);
    };
    pc.onconnectionstatechange = () => {
      if (pc.connectionState !== "failed") return;
      state.fail(id, clock());
      run();
    };
    pc.onicecandidate = async ({ candidate }) => {
      hasAddress ||= Boolean(candidate?.candidate);
      await isOffered;
      // The talk is over if the connection is there by now.
      if (candidate?.candidate) await talk.address(candidate.candidate).catch(() => {});
    };
    const offer = async () => {
      await pc.setLocalDescription(await description);
      await meeting;
      const answer = talk.offer(pc.localDescription.sdp, state.begins(id));
      offered();
      return answer;
    };
    // Whoever knows a server to ask for their own address does not wait for the greeting to ask, and offers with it.
    let answer = helpers.length + stun.length ? offer() : undefined;
    // Nobody waits for it if the greeting is reason enough to leave.
    answer?.catch(() => {});
    const named = await greeting;
    // A gateway that has just begun knows none.
    if (named.length && connections.has(id)) helpers = named;
    if (!state.greet(id, talk, clock())) return run();
    if (!answer) {
      pc.setConfiguration(ask(helpers));
      answer = offer();
    }
    await pc.setRemoteDescription({ type: "answer", sdp: await answer });
  };

  tick();
  return {
    state,
    hasNoAddress: () => hasNoAddress,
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
    // This device has another network.
    renew() {
      state.renew(clock());
      tick();
    },
  };
}
