// SPDX-License-Identifier: AGPL-3.0-only

// Notes every attempt of the page to use a gateway, and when each step of it was done. The page itself knows nothing of
// this.

import { Talk, Watch } from "./galtweb.js";

export const attempts = [];
// By the number of the connection.
export const gateways = new Map();
const done = (step, attempt) => (attempt.steps[step] ??= Date.now());

// The page makes the connection right before the talk that belongs to it.
let made;
window.RTCPeerConnection = class extends RTCPeerConnection {
  constructor(...options) {
    super(...options);
    made = this;
  }
};
const { hello, offer } = Talk.prototype;
Talk.prototype.hello = async function (now) {
  const helpers = await hello.call(this, now);
  done("greeted", this.attempt);
  return helpers;
};
Talk.prototype.offer = async function (...offered) {
  done("described", this.attempt);
  const answer = await offer.call(this, ...offered);
  done("answered", this.attempt);
  return answer;
};
const { talk, receive, open } = Watch.prototype;
Watch.prototype.open = function (id, now) {
  done("open", gateways.get(id));
  open.call(this, id, now);
};
Watch.prototype.talk = function (step) {
  const attempt = { gateway: step.gateway, steps: { begun: Date.now() } };
  attempts.push(attempt);
  gateways.set(step.id, attempt);
  const pc = made;
  pc.addEventListener("iceconnectionstatechange", () => pc.iceConnectionState === "connected" && done("path", attempt));
  return Object.assign(talk.call(this, step), { attempt });
};
Watch.prototype.receive = function (id, message, now) {
  const isNew = receive.call(this, id, message, now);
  if (isNew) done("first", gateways.get(id));
  return isNew;
};
