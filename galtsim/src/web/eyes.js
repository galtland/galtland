// SPDX-License-Identifier: AGPL-3.0-only

// Runs beside the page's own script and reports once a second what the page really shows and plays. The page itself
// knows nothing of this. Every picture of the test clip has its number in 16 cells at the top, and a beep begins with
// every thirtieth.

import { Watch } from "./galtweb.js";
import { attempts } from "./steps.js";

const CELLS = 16;
const report = (report) => fetch("/report", { method: "POST", body: JSON.stringify(report) });
addEventListener("unhandledrejection", (event) => report({ error: String(event.reason) }));
addEventListener("error", (event) => report({ error: event.message }));

const video = document.querySelector("video");
const wall = (performanceMs) => performance.timeOrigin + performanceMs;
let state;
let arrivals = [];
let pictures = [];
let pieces = [];
let beeps = [];
let payload = 0;
let first_ms = null;
let count = 0;

const { receive } = Watch.prototype;
Watch.prototype.receive = function (id, message, now) {
  state = this;
  const isNew = receive.call(this, id, message, now);
  if (isNew) {
    first_ms ??= Math.round(performance.now());
    arrivals.push([now, this.publishedAt, this.group, this.frame]);
  }
  return isNew;
};
const pcs = new Set();
const got = new Map();
window.RTCPeerConnection = class extends RTCPeerConnection {
  constructor(...options) {
    super(...options);
    pcs.add(this);
  }
};

const canvas = (width, height) => Object.assign(document.createElement("canvas"), { width, height }).getContext("2d", { willReadFrequently: true });
const strip = canvas(CELLS * 4, 4);
// A piece from the middle, point by point.
const [WIDTH, HEIGHT] = [64, 36];
const piece = canvas(WIDTH, HEIGHT);
const whole = canvas(1280, 720);
const readNumber = (source, width, height) => {
  strip.drawImage(source, 0, 0, width, height / 18, 0, 0, CELLS * 4, 4);
  const { data } = strip.getImageData(0, 0, CELLS * 4, 4);
  let number = 0;
  // The middle of each cell.
  for (let cell = 0; cell < CELLS; cell++) if (data[4 * (CELLS * 4 * 2 + cell * 4 + 2)] > 127) number += 2 ** cell;
  return number;
};
const see = (_, { expectedDisplayTime, mediaTime, width, height }) => {
  video.requestVideoFrameCallback(see);
  // Reading costs time that a slow device does not have.
  const number = globalThis.isSlow && count++ % 15 ? null : readNumber(video, width, height);
  // A file has a time of its own.
  pictures.push([wall(expectedDisplayTime), number, state?.publishedMs(mediaTime * 1000 + 1) ?? mediaTime * 1000]);
  if (number !== null && number % 45 === 0) {
    // Firefox may give another picture each time, so the number and the piece have to come from the same.
    whole.drawImage(video, 0, 0);
    const copied = readNumber(whole.canvas, width, height);
    if (copied % 45) return;
    piece.drawImage(whole.canvas, (width - WIDTH) / 2, (height - HEIGHT) / 2, WIDTH, HEIGHT, 0, 0, WIDTH, HEIGHT);
    const pixels = piece.getImageData(0, 0, WIDTH, HEIGHT).data.filter((_, index) => index % 4 !== 3);
    let text = "";
    for (const value of pixels) text += value.toString(16).padStart(2, "0");
    pieces.push([copied, text]);
  }
};
video.requestVideoFrameCallback(see);

// Tells when silence turns into sound, by the clock of what is heard.
const EARS = `registerProcessor("ears", class extends AudioWorkletProcessor {
  quiet = 0;
  process([[samples]]) {
    const at = samples?.findIndex((sample) => Math.abs(sample) > 0.05) ?? -1;
    if (at < 0) this.quiet += 128;
    else {
      if (this.quiet > sampleRate / 4) this.port.postMessage(currentTime + at / sampleRate);
      this.quiet = 0;
    }
    return true;
  }
})`;
// Without a touch it would only stop the video, and it costs too much time of a slow device.
let context;
if (!globalThis.needsTouch && !globalThis.isSlow) {
  context = new AudioContext();
  await context.audioWorklet.addModule(URL.createObjectURL(new Blob([EARS], { type: "text/javascript" })));
  const ears = new AudioWorkletNode(context, "ears");
  context.createMediaElementSource(video).connect(ears).connect(context.destination);
  ears.port.onmessage = ({ data }) => {
    const { contextTime, performanceTime } = context.getOutputTimestamp();
    beeps.push(wall(performanceTime + (data - contextTime) * 1000));
  };
}

setInterval(async () => {
  const ways = [];
  for (const pc of pcs) {
    if (pc.connectionState === "closed") continue;
    const stats = await pc.getStats();
    let bytes = 0;
    for (const pair of stats.values()) {
      if (pair.type !== "candidate-pair" || !pair.nominated || pair.state !== "succeeded") continue;
      bytes += pair.bytesReceived;
      const [from, to] = [stats.get(pair.localCandidateId), stats.get(pair.remoteCandidateId)];
      ways.push([from?.candidateType, to?.candidateType, `${to?.address}:${to?.port}`]);
    }
    got.set(pc, Math.max(got.get(pc) ?? 0, bytes));
  }
  // Those that are closed count too.
  const received = [...got.values()].reduce((sum, bytes) => sum + bytes, 0);
  payload = state?.payloadBytes ?? 0;
  const sent = { now: Date.now(), begun: performance.timeOrigin, first_ms, attempts, arrivals, pictures, pieces, beeps, payload, received, ways };
  [arrivals, pictures, pieces, beeps] = [[], [], [], []];
  report({ ...sent, message: document.getElementById("message").textContent, needs_press: !document.getElementById("begin").hidden, sound: context?.state, stops: video.getVideoPlaybackQuality().droppedVideoFrames });
}, 1000);
