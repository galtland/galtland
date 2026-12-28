// SPDX-License-Identifier: AGPL-3.0-only

// What the viewer sees and presses.

import { Player, canPlay } from "./player.js";
import { watch } from "./watch.js";

const $ = (id) => document.getElementById(id);
const [main, video, form] = ["main", "video", "form"].map((name) => document.querySelector(name));

const TROUBLES = {
  noAnswer: "Nobody who passes this broadcast on answers. Perhaps it is over, or this device has no internet. Still trying…",
  full: "Everybody who passes this broadcast on is busy. Waiting for a free place…",
  noPath: "This network does not let the broadcast through. Another one may, for example mobile data instead of this Wi-Fi. Still trying…",
  notStarted: "This page reached somebody who passes this broadcast on, but it did not start. Probably too many are watching. Still trying…",
  noAddress: "This browser finds no address for a direct connection, by which the broadcast comes. Look for WebRTC in its settings, or try another browser or network. Still trying…",
  wrongClock: "This device's clock seems to be wrong. Set the time and try again.",
  tooSlow: "Your connection is too slow for this broadcast, or whoever passes it on is.",
};
const FAILURES = {
  browser: "This browser cannot show this broadcast. Try a current Chrome, Firefox, Edge or Safari.",
  link: "This link is not complete, or not one for browsers.",
  format: "This browser cannot play this kind of picture or sound.",
  decode: "This browser had a problem with the picture or the sound.",
  memory: "This browser has no room for the broadcast.",
  page: "This page did not load completely.",
};
// How long nobody has to be watching before it stops the download.
const REST_MS = 10_000;
// Before a stop is worth a message.
const STOPPED_MS = 1_500;

let session;

const show = (text, canRetry = false) => {
  $("message").textContent = text;
  $("again").hidden = !canRetry;
};

class Session {
  constructor(link) {
    this.link = link;
    this.stoppedAt = Date.now();
  }

  async start() {
    show("Looking for the broadcast…");
    if (!canPlay() || !globalThis.RTCPeerConnection || !globalThis.WebAssembly) return this.fail("browser");
    let settings;
    try {
      settings = await (await fetch("./settings.json")).json();
    } catch {
      return this.fail("page");
    }
    $("stun").hidden = !settings.stun.length;
    try {
      const watching = await watch(this.link, settings, () => this.player?.tick());
      if (this.isOver) return watching.stop();
      this.watching = watching;
    } catch (error) {
      console.warn(error);
      return this.fail("link");
    }
    this.play();
    this.timer = setInterval(() => this.look(), 500);
  }

  play() {
    this.player = new Player(video, this.watching.state, {
      failed: (reason) => this.fail(reason),
      refused: () => ($("begin").hidden = false),
    });
  }

  // Looks after everything that depends on time.
  look() {
    const { state } = this.watching;
    const now = Date.now();
    if (video.ended) {
      $("live").textContent = "";
      $("begin").hidden = true;
      return show("The broadcast has ended.");
    }
    if (document.hidden) {
      // Sound from a tab in the background is worth its data. A picture that nobody sees is not.
      const isHeard = !video.paused && !video.muted && video.volume > 0 && !this.isSilent();
      if (isHeard) this.unseenAt = undefined;
      else this.unseenAt ??= now;
    } else if (this.isPaused || !$("begin").hidden) this.unseenAt ??= now;
    else this.unseenAt = undefined;
    // After the end there is nothing left to download, only the last seconds to play.
    if (this.unseenAt !== undefined && now > this.unseenAt + REST_MS && !state.hasEnded) this.rest();
    if (this.isResting) return;

    if (state.trouble === "tooSlow") {
      this.isResting = true;
      this.player.stop();
      $("begin").hidden = true;
      return show(TROUBLES.tooSlow, true);
    }
    const isMoving = video.currentTime !== this.shownAt && !video.paused;
    this.shownAt = video.currentTime;
    if (isMoving || this.isPaused || !$("begin").hidden) this.stoppedAt = now;
    if (now < this.stoppedAt + STOPPED_MS) show("");
    else show(TROUBLES[this.#trouble()] ?? (state.frames ? "Waiting for the broadcast…" : "Looking for the broadcast…"));
    const publishedMs = state.publishedMs(video.currentTime * 1000);
    $("live").textContent = isMoving && publishedMs ? `Live, ${Math.max(0, (now - publishedMs) / 1000).toFixed(1)} s ago` : "";
  }

  #trouble() {
    const { trouble } = this.watching.state;
    // Another network alone may not help.
    return trouble === "noPath" && this.watching.hasNoAddress() ? "noAddress" : trouble;
  }

  isSilent() {
    return this.player?.lanes.length < 2;
  }

  // Nobody is watching. Nothing is downloaded until somebody does.
  rest() {
    if (this.isResting) return;
    this.isResting = true;
    this.watching.rest();
    this.player.stop();
  }

  // Goes on with what is live now.
  wake() {
    this.isPaused = false;
    this.unseenAt = undefined;
    $("begin").hidden = true;
    label();
    if (this.isResting) {
      this.isResting = false;
      this.stoppedAt = Date.now();
      show("Looking for the broadcast…");
      // iPhones let it play later if this comes with the press.
      video.load();
      this.watching.wake();
      this.play();
    } else this.player?.play();
  }

  fail(reason) {
    this.stop();
    show(FAILURES[reason], !["browser", "link", "format"].includes(reason));
  }

  stop() {
    this.isOver = true;
    clearInterval(this.timer);
    this.player?.stop();
    this.watching?.stop();
    $("begin").hidden = true;
  }
}

const label = () => {
  $("pause").textContent = session?.isPaused ? "Play" : "Pause";
  $("sound").textContent = video.muted ? "Sound on" : "Sound off";
};

// The link stays behind the #, which browsers send to nobody.
const open = () => {
  const link = location.hash.slice(1);
  session?.stop();
  session = undefined;
  label();
  form.link.value = link;
  main.hidden = !link;
  if (!link) return;
  session = new Session(link);
  session.start();
};

$("begin").onclick = () => video.ended || session?.wake();
$("again").onclick = () => (session?.isOver ? open() : session?.wake());
$("pause").onclick = () => {
  if (!session?.player) return;
  if (session.isPaused) session.wake();
  else {
    session.isPaused = true;
    session.player.pause();
  }
  label();
};
$("sound").onclick = () => {
  video.muted = !video.muted;
  label();
};
$("full").onclick = () => {
  if (document.fullscreenElement) document.exitFullscreen();
  // iPhones make only the picture itself large.
  else if (main.requestFullscreen) main.requestFullscreen().catch(() => {});
  else video.webkitEnterFullscreen?.();
};
// The phone or the browser can pause it too. Then somebody has to be able to go on.
video.addEventListener("pause", () => {
  if (video.paused && !video.ended && session && !session.isOver && !session.isResting && !session.isPaused) $("begin").hidden = false;
});
for (const goes of ["playing", "ended"]) video.addEventListener(goes, () => ($("begin").hidden = true));
// So can somebody go on after the page's own button, for example in the full screen of an iPhone.
video.addEventListener("playing", () => {
  if (session && !video.paused) session.isPaused = false;
  label();
});
// Phones pause the picture when they are locked. Whoever comes back wants to go on.
document.addEventListener("visibilitychange", () => {
  if (!document.hidden && session && !session.isOver && !session.isPaused && !video.ended && (session.isResting || video.paused)) session.wake();
});
form.onsubmit = (event) => {
  event.preventDefault();
  const link = form.link.value.trim();
  // The same link again is no change, but somebody wants to try again.
  if (location.hash.slice(1) === link) open();
  else location.hash = link;
};
addEventListener("hashchange", open);
open();
