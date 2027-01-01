// SPDX-License-Identifier: AGPL-3.0-only

// What the viewer sees and presses.

import { Player, canPlay } from "./player.js";
import { load, watch } from "./watch.js";

const $ = (id) => document.getElementById(id);
const [main, video, form] = ["main", "video", "form"].map((name) => document.querySelector(name));

const TROUBLES = {
  noAnswer: "Nobody who passes this broadcast on answers. Perhaps it is over, or this device has no internet. Still trying…",
  full: "Everybody who passes this broadcast on is busy. Waiting for a free place…",
  noPath: "This network does not let the broadcast through. Another one may, for example mobile data instead of this Wi-Fi. Still trying…",
  notStarted: "This page reached somebody who passes this broadcast on, but it did not start. Probably too many are watching. Still trying…",
  noAddress: "This browser finds no address for a direct connection, by which the broadcast comes. Look for WebRTC in its settings, or try another browser or network. Still trying…",
  wrongClock: "The clock of this device seems to be wrong, or that of whoever sends the broadcast. Set the time and try again.",
  tooSlow: "Your connection is too slow for this broadcast, or whoever passes it on is.",
  tooSlowNow: "Your connection is too slow for this broadcast now, or whoever passes it on is. This page tries again by itself after a while.",
};
const FAILURES = {
  browser: "This browser cannot show this broadcast. Try a current Chrome, Firefox, Edge or Safari.",
  link: "This link is not complete, or not one for browsers.",
  format: "This browser cannot play this kind of picture or sound.",
  decode: "This browser had a problem with the picture or the sound.",
  memory: "This browser has no room for the broadcast.",
  page: "This page did not load completely.",
  lost: "Whoever passes this broadcast on sends something that this page does not understand. Load the page again. If that does not help, ask for a new link.",
};
// How long nobody has to be watching before it stops the download.
const REST_MS = 10_000;
// How long to wait before the page tries again on a connection that was too slow. It doubles each time, since every try takes
// what there is of the connection for a quarter of a minute.
const RETRY_MS = 30_000;
const MOST_RETRIES = 6;
// If the last try was so long ago, it counts from the beginning.
const GOOD_MS = 300_000;
// Before a stop is worth a message.
const STOPPED_MS = 1_500;
// A clock that moves so far by itself was set.
const JUMP_MS = 500;
// How often to ask for the time, and how long the answer may take. After longer it says too little.
const ASK_MS = 10_000;
const ANSWER_MS = 2_000;
// How long nothing comes after a change of the network before that is the reason, and how soon to look. Phones may keep
// the network before for a while. Then it takes STOPPED_MS, since many a line just pauses.
const QUIET_MS = 400;
const CHANGED_MS = 500;
const CHANGING_MS = 60_000;
const MOVED_MS = 2_000;

let session;

const show = (text, canRetry = false) => {
  $("message").textContent = text;
  $("again").hidden = !canRetry;
};

// How far this device's clock is behind a server's, whose time has only whole seconds and is from somewhere between the
// question and the answer. 0 if the clock may be right.
const behindMs = (fromMs, askedMs, answeredMs) => {
  const isWrong = fromMs > answeredMs || fromMs + 1_000 < askedMs;
  return isWrong ? fromMs + 500 - (askedMs + answeredMs) / 2 : 0;
};

class Session {
  // The time for everything that has to do with the broadcast: this device's, unless that turned out to be wrong. If
  // somebody sets it back, goes on as before until it has caught up. After a sleep it would be ahead.
  clock = () => {
    const offset = Date.now() - performance.now();
    if (!this.isSetBack()) this.offset = offset;
    return performance.now() + this.offset + this.behindMs;
  };

  constructor(link) {
    this.link = link;
    this.offset = -Infinity;
    this.behindMs = 0;
    this.askedAt = this.movedAt = this.frameAt = -Infinity;
    this.stoppedAt = performance.now();
    this.wokenAt = performance.now();
    this.retries = 0;
  }

  async start() {
    show("Looking for the broadcast…");
    if (!canPlay() || !globalThis.RTCPeerConnection || !globalThis.WebAssembly) return this.fail("browser");
    let settings;
    try {
      settings = await (await fetch("./settings.json")).json();
      $("stun").hidden = !settings.stun.length;
      await load(settings);
    } catch (error) {
      console.warn(error);
      return this.fail("page");
    }
    if (this.isOver) return;
    try {
      const changed = (_, isNew) => {
        if (isNew) this.frameAt = performance.now();
        this.player?.tick();
      };
      const watching = await watch(this.link, settings, changed, this.clock);
      if (this.isOver) return watching.stop();
      this.watching = watching;
    } catch (error) {
      console.warn(error);
      return this.fail("link");
    }
    this.play();
    this.timer = setInterval(() => this.look(), 500);
  }

  isSetBack() {
    return Date.now() - performance.now() < this.offset - JUMP_MS;
  }

  // Whether somebody watches, nothing comes, and whoever passes the broadcast on has another idea of the time.
  #isWrong() {
    const { trouble, hasEnded } = this.watching.state;
    const isWatched = !this.isPaused && $("begin").hidden && (!document.hidden || this.isHeard());
    const isOn = !this.isOver && !this.isResting && !hasEnded;
    return trouble === "wrongClock" && isOn && isWatched && performance.now() >= this.frameAt + STOPPED_MS;
  }

  // Tries this device's own clock first, if it went by another one, and then that of the server that the page comes from.
  async #setClock() {
    if (this.behindMs || this.isSetBack()) return this.#goBy(0);
    if (performance.now() < this.askedAt + ASK_MS) return;
    const askedAt = performance.now();
    this.askedAt = askedAt;
    const askedMs = Date.now();
    // Not AbortSignal.timeout, which older browsers do not have.
    const limit = new AbortController();
    const timer = setTimeout(() => limit.abort(), ANSWER_MS);
    let response;
    try {
      response = await fetch("./settings.json", { cache: "no-store", signal: limit.signal });
    } catch {
      return;
    } finally {
      clearTimeout(timer);
    }
    // A page in the background may be late to give up.
    if (performance.now() > askedAt + ANSWER_MS) return;
    const answeredMs = Date.now();
    const fromMs = Date.parse(response.headers.get("date"));
    // Nobody wants the rest.
    limit.abort();
    const wasSet = Math.abs(answeredMs - askedMs - (performance.now() - askedAt)) > JUMP_MS;
    if (!response.ok || Number.isNaN(fromMs) || wasSet || !this.#isWrong()) return;
    const behind = behindMs(fromMs, askedMs, answeredMs);
    if (behind) this.#goBy(behind);
  }

  // Begins anew with this device's clock and so much more.
  #goBy(behindMs) {
    this.offset = -Infinity;
    this.behindMs = behindMs;
    this.rest();
    this.wake();
  }

  // The device has another network, or one again.
  change() {
    this.changedAt = performance.now();
    setTimeout(() => this.#move(), CHANGED_MS);
  }

  // What began over the network before mostly leads nowhere after a change, and nobody would notice for some seconds. If
  // nothing comes any more, asks over the new one too, while what is there already plays.
  #move() {
    const now = performance.now();
    if (this.changedAt === undefined || !this.watching || this.isOver || this.isResting) return;
    const quietMs = now < this.changedAt + MOVED_MS ? QUIET_MS : STOPPED_MS;
    const isQuiet = now >= Math.max(this.changedAt, this.frameAt) + quietMs;
    if (now > this.changedAt + CHANGING_MS) this.changedAt = undefined;
    else if (isQuiet && navigator.onLine && now >= this.movedAt + MOVED_MS) {
      this.changedAt = undefined;
      this.movedAt = now;
      this.watching.renew();
    }
  }

  play() {
    this.player = new Player(video, this.watching.state, {
      clock: this.clock,
      failed: (reason) => this.fail(reason),
      refused: () => ($("begin").hidden = false),
    });
  }

  // Looks after everything that depends on time.
  look() {
    const { state } = this.watching;
    const now = performance.now();
    this.#move();
    if (video.ended) {
      $("live").textContent = "";
      $("begin").hidden = true;
      return show("The broadcast has ended.");
    }
    const isMoving = video.currentTime !== this.shownAt && !video.paused;
    this.shownAt = video.currentTime;
    // A new player has none until it knows the stream.
    const { lanes } = this.player;
    if (isMoving && lanes.length) this.hasSound = lanes.length > 1;
    if (document.hidden) {
      // Sound from a tab in the background is worth its data. A picture that nobody sees is not.
      if (this.isHeard()) this.unseenAt = undefined;
      else this.unseenAt ??= now;
    } else if (this.isPaused || !$("begin").hidden) this.unseenAt ??= now;
    else this.unseenAt = undefined;
    // After the end there is nothing left to download, only the last seconds to play.
    if (this.unseenAt !== undefined && now > this.unseenAt + REST_MS && !state.hasEnded) this.rest();
    if (this.isResting) {
      const isWanted = !document.hidden || this.isHeard();
      if (now >= this.retryAt && isWanted && !this.isPaused) this.wake();
      return;
    }

    if (state.trouble === "tooSlow") {
      // Nobody watches, or somebody has to press Play first.
      if (this.unseenAt !== undefined) return this.rest();
      this.isResting = true;
      this.isTooSlow = true;
      this.player.stop();
      if (now > this.wokenAt + GOOD_MS) this.retries = 0;
      const mayRetry = this.retries < MOST_RETRIES;
      if (mayRetry) this.retryAt = now + RETRY_MS * 2 ** this.retries++;
      return show(mayRetry ? TROUBLES.tooSlowNow : TROUBLES.tooSlow, true);
    }
    if (this.#isWrong()) this.#setClock();
    if (isMoving || this.isPaused || !$("begin").hidden) this.stoppedAt = now;
    if (state.isLost && now >= this.stoppedAt + STOPPED_MS) return this.fail("lost");
    if (now < this.stoppedAt + STOPPED_MS) show("");
    else show(TROUBLES[this.#trouble()] ?? (state.frames ? "Waiting for the broadcast…" : "Looking for the broadcast…"));
    const publishedMs = state.publishedMs(video.currentTime * 1000);
    $("live").textContent = isMoving && publishedMs ? `Live, ${Math.max(0, (this.clock() - publishedMs) / 1000).toFixed(1)} s ago` : "";
  }

  #trouble() {
    const { trouble } = this.watching.state;
    // Another network alone may not help.
    return trouble === "noPath" && this.watching.hasNoAddress() ? "noAddress" : trouble;
  }

  // Whether somebody listens, or did until the stream stopped and does again once it goes on.
  isHeard() {
    return this.hasSound && !video.muted && video.volume > 0 && !this.isPaused && $("begin").hidden;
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
    this.retryAt = undefined;
    this.isTooSlow = false;
    $("begin").hidden = true;
    label();
    if (this.isResting) {
      this.isResting = false;
      this.stoppedAt = performance.now();
      this.wokenAt = performance.now();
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
// Phones pause the picture when they are locked. Whoever comes back wants to go on, but not sooner on a slow connection.
document.addEventListener("visibilitychange", () => {
  if (document.hidden || !session || session.isOver || session.isPaused || session.isTooSlow || video.ended) return;
  if (session.isResting || video.paused) session.wake();
});
// Not at once: a browser forgets what it asks for in the moment of the change, such as its own address.
addEventListener("online", () => session?.change());
// Phones change from mobile data to Wi-Fi without a time between. Not every browser tells.
const network = navigator.connection;
let kind = network?.type;
network?.addEventListener("change", () => {
  if (network.type === kind) return;
  kind = network.type;
  if (kind !== "none") session?.change();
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
