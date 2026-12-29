// SPDX-License-Identifier: AGPL-3.0-only

// Hands the stream to the browser's own player, and keeps that close to what is live. Decides nothing about gateways.

// iPhones have only the second one.
const Source = globalThis.MediaSource ?? globalThis.ManagedMediaSource;

// Seconds. How much to have before it begins, and how much more after each stop, up to a limit.
const BUFFER = 1;
const MORE_BUFFER = 0.25;
const MOST_BUFFER = 1.5;
// With this much more than that, after a stop, it leaves some out. Then it is never three seconds behind for long.
const TOO_MUCH = 0.75;
// Of what was played already.
const KEEP = 5;
// How often to hand over what came, at most, once it plays. Each time costs a little, however much it is.
const EVERY_MS = 100;
// Slightly faster or slower than normal, which nobody hears.
const FASTER = 1.05;
const SLOWER = 0.95;

export const canPlay = () => Boolean(Source);

export class Player {
  // Plays what `state` has in `video`. Calls `failed` with a reason when that cannot go on, and `refused` when the
  // browser wants somebody to press a button first.
  constructor(video, state, { failed, refused, clock = Date.now }) {
    Object.assign(this, { video, state, failed, refused, clock, lanes: [], buffer: BUFFER, steps: [], handedAt: 0 });
    this.listening = new AbortController();
    const { signal } = this.listening;
    // iPhones insist on this.
    video.disableRemotePlayback = true;
    video.addEventListener("error", () => this.#fail("decode", video.error?.message), { signal });
    video.addEventListener("waiting", () => this.#ranDry(), { signal });
    // Somebody can go on without the page's button, too.
    video.addEventListener("playing", () => (this.isHeld &&= video.paused), { signal });
    video.addEventListener("timeupdate", () => this.tick(), { signal });
    // For when nothing else happens.
    this.timer = setInterval(() => this.tick(), 500);
  }

  // Call it whenever something came.
  tick() {
    const now = this.clock();
    if (this.source === null || (this.hasBegun && now < this.handedAt + EVERY_MS)) return;
    this.handedAt = now;
    try {
      for (let piece; (piece = this.state.media(now)); piece.free()) this.#take(piece);
    } catch (error) {
      return this.#fail("format", error);
    }
    this.lanes.forEach((lane) => this.#feed(lane));
    this.#steer();
  }

  // Seconds between the picture and the end of what is there.
  ahead() {
    const { buffered, currentTime } = this.video;
    for (let i = 0; i < buffered.length; i++) {
      if (currentTime >= buffered.start(i) - 0.1 && currentTime <= buffered.end(i)) return buffered.end(i) - currentTime;
    }
    return 0;
  }

  // Plays, if there is enough to begin with. Call it when somebody presses the button.
  async play() {
    this.isHeld = false;
    // Whoever paused it wants what is live now.
    if (this.hasBegun && this.#behind() > this.#target() && !this.state.hasEnded) this.#goLive();
    try {
      await this.video.play();
    } catch (error) {
      // Anything else comes from being replaced or stopped meanwhile.
      if (error.name === "NotAllowedError") this.refused();
    }
  }

  // Until somebody calls `play` or goes on without the page's button, also if another format comes meanwhile.
  pause() {
    this.isHeld = true;
    this.video.pause();
  }

  stop() {
    this.listening.abort();
    clearInterval(this.timer);
    this.source = null;
    this.lanes = [];
    this.video.removeAttribute("src");
    this.video.load();
  }

  // Seconds between the picture and the newest one there is.
  #behind() {
    const { buffered, currentTime } = this.video;
    return buffered.length ? buffered.end(buffered.length - 1) - currentTime : 0;
  }

  // How far that may be. A picture comes when it is over, so slow ones, such as slides, come in long steps.
  #target() {
    // One that is still shown or comes later counts, also if what follows is faster.
    this.steps = this.steps.filter(({ end }) => end > this.video.currentTime);
    return this.buffer + Math.max(0, ...this.steps.map(({ longest }) => longest));
  }

  #goLive() {
    this.video.currentTime += this.#behind() - this.#target();
  }

  #take({ mimes, lane, bytes, endMs, longestMs, isEnd }) {
    if (mimes) return this.#begin(mimes);
    if (isEnd) this.hasEnded = true;
    else {
      this.lanes[lane].queue.push(bytes);
      if (lane === 0) this.steps.push({ end: endMs / 1000, longest: longestMs / 1000 });
    }
  }

  #begin(mimes) {
    const unknown = mimes.find((mime) => !Source.isTypeSupported(mime));
    if (unknown) throw new Error(unknown);
    const source = new Source();
    const lanes = mimes.map(() => ({ queue: [] }));
    const url = URL.createObjectURL(source);
    // Another format is no reason to go on for somebody who paused.
    this.isHeld ||= Boolean(this.hasBegun) && this.video.paused;
    source.addEventListener("sourceopen", () => {
      URL.revokeObjectURL(url);
      if (this.source !== source) return;
      lanes.forEach((lane, index) => {
        lane.buffer = source.addSourceBuffer(mimes[index]);
        lane.buffer.addEventListener("updateend", () => this.#feed(lane));
      });
      lanes.forEach((lane) => this.#feed(lane));
    }, { once: true });
    Object.assign(this, { source, lanes, steps: [], hasBegun: false, hasEnded: false });
    this.video.src = url;
  }

  #feed(lane) {
    const { buffer, queue } = lane;
    // It may be one of a source that was replaced or stopped.
    if (!buffer || buffer.updating || !this.lanes.includes(lane) || this.source.readyState === "closed") return;
    const { currentTime } = this.video;
    const start = buffer.buffered.length ? buffer.buffered.start(0) : Infinity;
    if (start < currentTime - 2 * KEEP) return buffer.remove(0, currentTime - KEEP);
    if (!queue.length) {
      const isDone = this.hasEnded && this.lanes.every((lane) => !lane.queue.length && !lane.buffer.updating);
      if (isDone && this.source.readyState === "open") this.source.endOfStream();
      return;
    }
    try {
      buffer.appendBuffer(queue[0]);
      queue.shift();
    } catch (error) {
      if (error.name !== "QuotaExceededError") return this.#fail("decode", error);
      // The browser has less room than usual. Make some, or give up what waits.
      if (start < currentTime - 1) buffer.remove(0, currentTime - 1);
      else this.#fail("memory", error);
    }
  }

  // Begins, catches up, or gets out of a hole.
  #steer() {
    const { video } = this;
    const { buffered } = video;
    if (!buffered.length) return;
    const last = buffered.length - 1;
    if (!this.hasBegun) {
      if (buffered.end(last) - buffered.start(last) < this.buffer && !this.hasEnded) return;
      this.hasBegun = true;
      video.currentTime = buffered.start(last);
      return this.isHeld ? undefined : void this.play();
    }
    // Somebody paused it.
    if (video.paused) return;
    const behind = this.#behind();
    // After the end nothing is live, and the last seconds are for whoever paused before.
    if (behind > this.#target() + TOO_MUCH && !this.state.hasEnded) return this.#goLive();
    if (this.ahead() === 0) {
      for (let i = 0; i <= last; i++) {
        if (buffered.start(i) > video.currentTime) return void (video.currentTime = buffered.start(i));
      }
    }
    // It begins late to change the speed, and keeps that until the buffer is as it should be.
    const { playbackRate } = video;
    const isLong = behind > this.#target() + (playbackRate === FASTER ? 0 : 0.4);
    const isShort = behind < this.buffer * (playbackRate === SLOWER ? 1 : 0.5) && !this.hasEnded;
    const rate = isLong ? FASTER : isShort ? SLOWER : 1;
    if (playbackRate !== rate) video.playbackRate = rate;
  }

  #ranDry() {
    if (!this.hasBegun || this.hasEnded || this.video.seeking) return;
    this.buffer = Math.min(this.buffer + MORE_BUFFER, MOST_BUFFER);
  }

  #fail(reason, detail) {
    // Only what is left of an earlier one.
    if (!this.source && reason === "decode") return;
    console.warn(reason, detail);
    this.stop();
    this.failed(reason);
  }
}
