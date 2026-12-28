# Media

What `galt publish` takes in, how the frames carry it, and how `galt play` shows it. How frames travel is in
[swarm.md](swarm.md).

## What is taken in

`galt publish` waits for OBS or another program that sends RTMP. It takes H.264 video and AAC audio and passes
them on as they are. Nothing is encoded again. Everything else is refused, and the message names it.

| Taken | Limit |
|---|---|
| Video | H.264 Baseline, Main or High profile, 8 bits, 4:2:0. B-frames are fine |
| Audio | AAC-LC, mono to 7.1, or no audio |
| Key frames | At most 2 seconds apart, 2.1 with a tolerance for odd frame rates |
| Frame | A little under 1 MiB |
| Speed | At most 5 seconds ahead of real time. `ffmpeg` needs `-re` before a file |

Viewers can join only at a key frame, and go on only at one after a loss. OBS leaves the interval to the encoder, which
often means over 8 seconds. `galt` refuses such a stream after 2 seconds and says which setting to change: in Settings >
Output, Output Mode "Advanced", Streaming, "Keyframe Interval" 1 s. In Simple mode the custom encoder settings take
`keyint=30`.

**Who can send.** The listener is at `127.0.0.1:1935` unless another address is given, and always wants the stream key.
The key follows from the channel's key, which it does not give away, so it stays the same as long as that is kept, by default in
`~/.local/share/galtland`. One program
can send at a time. A stranger has 5 seconds to show the key, and at most 8 connections are open at once. RTMP is not
encrypted: anyone on the way can read the key, so give another address only in a network you trust.

**Stops and starts.** The broadcast and its link go on when the sender stops. Meanwhile empty frames go out, so that
viewers can tell a pause from a node that failed. The next sender continues the same broadcast, with a new start of its
own clock.

## One payload

Audio and video share one track. A frame of the swarm holds one access unit: one picture, or one AAC frame. Its payload
is empty, or begins with its kind. Numbers are big-endian.

| Field | Bytes | In |
|---|---|---|
| Kind: 1 key frame, 2 other video, 3 audio | 1 | all |
| Time to decode it, milliseconds since the broadcast began | 4 | all |
| How much later to show it, milliseconds | 2 | 1, 2 |
| Length of the video configuration, and the configuration | 2 + n | 1 |
| Length of the audio configuration, 0 without audio, and the configuration | 2 + n | 1 |
| Data | the rest | all |

- Video data is a sequence of NAL units, each after its length in 4 bytes. The configuration is an
  `AVCDecoderConfigurationRecord` (ISO/IEC 14496-15) of at most 1024 bytes.
- Audio data is one raw AAC frame. The configuration is an `AudioSpecificConfig` (ISO/IEC 14496-3) of at most 64 bytes.
- A key frame starts a group, unless one began on time less than 0.5 seconds before and the last group has room for many
  more frames. So nearly every group a viewer can join at carries the configuration of both decoders. Only after a source
  was silent for three seconds can one begin without a key frame, and whoever joins there waits for the next. Players that
  lost something go on at the next key frame. If a source sends more frames than fit in a group, what is left until its
  next key frame is dropped.
- An empty payload means nothing. It ends a group when the next key frame has come, so that no frame has to wait to be
  marked as the last, and it fills pauses.
- Audio and video keep the times the sender gave them, moved by the same amount.

These are the units that the hardware decoders of phones take, H.264 with its length prefixes or start codes and raw
AAC. Nothing has to be encoded again there. That was not tried on a phone yet.

Times are 32 bits, so a broadcast can carry media for about 49.7 days. After that the publisher refuses its source and says why.
Viewers stay connected and see nothing more, so start a new broadcast before that.

### Sizes

Payload sizes of OBS at 3800 kbit/s video and 128 kbit/s audio, 720p, 30 pictures a second and a key frame every second,
over 41 seconds, next to the generated test signal that the simulations use:

| | OBS, median | 95% | Largest | Test signal |
|---|---|---|---|---|
| Key frame | 40.2 kB | 45.1 kB | 45.8 kB | 60.6 kB |
| Other picture | 13.7 kB | 23.1 kB | 27.0 kB | 15.2 kB |
| Audio | 0.35 kB | 0.35 kB | 0.46 kB | none |

The test signal's first frame is larger, so it is the harder case for a busy link. OBS sends 47 small audio frames a
second in addition. They cost their 113 bytes of header each, about 1% of the stream.

## What a viewer checks

The signature on a frame only proves who published it. So a player checks everything above again: lengths, profiles,
whole NAL units with a picture in them, and that a key frame is one. It does so without copying or decoding. What is
wrong ends `galt play` with an error, since no other node could have the stream in a better state.

**The player.** Decoders are large and what they get comes from strangers. So `galt play` runs `mpv` twice, both times
without the user's configuration, scripts, its own network helpers or a terminal, and with a fixed input format:

1. One decodes, and writes raw pictures and sound to a pipe. It is locked in before it sees anything: no sockets and so
   no network and no other program, no file of the user to read, not even one that was open before, nothing to write or
   change, no signals or limits for other programs, no variables of the shell but `PATH`. It can read programs and libraries (`/usr`, `/lib`, `/bin`, `/nix/store`), and see whether a file exists.
   `galt` does this itself with Landlock and seccomp, and nothing has to be installed. A kernel without Landlock (before
   5.13, or where it is turned off) plays nothing, and `galt` says so.
2. The other one shows them in a window. It needs the display and the sound, so it has the rights of the user. It takes
   only raw pictures and PCM sound, in the simple container NUT. That is all it parses, and every other
   decoder is refused.

One locked process would not do: it would need the sockets of the display and of the sound, and with those come the
session bus, which starts programs, and on X11 all other windows. `galtcli/tests/decoder.rs` tries 19 ways out in the
place of the first `mpv`. Closing the window ends `galt`.

Measured on a virtual display without a graphics card, 1080p with 60 pictures a second: the same delay as with a single
`mpv` (after 6 s both showed the picture of 3.02 s), 8.2 s of processor time in place of 6.4 s for 6 s of playing, and
0.92 GB of memory in both processes in place of 0.51 GB. Picture and sound came through with `mpv` 0.35, 0.39 and 0.42.

**Slow players.** Frames wait for the player for at most 4 seconds and 64 MiB. Then it goes on with the newest group.
The first `mpv` holds at most a second or 32 MiB more, and the second a second or 192 MiB of raw pictures. A paused window
thus costs no more memory, and is live again when it goes on.
A frame that is missing may still come up to 1.5 seconds after the next group began. Then that group is next.

## What this does not protect against

- **A hostile publisher.** It can sign any picture and sound. It can also sign data that looks right on the outside and
  attacks a defect in the decoder. That would hit the locked `mpv` of everyone who plays the stream. From there it could
  show what it likes in the window, use the processor, and attack the kernel or how the second `mpv` reads raw pictures.
  Nodes that only watch or relay decode nothing. A publisher can also change the
  configuration with every key frame, and then the window opens anew each time.
- **A hostile sender.** Without the stream key it can hold the 8 connections open, 5 seconds each, and keep OBS out for
  as long as it goes on. With the key it is the publisher's source, and what it sends is signed. It cannot crash the
  publisher in any way that was found: every byte after the handshake was altered in the tests, and lengths, nesting and
  the number of partial messages have limits.
- **Another program on the same computer** can connect to the listener, but does not know the key.

## Why not a library

Two RTMP libraries were tried on malformed input before a key had been checked. `rml_rtmp` 0.8.0 panics on interleaved
chunks and on empty metadata, and `scuffle-rtmp` 0.2.3 on an acknowledgement window of 0. Values nested deeply
enough overflow the stack of both, which ends the process. A guard in front would have to read the same
chunks and values. So `galt` has a server side of its own, which knows only what an encoder needs to send one stream.
