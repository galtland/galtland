# galtland

Stream live from your computer to other people, without a streaming company in between. You stream with
[OBS](https://obsproject.com) as usual and send people a link. They watch in a browser, or in a window with the same
program. Those who watch in a window can pass the stream on, so your own connection does not have to carry it to everybody.
Every picture is signed, so nobody on the way can change your stream.

**This is a prototype.** Do not rely on it for anything. What you should know first:

- **You stream from Linux only for now.** Others can watch in a browser that has WebRTC, H.264 and AAC, over IPv4.
  Chromium and Firefox on Linux were tried.
- **Whoever is connected to you sees your IP address, and you theirs.** The link for `galt` has yours in it. Who watches in
  a browser shows theirs to the server and to those who pass the stream to them.
- Whoever has the link can watch. There is no list of streams, no recording and no chat.
- The page is made for phones too, but only one was tried: Chrome on Android played over mobile data, and **not on the
  Wi-Fi of the one who streamed**. Safari on a Mac played it for 20 seconds, and a small app with a web view for a minute
  on two simulated iPhones. **No real iPhone has tried it yet.**
- A browser that blocks direct connections shows nothing. Vanadium on GrapheneOS seems to, unless its settings allow
  them.
- Most of what is known about it was measured on a simulated network. Over the real internet it was tried only between one
  home and computers in data centres, and for a few minutes on one phone. **Two homes, each behind its own router, have
  not been tried yet.**

## Download

From [the newest release](https://github.com/galtland/galtland/releases/latest), take `galt-x86_64-linux.tar.gz`, or
`galt-aarch64-linux.tar.gz` for 64-bit ARM. It is one program for Linux on these two kinds of processor, and needs nothing
else to stream. Take the file with the same name and `.sig` too, and check that both are ours. On ARM, write `aarch64` in
place of `x86_64` in the commands from here on. In the folder where the files are:

```sh
echo 'galtland ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIKsd/MN/5gYrdTIJJNiV7viJnqY3qdy1BGR9hDgH1Jt3' >galtland.signer
ssh-keygen -Y verify -f galtland.signer -I galtland -n file \
    -s galt-x86_64-linux.tar.gz.sig <galt-x86_64-linux.tar.gz
```

This must say `Good "file" signature for galtland`. If not, delete the file. `ssh-keygen` is a part of OpenSSH, and has to
be from 2020 or later. `SHA256SUMS`, if you take that too, has checksums for
`sha256sum --check --ignore-missing SHA256SUMS`, which only show that nothing broke on the way. Then unpack it:

```sh
tar -xzf galt-x86_64-linux.tar.gz
cd galt
```

## Stream

```sh
./galt publish
```

`galt` then says, step by step:

1. what to enter in OBS, once: the server, the stream key, the bitrate and the keyframe interval,
2. which link to send to the people who should watch,
3. what it does on your computer and network, such as asking your router to open a port for browsers, and what came of it.

Then press Start Streaming in OBS. The links are good until you stop `galt` with Ctrl+C. OBS may stop and start meanwhile.

**A server of ours, `live.galtland.network`, introduces people to you** and has the page for browsers. It never has your
video, and writes down nobody's address. It is a single small one, for trying this out. While it is down, `galt` waits for
it before it gives you links, the page does not open, and whoever loses their connection may have to wait too. Connections
that are there can go on. You can [run a server of your own](docs/server.md), and name it with `--server`.

**How many can watch** depends on your upload. Each person in a browser takes a whole copy from somebody with `galt`: of the
12 Mbit/s of upload that `galt` plans with by itself, a stream of 4 Mbit/s fits in twice. If you have more, say so with
`--upload-kbit`. People with `galt` who give upload make room for more. `galt` tells you the first time that somebody asks
your computer for the stream and there is no place for them.

**If something does not work**, `galt` says what, and mostly what to do. If many people see the stream stop and jump, your
upload is probably too small for it: choose a lower bitrate in OBS. If it is one person, it can be their line.
`./galt publish --help` has everything that can be set:

| Option | What for |
|---|---|
| `--bitrate 6000000` | Your stream has 6 Mbit/s in place of 4. `galt` counts by this how many copies fit, so set the same in OBS |
| `--upload-kbit 20000` | How much upload `galt` plans with, in place of 12,000 kbit/s |
| `--no-port-mapping` | Ask the router for nothing. People in some networks cannot watch then |
| `--no-browsers` | Only for people with `galt` |
| `--key FILE`, `--new-channel` | Another stream key than the one that is kept, or one for this time only |

## Watch

**In a browser**, open the link. There is nothing to install. If the browser lacks something, the page says so.

**In a window on Linux**, download `galt` as above, and install `mpv` with the package manager of your system. Your kernel
needs Landlock, as those of most systems have it since 2022. `galt` says so if it is missing. It asks for the link that
somebody sent you:

```sh
./galt play
```

If you have upload to give, `--upload-kbit 10000` passes the stream on to others. `./galt relay` does that without a
window. The part that decodes what others send is locked in: it has no network and none of your files.

Some networks let nobody through, such as those of some companies. `galt` and the page say so if no direct
connection to anybody comes about. The clocks of all computers that run `galt` must be right to about 2 seconds. The page
can do with a wrong one in many cases.

## More

- [docs/browser.md](docs/browser.md): the page: how it works, what a hostile node, browser or page can do, and what was
  measured.
- [docs/media.md](docs/media.md): what is taken from OBS, the player, and what a hostile publisher can do.
- [docs/server.md](docs/server.md): a server of your own, what its owner could learn, and what was measured.
- [docs/swarm.md](docs/swarm.md): how nodes pass the stream on, what that protects against, what it does not, and what was
  measured.
- [docs/development.md](docs/development.md): building, testing, the simulator, and making a release.

## License

AGPL-3.0-only. See [LICENSE](LICENSE). `galt` contains [changed copies](vendor/README.md) of dcsctp, which is
under [Apache-2.0](vendor/dcsctp/LICENSE), and of iroh, which is under [MIT](vendor/iroh/LICENSE-MIT) or
[Apache-2.0](vendor/iroh/LICENSE-APACHE), and [BSD-3-Clause](vendor/iroh/LICENSE-BSD3) in parts.
