# galtland

Stream live from your computer to other people, without a streaming company in between. You stream with
[OBS](https://obsproject.com) as usual and send people a link. They watch in a browser, or in a window with the same
program. Those who watch in a window can pass the stream on, so your own connection does not have to carry it to everybody.
Every picture is signed, so nobody on the way can change your stream.

**This is a prototype.** Do not rely on it for anything. What you should know first:

- **You stream from Linux only for now.** Others can watch in a browser on any system.
- **People who stream or watch the same thing see each other's IP addresses.** The link has yours in it.
- Whoever has the link can watch. There is no list of streams, no recording and no chat.
- The page is made for phones too, but **no real phone and no Safari has tried it yet**.
- Most of what is known about it was measured on a simulated network, and between two real homes.

## Download

<!-- RELEASE: put the address of the files here, and take the next paragraph out. -->
**There is no download yet.** Until then, build it yourself with [Nix](https://nixos.org/download/): `nix build .#galt`
puts the archives into `result/`. They have no signature.

Take `galt-x86_64-linux.tar.gz`, or `galt-aarch64-linux.tar.gz` for 64-bit ARM. It is one program for any Linux, and needs
nothing else. Take the file with the same name and `.sig` too, and check that both are ours. On ARM, write `aarch64` in
place of `x86_64` in the commands from here on. In the folder where the files are:

<!-- RELEASE: put the public key in place of PUBLIC-KEY: ssh-ed25519 and what follows it, without the name. -->
```sh
echo 'galtland PUBLIC-KEY' >galtland.signer
ssh-keygen -Y verify -f galtland.signer -I galtland -n file \
    -s galt-x86_64-linux.tar.gz.sig <galt-x86_64-linux.tar.gz
```

This must say `Good "file" signature for galtland`. If not, delete the file. `SHA256SUMS` has checksums for
`sha256sum --check --ignore-missing SHA256SUMS`, which only show that nothing broke on the way. Then unpack it:

```sh
tar -xzf galt-x86_64-linux.tar.gz
cd galt
```

## Stream

For people to watch in a browser, you need a server that has the page and introduces them to you. It never has your
video. **None runs in public yet**, so for now take [one of your own](docs/server.md), or of somebody you know, in place
of `live.example.org`:

```sh
./galt publish --server live.example.org
```

`galt` then says, step by step:

1. what to enter in OBS, once: the server, the stream key, the bitrate and the keyframe interval,
2. which link to send to the people who should watch,
3. what it does on your computer and network, such as asking your router to open a port for browsers, and what came of it.

Then press Start Streaming in OBS. The links are good until you stop `galt` with Ctrl+C. OBS may stop and start meanwhile.

Without `--server`, `./galt publish` uses the public relays of the iroh project to introduce people to you. Then there is
no link for browsers, and everybody watches with `galt`.

**How many can watch** depends on your upload. Each person in a browser takes a whole copy from somebody with `galt`: of the
12 Mbit/s that `galt` takes at most by itself, a stream of 4 Mbit/s fits in twice. If you have more, say so with
`--upload-kbit`. People with `galt` who give upload make room for more.

**If something does not work**, `galt` says what, and mostly what to do. If people see the stream stop and jump, your
upload is too small for it: choose a lower bitrate in OBS. `./galt publish --help` has everything that can be set:

| Option | What for |
|---|---|
| `--bitrate 6000000` | A stream of up to 6 Mbit/s in place of 4 |
| `--upload-kbit 20000` | How much of your upload `galt` may take, in place of 12,000 kbit/s |
| `--no-port-mapping` | Ask the router for nothing. People in some networks cannot watch then |
| `--no-browsers` | Only for people with `galt` |
| `--key FILE`, `--new-channel` | Another stream key than the one that is kept, or one for this time only |

## Watch

**In a browser**, open the link. There is nothing to install.

**In a window on Linux**, download `galt` as above, and install `mpv` with the package manager of your system. Quote the
link. It has only letters, digits, `-`, `_` and one colon. Paste nothing else that somebody sends you:

```sh
./galt play 'galt:...'
```

If you have upload to give, `--upload-kbit 10000` passes the stream on to others. `./galt relay` does that without a
window. The part that decodes what others send is locked in: it has no network and none of your files.

Some networks let nobody through, such as those of some companies. `galt` and the page say so. The clocks of all computers
must be right to about 2 seconds.

## More

- [docs/browser.md](docs/browser.md): the page: how it works, what a hostile node, browser or page can do, and what was
  measured.
- [docs/media.md](docs/media.md): what is taken from OBS, the player, and what a hostile publisher can do.
- [docs/server.md](docs/server.md): a server of your own, what its owner could learn, and what was measured.
- [docs/swarm.md](docs/swarm.md): how nodes pass the stream on, what that protects against, what it does not, and what was
  measured.
- [docs/development.md](docs/development.md): building, testing, the simulator, and making a release.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).
