# SPDX-License-Identifier: AGPL-3.0-only
{
  description = "galtland - verified peer-to-peer live streaming experiment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-24.11";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { self, nixpkgs, rust-overlay, ... }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs { inherit system; overlays = [ (import rust-overlay) ]; };
      rust = pkgs.rust-bin.stable."1.96.0".default.override {
        targets = [ "wasm32-unknown-unknown" "x86_64-unknown-linux-musl" ];
      };
      arm64 = pkgs.pkgsCross.aarch64-multiplatform.stdenv.cc;
      # rustfmt.toml uses options that only nightly rustfmt honours. Only the formatter is nightly.
      nightlyRustfmt = pkgs.rust-bin.nightly."2026-05-25".rustfmt;
      # Has to match the version in Cargo.lock, and nixpkgs has another one.
      wasmBindgen = pkgs.wasm-bindgen-cli.override {
        rustPlatform = pkgs.makeRustPlatform { cargo = rust; rustc = rust; };
        version = "0.2.131";
        hash = "sha256-Yd6yWYGO9K0GapVloCYjBDmGPNhjQ4GjwfguNRld5pI=";
        cargoHash = "sha256-p1FiSuTIKR9VM4y8DRXk+/VA1xxSqhmVSR43yu5FGhM=";
      };
      # The daemon of many home routers, for simulated ones. It has to take the addresses of the simulation for public ones,
      # and lets a port close sooner, so that its renewal can be seen.
      miniupnpd = (pkgs.miniupnpd.override { firewall = "nftables"; }).overrideAttrs {
        postPatch = ''
          sed -i '/IP(198,  18,/d' getifaddr.c
          sed -i 's/min_lifetime < 120/min_lifetime < 1/' miniupnpd.c
          # It looks for the inner port in the wrong register, and so never closes a port over NAT-PMP.
          sed -i 's/proto_min_reg == NFT_REG_1/proto_min_reg == NFT_REG_2/' netfilter_nft/nftnlrdr_misc.c
        '';
      };
      web = pkgs.mkShell {
        packages = [ rust wasmBindgen pkgs.binaryen ];
        # One dependency has C code.
        CC_wasm32_unknown_unknown = "${llvm.clang-unwrapped}/bin/clang";
        CFLAGS_wasm32_unknown_unknown = "-resource-dir ${llvm.libclang.lib}/lib/clang/18";
        AR_wasm32_unknown_unknown = "${llvm.llvm}/bin/llvm-ar";
        CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUSTFLAGS = "--cfg getrandom_backend=\"wasm_js\"";
      };
      llvm = pkgs.llvmPackages_18;
      # What is not a commit gets a name that changes with the content, so that no two builds share one.
      content = builtins.substring 0 8 (builtins.hashString "sha256" self.narHash);
      version = self.shortRev or "${self.dirtyShortRev or "unknown"}-${content}";
      server = import ./packaging { inherit pkgs rust web; inherit version; };
    in
    {
      packages.${system} = {
        # The server as a folder: the program, the page, the unit, a configuration to begin with, and what installs them.
        inherit (server) server;
        # The same for a computer without Nix.
        server-archive = server.archive;
      };
      nixosModules.server = import ./packaging/nixos.nix self;
      checks.${system} = import ./packaging/tests.nix { inherit pkgs server self; };
      devShells.${system} = {
        default = pkgs.mkShell {
          # iproute2 (tc) and nftables shape the simulated links. mpv is what `galt play` runs, and ffmpeg is a source.
          packages = [ rust pkgs.iproute2 pkgs.nftables pkgs.mpv-unwrapped pkgs.ffmpeg-headless miniupnpd pkgs.conntrack-tools ];
          RUSTFMT = "${nightlyRustfmt}/bin/rustfmt";
        };
        # Builds the web page.
        inherit web;
        # The same with the browsers to test it, which are large.
        browsers = web.overrideAttrs (shell: {
          nativeBuildInputs = shell.nativeBuildInputs ++ [ pkgs.iproute2 pkgs.nftables pkgs.chromium pkgs.firefox pkgs.nss.tools pkgs.pulseaudio miniupnpd pkgs.conntrack-tools ];
        });
        # Builds for 64-bit ARM Linux. A shell of its own, since the cross compiler is large.
        arm64 = pkgs.mkShell {
          packages = [ (rust.override { targets = [ "aarch64-unknown-linux-gnu" ]; }) arm64 ];
          CC_aarch64_unknown_linux_gnu = "${arm64.targetPrefix}cc";
          CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER = "${arm64.targetPrefix}cc";
        };
      };
    };
}
