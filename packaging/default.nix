# SPDX-License-Identifier: AGPL-3.0-only

# Builds galt-server and its page.
{ pkgs, rust, web, version }:
let
  inherit (pkgs) lib;
  target = "x86_64-unknown-linux-musl";
  source = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../galtcore
      ../galtcli
      ../galtserver
      ../galtsim
      ../galtweb
      ../scripts/build-page.sh
      ./galt-server.service
      ./galt-server.toml
      ./install.sh
    ];
  };
  common = {
    inherit version;
    src = source;
    cargoDeps = pkgs.rustPlatform.importCargoLock { lockFile = ../Cargo.lock; };
    dontFixup = true;
  };
  page = pkgs.stdenvNoCC.mkDerivation (common // {
    pname = "galt-page";
    nativeBuildInputs = web.nativeBuildInputs ++ [ pkgs.rustPlatform.cargoSetupHook ];
    inherit (web)
      CC_wasm32_unknown_unknown
      CFLAGS_wasm32_unknown_unknown
      AR_wasm32_unknown_unknown
      CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUSTFLAGS;
    # The linker is for what runs while it is built.
    buildInputs = [ pkgs.stdenv.cc ];
    buildPhase = "sh scripts/build-page.sh $out";
    dontInstall = true;
  });
  server = pkgs.stdenv.mkDerivation (common // {
    pname = "galt-server";
    nativeBuildInputs = [ rust pkgs.rustPlatform.cargoSetupHook ];
    # Rust brings its own musl, and only the few parts in C need this. The program then runs on any Linux.
    CC_x86_64_unknown_linux_musl = "${pkgs.musl.dev}/bin/musl-gcc";
    GALT_SERVER_VERSION = version;
    buildPhase = "cargo build --locked --release -p galtserver --target ${target}";
    installPhase = ''
      mkdir -p $out
      cp target/${target}/release/galt-server packaging/* $out
      strip $out/galt-server
      cp -r ${page} $out/page
    '';
  });
in
{
  inherit server;
  archive = pkgs.runCommand "galt-server-${version}.tar.gz" { } ''
    cp -r ${server} galt-server
    chmod -R u+w galt-server
    tar -czf $out --sort=name --mtime=@1 --owner=0 --group=0 galt-server
  '';
}
