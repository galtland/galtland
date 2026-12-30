# SPDX-License-Identifier: AGPL-3.0-only

# Builds galt, and galt-server with its page.
{ pkgs, rust, web, version }:
let
  inherit (pkgs) lib;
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
      ../vendor
      ../LICENSE
      ../scripts/build-page.sh
      ../scripts/licenses.py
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
  headers = arch: pkgs.runCommand "musl-headers-${arch}" { } ''
    tar -xf ${pkgs.musl.src} --strip-components=1
    make install-headers ARCH=${arch} prefix=$out
  '';
  # Rust brings its own musl and linker, and only the few parts in C need a compiler for the other end. The programs then
  # run on any Linux.
  program = arch: extra: pkgs.stdenv.mkDerivation (common // rec {
    target = "${arch}-unknown-linux-musl";
    nativeBuildInputs = [ rust pkgs.rustPlatform.cargoSetupHook pkgs.llvmPackages_18.clang-unwrapped pkgs.llvmPackages_18.llvm ];
    "CC_${arch}_unknown_linux_musl" = "clang";
    "CFLAGS_${arch}_unknown_linux_musl" =
      "-nostdlibinc -isystem ${headers arch}/include -resource-dir ${pkgs.llvmPackages_18.libclang.lib}/lib/clang/18";
    "AR_${arch}_unknown_linux_musl" = "llvm-ar";
    "CARGO_TARGET_${lib.toUpper arch}_UNKNOWN_LINUX_MUSL_LINKER" = "rust-lld";
    buildPhase = "cargo build --locked --release -p ${extra.package} --target ${target}";
  } // removeAttrs extra [ "package" ]);
  server = program "x86_64" {
    package = "galtserver";
    pname = "galt-server";
    GALT_SERVER_VERSION = version;
    installPhase = ''
      mkdir -p $out
      cp target/x86_64-unknown-linux-musl/release/galt-server packaging/galt-server.* packaging/install.sh LICENSE $out
      { cat vendor/iroh/NOTICE; echo; cat vendor/iroh/LICENSE-*; } > $out/LICENSE-iroh
      llvm-strip $out/galt-server
      cp -r ${page} $out/page
    '';
  };
  archive = name: from: pkgs.runCommand "${name}.tar.gz" { } ''
    cp -r ${from} ${lib.getName from}
    chmod -R u+w ${lib.getName from}
    tar -czf $out --sort=name --mtime=@1 --owner=0 --group=0 ${lib.getName from}
  '';
  galt = arch: program arch {
    package = "galtcli";
    pname = "galt";
    GALT_VERSION = version;
    installPhase = ''
      mkdir -p $out
      cp target/${arch}-unknown-linux-musl/release/galt LICENSE $out
      cp vendor/dcsctp/LICENSE $out/LICENSE-dcsctp
      { cat vendor/iroh/NOTICE; echo; cat vendor/iroh/LICENSE-*; } > $out/LICENSE-iroh
      llvm-strip $out/galt
    '';
  };
  x86_64 = galt "x86_64";
  aarch64 = galt "aarch64";
in
{
  inherit server;
  server-archive = archive "galt-server-${version}" server;
  # What people download, one for each kind of processor.
  galt = pkgs.runCommand "galt-${version}" { } ''
    mkdir $out
    cp ${archive "galt" x86_64} $out/galt-x86_64-linux.tar.gz
    cp ${archive "galt" aarch64} $out/galt-aarch64-linux.tar.gz
  '';
}
