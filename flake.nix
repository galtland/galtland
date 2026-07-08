{
  description = "galtland - P2P media streaming workspace";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-24.11";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { self, nixpkgs, rust-overlay }:
    let
      system = "x86_64-linux";
      overlays = [ (import rust-overlay) ];
      pkgs = import nixpkgs { inherit system overlays; };

      # Pin an older Rust toolchain: this is 2022-era code (libp2p 0.44,
      # slint 0.2, tonic 0.6) that does not survive on current nightly.
      rustToolchain = pkgs.rust-bin.stable."1.75.0".default.override {
        targets = [ "wasm32-unknown-unknown" ];
      };

      # Native libraries needed to build/link the workspace.
      nativeBuildInputs = with pkgs; [
        rustToolchain
        pkg-config
        cmake
        protobuf          # protoc for tonic-build (galtcli)
        clang             # bindgen (libmpv-rs) needs a C compiler
      ];

      buildInputs = with pkgs; [
        # sqlx sqlite (libsqlite3-sys, non-bundled)
        sqlite
        # webrtc / general crypto
        openssl
        zlib
        # galtdesktop: mpv playback
        mpv-unwrapped
        # galtdesktop: slint (femtovg/winit) text + windowing + GL
        fontconfig
        freetype
        libxkbcommon
        wayland
        libGL
        libglvnd
        xorg.libX11
        xorg.libXcursor
        xorg.libXrandr
        xorg.libXi
        xorg.libxcb
        # audio (mpv/webrtc runtime)
        alsa-lib
      ];

      libPath = pkgs.lib.makeLibraryPath buildInputs;
    in
    {
      devShells.${system}.default = pkgs.mkShell {
        inherit nativeBuildInputs buildInputs;

        # protoc for tonic-build
        PROTOC = "${pkgs.protobuf}/bin/protoc";
        PROTOC_INCLUDE = "${pkgs.protobuf}/include";

        # bindgen (libmpv-rs) needs libclang
        LIBCLANG_PATH = "${pkgs.llvmPackages.libclang.lib}/lib";

        # Runtime linking for mpv / GL / wayland when running the apps
        LD_LIBRARY_PATH = libPath;

        shellHook = ''
          echo "galtland dev shell"
          echo "rustc: $(rustc --version)"
          echo "protoc: $(protoc --version)"
        '';
      };
    };
}
