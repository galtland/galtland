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

  outputs = { nixpkgs, rust-overlay, ... }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs { inherit system; overlays = [ (import rust-overlay) ]; };
      rust = pkgs.rust-bin.stable."1.96.0".default.override {
        targets = [ "wasm32-unknown-unknown" ];
      };
      # rustfmt.toml uses options that only nightly rustfmt honours. Only the formatter is nightly.
      nightlyRustfmt = pkgs.rust-bin.nightly."2026-05-25".rustfmt;
    in
    {
      devShells.${system}.default = pkgs.mkShell {
        # iproute2 (tc) and nftables shape the simulated links.
        packages = [ rust pkgs.iproute2 pkgs.nftables ];
        RUSTFMT = "${nightlyRustfmt}/bin/rustfmt";
      };
    };
}
