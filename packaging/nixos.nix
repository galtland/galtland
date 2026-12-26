# SPDX-License-Identifier: AGPL-3.0-only

# The server on NixOS. It runs the same unit as anywhere else.
self:
{ config, lib, pkgs, ... }:
let
  cfg = config.services.galt-server;
  settings = (pkgs.formats.toml { }).generate "galt-server.toml" cfg.settings;
  units = pkgs.runCommand "galt-server-unit" { } ''
    mkdir -p $out/lib/systemd/system
    substitute ${cfg.package}/galt-server.service $out/lib/systemd/system/galt-server.service \
      --replace-fail /opt/galt-server/current ${cfg.package} \
      --replace-fail /etc/galt-server.toml ${settings}
  '';
in
{
  options.services.galt-server = {
    enable = lib.mkEnableOption "the galtland server";
    package = lib.mkOption {
      type = lib.types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.server;
      defaultText = "the server of this repository";
      description = "The server with its page.";
    };
    settings = lib.mkOption {
      type = (pkgs.formats.toml { }).type;
      example = { host = "live.example.org"; };
      description = "What packaging/galt-server.toml explains. Only `host` is needed.";
    };
  };
  config = lib.mkIf cfg.enable {
    systemd.packages = [ units ];
    systemd.services.galt-server.wantedBy = [ "multi-user.target" ];
    environment.systemPackages = [
      (pkgs.runCommand "galt-server-program" { } ''
        mkdir -p $out/bin
        ln -s ${cfg.package}/galt-server $out/bin/galt-server
      '')
    ];
    networking.firewall = {
      allowedTCPPorts = [ 80 443 ];
      allowedUDPPorts = [ 3478 7842 ];
    };
  };
}
