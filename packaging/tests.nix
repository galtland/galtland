# SPDX-License-Identifier: AGPL-3.0-only

# Sets the server up on clean virtual machines, updates it and goes back. They have no internet: Nix gives none to its
# builds. A test authority stands in for Let's Encrypt, and a file for DNS.
{ pkgs, packaged, self }:
let
  inherit (pkgs) lib;
  inherit (packaged) server server-archive;
  host = "live.example.org";
  certificates = "${pkgs.path}/nixos/tests/common/acme/server";
  authority = "${certificates}/ca.cert.pem";
  directory = "https://acme.test:14000/dir";
  pebble = pkgs.pebble.overrideAttrs { CGO_ENABLED = 0; };
  pebbleConfig = folder: pkgs.writeText "pebble.json" (builtins.toJSON {
    pebble = {
      listenAddress = "0.0.0.0:14000";
      managementListenAddress = "0.0.0.0:15000";
      certificate = "${folder}/acme.test.cert.pem";
      privateKey = "${folder}/acme.test.key.pem";
      httpPort = 80;
      tlsPort = 443;
    };
  });

  # Another version, as far as anybody can tell.
  next = server.overrideAttrs { GALT_SERVER_VERSION = "next"; };

  debian = pkgs.fetchurl {
    url = "https://cloud.debian.org/images/cloud/bookworm/20261217-2695/debian-12-generic-amd64-20261217-2695.qcow2";
    hash = "sha256-Fb3W6iAoElbXh6JnssTmWKaAGMVxMi4fxp/HRpM8hSY=";
  };
  # What is copied to the machine.
  copied = pkgs.runCommand "copied" { } ''
    mkdir -p $out/broken
    cp ${server-archive} $out/galt-server.tar.gz
    cp -r ${next} $out/next
    cp ${../packaging}/galt-server.* ${../packaging}/install.sh $out/broken
    cat >$out/broken/galt-server <<'END'
    #!/bin/sh
    [ "$1" = --version ] && echo "galt-server broken"
    END
    chmod +x $out/broken/galt-server
    cp ${pebble}/bin/pebble ${certificates}/*.pem $out
    cp ${pebbleConfig "/copied"} $out/pebble.json
    cp ${./tests.sh} $out/tests.sh
  '';
  userData = pkgs.writeText "user-data" ''
    #cloud-config
    runcmd:
      - mkdir /copied /results
      - mount -t 9p -o trans=virtio,ro copied /copied
      - mount -t 9p -o trans=virtio results /results
      - sh /copied/tests.sh >/results/log 2>&1 && touch /results/passed
      - sync
      - poweroff
  '';
in
{
  # The smallest kind of rented server, with Debian as Debian makes it, and the steps of docs/server.md.
  server-debian = pkgs.runCommand "galt-server-debian"
    {
      nativeBuildInputs = [ pkgs.qemu_kvm pkgs.cdrkit ];
      requiredSystemFeatures = [ "kvm" ];
    } ''
    mkdir seed $out
    cp ${userData} seed/user-data
    echo "instance-id: clean" >seed/meta-data
    genisoimage -quiet -output seed.iso -volid cidata -joliet -rock seed/user-data seed/meta-data
    qemu-img create -q -f qcow2 -F qcow2 -b ${debian} disk.qcow2 8G
    timeout 900 qemu-system-x86_64 -enable-kvm -cpu host -smp 2 -m 2048 -display none -serial file:$out/console \
      -drive file=disk.qcow2,if=virtio -drive file=seed.iso,media=cdrom,readonly=on \
      -nic user,restrict=on,model=virtio-net-pci -device virtio-rng-pci \
      -virtfs local,path=${copied},mount_tag=copied,security_model=none,readonly=on \
      -virtfs local,path=$out,mount_tag=results,security_model=mapped-file
    cat $out/log
    [ -e $out/passed ]
  '';

  server-nixos = pkgs.testers.runNixOSTest {
    name = "galt-server-nixos";
    nodes =
      let
        names = { nodes, ... }: {
          networking.extraHosts = ''
            ${nodes.authority.networking.primaryIPAddress} acme.test
            ${nodes.server.networking.primaryIPAddress} ${host}
          '';
        };
      in
      {
        server = { ... }: {
          imports = [ self.nixosModules.server names ];
          services.galt-server = {
            enable = true;
            settings = {
              inherit host;
              certificate = { inherit directory authority; };
            };
          };
          specialisation.next.configuration.services.galt-server.package = next;
        };
        authority = { ... }: {
          imports = [ names ];
          networking.firewall.enable = false;
          environment.systemPackages = [ pkgs.curl ];
          systemd.services.pebble = {
            wantedBy = [ "multi-user.target" ];
            environment.PEBBLE_VA_NOSLEEP = "1";
            serviceConfig.ExecStart = "${pebble}/bin/pebble -config ${pebbleConfig certificates}";
          };
        };
      };
    testScript = ''
      def version(name):
          health = server.wait_until_succeeds("galt-server health", timeout=60)
          assert f'"version":"{name}"' in health, health

      authority.start()
      authority.wait_for_open_port(14000)
      server.start()
      version("${server.version}")
      kept = "sha256sum /var/lib/galt-server/*"
      before = server.succeed(kept)
      # From another computer, so through the firewall.
      authority.succeed("curl -sf --cacert ${authority} https://acme.test:15000/roots/0 >root.pem")
      authority.succeed("${server}/galt-server check ${host} --authority root.pem >&2")
      server.succeed("/run/current-system/specialisation/next/bin/switch-to-configuration test")
      version("next")
      # The system from the start is the one before.
      server.succeed("/run/booted-system/bin/switch-to-configuration test")
      version("${server.version}")
      assert server.succeed(kept) == before
    '';
  };
}
