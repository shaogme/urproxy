{ pkgs }:
let
  t = import ../bench/topology.nix { inherit pkgs; };
  binary = pkgs.callPackage ./package.nix {};
  fixture = mode: buffers: port: admin: pkgs.writeText "urproxy-${mode}-${buffers}.toml"
    (builtins.replaceStrings
      [ "127.0.0.1:8080" "127.0.0.1:8081" "127.0.0.1:8082" "127.0.0.1:9900" ''mode = "auto"'' ''buffers = "auto"'' ]
      [ "10.79.0.10:${port}" "10.79.0.11:18081" "10.79.0.12:18081" "127.0.0.1:${admin}" ''mode = "${mode}"'' ''buffers = "${buffers}"'' ]
      (builtins.readFile ../examples/urproxy.toml));
  serving = mode: buffers: port: admin: {
    wantedBy = [ "multi-user.target" ];
    wants = [ "network-online.target" ]; after = [ "network-online.target" ];
    serviceConfig = {
      ExecStart = "${binary}/bin/urproxyd --serve ${fixture mode buffers port admin}";
      DynamicUser = true;
    };
  };
in pkgs.testers.runNixOSTest {
  name = "urproxy-serving-functional";
  nodes = t.nodes // {
    proxy = pkgs.lib.recursiveUpdate t.nodes.proxy {
      networking.firewall.interfaces.eth1.allowedTCPPorts = [ 18080 18082 18083 ];
      systemd.services.urproxy-epoll = serving "epoll" "pool" "18082" "9901";
      systemd.services.urproxy-ring = serving "uring" "pool" "18083" "9902";
    };
  };
  testScript = t.start + ''
    client.succeed("python3 ${t.lab}/bench/run.py functional --topology vlan --out /tmp/evidence")
    client.copy_from_vm("/tmp/evidence", "evidence")
    for name, port, admin, mode in [("epoll",18082,9901,"Epoll"), ("ring",18083,9902,"Ring(Pool)")]:
        proxy.wait_for_unit(f"urproxy-{name}.service")
        proxy.wait_until_succeeds(f"curl -fsS http://127.0.0.1:{admin}/ready")
        proxy.succeed(f"journalctl -u urproxy-{name}.service | grep -F 'actual={mode}'")
        url = f"http://10.79.0.10:{port}/lab/deadbeef/4096"
        client.succeed(f"curl -fsS {url} | grep -q '^deadbeef'")
        client.succeed(f"curl -fsSI {url} | grep -i 'content-length: 4096'")
        client.succeed(f"python3 -c 'import sys;sys.stdout.write(chr(112)*1024)' | curl -fsS --data-binary @- {url} | grep -q '^deadbeef'")
        proxy.succeed(f"curl -fsS http://127.0.0.1:{admin}/metrics | promtool check metrics")
        proxy.succeed(f"systemctl stop urproxy-{name} && journalctl -u urproxy-{name} | grep 'drained=1'")
  '';
}
