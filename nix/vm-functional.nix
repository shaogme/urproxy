{ pkgs }:
let t = import ../bench/topology.nix { inherit pkgs; };
in pkgs.testers.runNixOSTest {
  name = "urproxy-baseline-functional";
  inherit (t) nodes;
  testScript = t.start + ''
    client.succeed("python3 ${t.lab}/bench/run.py functional --topology vlan --out /tmp/evidence")
    client.copy_from_vm("/tmp/evidence", "evidence")
  '';
}
