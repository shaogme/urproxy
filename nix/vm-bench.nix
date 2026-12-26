{ pkgs }:
let t = import ../bench/topology.nix { inherit pkgs; };
in pkgs.testers.runNixOSTest {
  name = "urproxy-baseline-rehearsal";
  inherit (t) nodes;
  testScript = t.start + ''
    for tool in ("wrk", "vegeta"):
        client.succeed(f"python3 ${t.lab}/bench/run.py smoke --topology vlan --tool {tool} --out /tmp/{tool}")
        client.copy_from_vm(f"/tmp/{tool}", tool)
  '';
}
