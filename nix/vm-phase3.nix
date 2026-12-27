{ pkgs }:
let
  t = import ../bench/topology.nix { inherit pkgs; };
  bin = pkgs.callPackage ./package.nix {};
  cfg = mode: buffer: pkgs.writeText "stage3-${mode}-${buffer}.toml" (builtins.replaceStrings
    [ "127.0.0.1:8080" "127.0.0.1:8081" "127.0.0.1:8082" ''mode = "auto"'' ''buffers = "auto"'' ]
    [ "10.79.0.10:18080" "10.79.0.11:18081" "10.79.0.12:18081" ''mode = "${mode}"'' ''buffers = "${buffer}"'' ]
    (builtins.readFile ../examples/urproxy.toml));
in pkgs.testers.runNixOSTest {
  name = "urproxy-phase3-four-node-rehearsal";
  inherit (t) nodes;
  testScript = t.start + ''
    for arm in ['direct1', 'direct2', 'nginx']:
        client.succeed(f'python3 ${t.lab}/bench/phase3_vm_arm.py --arm {arm} --out /tmp/{arm}')
        client.copy_from_vm('/tmp/'+arm, arm)
    proxy.succeed('systemctl stop lab-nginx')
    for arm, expected, config in [('epoll','Epoll','${cfg "epoll" "pool"}'), ('pool','Ring(Pool)','${cfg "uring" "pool"}'), ('provided','Ring(Provided)','${cfg "uring" "provided"}')]:
        unit='stage3-'+arm
        proxy.succeed(f'systemd-run --unit={unit} ${bin}/bin/urproxyd --serve {config}')
        proxy.wait_until_succeeds('curl --fail --silent http://127.0.0.1:9900/ready')
        proxy.succeed(f"journalctl -u {unit} | grep -F 'worker=0 actual={expected} '")
        client.succeed(f'python3 ${t.lab}/bench/phase3_vm_arm.py --arm {arm} --out /tmp/{arm}')
        proxy.succeed(f'curl -fsS http://127.0.0.1:9900/metrics > /tmp/{arm}.prom && promtool check metrics < /tmp/{arm}.prom')
        proxy.succeed(f"systemctl stop {unit} && journalctl -u {unit} > /tmp/{arm}.log && grep -q 'drained=1' /tmp/{arm}.log")
        client.copy_from_vm('/tmp/'+arm,arm)
        proxy.copy_from_vm('/tmp/'+arm+'.prom',arm+'-metrics')
        proxy.copy_from_vm('/tmp/'+arm+'.log',arm+'-daemon')
  '';
}
