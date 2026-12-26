# A single private VLAN also permits direct client -> origin capacity checks.
{ pkgs }:
let
  inherit (pkgs) lib;
  lab = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../npins
      (lib.fileset.fileFilter (file: file.hasExt "py" || file.hasExt "toml" || file.hasExt "in" || file.hasExt "lua") ../bench)
    ];
  };
  tools = with pkgs; [ python3 nginx wrk vegeta prometheus.cli curl iproute2 ethtool sysstat strace perf ];
  base = addr: {
    virtualisation = { vlans = [ 1 ]; cores = 2; memorySize = 1536; };
    networking.interfaces.eth1.ipv4.addresses = [ { address = addr; prefixLength = 24; } ];
    environment.systemPackages = tools;
    environment.variables.URPROXY_LAB_SOURCE = toString lab;
  };
  origin = addr: lib.recursiveUpdate (base addr) {
    networking.firewall.interfaces.eth1.allowedTCPPorts = [ 18081 ];
    systemd.services.lab-origin = {
      wantedBy = [ "multi-user.target" ];
      wants = [ "network-online.target" ]; after = [ "network-online.target" ];
      serviceConfig = {
        ExecStart = "${pkgs.python3}/bin/python ${lab}/bench/origin.py --bind ${addr} --port 18081";
        DynamicUser = true;
      };
    };
  };
  config = pkgs.writeText "nginx.conf" (builtins.replaceStrings
    [ "@WORKERS@" "@LISTEN@" "@ORIGIN1@" "@ORIGIN2@" ]
    [ "1" "10.79.0.10:18080" "10.79.0.11:18081" "10.79.0.12:18081" ]
    (builtins.readFile ./nginx.conf.in));
in {
  inherit lab;
  nodes = {
    client = base "10.79.0.2";
    origin1 = origin "10.79.0.11";
    origin2 = origin "10.79.0.12";
    proxy = lib.recursiveUpdate (base "10.79.0.10") {
      networking.firewall.interfaces.eth1.allowedTCPPorts = [ 18080 ];
      systemd.services.lab-nginx = {
        wantedBy = [ "multi-user.target" ];
        wants = [ "network-online.target" ]; after = [ "network-online.target" ];
        serviceConfig = {
          ExecStart = "${pkgs.nginx}/bin/nginx -p /run/urproxy-lab/ -c ${config} -g 'daemon off;'";
          RuntimeDirectory = "urproxy-lab"; DynamicUser = true;
        };
      };
    };
  };
  start = ''
    start_all()
    origin1.wait_for_open_port(18081, "10.79.0.11")
    origin2.wait_for_open_port(18081, "10.79.0.12")
    proxy.wait_for_open_port(18080, "10.79.0.10")
    client.wait_for_unit("network-online.target")
  '';
}
