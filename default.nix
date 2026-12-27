{ system ? builtins.currentSystem }:
let
  sources = import ./npins;
  pkgs = import sources.nixpkgs { inherit system; };
in {
  urproxyd = pkgs.callPackage ./nix/package.nix {};
  checks.proxyVM = import ./nix/vm-functional.nix { inherit pkgs; };
  checks.stage3VM = import ./nix/vm-phase3.nix { inherit pkgs; };
  benchVM = import ./nix/vm-bench.nix { inherit pkgs; };
  researchTools = pkgs.buildEnv {
    name = "urproxy-phase3-tools";
    paths = with pkgs; [ python3 nginx wrk vegeta prometheus.cli perf strace procps util-linux iproute2 ];
  };
  profileTools = pkgs.buildEnv {
    name = "urproxy-observation-tools";
    paths = with pkgs; [ perf strace procps util-linux ];
  };
  labTools = pkgs.buildEnv {
    name = "urproxy-lab-tools";
    paths = with pkgs; [ nginx wrk vegeta prometheus.cli ];
  };
}
