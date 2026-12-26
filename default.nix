{ system ? builtins.currentSystem }:
let
  sources = import ./npins;
  pkgs = import sources.nixpkgs { inherit system; };
in {
  urproxyd = pkgs.callPackage ./nix/package.nix {};
  checks.proxyVM = import ./nix/vm-functional.nix { inherit pkgs; };
  benchVM = import ./nix/vm-bench.nix { inherit pkgs; };
  labTools = pkgs.buildEnv {
    name = "urproxy-lab-tools";
    paths = with pkgs; [ nginx wrk vegeta prometheus.cli ];
  };
}
