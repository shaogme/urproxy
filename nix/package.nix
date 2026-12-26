{ lib, rustPlatform }:
rustPlatform.buildRustPackage {
  pname = "urproxyd";
  version = "0.1.0";
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [ ../Cargo.toml ../Cargo.lock ../LICENSE ../crates ../contracts ../examples ];
  };
  cargoLock.lockFile = ../Cargo.lock;
  cargoBuildFlags = [ "-p" "urproxyd" ];
  cargoTestFlags = [ "-p" "urproxyd" "-p" "urproxy-metrics" ];
}
