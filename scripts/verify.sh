#!/usr/bin/env bash
# Linux workspace and real serving gates. Logs and per-command exit codes are local or CI artifacts.
set -euo pipefail
cd "$(dirname "$0")/.."
logs=${VERIFY_LOG_DIR:-"$(mktemp -d)"}
mkdir -p "$logs"
printf 'gate\texit_code\n' > "$logs/exit-codes.tsv"
printf 'Verification logs: %s\n' "$logs"
run() {
    local name=$1 rc
    shift
    if "$@" > "$logs/$name.log" 2>&1; then rc=0; else rc=$?; fi
    cat "$logs/$name.log"
    printf '%s\t%s\n' "$name" "$rc" >> "$logs/exit-codes.tsv"
    return "$rc"
}
run rustc rustc -Vv
run cargo cargo -V
run cop-version cargo cop --version
run bench-evidence-tests python3 -m unittest discover -s bench -p 'test_*.py'
run format cargo fmt --all -- --check
run clippy cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
run tests-default cargo test --workspace --locked
run tests-all cargo test --workspace --all-features --locked
run release cargo build --workspace --release --locked
run config cargo run --release --locked -p urproxyd -- --check-config examples/urproxy.toml
run capabilities cargo run --release --locked -p urproxyd -- --print-capabilities
run tree cargo tree --workspace --locked -e normal,build
target=$(cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
run contracts python3 scripts/check_workspace.py --binary "$target/release/urproxyd"
run serve python3 scripts/phase2_integration.py --binary "$target/release/urproxyd" --out "$logs/serve"
run denial python3 scripts/blocked_ring.py "$target/release/urproxyd" examples/urproxy.toml "$logs"
run cargo-cop cargo cop --all-targets --all-features --workspace
