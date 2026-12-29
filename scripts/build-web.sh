#!/usr/bin/env bash
# Builds web/chronos-sim.wasm and checks that it behaves exactly like the native simulator.
# Needs `rustup target add wasm32-wasip1` and Node.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release -p chronos-sim --features mutants
cargo build --release -p chronos-sim --features mutants --target wasm32-wasip1
cp target/wasm32-wasip1/release/chronos-sim.wasm web/
node web/check.mjs target/release/chronos-sim web/chronos-sim.wasm
