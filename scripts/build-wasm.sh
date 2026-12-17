#!/usr/bin/env bash
# Compile the Rust QUIC core to WebAssembly and generate its JS bindings.
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v wasm-bindgen >/dev/null; then
  echo "wasm-bindgen not found. Install it with:" >&2
  echo "  cargo install wasm-bindgen-cli --version 0.2.130 --locked" >&2
  exit 1
fi

cargo build -p quic-core --lib --release --target wasm32-unknown-unknown
wasm-bindgen target/wasm32-unknown-unknown/release/quic_core.wasm \
  --target web --out-dir pkg --out-name quic_core
