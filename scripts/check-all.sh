#!/usr/bin/env bash
# Builds and runs everything, in order of "cheapest first":
#   1. library crates: C header <-> Rust layout test, in-process cross-version tests
#   2. examples/rust-plugin built with rustc 1.85 / object_store 0.13
#   3. tests/interop built with rustc 1.97 / object_store 0.14, loading that plugin
#      and examples/c-producer (a partial store written in C)
#   4. examples/c-consumer: plain C against the same plugin
#   5. examples/python: two PyO3 wheels exchanging stores (needs `uv`; SKIP_PYTHON=1 skips)
# Toolchains are pinned per directory via rust-toolchain.toml; rustup installs them on demand.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
step() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
case "$(uname)" in Darwin) DYLIB=dylib ;; *) DYLIB=so ;; esac

step "1. library crates (spec layout + adapter cross-version tests)"
(cd "$ROOT" && cargo test --workspace --all-features -q)

step "2. examples/rust-plugin (rustc 1.85, object_store 0.13)"
(cd "$ROOT/examples/rust-plugin" && cargo build --release -q)
PLUGIN="$ROOT/examples/rust-plugin/target/release/libexample_rust_plugin.$DYLIB"

step "3. tests/interop (rustc 1.97, object_store 0.14) against the plugin and a C store"
mkdir -p "$ROOT/target/c-producer"
C_PRODUCER="$ROOT/target/c-producer/libc_producer.$DYLIB"
"${CC:-cc}" -std=c11 -Wall -Wextra -Wno-unused-parameter -Werror -O2 -fPIC -shared -I "$ROOT/spec" \
  -o "$C_PRODUCER" "$ROOT/examples/c-producer/store.c"
(cd "$ROOT/tests/interop" && cargo run --release -q -- "$PLUGIN" "$C_PRODUCER")

step "4. examples/c-consumer (C, header only)"
mkdir -p "$ROOT/target/c-consumer"
"${CC:-cc}" -std=c11 -Wall -Wextra -Werror -O2 -I "$ROOT/spec" \
  -o "$ROOT/target/c-consumer/c_consumer" "$ROOT/examples/c-consumer/main.c" -ldl -lpthread
"$ROOT/target/c-consumer/c_consumer" "$PLUGIN"

step "5. examples/python (rustc 1.85/pyo3 0.25/os 0.13  <->  rustc 1.97/pyo3 0.29/os 0.14)"
if [[ "${SKIP_PYTHON:-0}" == 1 ]] || ! command -v uv >/dev/null; then
  echo "skipped (requires uv; unset SKIP_PYTHON)"
else
  PY="$ROOT/examples/python"
  VENV="$PY/.venv"
  [[ -x "$VENV/bin/python" ]] || uv venv -q "$VENV"
  uv pip install -q --python "$VENV/bin/python" pyarrow maturin
  for wheel in osi-demo-store osi-reader; do
    (cd "$PY/$wheel" && rm -rf target/wheels && "$VENV/bin/maturin" build --release -q -i "$VENV/bin/python")
  done
  uv pip install -q --python "$VENV/bin/python" --force-reinstall --no-deps \
    "$PY"/osi-demo-store/target/wheels/*.whl "$PY"/osi-reader/target/wheels/*.whl
  "$VENV/bin/python" "$PY/demo.py"
fi

step "all checks passed"
