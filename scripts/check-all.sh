#!/usr/bin/env bash
# Builds and runs everything, in order of "cheapest first":
#   1. library crates: C header <-> Rust layout test, in-process cross-version tests
#   2. examples/rust-plugin built with rustc 1.85 / object_store 0.13
#   3. tests/interop built with rustc 1.97 / object_store 0.14, loading that plugin
#      and examples/c-producer (a partial store written in C)
#   4. examples/c-consumer: plain C against the same plugin
#   5. examples/python: two PyO3 wheels exchanging stores (needs `uv`; SKIP_PYTHON=1 skips)
#   6. python/osi-driver-manager: driver manager and fsspec adapter, loading the drivers from 2 and 3 (needs `uv`, too)
#   7. drivers/object-store: S3/GCS/Azure/HTTP/file driver, against RustFS (needs docker and curl; SKIP_RUSTFS=1 skips)
#   8. examples/datafusion: a Rust engine on the driver from 7 (slow first build; SKIP_DATAFUSION=1 skips)
#   9. crates/iceberg-storage-osi: iceberg-rust on the driver from 7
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
  uv pip install -q --python "$VENV/bin/python" pyarrow maturin pytest fsspec pandas duckdb
  for wheel in osi-demo-store osi-reader; do
    (cd "$PY/$wheel" && rm -rf target/wheels && "$VENV/bin/maturin" build --release -q -i "$VENV/bin/python")
  done
  uv pip install -q --python "$VENV/bin/python" --force-reinstall --no-deps \
    "$PY"/osi-demo-store/target/wheels/*.whl "$PY"/osi-reader/target/wheels/*.whl
  "$VENV/bin/python" "$PY/demo.py"

  step "6. python/osi-driver-manager (drivers without Python bindings, loaded through the C ABI)"
  MANAGER="$ROOT/python/osi-driver-manager"
  (cd "$MANAGER" && rm -rf target/wheels && "$VENV/bin/maturin" build --release -q -i "$VENV/bin/python")
  uv pip install -q --python "$VENV/bin/python" --force-reinstall --no-deps "$MANAGER"/target/wheels/*.whl
  RUST_DRIVER="$PLUGIN" C_DRIVER="$C_PRODUCER" \
    "$VENV/bin/python" -m pytest -q -p no:cacheprovider "$MANAGER/tests"

  step "7. drivers/object-store (rustc 1.97, object_store 0.14), then RustFS"
  DRIVER="$ROOT/drivers/object-store"
  (cd "$DRIVER" && cargo build --release -q)
  export OBJECT_STORE_DRIVER="$DRIVER/target/release/libosi_driver_object_store.$DYLIB"
  PYTEST=("$VENV/bin/python" -m pytest -q -p no:cacheprovider)
  "${PYTEST[@]}" "$DRIVER/tests/test_config.py"
  if [[ "${SKIP_RUSTFS:-0}" == 1 ]] || ! docker info >/dev/null 2>&1; then
    echo "RustFS tests skipped (require docker; unset SKIP_RUSTFS)"
  else
    # Independent, so they run side by side, each against its own server.
    WITH="$ROOT/examples/rustfs/with-rustfs.sh"
    LOGS=$(mktemp -d); PIDS=()
    "$WITH" "${PYTEST[@]}" "$DRIVER/tests/test_rustfs.py" -k "TestCopy" >"$LOGS/0" 2>&1 & PIDS+=($!)
    "$WITH" "${PYTEST[@]}" "$DRIVER/tests/test_rustfs.py" -k "TestGet" >"$LOGS/1" 2>&1 & PIDS+=($!)
    "$WITH" "${PYTEST[@]}" "$DRIVER/tests/test_rustfs.py" -k "not TestCopy and not TestGet" >"$LOGS/2" 2>&1 & PIDS+=($!)
    "$WITH" "$VENV/bin/python" "$ROOT/examples/rustfs/demo.py" >"$LOGS/3" 2>&1 & PIDS+=($!)
    failed=0
    for i in "${!PIDS[@]}"; do wait "${PIDS[$i]}" || failed=1; cat "$LOGS/$i"; done
    rm -r "$LOGS"
    [[ $failed == 0 ]] || { echo "RustFS checks failed"; exit 1; }

    step "8. examples/datafusion (DataFusion 56, object_store 0.14) on the same driver"
    if [[ "${SKIP_DATAFUSION:-0}" == 1 ]]; then
      echo "skipped (unset SKIP_DATAFUSION)"
    else
      (cd "$ROOT/examples/datafusion" && cargo build --release -q)
      "$WITH" "$ROOT/examples/datafusion/target/release/osi_datafusion_example"
    fi

    step "9. crates/iceberg-storage-osi (iceberg 0.11) on the same driver"
    (cd "$ROOT/crates/iceberg-storage-osi" && cargo test --no-run -q &&
      "$WITH" bash -c 'cargo test -q && cargo run -q --example rustfs')
  fi
fi

step "all checks passed"
