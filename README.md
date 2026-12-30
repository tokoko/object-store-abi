# OSI: Object Store Interface

A stable C ABI for passing object stores between independently built binaries.
For example: a store implemented in one Python wheel (rustc 1.85, object_store
0.13, pyo3 0.25) and used by another (rustc 1.97, object_store 0.14, pyo3 0.29),
with no shared Rust types, runtime or toolchain. It works the way the Arrow C
Data Interface does for arrays: a documented memory layout that each side
implements natively. There is nothing to link against.

Status: **exploratory prototype**. Context and rationale: [`docs/design.md`](docs/design.md)
(answers [arrow-rs-object-store#286](https://github.com/apache/arrow-rs-object-store/issues/286),
follows up [lance#8522](https://github.com/lance-format/lance/pull/8522)).

## Repository layout

| Path | What it is | Who it is for |
| --- | --- | --- |
| [`spec/object_store_abi.h`](spec/object_store_abi.h) | **The specification**: the normative C header. Copy it; don't link anything. | implementers in any language |
| [`crates/object_store_abi`](crates/object_store_abi) | Rust mirror of the header. `#![no_std]`, no dependencies, only `#[repr(C)]` types. | Rust code that speaks the ABI directly |
| [`crates/object_store_abi_adapter`](crates/object_store_abi_adapter) | `object_store::ObjectStore` ⇄ ABI bridge, one feature per object_store release (`object_store_0_13`, `object_store_0_14`). | **what most Rust projects depend on** |
| [`crates/iceberg-storage-osi`](crates/iceberg-storage-osi) | iceberg-rust storage on any driver. Its own workspace, since iceberg needs a newer Rust. | iceberg-rust users |
| [`examples/rust-plugin`](examples/rust-plugin) | A native store plugin (cdylib) with a custom store and a `demo://` factory. Built with rustc 1.85 and object_store 0.13. | template for plugin authors; fixture for `tests/interop` |
| [`examples/c-consumer`](examples/c-consumer) | Uses that plugin from plain C with nothing but the header. | proof of language neutrality |
| [`examples/c-producer`](examples/c-producer) | A partial, read-only store written in C: plain synchronous callbacks, `NOT_IMPLEMENTED` for the rest. Used by `tests/interop` as `dyn ObjectStore`. | template for non-Rust store implementers |
| [`examples/python`](examples/python) | Two PyO3 wheels exchanging stores via `__osi_object_store__` capsules: asyncio, parquet → pyarrow, factories. | template for Python packages (obstore, Lance, Polars, …) |
| [`python/osi-driver-manager`](python/osi-driver-manager) | Python driver manager: loads any native driver (`osi_get_store_factory_v1`) and shares its stores as capsules. | Python users; drivers need no Python bindings |
| [`drivers/object-store`](drivers/object-store) | Native driver for S3, GCS, Azure, HTTP and local files, wrapping `object_store`. | users of any OSI host |
| [`examples/rustfs`](examples/rustfs) | That driver against a RustFS server: asyncio, pandas, DuckDB, capsules. | runnable demo (needs Docker) |
| [`examples/datafusion`](examples/datafusion) | DataFusion on the same driver file, compared with its compiled-in S3 client. | Rust engines; runnable demo (needs Docker) |
| [`tests/interop`](tests/interop) | Cross-toolchain test suite: a rustc 1.97 / object_store 0.14 host exercising the full `ObjectStore` surface against the plugin. | CI / conformance |
| [`scripts/check-all.sh`](scripts/check-all.sh) | Builds and runs all of the above. | contributors |
| [`docs/design.md`](docs/design.md) | Design rationale, trade-offs, open questions. | reviewers |
| [`docs/performance.md`](docs/performance.md) | Cost of I/O through a second library vs. native (`examples/python/bench.py`). | reviewers |

Tests by scope:

* `cargo test --workspace --all-features` (repo root) runs:
  * a check that the Rust structs match the C header field for field (compiles a probe with `cc`)
  * adapter round trips between object_store 0.13 and 0.14 inside one binary (errors, listing pages, multipart, cancellation, `struct_size` evolution rules)
* `tests/interop` runs the same surface across **separately compiled binaries with different rustc versions and tokio copies**, in both directions.
* `examples/*` are runnable demos; `scripts/check-all.sh` executes them as smoke tests.

## Using it

**Consume a store from elsewhere** (any object_store version you already use):

```rust
use object_store_abi_adapter::v0_14 as osi;                  // matches your object_store
let store: Arc<dyn object_store::ObjectStore> = unsafe { osi::import_store(raw_osi_store)? };
// From a plugin or a factory capsule:
let factory = unsafe { osi::ForeignFactory::try_new(raw_factory)? };
let store = factory.new_store("hdfs://cluster/path", &options).await?;
```

**Provide a store:**

```rust
use object_store_abi_adapter::{default_runtime, v0_13 as osi, abi::OsiCapabilities};
let raw = osi::export_store(Arc::new(my_store), default_runtime(), OsiCapabilities(caps));
```

**Python packages** implement `__osi_object_store__(self, requested_version=None)`,
returning a `PyCapsule` named `"osi_object_store"` that holds an `OsiStore*` (or the
`__osi_object_store_factory__` equivalent). Consumers **clone** the store while the
capsule is alive; they never move it out. See `examples/python/README.md`.

**Native plugins** export `osi_get_store_factory_v1` (`OsiGetFactoryFn`).

## Running everything

```sh
scripts/check-all.sh            # needs rustup (pinned toolchains auto-install), a C compiler, uv
SKIP_PYTHON=1 scripts/check-all.sh
```
