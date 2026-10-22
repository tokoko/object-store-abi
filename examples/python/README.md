# Example: two PyO3 wheels, two toolchains, one store

| Wheel | Role | rustc | pyo3 | object_store |
| --- | --- | --- | --- | --- |
| `osi_demo_store` (`osi-demo-store/`) | implements stores (instrumented `LocalFileSystem` / `InMemory` with simulated latency, plus a `demo://` / `demofs://` factory) | 1.85.1 | 0.25.1 | 0.13.2 |
| `osi_reader` (`osi-reader/`) | asyncio API, parquet → Arrow reader, scheme registry | 1.97.1 | 0.29.3 | 0.14.1 **and** 0.13.2 (the published `parquet` 59.2 still depends on 0.13) |

The two wheels share no Rust types. Stores travel as Python capsules:

```python
class AnyStore:
    def __osi_object_store__(self, requested_version=None) -> PyCapsule: ...          # "osi_object_store" -> OsiStore*
class AnyFactory:
    def __osi_object_store_factory__(self, requested_version=None) -> PyCapsule: ...  # "osi_object_store_factory" -> OsiStoreFactory*
```

Capsules are **shared, not moved out of**: a consumer calls `vtable->clone` to
take its own reference, and the capsule destructor releases the original. That
reference is refcounted across the boundary, so the Python objects can be
garbage-collected while the Rust store keeps working (see the end of `demo.py`).

## Run

`scripts/check-all.sh` (step 5) does all of this. By hand, from this directory:

```sh
uv venv .venv && uv pip install --python .venv/bin/python pyarrow maturin
(cd osi-demo-store && ../.venv/bin/maturin build --release -i ../.venv/bin/python)  # rustc 1.85 (rust-toolchain.toml)
(cd osi-reader     && ../.venv/bin/maturin build --release -i ../.venv/bin/python)  # rustc 1.97
uv pip install --python .venv/bin/python osi-demo-store/target/wheels/*.whl osi-reader/target/wheels/*.whl
.venv/bin/python demo.py
```

Both are `abi3` wheels, so the same files work on CPython 3.10 and later.

## What `demo.py` shows (all checks pass)

* **Async across the boundary**: `await store.get(...)` in Python, running on the
  consumer's tokio runtime (pyo3-async-runtimes). It completes when the
  producer's own tokio runtime finishes the I/O. 200 concurrent gets against a
  store with 50 ms latency finish in **64 ms**. No GIL is held on the data path,
  and no thread blocks on the simulated latency.
* **Structured errors → Python exceptions**: `NOT_FOUND` → `FileNotFoundError`,
  `ALREADY_EXISTS` (conditional `put_if_absent`) → `FileExistsError`.
* **Async streaming**: `async for chunk in store.get_stream(...)` over a 64 MiB
  file. Pull-based, so a slow consumer applies backpressure. The asyncio loop keeps
  ticking meanwhile.
* **Parquet**: pyarrow writes a 1M-row file. The consumer's `parquet` crate reads it
  with async range requests through its **object_store 0.13** view of the
  foreign store, and hands the result to pyarrow via the Arrow C Stream
  interface (`__arrow_c_stream__`). With column projection it fetches about half the file.
* **Factories**: `osi_reader.register_factory(osi_demo_store.Factory())`, then
  `await osi_reader.open("demo://bucket", {"latency_ms": "5"})`.
* **Reverse direction**: `osi_demo_store.copy_object(src, dst, path)` uses the
  producer's object_store 0.13 API on a store *implemented by the consumer*
  (0.14 `InMemory`).
* **Pass-through**: wrapping a consumer `Store` again re-exports the original
  `OsiStore`, without stacking wrappers.

Throughput (64 MiB object, Python `bytes` at the end):

| Path | single `get()` | `async for` stream |
| --- | --- | --- |
| consumer's own `InMemory` (no ABI hop) | 6564 MiB/s | 6218 MiB/s |
| producer `InMemory` **via OSI** | 6833 MiB/s | 6444 MiB/s |
| producer `LocalFileSystem` via OSI | 931 MiB/s | 296 MiB/s |

The ABI hop is not the bottleneck. File streaming is limited by `LocalFileSystem`
reading 8 KiB chunks and by the cost of each Python await. (The consumer already
coalesces ready chunks per `__anext__`.)

## A lesson for the spec: capsule pointer lifetime

The first consumer version crashed with a use-after-free. A helper returned
`capsule.pointer()`, the capsule was dropped when the helper returned, its
destructor released the store, and only *then* did we call `clone`. The protocol
must state it explicitly: **the pointer is only valid while the capsule object is
alive; clone the store before letting go of the capsule.** `with_capsule` in
`osi-reader/src/lib.rs` encodes this. A shared `pyo3-osi` helper crate should make
the mistake impossible to write.

The capsule glue is about 40 lines per wheel and differs only in pyo3 API
spelling (0.25: `new_with_destructor`, `downcast`; 0.29:
`new_with_value_and_destructor`, `cast`, `pointer_checked`). A shared helper
would need to support several pyo3 versions, or be written against `pyo3-ffi`.
That is the same multi-version problem `pyo3-object_store` has, but limited to
40 lines.
