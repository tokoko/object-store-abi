# OSI — an Object Store Interface that crosses binary boundaries

Status: exploration + working prototype (this repo). Context:
[lance#8522](https://github.com/lance-format/lance/pull/8522) (PyCapsule handoff of
`Arc<dyn ObjectStoreProvider>`, sound only when co-compiled),
[arrow-rs-object-store#286](https://github.com/apache/arrow-rs-object-store/issues/286)
(request for an object store FFI), [lance#9591](https://github.com/lance-format/lance/issues/9591)
(Storage ABI RFC, opened 2026-09-28), [datafusion#24733](https://github.com/apache/datafusion/pull/24733)
(`FFI_ObjectStore` inside `datafusion-ffi`, open).

## 1. The problem, precisely

We want a store implemented in binary **A** to be usable by binary **B**, where:

| A and B may differ in…          | Today                                                     |
| ------------------------------- | --------------------------------------------------------- |
| rustc version                   | `dyn Trait` vtable layout is unspecified → UB            |
| `object_store` version          | Polars is on 0.13 (+ a fork), Lance and arrow-rs on 0.14, Sail on 0.13 — **even with the same rustc, `Arc<dyn object_store_0_13::ObjectStore>` is a different type from 0.14's** |
| feature flags                   | `GetResultPayload::File` only exists with `fs`; `RuntimeEnv` has feature-dependent fields (datafusion#24733 calls this out) |
| async runtime                   | each cdylib has its *own copy* of tokio's statics; a future from A polled on B's thread finds no reactor |
| language                        | C++ (Velox/DuckDB), Go, Julia (RelationalAI's `object_store_ffi`), Python |

Lance#8522 sidesteps all of this by requiring lockstep builds. That is fine for one
team building two wheels from one branch. It does not work for the actual goal:
`pip install some-store-plugin` next to `pylance`, `polars` and `datafusion` wheels
that were built months apart.

So the contract has to be **owned by nobody's Rust types**: not rustc's, not
`object_store`'s, not tokio's. It must be its own versioned spec, like the
[Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html),
which succeeded for exactly that reason.

## 2. Design at a glance

```
 producer binary (plugin / obstore / …)        consumer binary (lance / polars / …)
 ┌─────────────────────────────────┐            ┌──────────────────────────────────┐
 │ impl ObjectStore (any version)  │            │ Arc<dyn ObjectStore> (any version)│
 │        ▲                        │            │        ▲                          │
 │ adapter::v0_13::export_store ──►│  OsiStore  │◄── adapter::v0_14::import_store   │
 │ own tokio runtime               │  (C ABI)   │ own runtime (or none, or C)       │
 └─────────────────────────────────┘            └──────────────────────────────────┘
          completion callbacks, release callbacks, struct_size-prefixed structs
```

Three layers, deliberately separated:

1. **The ABI** (`spec/object_store_abi.h`, mirrored by the dependency-free
   `object_store_abi` crate). `#[repr(C)]` structs and `extern "C"` function
   pointers only. Versioned independently (OSI 1.0). This is the only thing that has to
   stay stable.
2. **Adapters** (`object_store_abi_adapter`): `export_store(Arc<dyn ObjectStore>)`
   and `import_store(OsiStore) -> Arc<dyn ObjectStore>`. Ownership, completions,
   buffers and streams are release-independent modules. Only the conversions and
   the trait glue (`src/versioned/`) are compiled once per supported `object_store`
   release behind features (`object_store_0_13`, `object_store_0_14`, …). Adding
   0.15 takes one `versioned!` line in the adapter's `lib.rs`. Consumers and
   producers pick whatever `object_store` they already use.
3. **Transports**: a dlopen symbol (`osi_get_store_factory_v1`), PyCapsules
   (`osi_object_store`, `osi_object_store_factory`), or a plain pointer between
   two Rust crates in one process.

Two objects cross the boundary:

* **`OsiStore`**: a configured store instance (the obstore → lance case).
* **`OsiStoreFactory`**: `schemes()`, `new_store(url, options)` and `cache_key(url, options)`
  (the "register `hdfs://`" case). This is the common shape of Lance's
  `ObjectStoreProvider` (`new_store` + `calculate_object_store_prefix`), Polars'
  new `ExtObjectStoreBuilder` (`build` + `stable_cache_key`, added in polars#27871)
  and DataFusion's registry + builders. One factory plugin can therefore serve all
  three.

## 3. Key decisions

### 3.1 C ABI rather than `abi_stable` / `stabby` / `async-ffi`

`datafusion-ffi` uses stabby + async-ffi, and its `FFI_ObjectStore` (datafusion#24733)
states the consequence: *"providers and consumers must agree on the `object_store`
version too"*. It also inherits the DataFusion major-version lockstep. That is the
coupling we need to remove. A plain C header:

* has zero dependencies, so the spec's version is the only version that matters
* is implementable from C, C++, Go, Zig or Julia, and can be read via ctypes
* is what made the Arrow C Data/Stream interfaces succeed across Rust, C++, Go, Java and Python

The cost is hand-written `unsafe` glue. That glue lives once, in the adapter, and
users never see it.

### 3.2 Completion-based async, not poll-based

Two options exist for async across a C boundary:

* **Poll-based** (async-ffi; datafusion-ffi): the consumer polls an FFI future
  and passes a waker vtable. The producer's future then runs **on the consumer's
  thread**, where the producer's tokio thread-locals are not set. datafusion-ffi
  works around this by storing a `tokio::runtime::Handle` and calling `enter()` on
  every poll. datafusion#24733 had to remove `From<Arc<TaskContext>>` because
  *"it could not supply a tokio runtime handle, producing a context whose object
  stores could not be polled"*. It is also very hard to implement from C.
* **Completion-based** (chosen; also what tustvold suggested in #286 and what
  lance#9591 proposes): `op(args…, OsiCompletion{ctx, fn}) -> OsiOpHandle`. The
  producer runs the work on resources it owns and calls `fn(ctx, error|value)`
  **exactly once**, from any thread, possibly before `op` returns.

The completion model is simpler on both sides in Rust:

* the consumer turns a completion into a `futures::channel::oneshot` future. That
  works on any executor, and even under `block_on` (safe, because the producer never
  needs the consumer's runtime to make progress)
* the producer does `rt.spawn(async { …; responder.ok(v) })`
* a `Responder` that completes with `CANCELLED` on `Drop` guarantees "exactly once",
  even when tasks are aborted or the producer's runtime shuts down

It maps directly onto C++ SDK callbacks and io_uring completions.

**Cancellation**: dropping the consumer's future calls `cancel` (best effort; the
completion still fires) and `release`. The completion context is owned by the
callback rather than by the future, so a late completion never touches freed memory.
`CANCELLED` on a mutation means "unknown outcome", not "not applied".

**Backpressure**: streams (`OsiByteStream`, `OsiListStream`) are pull-based with at
most one outstanding `next`. A slow consumer stalls the producer instead of filling
memory.

**The thread-hop cost and how to remove it.** A naive completion design costs one
cross-thread wake per operation, and a `get` takes three operations (get, body chunk,
EOF). The prototype measured **19 µs** for a 4 KiB in-memory `get` against 0.18 µs
direct. For S3 (10–50 ms) that is negligible. For the motivating case of lance#8522,
an on-node **NVMe cache** (~50–100 µs), it would add 20–40%. Three changes that need
no extra ABI concepts fix it:

1. **Inline completion**: the producer polls the task once inside `op` (within
   its runtime's context) and only spawns if it is still pending. Cache hits and
   in-memory stores complete before `op` returns.
2. **`prefetched` body in `OsiGetResult`**: whatever body bytes are already in hand
   (up to 1 MiB) ride along with the result, plus a `prefetched_is_complete` flag.
   Small reads take one call.
3. **Batched stream chunks**: `next` returns an `OsiBufList` of every chunk that is
   ready, not one 8 KiB chunk per round trip.

The result is **0.7 µs** per small `get` (0.18 µs direct), and streaming a 64 MiB
file runs at **1141 MiB/s** against 1433 MiB/s for the consumer's own
`LocalFileSystem` (both zero-copy).

### 3.3 Memory and ownership

* **Borrowed inputs** (paths, option structs, arrays) are valid only during the
  call. That makes them cheap and easy to fill from any language.
* **Owned outputs** carry `owner` + `release`, called exactly once from any thread
  (the Arrow model).
* **Arena results**: a whole result (`OsiGetResult`, a list page of 1000 entries,
  `OsiPutResult`, an error) has a single `owner/release`, and every `OsiStr` inside
  borrows from it. A 1000-entry listing page costs one release, not 3000.
* **Zero-copy bytes in both directions**: the producer boxes its `Bytes` and the
  consumer wraps the buffer with `Bytes::from_owner`. This works even when the two
  sides link different `bytes` versions. `put` moves buffers to the producer the
  same way.
* `release == NULL` marks static data, and zero-initialised option structs mean "all
  defaults". The C consumer builds `{ .struct_size = sizeof go }` and nothing more.

### 3.4 Versioning and evolution

* `abi_major` must match. Minor versions only **append** fields or functions.
* Every growable struct starts with `struct_size` (Vulkan/Win32 `cbSize` style).
  Readers copy `struct_size` bytes into a zeroed struct (`read_sized` in the
  adapter), and zero always means "default". So a newer host works with an older
  plugin and the reverse.
* Every vtable function is mandatory, but a function may return `NOT_IMPLEMENTED`.
  A read-only or partial producer is therefore legal. This is the "the FFI can
  lag/partially implement the trait" property tustvold asked for in #286.
* The ABI's version is decoupled from `object_store`'s. The ABI keeps its own small
  list of operations (get, put, put_multipart, delete, list (optionally
  delimited), copy, rename) instead of mirroring the trait's method list, which
  changed in 0.12 → 0.13 (`ObjectStoreExt`) and will change again. `get_ranges` and
  `list_with_delimiter` are implemented on the consumer side on top of these:
  `get_ranges` via object_store's default range coalescing, `list_with_delimiter`
  via `list(delimiter = true)`.

### 3.5 Semantics that must not be lost

* **Structured errors.** Stable status codes (`NOT_FOUND`, `ALREADY_EXISTS`,
  `PRECONDITION`, `NOT_MODIFIED`, …) are rebuilt into the matching
  `object_store::Error` variant. Lance's `ConditionalPutCommitHandler` and
  Delta-style commit protocols match on `AlreadyExists`/`Precondition`.
  Flattening these to strings would silently break concurrency control (lance#9591
  and datafusion#24733 make the same point).
* **Capabilities are semantic promises, not a feature list**: `PUT_CREATE`,
  `PUT_UPDATE`, `COPY_CREATE`, `ATOMIC_RENAME`, `READ_AFTER_WRITE`, `LIST_SORTED`.
  `object_store` cannot introspect these from a `dyn ObjectStore`, so the exporter
  declares them. The host uses them to pick a commit protocol instead of falling back
  to `UnsafeCommitHandler` for unknown schemes (lance#9591's main safety concern).
* **What deliberately does not cross**: `Extensions` (keyed by `TypeId`, which
  differs per binary), `GetResultPayload::File` (file descriptors; the producer turns
  it into a stream), and tokio handles.
* **Paths** cross as `object_store` path strings (already encoded, `/`-delimited),
  validated with `Path::parse` on arrival.

### 3.6 Zero cost when it turns out not to be needed

`import_store` compares the vtable pointer with its own static vtable. If the store
was exported by the same adapter module in the same binary, it returns the original
`Arc<dyn ObjectStore>` and makes no ABI calls. This covers lance#8522's lockstep case
for free, without a side table. (datafusion#24733 needs a side table keyed on the
wrapper address because `ObjectStore` has no `Any` supertrait.)

## 4. Prototype results (this repo; layout in the top-level README)

| Piece | Built with |
| --- | --- |
| `examples/rust-plugin/` (cdylib): a hand-written `CountingStore` over `InMemory`/`LocalFileSystem`, served via `OsiStoreFactory` for `demo://` and `demofs://` | **rustc 1.85.1, object_store 0.13.2**, own tokio |
| `tests/interop/`: loads the plugin with libloading and uses it as `Arc<dyn object_store::ObjectStore>` | **rustc 1.97.1, object_store 0.14.1**, own tokio |
| `examples/c-consumer/`: the same plugin from C, using only the header | gcc, pthreads |
| `examples/c-producer/`: a read-only store written in C (the shape tustvold sketched in #286), used by `tests/interop` | gcc, no threads |

`tests/interop` passes every check: put/get/range/suffix/get_ranges (consumer-side coalescing)/head; attributes and user
metadata; `AlreadyExists`/`Precondition`/`NotModified`/`NotFound` arrive as the
right variants; paginated list of 2501 objects; `list_with_offset`;
`list_with_delimiter`; a 17 MiB multipart upload through `WriteMultipart`; abort;
copy/copy_if_not_exists/rename/delete_stream; 2000 gets with 256 in flight across
the two runtimes; 64 MiB streaming from a `File` payload; 100 futures and streams
dropped mid-flight; **reverse direction** (the 1.85/0.13 plugin consumes a 1.97/0.14
host store); and the same-binary fast path. Against the C producer it checks get, range get
and head, and that its `NOT_IMPLEMENTED` put and list arrive as
`Error::NotImplemented`. The C consumer checks that the struct
layouts match (56/120-byte vtables) and runs put / conditional put / get / not-found.

**Python** (`examples/python/`, details in its README): two maturin wheels.
`osi_demo_store` is built with rustc 1.85, pyo3 0.25 and object_store 0.13;
`osi_reader` with rustc 1.97, pyo3 0.29 and object_store 0.14 plus 0.13, because
the published `parquet` crate still uses 0.13. They exchange stores and factories
via `__osi_object_store__` capsules. Covered: asyncio `await`/`async for` (200
concurrent 50 ms gets in 64 ms), parquet range reads into pyarrow via the
Arrow C Stream interface, factory registration, the reverse direction, and
refcounted lifetimes after the Python objects are gone. An in-memory store
through the ABI streams at the same speed as the consumer's native store (~6.4 GB/s).
The consumer wheel also shows a less obvious benefit: **one binary can use the same
foreign store as both object_store 0.14 (its own API) and 0.13 (parquet)**, so the
ABI also resolves version skew *inside* a single dependency tree.

Run everything with `scripts/check-all.sh`. Each example/test directory pins its
toolchain in `rust-toolchain.toml`. The library crates also have in-process tests:
a C-header-vs-Rust layout check, and object_store 0.13 ↔ 0.14 round trips within one
test binary.

## 5. How the ecosystem would plug in

**Python**, mirroring the Arrow PyCapsule Interface (`__arrow_c_stream__`):

```python
class S3Store:                      # e.g. obstore, or any plugin wheel
    def __osi_object_store__(self, requested_version=None) -> PyCapsule: ...
class HdfsPlugin:
    def __osi_object_store_factory__(self, requested_version=None) -> PyCapsule: ...

lance.dataset("s3://bucket/ds", store=obstore.store.S3Store(...))      # instance
polars.register_object_store_factory(hdfs_plugin)                     # scheme
lance.register_object_store_factory(hdfs_plugin)                      # same plugin
```

Unlike Arrow's move-out capsules, an OSI capsule is **shared**: the consumer calls
`vtable->clone` to take its own reference, and the capsule destructor releases the
original. One obstore object can then feed Lance, Polars and DataFusion at once.
The capsule pointer is only valid while the capsule object lives. The prototype hit
exactly this use-after-free (cloning after the capsule was dropped), so the spec
must state it explicitly and helper crates should make the mistake impossible.

**Rust integrations** take a handful of lines each, since all three registries already exist:

* **Lance**: `impl ObjectStoreProvider for ForeignFactory`. `new_store` calls
  `factory.new_store(url, storage_options)` and wraps the result in
  `lance_io::ObjectStore`, with the store prefix taken from `cache_key`. The commit
  handler comes from the capabilities. `PyObjectStoreProvider::from_capsule` can
  keep its name but accept `osi_object_store_factory` capsules, and the lockstep
  requirement goes away.
* **Polars**: `impl ExtObjectStoreBuilder for ForeignFactory`. `build` is sync, but
  blocking on an OSI completion is safe (the producer runs on its own threads), and
  `stable_cache_key` maps to `cache_key`.
* **DataFusion**: `datafusion-ffi` could carry an `OsiStore` inside `FFI_ObjectStore`
  instead of its own stabby types. That would drop the "must agree on the
  `object_store` version" requirement from datafusion#24733.
* **obstore**: implement `__osi_object_store__` on every store class, using
  `export_store`. This one change would make obstore the universal configuration
  front end for every Rust-backed Python data library, which is the sharing that
  kylebarron's `pyo3-object_store` cannot provide today.
* **Native plugins**: `osi_get_store_factory_v1` for dlopen, but only from paths
  the user configures explicitly. A dataset URI must never trigger a library load.

## 6. Open questions / next steps

1. **Home and governance** (tustvold's main point in #286). This is mostly
   non-technical. A neutral repo containing the header, a prose spec, the
   adapter crate, a pyo3 helper and a **conformance suite** (the host checks
   above, generalised: N-writer create races, cancellation races, backpressure,
   leak checks under ASan/Miri) seems like the right vehicle. Candidate early
   adopters: obstore (export), Lance (consume; it has the open RFC), Polars (has
   `ExtObjectStoreBuilder`), datafusion-ffi.
2. **Optional sub-interfaces for v1.x** (appended functions, `NOT_IMPLEMENTED` by
   default): conditional deletes (upstream PR
   [object_store#864](https://github.com/apache/arrow-rs-object-store/pull/864)
   `delete_opts` is open right now, which shows how often the trait moves), batch
   delete (S3 DeleteObjects, since v1 deletes one key per call),
   `Signer` (presigned URLs), `MultipartStore` (explicit part IDs for distributed
   writers), native pagination tokens, a native multi-range `get_ranges` (removed
   from v1 to keep the core small; parquet scans measured ~5–10% slower without
   it), and object tags (S3 tagging; not transported in v1).
3. **Per-request context**: a borrowed key/value bag for tracing IDs and IO stats
   (Daft threads an `IOStatsRef` through every call).
4. **Credential refresh**: Polars' Python credential providers need a host callback
   (`OsiCredentialProvider`) that the producer can call. This could be a v1.1
   factory option.
5. **Hardening the adapter**: wrap every `extern "C"` entry point in
   `catch_unwind` (today a panic aborts, which is sound but unfriendly), fuzz the
   `struct_size` paths, and add layout tests that compare `size_of`/`offset_of`
   against the C header via bindgen.
6. **Threads per plugin**: every producer brings a runtime. If that becomes a
   problem, a v1.x host-provided executor (`spawn(fn, ctx)`) would let plugins borrow
   the host's threads without sharing tokio.
7. Never unload plugin libraries in v1. Native plugins are trusted in-process code,
   and descriptor checks are not a sandbox.
