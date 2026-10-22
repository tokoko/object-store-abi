"""Two independently built Rust/PyO3 wheels exchanging object stores.

  osi_demo_store  -- rustc 1.85, pyo3 0.25, object_store 0.13  (provides stores)
  osi_reader      -- rustc 1.97, pyo3 0.29, object_store 0.14  (consumes stores,
                     + object_store 0.13 internally, via the parquet crate)

Neither links against the other; stores travel as `__osi_object_store__` capsules.
"""

import asyncio
import gc
import io
import tempfile
import time

import pyarrow as pa
import pyarrow.parquet as pq

import osi_demo_store
import osi_reader


def section(title):
    print(f"\n== {title}")


async def main():
    print(osi_demo_store.BUILD_INFO)
    print(osi_reader.BUILD_INFO)
    tmp = tempfile.mkdtemp(prefix="osi-py-")

    section("producer store -> consumer, via capsule")
    produced = osi_demo_store.Store.local(tmp, latency_ms=50)
    store = osi_reader.Store(produced)
    print(store)
    print("capabilities:", store.capabilities())

    section("async put/get across the boundary")
    etag = await store.put("hello.txt", b"hello from Python, stored by a rustc 1.85 wheel")
    print("put e_tag:", etag)
    print("get:", await store.get("hello.txt"))
    print("head:", await store.head("hello.txt"))
    print("range:", await store.get_range("hello.txt", 0, 5))

    section("concurrency: 200 gets against a store with 50 ms latency")
    t = time.perf_counter()
    bodies = await asyncio.gather(*[store.get("hello.txt") for _ in range(200)])
    elapsed = time.perf_counter() - t
    assert all(b == bodies[0] for b in bodies)
    print(f"200 gets in {elapsed * 1000:.0f} ms (sequential would be ~{200 * 50} ms)")
    assert elapsed < 2.0, elapsed
    print("producer-side stats:", produced.stats())

    section("structured errors become the right Python exceptions")
    try:
        await store.get("does/not/exist")
    except FileNotFoundError as e:
        print("FileNotFoundError:", e)
    await store.put_if_absent("manifest/v1", b"first writer wins")
    try:
        await store.put_if_absent("manifest/v1", b"second writer")
    except FileExistsError as e:
        print("FileExistsError:", e)
    assert await store.get("manifest/v1") == b"first writer wins"

    section("async streaming of a large file while the event loop stays responsive")
    big = bytes(range(256)) * (64 * 1024 * 4)  # 64 MiB
    await store.put("big.bin", big)
    ticks = 0

    async def heartbeat():
        nonlocal ticks
        while True:
            await asyncio.sleep(0.001)
            ticks += 1

    hb = asyncio.create_task(heartbeat())
    t = time.perf_counter()
    received, chunks = 0, 0
    async for chunk in store.get_stream("big.bin"):
        received += len(chunk)
        chunks += 1
    elapsed = time.perf_counter() - t
    hb.cancel()
    assert received == len(big)
    print(f"streamed {received >> 20} MiB in {chunks} chunks, {elapsed * 1000:.0f} ms; "
          f"event loop ticked {ticks}x meanwhile")

    section("parquet: pyarrow writes, the consumer's *parquet crate* reads via object_store 0.13")
    n = 1_000_000
    table = pa.table({
        "id": pa.array(range(n), pa.int64()),
        "value": pa.array([i * 0.5 for i in range(n)], pa.float64()),
        "label": pa.array([f"row-{i % 1000}" for i in range(n)]),
    })
    buf = io.BytesIO()
    pq.write_table(table, buf, row_group_size=100_000)
    file_size = len(buf.getvalue())
    await store.put("data/table.parquet", buf.getvalue())

    before = produced.stats()["bytes_read"]
    t = time.perf_counter()
    projected = pa.table(await osi_reader.read_parquet(store, "data/table.parquet", columns=["id"]))
    elapsed = time.perf_counter() - t
    fetched = produced.stats()["bytes_read"] - before
    assert projected.column("id").equals(table.column("id"))
    print(f"projection ['id']: {projected.num_rows} rows in {elapsed * 1000:.0f} ms, "
          f"fetched {fetched >> 10} KiB of a {file_size >> 10} KiB file")

    full = pa.table(await osi_reader.read_parquet(store, "data/table.parquet"))
    assert full.equals(table)
    print("full read equals what pyarrow wrote:", full.shape)

    section("scheme registration through a factory capsule")
    print("registered:", osi_reader.register_factory(osi_demo_store.Factory()))
    a = await osi_reader.open("demo://shared-bucket", {"latency_ms": "5"})
    b = await osi_reader.open("demo://shared-bucket")
    await a.put("x", b"written via a")
    print("b sees a's write:", await b.get("x"))
    print(a)

    section("reverse direction: the producer wheel uses a store implemented by the consumer")
    native = osi_reader.Store.memory()  # object_store 0.14 InMemory, lives in osi_reader
    copied = osi_demo_store.copy_object(produced, native, "data/table.parquet")
    print(f"osi_demo_store (0.13) copied {copied >> 10} KiB into {native}")
    again = pa.table(await osi_reader.read_parquet(native, "data/table.parquet", columns=["label"]))
    assert again.column("label").equals(table.column("label"))
    print("consumer reads the copy from its own store:", again.shape)

    section("pass-through and lifetimes")
    forwarded = osi_reader.Store(store)  # re-exports the original OsiStore, no double wrapping
    print(forwarded)
    del produced, store
    gc.collect()  # Python objects gone; the Rust store stays alive via OSI refcounts
    print("after del + gc:", await forwarded.get("hello.txt"))

    print("\nALL PYTHON CHECKS PASSED")


asyncio.run(main())
