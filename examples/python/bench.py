"""Overhead of doing I/O through a *second* Rust library via OSI, compared with
one Rust library doing all of its own I/O.

Three ways to get the same store into `osi_reader`:

  native     osi_reader's own object_store LocalFileSystem/InMemory; no ABI.
  abi-self   osi_reader's own store, but forced through the ABI (same binary,
             same tokio runtime): isolates the marshalling cost.
  two-libs   the store lives in osi_demo_store (other rustc/pyo3/object_store,
             its own tokio runtime): the real cross-library setup.

Every case is measured twice: with the loop running inside Rust (one Python
call per run; shows store + ABI cost) and with one Python `await` per
operation (what a Python user sees). Each number is the median of several runs.
"""

import asyncio
import os
import statistics
import sys
import tempfile
import time

import pyarrow as pa
import pyarrow.parquet as pq

import osi_demo_store
import osi_reader as r

REPS = int(os.environ.get("REPS", "5"))
SMALL, N_SMALL = 4096, 2000
BIG = 64 << 20
RANGE_FILE = 256 << 20


def threads():
    return len(os.listdir("/proc/self/task"))


def threads_by_name():
    names = {}
    for tid in os.listdir("/proc/self/task"):
        with open(f"/proc/self/task/{tid}/comm") as f:
            name = f.read().strip()
        names[name] = names.get(name, 0) + 1
    return names


async def median(fn):
    await fn()  # warm-up
    return statistics.median([await fn() for _ in range(REPS)])


async def py_seq(store, paths):
    t = time.perf_counter()
    for p in paths:
        await store.get(p)
    return time.perf_counter() - t


async def py_concurrent(store, paths, concurrency):
    sem = asyncio.Semaphore(concurrency)

    async def one(p):
        async with sem:
            await store.get(p)

    t = time.perf_counter()
    await asyncio.gather(*(one(p) for p in paths))
    return time.perf_counter() - t


async def py_big(store, path, n=5):
    t = time.perf_counter()
    for _ in range(n):
        await store.get(path)
    return time.perf_counter() - t


def fmt_us(sec, n):
    return f"{sec / n * 1e6:7.1f} µs"


def fmt_kops(sec, n):
    return f"{n / sec / 1e3:7.1f} k/s"


def fmt_gibs(sec, nbytes):
    return f"{nbytes / sec / (1 << 30):7.2f} GiB/s"


def fmt_ms(sec, _):
    return f"{sec * 1e3:7.1f} ms"


async def populate(store, kind, root):
    small = [f"small/{i:06}" for i in range(N_SMALL)]
    await r.bench_put(store, "small", N_SMALL, SMALL, 64)
    await store.put("big.bin", os.urandom(BIG))
    await store.put("range.bin", os.urandom(RANGE_FILE))
    return small


async def main():
    root = tempfile.mkdtemp(prefix="osi-bench-")
    t0 = threads()
    print(f"python {sys.version.split()[0]}, {os.cpu_count()} CPUs, REPS={REPS}, "
          f"OSI_RUNTIME_THREADS={os.environ.get('OSI_RUNTIME_THREADS', '2 (default)')}")
    print(f"files live in {root} (page cache: this measures software overhead, not the SSD)\n")

    # File-backed stores all see the same directory.
    fs = {
        "native": r.Store.local(root),
        "abi-self": r.Store.local(root, force_abi=True),
    }
    t_native = threads()
    fs["two-libs"] = r.Store(osi_demo_store.Store.local(root, plain=True))
    small = await populate(fs["native"], "fs", root)

    mem = {
        "native": r.Store.memory(),
        "abi-self": r.Store.memory(force_abi=True),
        "two-libs": r.Store(osi_demo_store.Store.memory()),
    }
    for s in mem.values():
        await populate(s, "mem", None)
    t_all = threads()

    table = pa.table({
        "id": pa.array(range(2_000_000), pa.int64()),
        "value": pa.array([i * 0.5 for i in range(2_000_000)], pa.float64()),
        "label": pa.array([f"row-{i % 1000}" for i in range(2_000_000)]),
    })
    os.makedirs(f"{root}/data", exist_ok=True)
    pq.write_table(table, f"{root}/data/t.parquet", row_group_size=200_000)

    many = (small * 3)[:5000]
    cases = [
        # (section, label, fn(store) -> seconds, formatter, work, backends)
        ("Rust loop", "GET 4 KiB, 1 in flight", lambda s: r.bench_get(s, many, 1), fmt_us, len(many), "both"),
        ("Rust loop", "GET 4 KiB, 64 in flight", lambda s: r.bench_get(s, many * 4, 64), fmt_kops, len(many) * 4, "both"),
        ("Rust loop", "range 4 KiB random, 1 in flight", lambda s: r.bench_range(s, "range.bin", RANGE_FILE, 4096, 5000, 1), fmt_us, 5000, "both"),
        ("Rust loop", "range 4 KiB random, 64 in flight", lambda s: r.bench_range(s, "range.bin", RANGE_FILE, 4096, 20000, 64), fmt_kops, 20000, "both"),
        ("Rust loop", "range 1 MiB random, 16 in flight", lambda s: r.bench_range(s, "range.bin", RANGE_FILE, 1 << 20, 1000, 16), fmt_gibs, 1000 << 20, "both"),
        ("Rust loop", "GET 64 MiB, 1 in flight", lambda s: r.bench_get(s, ["big.bin"] * 8, 1), fmt_gibs, 8 * BIG, "both"),
        ("Rust loop", "PUT 4 KiB, 64 in flight", lambda s: r.bench_put(s, f"put/{time.monotonic_ns()}", 5000, SMALL, 64), fmt_kops, 5000, "both"),
        ("Python await", "GET 4 KiB, sequential awaits", lambda s: py_seq(s, small), fmt_us, len(small), "both"),
        ("Python await", "GET 4 KiB, 64 in flight (gather)", lambda s: py_concurrent(s, many, 64), fmt_kops, len(many), "both"),
        ("Python await", "GET 64 MiB -> bytes", lambda s: py_big(s, "big.bin"), fmt_gibs, 5 * BIG, "both"),
    ]

    async def parquet(store, columns):
        t = time.perf_counter()
        pa.table(await r.read_parquet(store, "data/t.parquet", columns=columns))
        return time.perf_counter() - t

    cases += [
        ("Parquet (2M rows)", "full read -> pyarrow", lambda s: parquet(s, None), fmt_ms, None, "fs"),
        ("Parquet (2M rows)", "projection ['id']", lambda s: parquet(s, ["id"]), fmt_ms, None, "fs"),
    ]

    names = list(fs)
    print(f"| {'section':<17} | {'operation':<34} | {'backend':<7} | " + " | ".join(f"{n:>14}" for n in names) + " | two-libs vs native |")
    print("|" + "---|" * (4 + len(names) + 1))
    for section, label, fn, fmt, work, backends in cases:
        for backend, stores in (("fs", fs), ("memory", mem)):
            if backends == "fs" and backend != "fs":
                continue
            secs = {n: await median(lambda s=stores[n]: fn(s)) for n in names}
            ratio = secs["two-libs"] / secs["native"]
            cells = " | ".join(f"{fmt(secs[n], work):>14}" for n in names)
            print(f"| {section:<17} | {label:<34} | {backend:<7} | {cells} | {ratio:17.2f}x |", flush=True)

    print(f"\nthreads at the end, by name: {threads_by_name()}")
    print("  tokio-runtime-w*: osi_reader's runtime (workers + blocking pool);"
          " osi-producer: osi_demo_store's runtime (2 workers + blocking pool)."
          " Idle blocking threads exit after 10 s.")
    for mod in (r, osi_demo_store):
        so = mod.__file__ if mod.__file__.endswith(".so") else next(
            os.path.join(os.path.dirname(mod.__file__), f) for f in os.listdir(os.path.dirname(mod.__file__)) if f.endswith(".so"))
        print(f"{mod.__name__}: {os.path.getsize(so) / 1e6:.1f} MB shared object")


asyncio.run(main())
