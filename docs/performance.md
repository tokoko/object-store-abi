# Performance: I/O through a second library vs. doing it yourself

Question: a Python program uses `osi_reader` (rustc 1.97, pyo3 0.29, object_store
0.14), and the store lives in `osi_demo_store` (rustc 1.85, pyo3 0.25, object_store
0.13, its own tokio). What does that cost compared with `osi_reader` doing all
I/O with its own object_store?

Reproduce: `examples/python/bench.py` (after `scripts/check-all.sh` has built the
wheels). Laptop (Intel Core Ultra 7 258V, 4 usable cores, frequency scaling on),
files in the page cache. This measures **software overhead, not storage**; run-to-run
noise is about ±10%.

Three ways to give `osi_reader` the same data:

* **native**: `osi_reader`'s own `LocalFileSystem` / `InMemory`, no ABI.
* **abi-self**: the same store forced through the ABI inside one binary and
  runtime. Isolates the marshalling cost.
* **two-libs**: the store lives in `osi_demo_store`. The real setup.

## Results (median of 5)

Slowdown columns are time ratios against native (>1 = slower). In-memory rows
contain no I/O, so they show pure per-operation overhead. In-memory "GiB/s"
figures are not bandwidth: those reads hand over a refcounted buffer without copying.

| | operation | backend | native | abi-self | two-libs | abi-self / native | two-libs / native |
|---|---|---|---|---|---|---|---|
| Rust loop | GET 4 KiB, 1 in flight | fs | 27.2 µs | 29.8 µs | 29.5 µs | 1.10x | 1.08x |
| | | memory | 0.5 µs | 1.2 µs | 1.0 µs | 2.4x | 1.9x |
| | GET 4 KiB, 64 in flight | fs | 180 k/s | 118 k/s | 117 k/s | 1.52x | 1.54x |
| | | memory | 1877 k/s | 1016 k/s | 990 k/s | 1.85x | 1.90x |
| | range 4 KiB random, 1 in flight | fs | 24.8 µs | 30.9 µs | 37.3 µs | 1.25x | 1.50x |
| | | memory | 0.4 µs | 1.1 µs | 1.2 µs | 2.8x | 3.1x |
| | range 4 KiB random, 64 in flight | fs | 166 k/s | 116 k/s | 126 k/s | 1.43x | 1.32x |
| | | memory | 2312 k/s | 1085 k/s | 969 k/s | 2.13x | 2.39x |
| | range 1 MiB random, 16 in flight | fs | 28.1 GiB/s | 26.5 GiB/s | 25.9 GiB/s | 1.06x | 1.08x |
| | | memory | 2397 GiB/s | 953 GiB/s | 886 GiB/s | 2.5x | 2.7x |
| | GET 64 MiB, 1 in flight | fs | 4.88 GiB/s | 4.40 GiB/s | 4.49 GiB/s | 1.11x | 1.09x |
| | | memory | 60445 GiB/s | 26080 GiB/s | 22813 GiB/s | 2.3x | 2.6x |
| | PUT 4 KiB, 64 in flight | fs | 45.8 k/s | 42.1 k/s | 45.4 k/s | 1.09x | 1.01x |
| | | memory | 1388 k/s | 722 k/s | 711 k/s | 1.92x | 1.95x |
| Python `await` | GET 4 KiB, sequential awaits | fs | 112 µs | 114 µs | 127 µs | 1.02x | 1.14x |
| | | memory | 71 µs | 71 µs | 61 µs | 1.00x | 0.86x |
| | GET 4 KiB, 64 in flight (gather) | fs | 25.2 k/s | 24.0 k/s | 24.5 k/s | 1.05x | 1.03x |
| | | memory | 26.1 k/s | 26.6 k/s | 26.5 k/s | 0.98x | 0.98x |
| | GET 64 MiB → `bytes` | fs | 2.88 GiB/s | 2.77 GiB/s | 2.63 GiB/s | 1.04x | 1.10x |
| | | memory | 6.70 GiB/s | 7.18 GiB/s | 7.13 GiB/s | 0.93x | 0.94x |
| Parquet (2M rows) | full read → pyarrow | fs | 63.5 ms | 57.1 ms | 62.0 ms | 0.90x | 0.98x |
| | projection `['id']` | fs | 25.7 ms | 25.0 ms | 27.8 ms | 0.97x | 1.08x |

## What it means

**Fixed cost per operation is about 0.5–1 µs of latency and about 2 µs of CPU.** The
in-memory rows contain no I/O at all, so they are pure overhead: 0.5 µs native
against 1.0 µs across libraries at one op in flight, and roughly half the peak ops/s
when saturated. abi-self ≈ two-libs everywhere. So the cost is the ABI hop itself
(task spawn, completion, allocations); neither the second tokio runtime nor its
2 worker threads is the bottleneck.

**Against real I/O it mostly disappears:**

* local page-cache reads ≥ 1 MiB, parquet scans, writes: within noise to 10%
* small (4 KiB) local reads: +2–12 µs at low concurrency. At saturation (well
  above 100k IOPS from page cache) peak throughput drops about 35%, because each
  operation costs about 2 µs more CPU across two runtimes. This is the only regime
  where the overhead is visible. It matters for something like Lance random row
  access on a hot NVMe cache, at very high IOPS.
* object storage (S3/GCS/Azure, 10–100 ms per request): about 1 µs is ≤ 0.01%

**From Python, the ABI is invisible.** One `await` on a pyo3-async-runtimes
future costs 60–110 µs and caps out at about 25k ops/s, which is roughly 100 times
the ABI cost. Native and two-libs are indistinguishable at the Python level (the
0.86x–1.14x spread is noise). Keep per-operation loops in Rust (as `read_parquet`
does) and the remaining cost is the ~1 µs above.

**Zero-copy holds:** large in-memory reads through the ABI hand over a
refcounted buffer. The `bytes` conversion at the Python boundary costs the same
in every column.

## Where it went wrong first (and what it says about the design)

The first run had large file reads **6–13x slower** across the ABI (64 MiB:
4.6 → 0.8 GiB/s). Natively, `GetResult::bytes()` reads a local file range with
one blocking read. File descriptors deliberately don't cross the ABI, so the
exporting side converted `GetResultPayload::File` with `into_stream()`, which
issues one blocking task per 8 KiB chunk. The adapter now:
* reads file ranges up to 8 MiB in one call and returns them complete
* streams larger files in 4 MiB chunks
* collects network streams up to 1 MiB in full

Lesson: **the exporting side owns the read strategy**, and a naive one costs far
more than the ABI itself.

## Resource costs of a second library

* **Threads**: each library brings its own runtime. The adapter's default runtime has 2
  workers (`OSI_RUNTIME_THREADS`) plus a tokio blocking pool. That pool grows on
  demand: up to 512 threads under heavy `LocalFileSystem` load, reaped after 10 s
  idle. The consumer's own runtime does the same: the run ended with 514
  `osi_reader` threads and 113 `osi_demo_store` threads, all idle.
* **Binary size**: the producer `.so` is 2.6 MB (its own tokio, object_store, …),
  the consumer 13.4 MB (it also carries arrow/parquet).
* **Not shared across the boundary**: allocators (each buffer is freed by its
  owner's `release`), runtimes, and thread-locals.

## A benefit that doesn't show up in this benchmark

Today, every library that "does its own I/O" builds its own HTTP connection pool,
DNS cache and credential cache for the same bucket. One OSI store shared by
Lance, Polars and DataFusion in a single process means **one** pool, one set of
credentials and one place to configure retries. Against real object storage that
is likely to outweigh the ~1 µs per request.
