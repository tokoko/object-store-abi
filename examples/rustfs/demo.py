"""One native driver, one RustFS bucket, several Python libraries.

Run it with examples/rustfs/with-rustfs.sh; see the README next to this file.
"""

import asyncio
import os

import duckdb
import pandas as pd

import osi_driver_manager
from osi_driver_manager.fsspec import OSIFileSystem

DRIVER = os.environ["OBJECT_STORE_DRIVER"]


def section(title):
    print(f"\n== {title}")


section("connect")
store = osi_driver_manager.connect(
    f"s3://{os.environ['RUSTFS_BUCKET']}/demo",  # keys are relative to demo/
    driver=DRIVER,
    endpoint=os.environ["RUSTFS_ENDPOINT"],
    access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
    secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
    allow_http=True,  # the endpoint is http://
    conditional_put=True,  # RustFS honours If-None-Match; tests/test_rustfs.py checks it
)
print(store)
print("capabilities:", store.capabilities())


async def basics():
    section("asyncio API")
    await store.put("hello.txt", b"hello RustFS")
    print("get:  ", await store.get("hello.txt"))
    print("range:", await store.get_range("hello.txt", 6, 12))
    print("head: ", await store.head("hello.txt"))

    section("8 writers race to create the same commit file")
    results = await asyncio.gather(
        *[store.put_if_absent("_log/0001.json", f"writer {i}".encode()) for i in range(8)],
        return_exceptions=True,
    )
    won = [i for i, r in enumerate(results) if not isinstance(r, Exception)]
    print(f"winners: {won}, content: {await store.get('_log/0001.json')}")
    assert len(won) == 1


asyncio.run(basics())

section("pandas, through fsspec")
fs = OSIFileSystem(store)
df = pd.DataFrame({"id": range(100_000), "country": [("GE", "NL", "US")[i % 3] for i in range(100_000)]})
df["amount"] = df["id"] * 0.5
df.to_parquet("sales", filesystem=fs, partition_cols=["country"])
print("\n".join(fs.find("sales")))
print(pd.read_parquet("sales", filesystem=fs, filters=[("country", "==", "GE")]).head(3))

section("DuckDB, through fsspec")
con = duckdb.connect()
con.register_filesystem(fs)
query = "SELECT country, count(*) AS n, sum(amount) AS total FROM read_parquet('osi://sales/**/*.parquet') GROUP BY country ORDER BY country"
print(con.sql(query))
con.sql(f"COPY ({query}) TO 'osi://report.csv' (HEADER)")
print(fs.cat_file("report.csv").decode())

section("another compiled package, through a capsule (no Python in the read path)")
try:
    import osi_reader  # examples/python/osi-reader; built by scripts/check-all.sh
except ImportError:
    print("skipped: osi_reader is not installed")
else:
    import pyarrow as pa

    async def read():
        # osi_reader knows nothing about this driver, S3 or RustFS.
        path = fs.find("sales/country=NL")[0]
        return pa.table(await osi_reader.read_parquet(osi_reader.Store(store), path, columns=["amount"]))

    table = asyncio.run(read())
    print(f"read {table.num_rows} rows of {table.column_names}")

print("\nRUSTFS DEMO PASSED")
