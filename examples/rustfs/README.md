# RustFS example

Uses the [`object_store` driver](../../drivers/object-store) with [RustFS](https://github.com/rustfs/rustfs),
an S3-compatible server: the asyncio API, racing conditional writes, pandas and DuckDB through fsspec,
and a separately compiled package through a capsule.

Needs Docker and curl (7.75 or later). `scripts/check-all.sh` builds everything and runs the demo. Once
it has, run the demo alone from the repository root:

```sh
export OBJECT_STORE_DRIVER=$PWD/drivers/object-store/target/release/libosi_driver_object_store.so
examples/rustfs/with-rustfs.sh examples/python/.venv/bin/python examples/rustfs/demo.py
```

`with-rustfs.sh COMMAND` starts a throwaway server on a free loopback port, creates a bucket, runs the
command with `RUSTFS_*` variables pointing at it, and removes the container and its data. To explore:

```sh
examples/rustfs/with-rustfs.sh examples/python/.venv/bin/python -i examples/rustfs/demo.py
```
