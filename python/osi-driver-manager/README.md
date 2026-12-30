# osi_driver_manager

Loads object store drivers from Python. A driver is a shared library that exports
`osi_get_store_factory_v1` (see [`spec/object_store_abi.h`](../../spec/object_store_abi.h)).
It needs no Python bindings and can be written in any language.

```python
import osi_driver_manager

store = osi_driver_manager.connect("demo://bucket", driver="/path/to/libexample_rust_plugin.so")
await store.put("hello.txt", b"hi")
await store.get("hello.txt")
```

* Extra keyword arguments go to the driver as string options: `connect(url, driver=..., region="eu-west-1")`.
* `osi_driver_manager.Driver(path)` loads a driver once, for several stores. `driver.schemes` lists its URL schemes.
* Stores implement `__osi_object_store__`, and drivers `__osi_object_store_factory__`, so packages that
  accept those capsules can use them. `osi_driver_manager.Store(obj)` wraps another package's store.
* `connect` blocks until the driver has created the store. All I/O methods are async.
* Keys are used exactly as given. Empty keys, and keys with a leading or trailing `/`, raise `ValueError`.

## fsspec

`osi_driver_manager.fsspec` puts an fsspec filesystem on any driver, so pandas, pyarrow, dask and
others can use it. Install `fsspec` as well (`osi_driver_manager[fsspec]`).

```python
from osi_driver_manager.fsspec import connect

fs = connect("demo://bucket", driver="/path/to/libexample_rust_plugin.so")
df.to_parquet("data/t.parquet", filesystem=fs)
```

* Paths are keys relative to the root of the store, not URLs. `OSIFileSystem(store)` wraps an open store.
* Files over 8 MiB are uploaded in parts. `"xb"` buffers the whole file, since only a single put can be conditional.
* Every read passes through Python. Libraries that accept `__osi_object_store__` capsules avoid that.
* Filesystems hold a live store, so they cannot be pickled (as dask's distributed scheduler needs).

## Notes

Loading a driver runs its native code, so the path is always explicit and never derived from the URL.
Drivers are never unloaded.

For real storage, see the [`object_store` driver](../../drivers/object-store).

Not there yet: finding drivers by name or scheme, standard option names, a sync API outside
fsspec, and rename.

`scripts/check-all.sh` builds the example drivers and runs the tests.
