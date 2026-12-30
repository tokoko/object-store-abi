# DataFusion example

[DataFusion](https://datafusion.apache.org) reading and writing S3 through the
[`object_store` driver](../../drivers/object-store), loaded at run time. It is the same unmodified
library that `osi_driver_manager` loads from Python.

A loaded driver becomes an ordinary `Arc<dyn ObjectStore>`, so DataFusion needs no changes:

```rust
let factory = unsafe { ForeignFactory::try_new(load_driver("/path/to/driver.so")?)? };
let store = factory.new_store("s3://bucket", &options).await?;
ctx.runtime_env().register_object_store(&Url::parse("s3://bucket")?, store);
```

Open the bucket itself, without a prefix, because DataFusion passes complete keys. The `object_store`
version has to be one that `object_store_abi_adapter` supports and DataFusion uses (0.14 for
DataFusion 56). The driver may use another one.

## Running it

Needs Docker and curl. The first build takes over ten minutes. From the repository root:

```sh
(cd drivers/object-store && cargo build --release)
(cd examples/datafusion && cargo build --release)
export OBJECT_STORE_DRIVER=$PWD/drivers/object-store/target/release/libosi_driver_object_store.so
examples/rustfs/with-rustfs.sh examples/datafusion/target/release/osi_datafusion_example
```

It writes a Parquet table to RustFS and queries it, then runs the same queries with DataFusion's usual
compiled-in S3 client, checks that the results match, and prints both timings.
