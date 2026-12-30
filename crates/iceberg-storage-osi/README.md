# iceberg-storage-osi

[iceberg-rust](https://github.com/apache/iceberg-rust) storage on object store drivers loaded at run
time. It implements iceberg's `StorageFactory` and `Storage`, so iceberg itself is unchanged.

```rust
let catalog = MemoryCatalogBuilder::default()
    .with_storage_factory(Arc::new(OsiStorageFactory::new("/path/to/libosi_driver_object_store.so")))
    .load("demo", properties)
    .await?;
```

**This branch** builds against the unreleased iceberg-rust commit `b2e9075` instead of 0.11, for
projects that pin that commit.

## Properties

* **S3:** `s3.endpoint`, `s3.region`, `client.region`, `s3.access-key-id`, `s3.secret-access-key`,
  `s3.session-token`, `s3.path-style-access` and `s3.allow-anonymous` are translated to driver options.
  As elsewhere in Iceberg, addressing is virtual-hosted unless `s3.path-style-access=true`.
* **Any driver option** can be given as `osi.<option>`, such as `osi.max_retries`. GCS and Azure need
  this: `gcs.*` and `adls.*` are not translated yet, and are errors.
* **Unsupported:** server-side encryption (`s3.sse.type`) and `client.assume-role.arn` are errors, not
  ignored. Unrelated properties are ignored, since catalogs pass all of theirs.

## Notes

* A `FileIO` is serialized with the path of its driver, which must exist where it is deserialized. Loading
  a driver runs its code, so only deserialize a `FileIO` from a source you trust. The properties, with any
  credentials, are included.
* Deletes are one request per file, 32 at a time. The ABI has no batch delete, so expiring many
  snapshots on S3 is slower than with a client that has.
* `delete_prefix` refuses a whole bucket.

## Trying it

`tests/storage.rs` needs `OBJECT_STORE_DRIVER`, and covers S3 only when run through `with-rustfs.sh`.
From the repository root, with Docker running:

```sh
(cd drivers/object-store && cargo build --release)
export OBJECT_STORE_DRIVER=$PWD/drivers/object-store/target/release/libosi_driver_object_store.so
cd crates/iceberg-storage-osi
../../examples/rustfs/with-rustfs.sh cargo test
../../examples/rustfs/with-rustfs.sh cargo run --example rustfs
```
