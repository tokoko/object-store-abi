# osi_driver_object_store

A native driver for S3 (and compatible servers), GCS, Azure, HTTP and local files. It wraps the
[`object_store`](https://docs.rs/object_store) crate and has no language bindings: load
`libosi_driver_object_store.so` with `osi_driver_manager`, or call `osi_get_store_factory_v1` from any
language.

```sh
cd drivers/object-store && cargo build --release   # target/release/libosi_driver_object_store.so
```

```python
store = osi_driver_manager.connect("s3://bucket/some/prefix", driver="libosi_driver_object_store.so", region="eu-west-1")
```

A path in the URL becomes the root of the store: keys are relative to it.

## Options

These names belong to this driver, not to `object_store`. They are a first proposal for names that
other drivers can share. An unknown option is an error.

| URL | Credentials | Settings |
| --- | --- | --- |
| `s3://bucket`, `s3a://` | `access_key_id`, `secret_access_key`, `session_token`, `anonymous` | `region`, `endpoint`, `path_style` (default true), `conditional_put` |
| `gs://bucket` | `service_account_file`, `service_account_json`, `bearer_token`, `anonymous` | `endpoint` |
| `az://container`, `abfs://`, `abfss://` | `account_key`, `sas_token`, `bearer_token`, `tenant_id` + `client_id` + `client_secret`, `anonymous` | `account_name`, `endpoint` |
| `http://`, `https://` | none | none |
| `file:///existing/dir` | none | none |

All except `file` also take `allow_http`, `timeout` and `connect_timeout` (such as `"30s"`), and `max_retries`.

* **Credentials** come from the environment (`AWS_*`, `GOOGLE_*`, `AZURE_*`) or the platform if none are
  given. Once any credential option is given, all credentials in the environment are ignored; region,
  endpoint and client settings are still read from there. Credentials in URLs are rejected.
* **`allow_http=true`** is needed for an `http://` endpoint, since requests are then not encrypted.
* **`path_style=false`** puts the bucket into the host name of the endpoint: `https://bucket.host/key`.
* **`conditional_put`** says whether the server honours `If-None-Match` and `If-Match`. A server that
  ignores them would overwrite existing objects. With a custom `endpoint`, the driver therefore reports
  `put_create` and `put_update` only if you pass `true`; without it, conditional puts are still sent.
  `false` makes them fail with "not implemented".

## Tests

`tests/test_config.py` needs no server. `tests/test_rustfs.py` runs against RustFS, including fsspec's
own conformance suite; see [`examples/rustfs`](../../examples/rustfs). GCS and Azure are only tested as
far as configuration: no request has been made to either.
