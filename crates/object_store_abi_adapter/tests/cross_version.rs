//! In-process tests of the adapter: an object_store **0.13** store used as an
//! object_store **0.14** store (and vice versa) through the ABI, inside one
//! test binary. Cross-toolchain / cross-binary coverage lives in `tests/interop`.
//!
//! Run with `cargo test -p object_store_abi_adapter --all-features`.

use std::mem::size_of;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use object_store_0_13 as os13;
use object_store_0_14 as os14;
use object_store_abi_adapter::abi::*;
use object_store_abi_adapter::ops::OpFuture;
use object_store_abi_adapter::{default_runtime, v0_13, v0_14};
use os14::path::Path;
use os14::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion};

const ALL_CAPS: OsiCapabilities =
    OsiCapabilities(OsiCapabilities::PUT_CREATE | OsiCapabilities::PUT_UPDATE | OsiCapabilities::LIST_SORTED);

/// A 0.13 `InMemory` seen through the 0.14 API.
fn store_13_as_14() -> Arc<dyn ObjectStore> {
    let inner: Arc<dyn os13::ObjectStore> = Arc::new(os13::memory::InMemory::new());
    let raw = v0_13::export_store(inner, default_runtime(), ALL_CAPS);
    unsafe { v0_14::import_store(raw) }.unwrap()
}

#[tokio::test]
async fn read_write_roundtrip() {
    let store = store_13_as_14();
    let p = Path::from("dir/file.txt");
    store.put(&p, PutPayload::from_static(b"hello world")).await.unwrap();
    assert_eq!(store.get(&p).await.unwrap().bytes().await.unwrap(), "hello world");
    assert_eq!(store.get_range(&p, 6..11).await.unwrap(), "world");
    let ranges = store.get_ranges(&p, &[0..5, 6..11]).await.unwrap();
    assert_eq!(ranges, ["hello", "world"]);
    let meta = store.head(&p).await.unwrap();
    assert_eq!((meta.location, meta.size), (p, 11));
}

#[tokio::test]
async fn errors_keep_their_variant() {
    let store = store_13_as_14();
    let err = store.get(&Path::from("missing")).await.unwrap_err();
    assert!(matches!(err, os14::Error::NotFound { .. }), "{err}");

    let p = Path::from("manifest");
    let create = PutOptions { mode: PutMode::Create, ..Default::default() };
    let first = store.put_opts(&p, "v1".into(), create.clone()).await.unwrap();
    let err = store.put_opts(&p, "v1".into(), create).await.unwrap_err();
    assert!(matches!(err, os14::Error::AlreadyExists { .. }), "{err}");

    let stale = UpdateVersion { e_tag: Some("stale".into()), version: None };
    let opts = PutOptions { mode: PutMode::Update(stale), ..Default::default() };
    let err = store.put_opts(&p, "v2".into(), opts).await.unwrap_err();
    assert!(matches!(err, os14::Error::Precondition { .. }), "{err}");

    let fresh = UpdateVersion { e_tag: first.e_tag, version: None };
    let opts = PutOptions { mode: PutMode::Update(fresh), ..Default::default() };
    store.put_opts(&p, "v2".into(), opts).await.unwrap();
}

#[tokio::test]
async fn listing_spans_pages() {
    let store = store_13_as_14();
    for i in 0..2345 {
        store.put(&Path::from(format!("l/{i:05}")), "x".into()).await.unwrap();
    }
    store.put(&Path::from("l/sub/x"), "x".into()).await.unwrap();
    let all: Vec<_> = store.list(Some(&Path::from("l"))).try_collect().await.unwrap();
    assert_eq!(all.len(), 2346);
    let tail: Vec<_> =
        store.list_with_offset(Some(&Path::from("l")), &Path::from("l/02000")).try_collect().await.unwrap();
    assert_eq!(tail.len(), 345); // keys > offset: 02001..=02344 plus l/sub/x
    let level = store.list_with_delimiter(Some(&Path::from("l"))).await.unwrap();
    assert_eq!(level.objects.len(), 2345);
    assert_eq!(level.common_prefixes, [Path::from("l/sub")]);
}

#[tokio::test]
async fn multipart_copy_rename_delete() {
    let store = store_13_as_14();
    let p = Path::from("mp");
    let mut upload = store.put_multipart(&p).await.unwrap();
    for part in [b"aaa", b"bbb", b"ccc"] {
        upload.put_part(PutPayload::from_static(part)).await.unwrap();
    }
    upload.complete().await.unwrap();
    assert_eq!(store.get(&p).await.unwrap().bytes().await.unwrap(), "aaabbbccc");

    let (b, c) = (Path::from("b"), Path::from("c"));
    store.copy(&p, &b).await.unwrap();
    let err = store.copy_if_not_exists(&p, &b).await.unwrap_err();
    assert!(matches!(err, os14::Error::AlreadyExists { .. }), "{err}");
    store.rename(&b, &c).await.unwrap();
    assert!(store.head(&b).await.is_err());
    let deleted: Vec<_> = store
        .delete_stream(futures::stream::iter([p.clone(), c.clone()]).map(Ok).boxed())
        .try_collect()
        .await
        .unwrap();
    assert_eq!(deleted.len(), 2);
    assert!(store.head(&c).await.is_err());
}

#[tokio::test]
async fn reverse_direction_14_as_13() {
    use os13::ObjectStoreExt as _;
    let inner: Arc<dyn ObjectStore> = Arc::new(os14::memory::InMemory::new());
    let raw = v0_14::export_store(inner.clone(), default_runtime(), ALL_CAPS);
    let store13 = unsafe { v0_13::import_store(raw) }.unwrap();
    store13.put(&os13::path::Path::from("k"), "from 0.13".into()).await.unwrap();
    assert_eq!(inner.get(&Path::from("k")).await.unwrap().bytes().await.unwrap(), "from 0.13");
}

#[test]
fn same_module_import_returns_original_arc() {
    let local: Arc<dyn ObjectStore> = Arc::new(os14::memory::InMemory::new());
    let raw = v0_14::export_store(local.clone(), default_runtime(), ALL_CAPS);
    let back = unsafe { v0_14::import_store(raw) }.unwrap();
    assert!(Arc::ptr_eq(&local, &back));
}

#[tokio::test]
async fn capabilities_and_describe_cross() {
    let inner: Arc<dyn os13::ObjectStore> = Arc::new(os13::memory::InMemory::new());
    let raw = v0_13::export_store(inner, default_runtime(), ALL_CAPS);
    let store = unsafe { v0_14::ForeignStore::try_new(raw) }.unwrap();
    assert_eq!(store.capabilities(), ALL_CAPS);
    assert_eq!(store.to_string(), "InMemory");
}

#[tokio::test]
async fn dropping_streams_and_futures_is_safe() {
    let store = store_13_as_14();
    let p = Path::from("big");
    store.put(&p, vec![1u8; 8 << 20].into()).await.unwrap();
    for _ in 0..20 {
        let mut s = store.get(&p).await.unwrap().into_stream();
        s.next().await;
    }
    for _ in 0..20 {
        drop(store.get(&p)); // never polled
    }
    assert_eq!(store.head(&p).await.unwrap().size, 8 << 20);
}

/// Evolution rule: a producer only reads option fields inside the caller's
/// `struct_size`, so an older consumer that never knew about `head` gets the
/// default even if the (garbage) bytes there say otherwise.
#[tokio::test]
async fn options_outside_struct_size_take_defaults() {
    let inner: Arc<dyn os13::ObjectStore> = Arc::new(os13::memory::InMemory::new());
    {
        use os13::ObjectStoreExt as _;
        inner.put(&os13::path::Path::from("k"), "body".into()).await.unwrap();
    }
    let raw = v0_13::export_store(inner, default_runtime(), ALL_CAPS);
    let options = OsiGetOptions {
        struct_size: std::mem::offset_of!(OsiGetOptions, version), // "v1.0 minus version/head"
        if_match: OsiStr::NONE,
        if_none_match: OsiStr::NONE,
        if_modified_since: OsiTimestamp::default(),
        if_unmodified_since: OsiTimestamp::default(),
        range: OsiGetRange::default(),
        version: OsiStr::new("bogus-version"),
        head: true,
    };
    let fut = unsafe {
        OpFuture::<OsiGetResult>::submit(|done| ((*raw.vtable).get)(&raw, OsiStr::new("k"), &options, done))
    };
    let result = fut.await.unwrap_or_else(|e| panic!("{}", unsafe { e.message.as_str() }));
    // head=false and no version filter were applied: the body came back.
    assert!(result.prefetched_is_complete);
    assert_eq!(result.prefetched.n_bufs, 1);
    assert!(result.struct_size >= size_of::<OsiGetResult>());
    drop(result);
    drop(object_store_abi_adapter::Owned(raw));
}
