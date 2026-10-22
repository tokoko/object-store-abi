//! Cross-toolchain interop test suite.
//!
//! This host is built with rustc 1.97, object_store 0.14 and its own tokio. It
//! loads `examples/rust-plugin` (rustc 1.85, object_store 0.13, its own tokio)
//! with libloading and exercises the full `object_store::ObjectStore` surface
//! through the ABI, in both directions. Optionally it also loads
//! `examples/c-producer`, a partial store written in C. Exits non-zero on the
//! first failure.
//!
//! Run via `scripts/check-all.sh`, or by hand:
//! `cargo run --release -- ../../examples/rust-plugin/target/release/libexample_rust_plugin.so [libc_producer.so]`

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::WriteMultipart;
use object_store::path::Path;
use object_store::{
    Attribute, Attributes, GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutMode, PutOptions,
    PutPayload, UpdateVersion,
};
use object_store_abi_adapter::abi::*;
use object_store_abi_adapter::default_runtime;
use object_store_abi_adapter::v0_14::{self as bridge, ForeignFactory, ForeignStore};

type DynResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

macro_rules! check {
    ($cond:expr, $($msg:tt)*) => {{
        if !$cond {
            return Err(format!($($msg)*).into());
        }
        println!("  ok  {}", format!($($msg)*));
    }};
}

fn load_factory(lib: &libloading::Library) -> DynResult<ForeignFactory> {
    let get_factory: libloading::Symbol<OsiGetFactoryFn> = unsafe { lib.get(OSI_FACTORY_SYMBOL)? };
    let mut raw = std::mem::MaybeUninit::<OsiStoreFactory>::uninit();
    let status = unsafe { get_factory(raw.as_mut_ptr()) };
    assert_eq!(status, OsiStatus::OK);
    Ok(unsafe { ForeignFactory::try_new(raw.assume_init())? })
}

#[tokio::main]
async fn main() -> DynResult<()> {
    let usage = "usage: osi_interop_tests <libexample_rust_plugin.so> [libc_producer.so]";
    let lib_path = std::env::args().nth(1).expect(usage);
    let lib = unsafe { libloading::Library::new(&lib_path)? };
    let factory = load_factory(&lib)?;

    println!("factory");
    check!(factory.schemes() == ["demo", "demofs"], "schemes = {:?}", factory.schemes());
    check!(
        factory.cache_key("demo://b", &[]).as_deref() == Some("demo-plugin:demo://b"),
        "cache_key round trips"
    );

    let store = factory.new_store("demo://bucket1", &[]).await?;
    println!("in-memory store from plugin: {store}");
    basic_ops(&store).await?;
    conditional_ops(&store).await?;
    listing(&store).await?;
    multipart(&store).await?;
    copy_rename_delete(&store).await?;
    concurrency(&store).await?;

    println!("plugin-side state");
    let again = factory.new_store("demo://bucket1", &[]).await?;
    check!(again.head(&Path::from("a/1.txt")).await.is_ok(), "second store sees same bucket");
    check!(store.to_string().contains("gets="), "describe(): {store}");

    let dir = std::env::temp_dir().join(format!("osi-demo-{}", std::process::id()));
    let fs_store = factory.new_store(&format!("demofs://{}", dir.display()), &[]).await?;
    large_streaming(&fs_store).await?;
    let direct: Arc<dyn ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&dir)?);
    println!("baseline: same file, host's own LocalFileSystem");
    large_streaming(&direct).await?;
    cancellation(&fs_store).await?;
    std::fs::remove_dir_all(&dir).ok();

    reverse_direction(&lib).await?;
    fast_path()?;
    overhead().await?;
    if let Some(c_lib_path) = std::env::args().nth(2) {
        c_producer(&c_lib_path).await?;
    }

    println!("\nALL CHECKS PASSED");
    Ok(())
}

async fn basic_ops(store: &Arc<dyn ObjectStore>) -> DynResult<()> {
    println!("basic ops");
    let p = Path::from("a/1.txt");
    let mut attrs = Attributes::new();
    attrs.insert(Attribute::ContentType, "text/plain".into());
    attrs.insert(Attribute::Metadata("origin".into()), "host".into());
    let opts = PutOptions { attributes: attrs, ..Default::default() };
    let put = store.put_opts(&p, PutPayload::from_static(b"hello world"), opts).await?;
    check!(put.e_tag.is_some(), "put returns e_tag {:?}", put.e_tag);

    let r = store.get(&p).await?;
    check!(
        r.attributes.get(&Attribute::ContentType).map(|v| v.as_ref()) == Some("text/plain"),
        "attributes survive the round trip"
    );
    check!(
        r.attributes.get(&Attribute::Metadata("origin".into())).map(|v| v.as_ref()) == Some("host"),
        "user metadata survives the round trip"
    );
    check!(r.bytes().await? == Bytes::from_static(b"hello world"), "get body");
    check!(store.get_range(&p, 6..11).await? == Bytes::from_static(b"world"), "get_range");
    let ranges = store.get_ranges(&p, &[0..5, 6..11]).await?;
    check!(ranges == [Bytes::from_static(b"hello"), Bytes::from_static(b"world")], "get_ranges");
    let suffix = store
        .get_opts(&p, GetOptions { range: Some(GetRange::Suffix(5)), ..Default::default() })
        .await?;
    check!(suffix.range == (6..11), "suffix range metadata {:?}", suffix.range);
    let meta = store.head(&p).await?;
    check!(meta.size == 11 && meta.location == p, "head {:?}", meta);
    let err = store.get(&Path::from("missing")).await.unwrap_err();
    check!(matches!(err, object_store::Error::NotFound { .. }), "NotFound preserved: {err}");
    Ok(())
}

async fn conditional_ops(store: &Arc<dyn ObjectStore>) -> DynResult<()> {
    println!("conditional ops (what commit protocols depend on)");
    let p = Path::from("cond/manifest");
    let create = PutOptions { mode: PutMode::Create, ..Default::default() };
    let first = store.put_opts(&p, "v1".into(), create.clone()).await?;
    let err = store.put_opts(&p, "v1'".into(), create).await.unwrap_err();
    check!(matches!(err, object_store::Error::AlreadyExists { .. }), "PutMode::Create -> AlreadyExists");

    let stale = PutOptions {
        mode: PutMode::Update(UpdateVersion { e_tag: Some("bogus".into()), version: None }),
        ..Default::default()
    };
    let err = store.put_opts(&p, "v2".into(), stale).await.unwrap_err();
    check!(matches!(err, object_store::Error::Precondition { .. }), "stale Update -> Precondition");

    let fresh = PutOptions {
        mode: PutMode::Update(UpdateVersion { e_tag: first.e_tag.clone(), version: None }),
        ..Default::default()
    };
    store.put_opts(&p, "v2".into(), fresh).await?;
    check!(store.get(&p).await?.bytes().await? == "v2", "fresh Update succeeds");

    let etag = store.head(&p).await?.e_tag;
    let err = store
        .get_opts(&p, GetOptions { if_none_match: etag, ..Default::default() })
        .await
        .unwrap_err();
    check!(matches!(err, object_store::Error::NotModified { .. }), "if_none_match -> NotModified");
    Ok(())
}

async fn listing(store: &Arc<dyn ObjectStore>) -> DynResult<()> {
    println!("listing");
    for i in 0..2500 {
        store.put(&Path::from(format!("many/{i:05}")), PutPayload::from_static(b"x")).await?;
    }
    store.put(&Path::from("many/sub/inner"), PutPayload::from_static(b"x")).await?;
    let all: Vec<_> = store.list(Some(&Path::from("many"))).try_collect().await?;
    check!(all.len() == 2501, "recursive list across pages: {}", all.len());
    let after: Vec<_> = store
        .list_with_offset(Some(&Path::from("many")), &Path::from("many/02000"))
        .try_collect()
        .await?;
    check!(after.len() == 500, "list_with_offset: {}", after.len());
    let level = store.list_with_delimiter(Some(&Path::from("many"))).await?;
    check!(
        level.objects.len() == 2500 && level.common_prefixes == [Path::from("many/sub")],
        "list_with_delimiter: {} objects, prefixes {:?}",
        level.objects.len(),
        level.common_prefixes
    );
    Ok(())
}

async fn multipart(store: &Arc<dyn ObjectStore>) -> DynResult<()> {
    println!("multipart");
    let p = Path::from("big/multipart.bin");
    let upload = store.put_multipart(&p).await?;
    let mut w = WriteMultipart::new_with_chunk_size(upload, 5 * 1024 * 1024);
    let chunk = vec![7u8; 1024 * 1024];
    for _ in 0..17 {
        w.write(&chunk);
    }
    w.finish().await?;
    let meta = store.head(&p).await?;
    check!(meta.size == 17 * 1024 * 1024, "multipart size {}", meta.size);
    let body = store.get(&p).await?.bytes().await?;
    check!(body.iter().all(|b| *b == 7), "multipart content");

    let mut aborted = store.put_multipart(&Path::from("big/aborted")).await?;
    aborted.put_part(PutPayload::from_static(b"zzz")).await?;
    aborted.abort().await?;
    check!(store.head(&Path::from("big/aborted")).await.is_err(), "abort leaves no object");
    Ok(())
}

async fn copy_rename_delete(store: &Arc<dyn ObjectStore>) -> DynResult<()> {
    println!("copy / rename / delete");
    let (a, b, c) = (Path::from("cp/a"), Path::from("cp/b"), Path::from("cp/c"));
    store.put(&a, "A".into()).await?;
    store.copy(&a, &b).await?;
    check!(store.get(&b).await?.bytes().await? == "A", "copy");
    let err = store.copy_if_not_exists(&a, &b).await.unwrap_err();
    check!(matches!(err, object_store::Error::AlreadyExists { .. }), "copy_if_not_exists -> AlreadyExists");
    store.rename(&b, &c).await?;
    check!(store.head(&b).await.is_err() && store.head(&c).await.is_ok(), "rename");
    let deleted: Vec<_> = store
        .delete_stream(futures::stream::iter([a.clone(), c.clone()]).map(Ok).boxed())
        .try_collect()
        .await?;
    check!(deleted.len() == 2 && store.head(&a).await.is_err(), "delete_stream");
    Ok(())
}

async fn concurrency(store: &Arc<dyn ObjectStore>) -> DynResult<()> {
    println!("concurrency");
    let results = futures::stream::iter(0..2000)
        .map(|i| {
            let store = store.clone();
            async move { store.get(&Path::from(format!("many/{:05}", i % 2500))).await?.bytes().await }
        })
        .buffer_unordered(256)
        .try_collect::<Vec<_>>()
        .await?;
    check!(results.len() == 2000, "2000 gets, 256 in flight, across two tokio runtimes");
    Ok(())
}

async fn large_streaming(store: &Arc<dyn ObjectStore>) -> DynResult<()> {
    println!("large object via LocalFileSystem (File payload -> stream)");
    let p = Path::from("large.bin");
    let data: Vec<u8> = (0..64 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    let data = Bytes::from(data);
    store.put(&p, data.clone().into()).await?;
    let t = Instant::now();
    let mut stream = store.get(&p).await?.into_stream();
    let (mut n, mut chunks, mut ok) = (0usize, 0usize, true);
    while let Some(chunk) = stream.try_next().await? {
        ok &= chunk[..] == data[n..n + chunk.len()];
        n += chunk.len();
        chunks += 1;
    }
    let secs = t.elapsed().as_secs_f64();
    check!(
        ok && n == data.len(),
        "streamed {} MiB in {chunks} chunks, {:.0} MiB/s",
        n >> 20,
        (n >> 20) as f64 / secs
    );
    Ok(())
}

async fn cancellation(store: &Arc<dyn ObjectStore>) -> DynResult<()> {
    println!("cancellation");
    let p = Path::from("large.bin");
    for _ in 0..50 {
        let mut s = store.get(&p).await?.into_stream();
        s.next().await;
        drop(s); // releases the foreign stream mid-flight
    }
    for _ in 0..50 {
        let fut = store.get(&p);
        // Drop the future while the operation is in flight.
        let _ = tokio::time::timeout(std::time::Duration::from_micros(10), fut).await;
    }
    check!(store.head(&p).await.is_ok(), "store still healthy after 100 dropped streams/futures");
    Ok(())
}


async fn reverse_direction(lib: &libloading::Library) -> DynResult<()> {
    println!("reverse direction: plugin consumes a host store");
    type UseHostStore = unsafe extern "C" fn(OsiStore, *mut OsiBuf) -> OsiStatus;
    let f: libloading::Symbol<UseHostStore> = unsafe { lib.get(b"example_plugin_use_host_store\0")? };
    let f = *f;
    let host_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    host_store.put(&Path::from("seed"), "from host".into()).await?;
    let exported = bridge::export_store(host_store.clone(), tokio::runtime::Handle::current(), OsiCapabilities(0));
    let exported = SendStore(exported);
    // The plugin blocks on its own runtime, so call it off our worker threads.
    let (status, report) = tokio::task::spawn_blocking(move || {
        let exported = exported;
        let mut out = std::mem::MaybeUninit::<OsiBuf>::uninit();
        let status = unsafe { f(exported.0, out.as_mut_ptr()) };
        let out = unsafe { out.assume_init() };
        let text = unsafe { String::from_utf8_lossy(std::slice::from_raw_parts(out.ptr, out.len)).into_owned() };
        if let Some(release) = out.release {
            unsafe { release(out.owner) }
        }
        (status, text)
    })
    .await?;
    check!(status == OsiStatus::OK, "{report}");
    let body = host_store.get(&Path::from("from-plugin/hello.txt")).await?.bytes().await?;
    check!(body == "written by a rustc 1.85 plugin", "host reads what the plugin wrote");
    Ok(())
}

/// A partial store written in C (`examples/c-producer`): reads work, every
/// other operation arrives as `NotImplemented`.
async fn c_producer(lib_path: &str) -> DynResult<()> {
    println!("store implemented in C");
    let lib = unsafe { libloading::Library::new(lib_path)? };
    let store = load_factory(&lib)?.new_store("cstatic://", &[]).await?;
    let p = Path::from("hello.txt");
    check!(store.get(&p).await?.bytes().await? == "hello from C", "get");
    check!(store.get_range(&p, 6..10).await? == "from", "range get");
    check!(store.head(&p).await?.size == 12, "head");
    let missing = store.get(&Path::from("nope")).await;
    check!(matches!(missing, Err(object_store::Error::NotFound { .. })), "missing object is NotFound");
    let put = store.put(&p, "x".into()).await;
    check!(matches!(put, Err(object_store::Error::NotImplemented { .. })), "put: {put:?}");
    let list = store.list(None).try_collect::<Vec<_>>().await;
    check!(matches!(list, Err(object_store::Error::NotImplemented { .. })), "list: {list:?}");
    Ok(())
}

struct SendStore(OsiStore);
unsafe impl Send for SendStore {}

fn fast_path() -> DynResult<()> {
    println!("same-binary fast path");
    let local: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let exported = bridge::export_store(local.clone(), default_runtime(), OsiCapabilities(0));
    let back = unsafe { bridge::import_store(exported)? };
    check!(Arc::ptr_eq(&local, &back), "import(export(store)) returns the original Arc");
    Ok(())
}

async fn overhead() -> DynResult<()> {
    println!("per-op overhead (in-memory, same machine)");
    let local: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let p = Path::from("k");
    local.put(&p, PutPayload::from_static(&[0u8; 4096])).await?;
    let raw = bridge::export_store(local.clone(), default_runtime(), OsiCapabilities(0));
    let foreign: Arc<dyn ObjectStore> = Arc::new(unsafe { ForeignStore::try_new(raw)? });
    const N: u32 = 20_000;
    for (name, s) in [("direct", &local), ("through ABI", &foreign)] {
        let t = Instant::now();
        for _ in 0..N {
            s.get(&p).await?.bytes().await?;
        }
        let per = t.elapsed() / N;
        println!("      {name:>12}: {per:?} per get (head + body)");
    }
    Ok(())
}
