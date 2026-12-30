//! Example: a native store plugin (cdylib).
//!
//! Shows how to ship a hand-written `ObjectStore` (a counting decorator over
//! `InMemory` / `LocalFileSystem`) to any host through the object store ABI:
//! export a factory under `osi_get_store_factory_v1` and you are done.
//!
//! Built with rustc 1.85 and object_store 0.13 — hosts need neither. Also the
//! fixture loaded by `tests/interop`.

use std::collections::HashMap;
use std::ffi::c_void;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use object_store_abi_adapter::abi::*;
use object_store_abi_adapter::default_runtime;
use object_store_abi_adapter::v0_13::{self as bridge, StoreFactory};

/// A custom store: counts operations, delegates the actual work.
#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    gets: AtomicU64,
    puts: AtomicU64,
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CountingStore[rustc 1.85, object_store 0.13](gets={}, puts={}, inner={})",
            self.gets.load(Ordering::Relaxed),
            self.puts.load(Ordering::Relaxed),
            self.inner
        )
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: object_store::CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Serves `demo://<name>` (shared in-memory buckets) and `demofs:///<dir>`.
struct DemoFactory;

static BUCKETS: LazyLock<Mutex<HashMap<String, Arc<InMemory>>>> = LazyLock::new(Default::default);

impl StoreFactory for DemoFactory {
    fn schemes(&self) -> &str {
        "demo,demofs"
    }

    fn new_store(
        &self,
        url: &str,
        _options: &[(String, String)],
    ) -> BoxFuture<'static, Result<(Arc<dyn ObjectStore>, OsiCapabilities)>> {
        let url = url.to_string();
        async move {
            let generic = |msg: String| object_store::Error::Generic { store: "demo", source: msg.into() };
            let (inner, caps): (Arc<dyn ObjectStore>, u64) = if let Some(name) = url.strip_prefix("demo://") {
                let bucket = BUCKETS.lock().unwrap().entry(name.to_string()).or_default().clone();
                let caps = OsiCapabilities::PUT_CREATE
                    | OsiCapabilities::PUT_UPDATE
                    | OsiCapabilities::COPY_CREATE
                    | OsiCapabilities::READ_AFTER_WRITE
                    | OsiCapabilities::LIST_SORTED;
                (bucket, caps)
            } else if let Some(dir) = url.strip_prefix("demofs://") {
                std::fs::create_dir_all(dir).map_err(|e| generic(e.to_string()))?;
                // Without cleanup, deleted keys leave empty directories that show up in listings.
                let fs = LocalFileSystem::new_with_prefix(dir)?.with_automatic_cleanup(true);
                let caps = OsiCapabilities::PUT_CREATE
                    | OsiCapabilities::COPY_CREATE
                    | OsiCapabilities::ATOMIC_RENAME
                    | OsiCapabilities::READ_AFTER_WRITE;
                (Arc::new(fs), caps)
            } else {
                return Err(generic(format!("unsupported url {url}")));
            };
            let store = CountingStore { inner, gets: AtomicU64::new(0), puts: AtomicU64::new(0) };
            Ok((Arc::new(store) as Arc<dyn ObjectStore>, OsiCapabilities(caps)))
        }
        .boxed()
    }

    fn cache_key(&self, url: &str, _options: &[(String, String)]) -> Option<String> {
        Some(format!("demo-plugin:{url}"))
    }
}

/// The plugin entry point (see `OSI_FACTORY_SYMBOL`).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn osi_get_store_factory_v1(out: *mut OsiStoreFactory) -> OsiStatus {
    let factory = bridge::export_factory(Arc::new(DemoFactory), default_runtime());
    unsafe { out.write(factory) };
    OsiStatus::OK
}

/// Reverse direction: the plugin *consumes* a store exported by the host,
/// using its own object_store 0.13 API. Blocks; writes a report into `out`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn example_plugin_use_host_store(store: OsiStore, out: *mut OsiBuf) -> OsiStatus {
    let report = default_runtime().block_on(async move {
        let store = unsafe { bridge::import_store(store) }?;
        let path = Path::from("from-plugin/hello.txt");
        store.put(&path, PutPayload::from_static(b"written by a rustc 1.85 plugin")).await?;
        let listed = futures::TryStreamExt::try_collect::<Vec<_>>(store.list(None)).await?;
        let body = store.get(&path).await?.bytes().await?;
        Ok::<_, object_store::Error>(format!(
            "plugin saw host store `{store}` with {} objects; read back {:?}",
            listed.len(),
            String::from_utf8_lossy(&body)
        ))
    });
    let (status, text) = match report {
        Ok(s) => (OsiStatus::OK, s),
        Err(e) => (OsiStatus::GENERIC, e.to_string()),
    };
    let text = Box::new(text.into_bytes());
    unsafe {
        out.write(OsiBuf {
            ptr: text.as_ptr(),
            len: text.len(),
            owner: Box::into_raw(text) as *mut c_void,
            release: Some(release_vec),
        })
    };
    status
}

unsafe extern "C" fn release_vec(p: *mut c_void) {
    drop(unsafe { Box::from_raw(p as *mut Vec<u8>) })
}
