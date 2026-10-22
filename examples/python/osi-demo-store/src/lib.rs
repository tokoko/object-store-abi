//! `osi_demo_store`: a Python package that *provides* object stores.
//!
//! Built with rustc 1.85, pyo3 0.25 and object_store 0.13. Its stores reach
//! other packages only through the `__osi_object_store__` capsule protocol, so
//! the consumer can be built with a different compiler, pyo3 and object_store.

use std::collections::HashMap;
use std::ffi::CStr;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use object_store_abi_adapter::abi::*;
use object_store_abi_adapter::{clone_store, default_runtime};
use object_store_abi_adapter::v0_13::{self as bridge, StoreFactory};
use pyo3::exceptions::{PyIOError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyDict};

const STORE_CAPSULE: &CStr = c"osi_object_store";
const FACTORY_CAPSULE: &CStr = c"osi_object_store_factory";
const BUILD_INFO: &str = "osi_demo_store: rustc 1.85, pyo3 0.25, object_store 0.13";

// ---------------------------------------------------------------------------
// A custom store: simulated network latency + request accounting
// ---------------------------------------------------------------------------

#[derive(Default, Debug)]
struct Stats {
    gets: AtomicU64,
    puts: AtomicU64,
    lists: AtomicU64,
    bytes_read: AtomicU64,
}

#[derive(Debug)]
struct InstrumentedStore {
    inner: Arc<dyn ObjectStore>,
    latency: Duration,
    stats: Stats,
}

impl InstrumentedStore {
    async fn delay(&self) {
        if !self.latency.is_zero() {
            // Runs on *this* package's tokio runtime; no thread is blocked.
            tokio::time::sleep(self.latency).await;
        }
    }
}

impl fmt::Display for InstrumentedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InstrumentedStore({}, latency={:?}) [{BUILD_INFO}]", self.inner, self.latency)
    }
}

#[async_trait]
impl ObjectStore for InstrumentedStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.delay().await;
        self.stats.puts.fetch_add(1, Ordering::Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.stats.puts.fetch_add(1, Ordering::Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.delay().await;
        self.stats.gets.fetch_add(1, Ordering::Relaxed);
        let head = options.head;
        let r = self.inner.get_opts(location, options).await?;
        if !head {
            self.stats.bytes_read.fetch_add(r.range.end - r.range.start, Ordering::Relaxed);
        }
        Ok(r)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[std::ops::Range<u64>]) -> Result<Vec<Bytes>> {
        // One simulated round trip for the whole batch, like a coalesced request.
        self.delay().await;
        self.stats.gets.fetch_add(1, Ordering::Relaxed);
        let out = self.inner.get_ranges(location, ranges).await?;
        let n: usize = out.iter().map(|b| b.len()).sum();
        self.stats.bytes_read.fetch_add(n as u64, Ordering::Relaxed);
        Ok(out)
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.stats.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.delay().await;
        self.stats.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

const MEMORY_CAPS: u64 = OsiCapabilities::PUT_CREATE
    | OsiCapabilities::PUT_UPDATE
    | OsiCapabilities::COPY_CREATE
    | OsiCapabilities::READ_AFTER_WRITE
    | OsiCapabilities::LIST_SORTED;
const LOCAL_CAPS: u64 = OsiCapabilities::PUT_CREATE
    | OsiCapabilities::COPY_CREATE
    | OsiCapabilities::ATOMIC_RENAME
    | OsiCapabilities::READ_AFTER_WRITE;

fn local_fs(root: &str) -> Result<Arc<dyn ObjectStore>> {
    std::fs::create_dir_all(root).map_err(|e| object_store::Error::Generic {
        store: "demofs",
        source: e.into(),
    })?;
    Ok(Arc::new(LocalFileSystem::new_with_prefix(root)?))
}

// ---------------------------------------------------------------------------
// Capsule glue (what a tiny `pyo3-osi` helper crate would contain)
// ---------------------------------------------------------------------------

/// Capsule payload. `repr(transparent)`: the capsule pointer *is* an `OsiStore*`.
#[repr(transparent)]
struct CapsuleStore(OsiStore);
unsafe impl Send for CapsuleStore {}

#[repr(transparent)]
struct CapsuleFactory(OsiStoreFactory);
unsafe impl Send for CapsuleFactory {}

fn store_capsule(py: Python<'_>, store: OsiStore) -> PyResult<Bound<'_, PyCapsule>> {
    PyCapsule::new_with_destructor(py, CapsuleStore(store), Some(STORE_CAPSULE.to_owned()), |mut s, _| {
        unsafe { ((*s.0.vtable).release)(&mut s.0) }
    })
}

fn factory_capsule(py: Python<'_>, factory: OsiStoreFactory) -> PyResult<Bound<'_, PyCapsule>> {
    PyCapsule::new_with_destructor(py, CapsuleFactory(factory), Some(FACTORY_CAPSULE.to_owned()), |mut f, _| {
        unsafe { ((*f.0.vtable).release)(&mut f.0) }
    })
}

/// Takes a new reference to the store behind any object implementing the
/// protocol — ours, another package's, or one written in C.
fn store_from_py(obj: &Bound<'_, PyAny>) -> PyResult<OsiStore> {
    let capsule = obj
        .call_method0("__osi_object_store__")
        .map_err(|_| PyTypeError::new_err("object does not implement __osi_object_store__"))?;
    let capsule = capsule.downcast::<PyCapsule>()?;
    if capsule.name()? != Some(STORE_CAPSULE) {
        return Err(PyTypeError::new_err("capsule is not an osi_object_store"));
    }
    let raw = capsule.pointer() as *const OsiStore;
    // Capsules are shared, not moved out of: clone a reference of our own.
    Ok(unsafe { clone_store(&*raw) })
}

fn io_err(e: impl fmt::Display) -> PyErr {
    PyIOError::new_err(e.to_string())
}

// ---------------------------------------------------------------------------
// Python API
// ---------------------------------------------------------------------------

/// An instrumented store with optional simulated latency.
#[pyclass(frozen)]
struct Store {
    store: Arc<InstrumentedStore>,
    /// If set, exported instead of the instrumented wrapper.
    plain: Option<Arc<dyn ObjectStore>>,
    capabilities: u64,
}

impl Store {
    fn wrap(inner: Arc<dyn ObjectStore>, latency_ms: u64, capabilities: u64) -> Self {
        let store = InstrumentedStore {
            inner,
            latency: Duration::from_millis(latency_ms),
            stats: Stats::default(),
        };
        Self { store: Arc::new(store), plain: None, capabilities }
    }
}

#[pymethods]
impl Store {
    /// `plain=True` exports the bare `LocalFileSystem` (no instrumentation
    /// wrapper), for apples-to-apples benchmarks.
    #[staticmethod]
    #[pyo3(signature = (root, latency_ms = 0, plain = false))]
    fn local(root: &str, latency_ms: u64, plain: bool) -> PyResult<Self> {
        let fs = local_fs(root).map_err(io_err)?;
        let mut store = Self::wrap(fs.clone(), latency_ms, LOCAL_CAPS);
        if plain {
            store.plain = Some(fs);
        }
        Ok(store)
    }

    #[staticmethod]
    #[pyo3(signature = (latency_ms = 0))]
    fn memory(latency_ms: u64) -> Self {
        Self::wrap(Arc::new(InMemory::new()), latency_ms, MEMORY_CAPS)
    }

    /// Request counters, as seen by the store implementation itself.
    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = &self.store.stats;
        let d = PyDict::new(py);
        d.set_item("gets", s.gets.load(Ordering::Relaxed))?;
        d.set_item("puts", s.puts.load(Ordering::Relaxed))?;
        d.set_item("lists", s.lists.load(Ordering::Relaxed))?;
        d.set_item("bytes_read", s.bytes_read.load(Ordering::Relaxed))?;
        Ok(d)
    }

    /// The OSI capsule protocol.
    #[pyo3(signature = (requested_version = None))]
    fn __osi_object_store__<'py>(
        &self,
        py: Python<'py>,
        requested_version: Option<u32>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_version; // only OSI 1.x exists
        let exported: Arc<dyn ObjectStore> = match &self.plain {
            Some(plain) => plain.clone(),
            None => self.store.clone(),
        };
        let store = bridge::export_store(
            exported,
            default_runtime(),
            OsiCapabilities(self.capabilities),
        );
        store_capsule(py, store)
    }

    fn __repr__(&self) -> String {
        self.store.to_string()
    }
}

/// Serves `demo://<bucket>` (shared in-memory buckets) and `demofs://<dir>`.
/// Option `latency_ms` adds simulated latency.
struct DemoFactory;

static BUCKETS: LazyLock<Mutex<HashMap<String, Arc<InMemory>>>> = LazyLock::new(Default::default);

impl StoreFactory for DemoFactory {
    fn schemes(&self) -> &str {
        "demo,demofs"
    }

    fn new_store(
        &self,
        url: &str,
        options: &[(String, String)],
    ) -> BoxFuture<'static, Result<(Arc<dyn ObjectStore>, OsiCapabilities)>> {
        let url = url.to_string();
        let latency_ms = options
            .iter()
            .find(|(k, _)| k == "latency_ms")
            .and_then(|(_, v)| v.parse().ok())
            .unwrap_or(0);
        async move {
            let (inner, caps): (Arc<dyn ObjectStore>, u64) = if let Some(b) = url.strip_prefix("demo://") {
                (BUCKETS.lock().unwrap().entry(b.to_string()).or_default().clone(), MEMORY_CAPS)
            } else if let Some(dir) = url.strip_prefix("demofs://") {
                (local_fs(dir)?, LOCAL_CAPS)
            } else {
                return Err(object_store::Error::Generic {
                    store: "demo",
                    source: format!("unsupported url {url}").into(),
                });
            };
            let store = Store::wrap(inner, latency_ms, caps).store;
            Ok((store as Arc<dyn ObjectStore>, OsiCapabilities(caps)))
        }
        .boxed()
    }

    fn cache_key(&self, url: &str, _options: &[(String, String)]) -> Option<String> {
        Some(format!("osi_demo_store:{url}"))
    }
}

#[pyclass(frozen)]
struct Factory;

#[pymethods]
impl Factory {
    #[new]
    fn new() -> Self {
        Self
    }

    #[pyo3(signature = (requested_version = None))]
    fn __osi_object_store_factory__<'py>(
        &self,
        py: Python<'py>,
        requested_version: Option<u32>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_version;
        factory_capsule(py, bridge::export_factory(Arc::new(DemoFactory), default_runtime()))
    }
}

/// Copies one object between *any* two OSI stores using this package's own
/// object_store 0.13 API — the producer acting as a consumer. Releases the GIL.
#[pyfunction]
fn copy_object(py: Python<'_>, src: &Bound<'_, PyAny>, dst: &Bound<'_, PyAny>, path: &str) -> PyResult<u64> {
    let (src, dst) = (store_from_py(src)?, store_from_py(dst)?);
    let (src, dst) = (SendStore(src), SendStore(dst));
    let path = Path::from(path);
    py.allow_threads(move || {
        let (src, dst) = (src, dst);
        default_runtime().block_on(async move {
            let src = unsafe { bridge::import_store(src.0) }?;
            let dst = unsafe { bridge::import_store(dst.0) }?;
            let body = src.get(&path).await?.bytes().await?;
            let n = body.len() as u64;
            dst.put(&path, body.into()).await?;
            Ok::<_, object_store::Error>(n)
        })
    })
    .map_err(io_err)
}

struct SendStore(OsiStore);
unsafe impl Send for SendStore {}

#[pymodule]
fn osi_demo_store(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Store>()?;
    m.add_class::<Factory>()?;
    m.add_function(wrap_pyfunction!(copy_object, m)?)?;
    m.add("BUILD_INFO", BUILD_INFO)?;
    Ok(())
}
