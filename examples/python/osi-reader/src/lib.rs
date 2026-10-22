//! `osi_reader`: a Python package that *consumes* object stores from any
//! package implementing `__osi_object_store__` / `__osi_object_store_factory__`.
//!
//! Built with rustc 1.97, pyo3 0.29 and object_store 0.14 — plus object_store
//! 0.13, because the published `parquet` crate still uses that. Both views are
//! imported from the same foreign store.

use std::collections::HashMap;
use std::ffi::CStr;
use std::sync::{Arc, LazyLock, Mutex};

use arrow::array::{RecordBatch, RecordBatchIterator};
use arrow::ffi_stream::FFI_ArrowArrayStream;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use object_store_abi_adapter::abi::*;
use object_store_abi_adapter::{Owned, clone_factory, clone_store};
use object_store_abi_adapter::{v0_13, v0_14};
use parquet::arrow::ProjectionMask;
// `ParquetObjectReader` is deprecated upstream (arrow-rs#10308) in favour of
// custom `AsyncFileReader`s, but it is still the object_store-based reader.
#[allow(deprecated)]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use pyo3::exceptions::{
    PyFileExistsError, PyFileNotFoundError, PyIOError, PyStopAsyncIteration, PyTypeError,
    PyValueError,
};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyCapsule};
use pyo3_async_runtimes::tokio::future_into_py;

const STORE_CAPSULE: &CStr = c"osi_object_store";
const FACTORY_CAPSULE: &CStr = c"osi_object_store_factory";
const BUILD_INFO: &str = "osi_reader: rustc 1.97, pyo3 0.29, object_store 0.14 (+0.13 for parquet)";

pyo3::create_exception!(osi_reader, PreconditionError, PyIOError);

fn to_py_err(e: object_store::Error) -> PyErr {
    use object_store::Error as E;
    match e {
        E::NotFound { .. } => PyFileNotFoundError::new_err(e.to_string()),
        E::AlreadyExists { .. } => PyFileExistsError::new_err(e.to_string()),
        E::Precondition { .. } => PreconditionError::new_err(e.to_string()),
        _ => PyIOError::new_err(e.to_string()),
    }
}

fn io_err(e: impl std::fmt::Display) -> PyErr {
    PyIOError::new_err(e.to_string())
}

// ---------------------------------------------------------------------------
// Capsule glue
// ---------------------------------------------------------------------------

#[repr(transparent)]
struct CapsuleStore(OsiStore);
unsafe impl Send for CapsuleStore {}

fn store_capsule(py: Python<'_>, store: OsiStore) -> PyResult<Bound<'_, PyCapsule>> {
    PyCapsule::new_with_value_and_destructor(py, CapsuleStore(store), STORE_CAPSULE, |mut s, _| {
        unsafe { ((*s.0.vtable).release)(&mut s.0) }
    })
}

/// Calls `method`, validates the capsule name and runs `f` on the pointer
/// *while the capsule is alive* — the pointer dies with the capsule.
fn with_capsule<R>(
    obj: &Bound<'_, PyAny>,
    method: &str,
    name: &CStr,
    f: impl FnOnce(*mut std::ffi::c_void) -> R,
) -> PyResult<R> {
    let capsule = obj
        .call_method0(method)
        .map_err(|_| PyTypeError::new_err(format!("object does not implement {method}")))?;
    let capsule = capsule.cast::<PyCapsule>()?;
    let ptr = capsule.pointer_checked(Some(name))?.as_ptr();
    Ok(f(ptr))
}

fn store_from_py(obj: &Bound<'_, PyAny>) -> PyResult<OsiStore> {
    // Capsules are shared, not moved out of: take a reference of our own.
    with_capsule(obj, "__osi_object_store__", STORE_CAPSULE, |p| unsafe {
        clone_store(&*(p as *const OsiStore))
    })
}

fn factory_from_py(obj: &Bound<'_, PyAny>) -> PyResult<OsiStoreFactory> {
    with_capsule(obj, "__osi_object_store_factory__", FACTORY_CAPSULE, |p| unsafe {
        clone_factory(&*(p as *const OsiStoreFactory))
    })
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

#[derive(IntoPyObject)]
struct Meta {
    path: String,
    size: u64,
    last_modified: String,
    e_tag: Option<String>,
}

impl From<object_store::ObjectMeta> for Meta {
    fn from(m: object_store::ObjectMeta) -> Self {
        Self {
            path: m.location.to_string(),
            size: m.size,
            last_modified: m.last_modified.to_rfc3339(),
            e_tag: m.e_tag,
        }
    }
}

/// An object store from any OSI-speaking package, with an asyncio API.
#[pyclass(frozen)]
struct Store {
    /// Kept to hand the very same store on (no double wrapping).
    raw: Arc<Owned<OsiStore>>,
    /// Our own API view (object_store 0.14).
    store: Arc<dyn ObjectStore>,
    /// The view parquet needs (object_store 0.13).
    store_013: Arc<dyn object_store_0_13::ObjectStore>,
}

fn our_runtime() -> tokio::runtime::Handle {
    pyo3_async_runtimes::tokio::get_runtime().handle().clone()
}

impl Store {
    /// Imports through the ABI even for stores exported by this very module.
    fn from_raw_forced(raw: OsiStore) -> PyResult<Self> {
        let raw = Arc::new(Owned(raw));
        let store = Arc::new(unsafe { v0_14::ForeignStore::try_new(clone_store(&raw)) }.map_err(to_py_err)?);
        let store_013 = unsafe { v0_13::import_store(clone_store(&raw)) }.map_err(io_err)?;
        Ok(Self { raw, store, store_013 })
    }

    fn from_raw(raw: OsiStore) -> PyResult<Self> {
        let raw = Arc::new(Owned(raw));
        let store = unsafe { v0_14::import_store(clone_store(&raw)) }.map_err(to_py_err)?;
        let store_013 = unsafe { v0_13::import_store(clone_store(&raw)) }.map_err(io_err)?;
        Ok(Self { raw, store, store_013 })
    }
}

#[pymethods]
impl Store {
    /// Wrap anything implementing `__osi_object_store__`.
    #[new]
    fn new(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        Self::from_raw(store_from_py(obj)?)
    }

    /// A store implemented by *this* package (object_store 0.14 `InMemory`),
    /// exportable to others. `force_abi=True` routes our own calls through
    /// the ABI too (benchmarking only).
    #[staticmethod]
    #[pyo3(signature = (force_abi = false))]
    fn memory(force_abi: bool) -> PyResult<Self> {
        let caps = OsiCapabilities::PUT_CREATE
            | OsiCapabilities::PUT_UPDATE
            | OsiCapabilities::READ_AFTER_WRITE
            | OsiCapabilities::LIST_SORTED;
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let raw = v0_14::export_store(store, our_runtime(), OsiCapabilities(caps));
        if force_abi { Self::from_raw_forced(raw) } else { Self::from_raw(raw) }
    }

    /// Baseline for benchmarks: this package doing its own file IO with its
    /// own object_store 0.14 *and* 0.13 `LocalFileSystem` (no ABI involved),
    /// unless `force_abi=True`.
    #[staticmethod]
    #[pyo3(signature = (root, force_abi = false))]
    fn local(root: &str, force_abi: bool) -> PyResult<Self> {
        std::fs::create_dir_all(root).map_err(io_err)?;
        let store: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(root).map_err(to_py_err)?);
        let caps = OsiCapabilities::PUT_CREATE
            | OsiCapabilities::COPY_CREATE
            | OsiCapabilities::ATOMIC_RENAME
            | OsiCapabilities::READ_AFTER_WRITE;
        let raw = v0_14::export_store(store.clone(), our_runtime(), OsiCapabilities(caps));
        if force_abi {
            return Self::from_raw_forced(raw);
        }
        let store_013: Arc<dyn object_store_0_13::ObjectStore> =
            Arc::new(object_store_0_13::local::LocalFileSystem::new_with_prefix(root).map_err(io_err)?);
        Ok(Self { raw: Arc::new(Owned(raw)), store, store_013 })
    }

    #[pyo3(signature = (requested_version = None))]
    fn __osi_object_store__<'py>(
        &self,
        py: Python<'py>,
        requested_version: Option<u32>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_version;
        store_capsule(py, unsafe { clone_store(&self.raw) })
    }

    fn capabilities(&self) -> Vec<&'static str> {
        let caps = unsafe { ((*self.raw.vtable).capabilities)(&self.raw.0) }.0;
        [
            (OsiCapabilities::PUT_CREATE, "put_create"),
            (OsiCapabilities::PUT_UPDATE, "put_update"),
            (OsiCapabilities::COPY_CREATE, "copy_create"),
            (OsiCapabilities::ATOMIC_RENAME, "atomic_rename"),
            (OsiCapabilities::READ_AFTER_WRITE, "read_after_write"),
            (OsiCapabilities::LIST_SORTED, "list_sorted"),
        ]
        .into_iter()
        .filter(|(bit, _)| caps & bit != 0)
        .map(|(_, name)| name)
        .collect()
    }

    fn __repr__(&self) -> String {
        format!("osi_reader.Store({})", self.store)
    }

    /// `await store.put(path, data)` -> e_tag
    fn put<'py>(&self, py: Python<'py>, path: String, data: &Bound<'py, PyBytes>) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let data = Bytes::copy_from_slice(data.as_bytes());
        future_into_py(py, async move {
            let r = store.put(&Path::from(path), PutPayload::from(data)).await.map_err(to_py_err)?;
            Ok(r.e_tag)
        })
    }

    /// `await store.put_if_absent(path, data)`; raises `FileExistsError`.
    fn put_if_absent<'py>(
        &self,
        py: Python<'py>,
        path: String,
        data: &Bound<'py, PyBytes>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        let data = Bytes::copy_from_slice(data.as_bytes());
        future_into_py(py, async move {
            let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
            let r = store.put_opts(&Path::from(path), data.into(), opts).await.map_err(to_py_err)?;
            Ok(r.e_tag)
        })
    }

    /// `await store.get(path)` -> bytes
    fn get<'py>(&self, py: Python<'py>, path: String) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        future_into_py(py, async move {
            store.get(&Path::from(path)).await.map_err(to_py_err)?.bytes().await.map_err(to_py_err)
        })
    }

    /// `await store.get_range(path, start, end)` -> bytes
    fn get_range<'py>(&self, py: Python<'py>, path: String, start: u64, end: u64) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        future_into_py(py, async move {
            store.get_range(&Path::from(path), start..end).await.map_err(to_py_err)
        })
    }

    /// `async for chunk in store.get_stream(path)` (backpressured pull stream)
    fn get_stream(&self, path: String) -> ByteStream {
        let store = self.store.clone();
        let stream = futures::stream::once(async move { store.get(&Path::from(path)).await })
            .map_ok(|r| r.into_stream())
            .try_flatten()
            .boxed();
        ByteStream { inner: Arc::new(tokio::sync::Mutex::new(stream)) }
    }

    /// `await store.head(path)` -> dict
    fn head<'py>(&self, py: Python<'py>, path: String) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        future_into_py(py, async move {
            store.head(&Path::from(path)).await.map(Meta::from).map_err(to_py_err)
        })
    }

    /// `await store.list(prefix)` -> list[dict]
    #[pyo3(signature = (prefix = None))]
    fn list<'py>(&self, py: Python<'py>, prefix: Option<String>) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        future_into_py(py, async move {
            let prefix = prefix.map(Path::from);
            let metas: Vec<_> = store.list(prefix.as_ref()).try_collect().await.map_err(to_py_err)?;
            Ok(metas.into_iter().map(Meta::from).collect::<Vec<_>>())
        })
    }

    /// `await store.delete(path)`
    fn delete<'py>(&self, py: Python<'py>, path: String) -> PyResult<Bound<'py, PyAny>> {
        let store = self.store.clone();
        future_into_py(py, async move { store.delete(&Path::from(path)).await.map_err(to_py_err) })
    }
}

#[pyclass(frozen)]
struct ByteStream {
    inner: Arc<tokio::sync::Mutex<BoxStream<'static, object_store::Result<Bytes>>>>,
}

#[pymethods]
impl ByteStream {
    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Yields everything that is ready (up to 4 MiB) per await: one Python
    /// awaitable per 8 KiB chunk would make the event loop the bottleneck.
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        use futures::FutureExt;
        const MAX: usize = 4 << 20;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let mut stream = inner.lock().await;
            let first = match stream.next().await {
                Some(Ok(b)) => b,
                Some(Err(e)) => return Err(to_py_err(e)),
                None => return Err(PyStopAsyncIteration::new_err(())),
            };
            let mut out: Option<Vec<u8>> = None;
            while out.as_ref().map_or(first.len(), |o| o.len()) < MAX {
                match stream.next().now_or_never() {
                    Some(Some(Ok(b))) => out.get_or_insert_with(|| first.to_vec()).extend_from_slice(&b),
                    // Errors and EOF surface on the next call.
                    _ => break,
                }
            }
            Ok(out.map(Bytes::from).unwrap_or(first))
        })
    }
}

// ---------------------------------------------------------------------------
// Scheme registration via factories
// ---------------------------------------------------------------------------

static FACTORIES: LazyLock<Mutex<HashMap<String, v0_14::ForeignFactory>>> =
    LazyLock::new(Default::default);

/// Register every scheme served by an `__osi_object_store_factory__` object.
#[pyfunction]
fn register_factory(obj: &Bound<'_, PyAny>) -> PyResult<Vec<String>> {
    let factory = unsafe { v0_14::ForeignFactory::try_new(factory_from_py(obj)?) }.map_err(to_py_err)?;
    let schemes = factory.schemes();
    let mut registry = FACTORIES.lock().unwrap();
    for s in &schemes {
        registry.insert(s.clone(), factory.clone());
    }
    Ok(schemes)
}

/// `await osi_reader.open("scheme://...", {"opt": "val"})` -> Store
#[pyfunction]
#[pyo3(signature = (url, options = None))]
fn open<'py>(py: Python<'py>, url: String, options: Option<HashMap<String, String>>) -> PyResult<Bound<'py, PyAny>> {
    let scheme = url.split_once("://").map(|(s, _)| s.to_string()).unwrap_or_default();
    let factory = FACTORIES
        .lock()
        .unwrap()
        .get(&scheme)
        .cloned()
        .ok_or_else(|| PyValueError::new_err(format!("no factory registered for scheme {scheme:?}")))?;
    let options: Vec<_> = options.unwrap_or_default().into_iter().collect();
    future_into_py(py, async move {
        let raw = factory.new_raw_store(&url, &options).await.map_err(to_py_err)?;
        Store::from_raw(raw)
    })
}

// ---------------------------------------------------------------------------
// Parquet -> Arrow (C Stream Interface, for pyarrow/polars/duckdb/...)
// ---------------------------------------------------------------------------

/// Holds an Arrow C stream; consumed by `pyarrow.table(...)` & friends.
#[pyclass(frozen)]
struct ArrowStream {
    stream: Mutex<Option<FFI_ArrowArrayStream>>,
}

#[pymethods]
impl ArrowStream {
    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let stream = self
            .stream
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| PyValueError::new_err("stream already consumed"))?;
        // Dropping an unconsumed FFI_ArrowArrayStream calls its release.
        PyCapsule::new_with_value_and_destructor(py, stream, c"arrow_array_stream", |s, _| drop(s))
    }
}

/// `await osi_reader.read_parquet(store, path, columns=None)` -> ArrowStream.
/// Uses parquet's async reader (footer + column-chunk range requests) through
/// the object_store 0.13 view of the foreign store.
#[pyfunction]
#[pyo3(signature = (store, path, columns = None))]
fn read_parquet<'py>(
    py: Python<'py>,
    store: &Store,
    path: String,
    columns: Option<Vec<String>>,
) -> PyResult<Bound<'py, PyAny>> {
    let store = store.store_013.clone();
    future_into_py(py, async move {
        #[allow(deprecated)]
        let reader = ParquetObjectReader::new(store, object_store_0_13::path::Path::from(path));
        let mut builder = ParquetRecordBatchStreamBuilder::new(reader).await.map_err(io_err)?;
        if let Some(columns) = columns {
            let mask = ProjectionMask::columns(builder.parquet_schema(), columns.iter().map(|c| c.as_str()));
            builder = builder.with_projection(mask);
        }
        let stream = builder.build().map_err(io_err)?;
        let schema = stream.schema().clone();
        let batches: Vec<RecordBatch> = stream.try_collect().await.map_err(io_err)?;
        let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
        Ok(ArrowStream { stream: Mutex::new(Some(FFI_ArrowArrayStream::new(Box::new(reader)))) })
    })
}

// ---------------------------------------------------------------------------
// Benchmark loops that run entirely in Rust (one Python call per run), so the
// numbers show store + ABI cost without per-operation Python overhead.
// ---------------------------------------------------------------------------

/// `await bench_get(store, paths, concurrency)` -> seconds for all full GETs.
#[pyfunction]
fn bench_get<'py>(py: Python<'py>, store: &Store, paths: Vec<String>, concurrency: usize) -> PyResult<Bound<'py, PyAny>> {
    let store = store.store.clone();
    future_into_py(py, async move {
        let t = std::time::Instant::now();
        futures::stream::iter(paths)
            .map(|p| {
                let store = store.clone();
                async move { store.get(&Path::from(p)).await?.bytes().await }
            })
            .buffer_unordered(concurrency)
            .try_for_each(|_| async { Ok(()) })
            .await
            .map_err(to_py_err)?;
        Ok(t.elapsed().as_secs_f64())
    })
}

/// `await bench_range(store, path, file_size, length, n, concurrency)` -> seconds
/// for `n` reads of `length` bytes at pseudo-random offsets (Lance-style).
#[pyfunction]
fn bench_range<'py>(
    py: Python<'py>,
    store: &Store,
    path: String,
    file_size: u64,
    length: u64,
    n: usize,
    concurrency: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let store = store.store.clone();
    future_into_py(py, async move {
        let path = Path::from(path);
        let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
        let offsets: Vec<u64> = (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x % (file_size - length)) / 4096 * 4096
            })
            .collect();
        let t = std::time::Instant::now();
        futures::stream::iter(offsets)
            .map(|o| {
                let (store, path) = (store.clone(), path.clone());
                async move { store.get_range(&path, o..o + length).await }
            })
            .buffer_unordered(concurrency)
            .try_for_each(|_| async { Ok(()) })
            .await
            .map_err(to_py_err)?;
        Ok(t.elapsed().as_secs_f64())
    })
}

/// `await bench_put(store, prefix, n, size, concurrency)` -> seconds.
#[pyfunction]
fn bench_put<'py>(
    py: Python<'py>,
    store: &Store,
    prefix: String,
    n: usize,
    size: usize,
    concurrency: usize,
) -> PyResult<Bound<'py, PyAny>> {
    let store = store.store.clone();
    future_into_py(py, async move {
        let body = Bytes::from(vec![7u8; size]);
        let t = std::time::Instant::now();
        futures::stream::iter(0..n)
            .map(|i| {
                let (store, body) = (store.clone(), body.clone());
                let path = Path::from(format!("{prefix}/{i:06}"));
                async move { store.put(&path, body.into()).await }
            })
            .buffer_unordered(concurrency)
            .try_for_each(|_| async { Ok(()) })
            .await
            .map_err(to_py_err)?;
        Ok(t.elapsed().as_secs_f64())
    })
}

#[pymodule]
fn osi_reader(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Store>()?;
    m.add_class::<ByteStream>()?;
    m.add_class::<ArrowStream>()?;
    m.add_function(wrap_pyfunction!(register_factory, m)?)?;
    m.add_function(wrap_pyfunction!(open, m)?)?;
    m.add_function(wrap_pyfunction!(read_parquet, m)?)?;
    m.add_function(wrap_pyfunction!(bench_get, m)?)?;
    m.add_function(wrap_pyfunction!(bench_range, m)?)?;
    m.add_function(wrap_pyfunction!(bench_put, m)?)?;
    m.add("PreconditionError", m.py().get_type::<PreconditionError>())?;
    m.add("BUILD_INFO", BUILD_INFO)?;
    Ok(())
}
