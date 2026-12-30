//! `osi_driver_manager`: a generic Python client for native object store drivers.
//!
//! A driver is any shared library exporting `osi_get_store_factory_v1`. It needs
//! no Python bindings: this package loads it, offers an asyncio API on top, and
//! shares its stores with other packages as `__osi_object_store__` capsules.

use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use object_store_abi_adapter::abi::*;
use object_store_abi_adapter::load::load_driver;
use object_store_abi_adapter::v0_14::{ForeignFactory, import_store};
use object_store_abi_adapter::{Owned, clone_factory, clone_store};
use pyo3::exceptions::*;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyCapsule, PyDict, PyInt, PyString};
use pyo3_async_runtimes::tokio::future_into_py;

pyo3::create_exception!(osi_driver_manager, PreconditionError, PyOSError, "A conditional write or read failed.");

fn to_py_err(e: object_store::Error) -> PyErr {
    use object_store::Error as E;
    let message = e.to_string();
    match e {
        E::NotFound { .. } => PyFileNotFoundError::new_err(message),
        E::AlreadyExists { .. } => PyFileExistsError::new_err(message),
        E::Precondition { .. } => PreconditionError::new_err(message),
        E::PermissionDenied { .. } | E::Unauthenticated { .. } => PyPermissionError::new_err(message),
        E::NotImplemented { .. } | E::NotSupported { .. } => PyNotImplementedError::new_err(message),
        _ => PyOSError::new_err(message),
    }
}

/// Keys are used exactly as given. `Path::parse` would drop outer slashes, so
/// `delete("dir/")` would delete `dir`; `Path::from` would percent-encode.
fn key(path: &str) -> PyResult<Path> {
    if path.is_empty() || path.starts_with('/') || path.ends_with('/') {
        return Err(PyValueError::new_err(format!("key must not be empty or start or end with '/': {path:?}")));
    }
    Path::parse(path).map_err(|e| PyValueError::new_err(e.to_string()))
}

/// Option values cross as strings; `None` means "not set".
fn options_from_py(options: Option<&Bound<'_, PyDict>>) -> PyResult<Vec<(String, String)>> {
    let mut out = Vec::new();
    for (k, v) in options.into_iter().flatten() {
        let k: String = k.extract()?;
        if v.is_none() {
            continue;
        }
        let v = if let Ok(b) = v.cast::<PyBool>() {
            b.is_true().to_string()
        } else if v.is_instance_of::<PyString>() || v.is_instance_of::<PyInt>() {
            v.str()?.to_string()
        } else {
            return Err(PyTypeError::new_err(format!("option {k:?} must be a str, int, bool or None")));
        };
        out.push((k, v));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Capsules
// ---------------------------------------------------------------------------

/// `repr(transparent)`: the capsule pointer *is* the `OsiStore*` / `OsiStoreFactory*`.
#[repr(transparent)]
struct Payload<T>(T);
unsafe impl<T> Send for Payload<T> {}

fn store_from_py(obj: &Bound<'_, PyAny>) -> PyResult<OsiStore> {
    if !obj.hasattr("__osi_object_store__")? {
        return Err(PyTypeError::new_err("object does not implement __osi_object_store__"));
    }
    let capsule = obj.call_method0("__osi_object_store__")?;
    let capsule = capsule.cast::<PyCapsule>()?;
    let store = capsule.pointer_checked(Some(OSI_STORE_CAPSULE_NAME))?.as_ptr() as *const OsiStore;
    // Capsules are shared, so take our own reference, while the capsule is alive.
    Ok(unsafe { clone_store(&*store) })
}

// ---------------------------------------------------------------------------
// Driver
// ---------------------------------------------------------------------------

/// A native driver, loaded from a shared library.
///
/// Loading runs native code from that file. Libraries are never unloaded, since
/// stores, callbacks and driver threads may outlive this object.
#[pyclass(frozen, module = "osi_driver_manager")]
struct Driver {
    path: PathBuf,
    raw: Owned<OsiStoreFactory>,
    factory: ForeignFactory,
}

impl Driver {
    fn load(path: PathBuf) -> PyResult<Self> {
        let out = unsafe { load_driver(&path) }.map_err(|e| match e.kind() {
            std::io::ErrorKind::InvalidData => PyImportError::new_err(e.to_string()),
            _ => PyErr::from(e),
        })?;
        let import_err = |e: String| PyImportError::new_err(format!("driver {}: {e}", path.display()));
        let view = OsiStoreFactory { vtable: out.vtable, private_data: out.private_data };
        // Takes over the reference and checks the ABI version before any other call.
        let factory = unsafe { ForeignFactory::try_new(out) }.map_err(|e| import_err(e.to_string()))?;
        let raw = Owned(unsafe { clone_factory(&view) });
        Ok(Self { path, raw, factory })
    }

    fn connect_url(&self, py: Python<'_>, url: &str, options: Option<&Bound<'_, PyDict>>) -> PyResult<Store> {
        let scheme = url.split_once("://").map(|(s, _)| s);
        let schemes = self.factory.schemes();
        // The URL may hold credentials, so errors only name the scheme.
        if !scheme.is_some_and(|s| schemes.iter().any(|x| x.eq_ignore_ascii_case(s))) {
            return Err(PyValueError::new_err(format!("driver serves {schemes:?}, not scheme {scheme:?}")));
        }
        let options = options_from_py(options)?;
        // Blocking is safe: drivers make progress without the caller's runtime.
        let raw = py.detach(|| futures::executor::block_on(self.factory.new_raw_store(url, &options)).map(Owned));
        Store::from_raw(raw.map_err(to_py_err)?.into_inner())
    }
}

#[pymethods]
impl Driver {
    #[new]
    fn new(path: PathBuf) -> PyResult<Self> {
        Self::load(path)
    }

    /// URL schemes this driver serves.
    #[getter]
    fn schemes(&self) -> Vec<String> {
        self.factory.schemes()
    }

    /// Open a store. Keyword arguments are passed to the driver as options.
    #[pyo3(signature = (url, /, **options))]
    fn connect(&self, py: Python<'_>, url: &str, options: Option<&Bound<'_, PyDict>>) -> PyResult<Store> {
        self.connect_url(py, url, options)
    }

    #[pyo3(signature = (requested_version = None))]
    fn __osi_object_store_factory__<'py>(
        &self,
        py: Python<'py>,
        requested_version: Option<u32>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_version; // only OSI 1.x exists
        let factory = Payload(unsafe { clone_factory(&self.raw) });
        PyCapsule::new_with_value_and_destructor(py, factory, OSI_FACTORY_CAPSULE_NAME, |f, _| drop(Owned(f.0)))
    }

    fn __repr__(&self) -> String {
        format!("osi_driver_manager.Driver({:?}, schemes={:?})", self.path, self.factory.schemes())
    }
}

/// Open `url` with the driver in the shared library `driver` (a path or a
/// `Driver`). Other keyword arguments are passed to the driver as options.
#[pyfunction]
#[pyo3(signature = (url, /, *, driver, **options))]
fn connect(py: Python<'_>, url: &str, driver: &Bound<'_, PyAny>, options: Option<&Bound<'_, PyDict>>) -> PyResult<Store> {
    if let Ok(driver) = driver.cast::<Driver>() {
        return driver.get().connect_url(py, url, options);
    }
    Driver::load(driver.extract()?)?.connect_url(py, url, options)
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

#[derive(IntoPyObject)]
struct Meta {
    path: String,
    size: u64,
    last_modified: chrono::DateTime<chrono::Utc>,
    e_tag: Option<String>,
}

impl From<object_store::ObjectMeta> for Meta {
    fn from(m: object_store::ObjectMeta) -> Self {
        Self {
            path: m.location.to_string(),
            size: m.size,
            last_modified: m.last_modified,
            e_tag: m.e_tag,
        }
    }
}

/// One level of a listing.
#[derive(IntoPyObject)]
struct Listing {
    objects: Vec<Meta>,
    common_prefixes: Vec<String>,
}

fn prefix(prefix: Option<&str>) -> PyResult<Option<Path>> {
    prefix.map(Path::parse).transpose().map_err(|e| PyValueError::new_err(e.to_string()))
}

/// An object store with an asyncio API. `Store(obj)` accepts any object that
/// implements `__osi_object_store__`.
#[pyclass(frozen, module = "osi_driver_manager")]
struct Store {
    /// Kept to hand on the driver's own store, without wrapping it again.
    raw: Owned<OsiStore>,
    store: Arc<dyn ObjectStore>,
}

impl Store {
    fn from_raw(raw: OsiStore) -> PyResult<Self> {
        let view = OsiStore { vtable: raw.vtable, private_data: raw.private_data };
        // Checks the ABI version before anything else is called.
        let store = unsafe { import_store(raw) }.map_err(to_py_err)?;
        Ok(Self { raw: Owned(unsafe { clone_store(&view) }), store })
    }

    fn put_with<'py>(
        &self,
        py: Python<'py>,
        path: &str,
        data: &Bound<'py, PyBytes>,
        mode: PutMode,
    ) -> PyResult<Bound<'py, PyAny>> {
        let (store, path) = (self.store.clone(), key(path)?);
        let data = Bytes::copy_from_slice(data.as_bytes());
        future_into_py(py, async move {
            let options = PutOptions { mode, ..Default::default() };
            Ok(store.put_opts(&path, data.into(), options).await.map_err(to_py_err)?.e_tag)
        })
    }
}

#[pymethods]
impl Store {
    #[new]
    fn new(obj: &Bound<'_, PyAny>) -> PyResult<Self> {
        Self::from_raw(store_from_py(obj)?)
    }

    #[pyo3(signature = (requested_version = None))]
    fn __osi_object_store__<'py>(
        &self,
        py: Python<'py>,
        requested_version: Option<u32>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_version;
        let store = Payload(unsafe { clone_store(&self.raw) });
        PyCapsule::new_with_value_and_destructor(py, store, OSI_STORE_CAPSULE_NAME, |s, _| drop(Owned(s.0)))
    }

    /// Guarantees the driver claims, e.g. `put_create`.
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
        format!("osi_driver_manager.Store({})", self.store)
    }

    /// `await store.get(path)` -> bytes
    fn get<'py>(&self, py: Python<'py>, path: &str) -> PyResult<Bound<'py, PyAny>> {
        let (store, path) = (self.store.clone(), key(path)?);
        future_into_py(
            py,
            async move { store.get(&path).await.map_err(to_py_err)?.bytes().await.map_err(to_py_err) },
        )
    }

    /// `await store.get_range(path, start, end)` -> bytes (`end` is exclusive)
    fn get_range<'py>(&self, py: Python<'py>, path: &str, start: u64, end: u64) -> PyResult<Bound<'py, PyAny>> {
        if start > end {
            return Err(PyValueError::new_err("start must not be greater than end"));
        }
        let (store, path) = (self.store.clone(), key(path)?);
        future_into_py(py, async move { store.get_range(&path, start..end).await.map_err(to_py_err) })
    }

    /// `async for chunk in store.get_stream(path)`
    fn get_stream(&self, path: &str) -> PyResult<ByteStream> {
        let (store, path) = (self.store.clone(), key(path)?);
        let stream = futures::stream::once(async move { store.get(&path).await })
            .map_ok(|r| r.into_stream())
            .try_flatten()
            .boxed();
        Ok(ByteStream { inner: Arc::new(tokio::sync::Mutex::new((stream, None))) })
    }

    /// `await store.head(path)` -> dict
    fn head<'py>(&self, py: Python<'py>, path: &str) -> PyResult<Bound<'py, PyAny>> {
        let (store, path) = (self.store.clone(), key(path)?);
        future_into_py(py, async move { store.head(&path).await.map(Meta::from).map_err(to_py_err) })
    }

    /// `await store.list(prefix)` -> list[dict]. A prefix matches whole path
    /// segments: `"a/b"` matches `a/b/c` but not `a/bc`.
    #[pyo3(signature = (prefix = None))]
    fn list<'py>(&self, py: Python<'py>, prefix: Option<&str>) -> PyResult<Bound<'py, PyAny>> {
        let (store, prefix) = (self.store.clone(), self::prefix(prefix)?);
        future_into_py(py, async move {
            let metas: Vec<_> = store.list(prefix.as_ref()).map_ok(Meta::from).try_collect().await.map_err(to_py_err)?;
            Ok(metas)
        })
    }

    /// `await store.list_dir(prefix)` -> dict of `objects` and `common_prefixes`
    /// one level below `prefix`.
    #[pyo3(signature = (prefix = None))]
    fn list_dir<'py>(&self, py: Python<'py>, prefix: Option<&str>) -> PyResult<Bound<'py, PyAny>> {
        let (store, prefix) = (self.store.clone(), self::prefix(prefix)?);
        future_into_py(py, async move {
            let r = store.list_with_delimiter(prefix.as_ref()).await.map_err(to_py_err)?;
            Ok(Listing {
                objects: r.objects.into_iter().map(Meta::from).collect(),
                common_prefixes: r.common_prefixes.into_iter().map(String::from).collect(),
            })
        })
    }

    /// `await store.copy(source, destination)`, overwriting the destination
    fn copy<'py>(&self, py: Python<'py>, source: &str, destination: &str) -> PyResult<Bound<'py, PyAny>> {
        let (store, from, to) = (self.store.clone(), key(source)?, key(destination)?);
        future_into_py(py, async move { store.copy(&from, &to).await.map_err(to_py_err) })
    }

    /// `await store.put_multipart(path)` -> Upload. Always overwrites.
    fn put_multipart<'py>(&self, py: Python<'py>, path: &str) -> PyResult<Bound<'py, PyAny>> {
        let (store, path) = (self.store.clone(), key(path)?);
        future_into_py(py, async move {
            let upload = store.put_multipart(&path).await.map_err(to_py_err)?;
            Ok(Upload { inner: Arc::new(tokio::sync::Mutex::new(upload)) })
        })
    }

    /// `await store.put(path, data)` -> e_tag
    fn put<'py>(&self, py: Python<'py>, path: &str, data: &Bound<'py, PyBytes>) -> PyResult<Bound<'py, PyAny>> {
        self.put_with(py, path, data, PutMode::Overwrite)
    }

    /// `await store.put_if_absent(path, data)` -> e_tag; raises `FileExistsError`.
    fn put_if_absent<'py>(
        &self,
        py: Python<'py>,
        path: &str,
        data: &Bound<'py, PyBytes>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.put_with(py, path, data, PutMode::Create)
    }

    /// `await store.delete(path)`
    fn delete<'py>(&self, py: Python<'py>, path: &str) -> PyResult<Bound<'py, PyAny>> {
        let (store, path) = (self.store.clone(), key(path)?);
        future_into_py(py, async move { store.delete(&path).await.map_err(to_py_err) })
    }
}

/// A multipart upload. The object appears on `complete`; call `abort` to give up.
#[pyclass(frozen, module = "osi_driver_manager")]
struct Upload {
    inner: Arc<tokio::sync::Mutex<Box<dyn MultipartUpload>>>,
}

#[pymethods]
impl Upload {
    /// `await upload.put_part(data)`. Parts are ordered by call, and several may
    /// be in flight. Most stores need at least 5 MiB, except for the last part.
    fn put_part<'py>(&self, py: Python<'py>, data: &Bound<'py, PyBytes>) -> PyResult<Bound<'py, PyAny>> {
        let data = Bytes::copy_from_slice(data.as_bytes());
        // Started here, not in the future, so that call order is part order.
        let mut upload =
            self.inner.try_lock().map_err(|_| PyRuntimeError::new_err("upload is being completed or aborted"))?;
        let part = upload.put_part(data.into());
        future_into_py(py, async move { part.await.map_err(to_py_err) })
    }

    /// `await upload.complete()` -> e_tag. All parts must have finished.
    fn complete<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let upload = self.inner.clone();
        future_into_py(py, async move { Ok(upload.lock().await.complete().await.map_err(to_py_err)?.e_tag) })
    }

    /// `await upload.abort()`
    fn abort<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let upload = self.inner.clone();
        future_into_py(py, async move { upload.lock().await.abort().await.map_err(to_py_err) })
    }
}

type Chunks = BoxStream<'static, object_store::Result<Bytes>>;

/// The body, plus an error held back until the bytes before it are delivered.
#[pyclass(frozen, module = "osi_driver_manager")]
struct ByteStream {
    inner: Arc<tokio::sync::Mutex<(Chunks, Option<object_store::Error>)>>,
}

#[pymethods]
impl ByteStream {
    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Yields whatever is ready, up to about 4 MiB, per await.
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        const MAX: usize = 4 << 20;
        let inner = self.inner.clone();
        future_into_py(py, async move {
            let mut guard = inner.lock().await;
            let (stream, held_back) = &mut *guard;
            if let Some(e) = held_back.take() {
                return Err(to_py_err(e));
            }
            let first = match stream.next().await {
                Some(chunk) => chunk.map_err(to_py_err)?,
                None => return Err(PyStopAsyncIteration::new_err(())),
            };
            let (mut len, mut chunks) = (first.len(), vec![first]);
            while len < MAX {
                match stream.next().now_or_never() {
                    Some(Some(Ok(b))) => {
                        len += b.len();
                        chunks.push(b);
                    }
                    Some(Some(Err(e))) => {
                        *held_back = Some(e);
                        break;
                    }
                    Some(None) => {
                        *stream = futures::stream::empty().boxed(); // never poll past the end
                        break;
                    }
                    None => break,
                }
            }
            Ok(if chunks.len() == 1 { chunks.remove(0) } else { Bytes::from(chunks.concat()) })
        })
    }
}

#[pymodule]
fn _lib(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Driver>()?;
    m.add_class::<Store>()?;
    m.add_class::<ByteStream>()?;
    m.add_class::<Upload>()?;
    m.add_function(wrap_pyfunction!(connect, m)?)?;
    m.add("PreconditionError", m.py().get_type::<PreconditionError>())?;
    Ok(())
}
