//! Apache Iceberg storage on object store drivers loaded at run time.
//!
//! ```no_run
//! # use std::{collections::HashMap, sync::Arc};
//! # use iceberg::{CatalogBuilder, memory::MemoryCatalogBuilder};
//! # use iceberg_storage_osi::OsiStorageFactory;
//! # async fn f(properties: HashMap<String, String>) -> iceberg::Result<()> {
//! let catalog = MemoryCatalogBuilder::default()
//!     .with_storage_factory(Arc::new(OsiStorageFactory::new("/path/to/driver.so")))
//!     .load("demo", properties)
//!     .await?;
//! # Ok(()) }
//! ```
//!
//! Iceberg's `s3.*` properties are translated to the driver's options. A property
//! `osi.<name>` is passed on as the option `<name>`, for any driver and scheme.

mod options;

use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig, StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use object_store_abi_adapter::load::load_driver;
use object_store_abi_adapter::v0_14::ForeignFactory;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::OnceCell;

const CONCURRENT_DELETES: usize = 32;

fn io_error(e: object_store::Error) -> Error {
    let kind = match e {
        object_store::Error::NotImplemented { .. } | object_store::Error::NotSupported { .. } => {
            ErrorKind::FeatureUnsupported
        }
        _ => ErrorKind::Unexpected,
    };
    Error::new(kind, "Failure in doing io operation").with_source(e)
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, message)
}

/// Builds [`OsiStorage`] from a driver, a shared library that exports
/// `osi_get_store_factory_v1`.
///
/// Using it runs native code from that file. The path is serialized along with a
/// `FileIO`, so only deserialize one from a source you trust to choose it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OsiStorageFactory {
    driver: PathBuf,
}

impl OsiStorageFactory {
    pub fn new(driver: impl Into<PathBuf>) -> Self {
        Self { driver: driver.into() }
    }
}

#[typetag::serde]
impl StorageFactory for OsiStorageFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let storage = OsiStorage {
            driver: self.driver.clone(),
            properties: config.props().clone(),
            factory: OnceLock::new(),
            stores: Default::default(),
        };
        storage.factory()?; // report a bad driver now, not on first use
        Ok(Arc::new(storage))
    }
}

type Stores = Mutex<HashMap<String, Arc<OnceCell<Arc<dyn ObjectStore>>>>>;

/// Iceberg storage on a driver. Opens one store per bucket, on first use.
#[derive(Clone, Serialize, Deserialize)]
pub struct OsiStorage {
    driver: PathBuf,
    properties: HashMap<String, String>,
    #[serde(skip)]
    factory: OnceLock<ForeignFactory>,
    #[serde(skip)]
    stores: Arc<Stores>,
}

impl fmt::Debug for OsiStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Property values may be secrets.
        let mut names: Vec<_> = self.properties.keys().collect();
        names.sort();
        f.debug_struct("OsiStorage").field("driver", &self.driver).field("properties", &names).finish_non_exhaustive()
    }
}

/// `s3://bucket/a/b` is (`s3://bucket`, `a/b`); a plain absolute path is a file.
fn split_location(location: &str) -> Result<(String, &str)> {
    if location.starts_with('/') {
        return Ok(("file:///".into(), &location[1..]));
    }
    let bad = || invalid(format!("not an absolute location: {location}"));
    let (scheme, rest) = location.split_once(':').ok_or_else(bad)?;
    if scheme == "file" {
        // file:/a, file:///a
        let path = rest.strip_prefix("//").unwrap_or(rest);
        return Ok(("file:///".into(), path.strip_prefix('/').ok_or_else(bad)?));
    }
    let rest = rest.strip_prefix("//").ok_or_else(bad)?;
    let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
    if scheme.is_empty() || bucket.is_empty() {
        return Err(bad());
    }
    Ok((format!("{scheme}://{bucket}"), key))
}

/// The key as it is: `Path::parse` would drop outer slashes and so change it.
fn parse_key(location: &str, key: &str) -> Result<Path> {
    if key.is_empty() || key.starts_with('/') || key.ends_with('/') {
        return Err(invalid(format!("not the location of a file: {location}")));
    }
    Path::parse(key).map_err(|e| invalid(format!("unsupported location: {location}")).with_source(e))
}

impl OsiStorage {
    fn factory(&self) -> Result<&ForeignFactory> {
        if let Some(factory) = self.factory.get() {
            return Ok(factory);
        }
        let error = |e: String| Error::new(ErrorKind::Unexpected, format!("cannot load storage driver: {e}"));
        // SAFETY: the user chose this library as the driver (see OsiStorageFactory).
        let raw = unsafe { load_driver(&self.driver) }.map_err(|e| error(e.to_string()))?;
        let factory = unsafe { ForeignFactory::try_new(raw) }.map_err(|e| error(e.to_string()))?;
        Ok(self.factory.get_or_init(|| factory))
    }

    async fn store(&self, root: &str) -> Result<Arc<dyn ObjectStore>> {
        let cell = self.stores.lock().unwrap().entry(root.to_string()).or_default().clone();
        let open = async || {
            let scheme = root.split(':').next().unwrap_or_default();
            let options = options::for_driver(scheme, &self.properties)?;
            self.factory()?.new_store(root, &options).await.map_err(|e| {
                Error::new(ErrorKind::Unexpected, format!("cannot open {root}")).with_source(e)
            })
        };
        cell.get_or_try_init(open).await.cloned()
    }

    async fn locate(&self, location: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
        let (root, key) = split_location(location)?;
        let key = parse_key(location, key)?;
        Ok((self.store(&root).await?, key))
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for OsiStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let (store, key) = self.locate(path).await?;
        match store.head(&key).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(io_error(e)),
        }
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let (store, key) = self.locate(path).await?;
        Ok(FileMetadata { size: store.head(&key).await.map_err(io_error)?.size })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let (store, key) = self.locate(path).await?;
        store.get(&key).await.map_err(io_error)?.bytes().await.map_err(io_error)
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let (store, key) = self.locate(path).await?;
        Ok(Box::new(OsiReader { store, key }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let (store, key) = self.locate(path).await?;
        store.put(&key, bs.into()).await.map_err(io_error)?;
        Ok(())
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let (store, key) = self.locate(path).await?;
        Ok(Box::new(OsiWriter { inner: Some(BufWriter::new(store, key)), size: 0 }))
    }

    /// Deleting a file that does not exist succeeds, as it does on S3.
    async fn delete(&self, path: &str) -> Result<()> {
        let (store, key) = self.locate(path).await?;
        match store.delete(&key).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(io_error(e)),
        }
    }

    /// Deletes everything below the directory `path`: `a/b` covers `a/b/c`, but
    /// not `a/bc`. Refuses to empty a whole bucket.
    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let (root, key) = split_location(path)?;
        let prefix = parse_key(path, key.strip_suffix('/').unwrap_or(key))?;
        let store = self.store(&root).await?;
        // One request per file: the ABI has no batch delete yet.
        store
            .list(Some(&prefix))
            .map_err(io_error)
            .try_for_each_concurrent(CONCURRENT_DELETES, |file| {
                let store = store.clone();
                async move {
                    match store.delete(&file.location).await {
                        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                        Err(e) => Err(io_error(e)),
                    }
                }
            })
            .await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        paths
            .map(Ok)
            .try_for_each_concurrent(CONCURRENT_DELETES, |path| async move { self.delete(&path).await })
            .await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

struct OsiReader {
    store: Arc<dyn ObjectStore>,
    key: Path,
}

#[async_trait]
impl FileRead for OsiReader {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let expected = range.end - range.start;
        let bytes = self.store.get_range(&self.key, range).await.map_err(io_error)?;
        if bytes.len() as u64 != expected {
            return Err(Error::new(
                ErrorKind::Unexpected,
                format!("{}: read {} bytes instead of {expected}", self.key, bytes.len()),
            ));
        }
        Ok(bytes)
    }
}

/// Small files become one put, larger ones a multipart upload.
struct OsiWriter {
    inner: Option<BufWriter>,
    size: u64,
}

fn closed() -> Error {
    invalid("the file is already closed, or writing to it has failed")
}

#[async_trait]
impl FileWrite for OsiWriter {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        let size = bs.len() as u64;
        let writer = self.inner.as_mut().ok_or_else(closed)?;
        if let Err(e) = writer.put(bs).await {
            // Later writes must not complete a file with a hole in it.
            let _ = writer.abort().await;
            self.inner = None;
            return Err(io_error(e));
        }
        self.size += size;
        Ok(())
    }

    async fn close(&mut self) -> Result<FileMetadata> {
        let mut writer = self.inner.take().ok_or_else(closed)?;
        writer.shutdown().await.map_err(|e| {
            Error::new(ErrorKind::Unexpected, "Failure in doing io operation").with_source(e)
        })?;
        Ok(FileMetadata { size: self.size })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locations() {
        for (location, root, key) in [
            ("s3://bucket/a/b%20c", "s3://bucket", "a/b%20c"),
            ("s3a://bucket", "s3a://bucket", ""),
            ("abfss://c@acc.dfs.core.windows.net/x", "abfss://c@acc.dfs.core.windows.net", "x"),
            ("file:///tmp/x", "file:///", "tmp/x"),
            ("file:/tmp/x", "file:///", "tmp/x"),
            ("/tmp/x", "file:///", "tmp/x"),
        ] {
            assert_eq!(split_location(location).unwrap(), (root.to_string(), key), "{location}");
        }
        for location in ["", "a/b", "s3:/b/k", "s3:///k", "://b/k", "file://host/x"] {
            assert!(split_location(location).is_err(), "{location}");
        }
        for key in ["", "a/", "/a", "a//b", "a/../b"] {
            assert!(parse_key("", key).is_err(), "{key}");
        }
        assert_eq!(parse_key("", "a/b%20c").unwrap().as_ref(), "a/b%20c");
    }
}
