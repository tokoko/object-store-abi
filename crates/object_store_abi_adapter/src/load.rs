//! Loading a native driver: a shared library exporting `osi_get_store_factory_v1`.

use std::io::{Error, ErrorKind};
use std::path::Path;
use std::ptr;

use object_store_abi::*;

/// Loads the driver at `path` and returns its factory, to be passed to
/// `ForeignFactory::try_new`, which checks the ABI version.
///
/// The library is never unloaded: stores, callbacks and driver threads may
/// outlive everything the caller can see. A missing file is `NotFound`; anything
/// else that goes wrong is `InvalidData`.
///
/// # Safety
/// Runs native code from the file, which must be a conforming driver.
pub unsafe fn load_driver(path: impl AsRef<Path>) -> std::io::Result<OsiStoreFactory> {
    let path = path.as_ref();
    let context = |kind, e: String| Error::new(kind, format!("driver {}: {e}", path.display()));
    // An absolute path also keeps the loader from searching system directories.
    let absolute = std::fs::canonicalize(path).map_err(|e| context(e.kind(), e.to_string()))?;
    let invalid = |e: String| context(ErrorKind::InvalidData, e);

    let mut factory = OsiStoreFactory { vtable: ptr::null(), private_data: ptr::null_mut() };
    let status = unsafe {
        let library = libloading::Library::new(absolute).map_err(|e| invalid(e.to_string()))?;
        let get_factory = library.get::<OsiGetFactoryFn>(OSI_FACTORY_SYMBOL).map(|f| *f);
        let get_factory = get_factory.map_err(|e| invalid(format!("not an OSI driver: {e}")))?;
        std::mem::forget(library);
        get_factory(&mut factory)
    };
    if status != OsiStatus::OK {
        return Err(invalid(format!("initialization failed with status {}", status.0)));
    }
    Ok(factory)
}
