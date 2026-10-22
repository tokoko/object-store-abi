// Factories: creating stores from a URL plus options (scheme registration).

/// What a plugin implements to serve URL schemes.
pub trait StoreFactory: Send + Sync + 'static {
    /// Comma separated, e.g. `"hdfs,viewfs"`.
    fn schemes(&self) -> &str;

    fn new_store(
        &self,
        url: &str,
        options: &[(String, String)],
    ) -> BoxFuture<'static, Result<(Arc<dyn ObjectStore>, OsiCapabilities)>>;

    /// Non-secret identity for caching stores; `None`: the host's default key.
    fn cache_key(&self, _url: &str, _options: &[(String, String)]) -> Option<String> {
        None
    }
}

struct ExportedFactory {
    factory: Arc<dyn StoreFactory>,
    rt: Handle,
}

/// Exposes `factory` through the ABI; stores it creates run on `rt`.
pub fn export_factory(factory: Arc<dyn StoreFactory>, rt: Handle) -> OsiStoreFactory {
    static VTABLE: OsiStoreFactoryVTable = OsiStoreFactoryVTable {
        struct_size: size_of::<OsiStoreFactoryVTable>(),
        abi_major: OSI_ABI_MAJOR,
        abi_minor: OSI_ABI_MINOR,
        clone: exported_factory::clone,
        release: exported_factory::release,
        schemes: exported_factory::schemes,
        new_store: exported_factory::new_store,
        cache_key: exported_factory::cache_key,
    };
    let private_data = Arc::into_raw(Arc::new(ExportedFactory { factory, rt })) as *mut c_void;
    OsiStoreFactory { vtable: &VTABLE, private_data }
}

mod exported_factory {
    use super::*;

    unsafe fn this<'a>(f: *const OsiStoreFactory) -> &'a ExportedFactory {
        unsafe { &*((*f).private_data as *const ExportedFactory) }
    }

    pub unsafe extern "C" fn clone(f: *const OsiStoreFactory, out: *mut OsiStoreFactory) {
        unsafe {
            Arc::increment_strong_count((*f).private_data as *const ExportedFactory);
            out.write(OsiStoreFactory { vtable: (*f).vtable, private_data: (*f).private_data });
        }
    }

    pub unsafe extern "C" fn release(f: *mut OsiStoreFactory) {
        unsafe {
            drop(Arc::from_raw((*f).private_data as *const ExportedFactory));
            (*f).private_data = ptr::null_mut();
        }
    }

    pub unsafe extern "C" fn schemes(f: *const OsiStoreFactory) -> OsiStr {
        OsiStr::new(unsafe { this(f) }.factory.schemes())
    }

    pub unsafe extern "C" fn new_store(
        f: *const OsiStoreFactory,
        url: OsiStr,
        options: *const OsiKeyValue,
        n_options: usize,
        done: OsiCompletion<OsiStore>,
    ) -> OsiOpHandle {
        let ex = unsafe { this(f) };
        let created = ex.factory.new_store(unsafe { url.as_str() }, &unsafe { pairs_from_abi(options, n_options) });
        let rt = ex.rt.clone();
        respond(&ex.rt, done, async move { Ok(created.await?) }, move |(store, caps)| export_store(store, rt, caps))
    }

    pub unsafe extern "C" fn cache_key(
        f: *const OsiStoreFactory,
        url: OsiStr,
        options: *const OsiKeyValue,
        n_options: usize,
        out: *mut OsiBuf,
    ) -> bool {
        let options = unsafe { pairs_from_abi(options, n_options) };
        let key = unsafe { this(f) }.factory.cache_key(unsafe { url.as_str() }, &options);
        key.map(|k| unsafe { out.write(bytes_to_abi(k.into())) }).is_some()
    }
}

/// A store factory from another binary (a dynamically loaded plugin, a capsule).
#[derive(Clone)]
pub struct ForeignFactory {
    raw: Arc<Owned<OsiStoreFactory>>,
}

impl ForeignFactory {
    /// # Safety
    /// `factory` must come from a conforming producer.
    pub unsafe fn try_new(factory: OsiStoreFactory) -> Result<Self> {
        let raw = Owned(factory);
        let vt = unsafe { raw.vtable.as_ref() }.ok_or_else(|| generic("null vtable"))?;
        if vt.abi_major != OSI_ABI_MAJOR || vt.struct_size < OsiStoreFactoryVTable::V1_0_SIZE {
            return Err(generic(format!("incompatible factory ABI {}.{}", vt.abi_major, vt.abi_minor)));
        }
        Ok(Self { raw: Arc::new(raw) })
    }

    fn vt(&self) -> &OsiStoreFactoryVTable {
        unsafe { &*self.raw.vtable }
    }

    pub fn schemes(&self) -> Vec<String> {
        let schemes = unsafe { (self.vt().schemes)(&self.raw.0).as_str() };
        schemes.split(',').map(str::trim).filter(|s| !s.is_empty()).map(String::from).collect()
    }

    pub async fn new_store(&self, url: &str, options: &[(String, String)]) -> Result<Arc<dyn ObjectStore>> {
        let store = self.new_raw_store(url, options).await?;
        unsafe { import_store(store) }
    }

    /// The ABI store itself, e.g. to hand on to yet another binary unwrapped.
    pub async fn new_raw_store(&self, url: &str, options: &[(String, String)]) -> Result<OsiStore> {
        let op = {
            let kvs = kv_views(options);
            let (vt, f) = (self.vt(), &self.raw.0);
            unsafe { OpFuture::<OsiStore>::submit(|done| (vt.new_store)(f, OsiStr::new(url), kvs.as_ptr(), kvs.len(), done)) }
        };
        Ok(op.await.map_err(|e| error_from_abi(&e, url))?.into_inner())
    }

    pub fn cache_key(&self, url: &str, options: &[(String, String)]) -> Option<String> {
        let kvs = kv_views(options);
        let mut out = OsiBuf { ptr: ptr::null(), len: 0, owner: ptr::null_mut(), release: None };
        let found = unsafe { (self.vt().cache_key)(&self.raw.0, OsiStr::new(url), kvs.as_ptr(), kvs.len(), &mut out) };
        found.then(|| String::from_utf8_lossy(&unsafe { bytes_from_abi(out) }).into_owned())
    }
}
