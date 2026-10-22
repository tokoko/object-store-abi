// Import: an ABI store as `object_store::ObjectStore` (the consumer side).

/// An `ObjectStore` backed by a store from another binary.
#[derive(Clone)]
pub struct ForeignStore {
    raw: Arc<Owned<OsiStore>>,
}

/// Adopts an ABI store (taking over the reference). A store exported by this
/// same module of this same binary comes back as the original `Arc`.
///
/// # Safety
/// `store` must come from a conforming producer.
pub unsafe fn import_store(store: OsiStore) -> Result<Arc<dyn ObjectStore>> {
    if ptr::eq(store.vtable, &STORE_VTABLE) {
        let store = Owned(store);
        return Ok(unsafe { Exported::from_abi(&store.0) }.store.clone());
    }
    Ok(Arc::new(unsafe { ForeignStore::try_new(store) }?))
}

impl ForeignStore {
    /// Like [`import_store`], but always goes through the ABI.
    ///
    /// # Safety
    /// See [`import_store`].
    pub unsafe fn try_new(store: OsiStore) -> Result<Self> {
        let raw = Owned(store);
        let vt = unsafe { raw.vtable.as_ref() }.ok_or_else(|| generic("null vtable"))?;
        if vt.abi_major != OSI_ABI_MAJOR || vt.struct_size < OsiStoreVTable::V1_0_SIZE {
            return Err(generic(format!("incompatible store ABI {}.{}", vt.abi_major, vt.abi_minor)));
        }
        Ok(Self { raw: Arc::new(raw) })
    }

    pub fn capabilities(&self) -> OsiCapabilities {
        unsafe { (self.vt().capabilities)(self.this()) }
    }

    fn vt(&self) -> &OsiStoreVTable {
        unsafe { &*self.raw.vtable }
    }

    fn this(&self) -> *const OsiStore {
        &self.raw.0
    }

    /// Makes the vtable call now (borrowed arguments need only live until it
    /// returns) and returns a future of the result, errors mapped for `path`.
    fn call<T: AbiOwned + 'static>(
        &self,
        path: &str,
        f: impl FnOnce(&OsiStoreVTable, *const OsiStore, OsiCompletion<T>) -> OsiOpHandle,
    ) -> impl Future<Output = Result<Owned<T>>> + Send + 'static {
        let op = unsafe { OpFuture::submit(|done| f(self.vt(), self.this(), done)) };
        let path = path.to_string();
        async move { op.await.map_err(|e| error_from_abi(&e, &path)) }
    }

    fn pages(&self, prefix: Option<&Path>, offset: Option<&Path>, delimiter: bool) -> BoxStream<'static, Result<Owned<OsiListPage>>> {
        let (p, o) = (OsiStr::opt(prefix.map(|p| p.as_ref())), OsiStr::opt(offset.map(|o| o.as_ref())));
        let mut out = OsiStream::NONE;
        unsafe { (self.vt().list)(self.this(), p, o, delimiter, &mut out) };
        let path = prefix.map(Path::to_string).unwrap_or_default();
        import_stream(out).map_err(move |e| error_from_abi(&e, &path)).boxed()
    }

    fn list_impl(&self, prefix: Option<&Path>, offset: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let objects = |page: Owned<OsiListPage>| stream::iter(unsafe { objects_of(&page) }.into_iter().map(Ok));
        self.pages(prefix, offset, false).map_ok(objects).try_flatten().boxed()
    }

    async fn copy_or_rename(&self, from: &Path, to: &Path, create: bool, rename: bool) -> Result<()> {
        let mode = if create { OsiCopyMode::CREATE } else { OsiCopyMode::OVERWRITE };
        // Conflicts are reported against the destination.
        let op = self.call(to.as_ref(), |vt, this, done| unsafe {
            let (from, to) = (OsiStr::new(from.as_ref()), OsiStr::new(to.as_ref()));
            (if rename { vt.rename } else { vt.copy })(this, from, to, mode, done)
        });
        op.await.map(drop)
    }

    fn describe(&self) -> String {
        let mut buf = OsiBuf { ptr: ptr::null(), len: 0, owner: ptr::null_mut(), release: None };
        unsafe { (self.vt().describe)(self.this(), &mut buf) };
        String::from_utf8_lossy(&unsafe { bytes_from_abi(buf) }).into_owned()
    }
}

unsafe fn objects_of(page: &OsiListPage) -> Vec<ObjectMeta> {
    unsafe { slice(page.objects, page.n_objects) }.iter().map(|m| unsafe { meta_from_abi(m) }).collect()
}

impl fmt::Display for ForeignStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.describe())
    }
}

impl fmt::Debug for ForeignStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ForeignStore({})", self.describe())
    }
}

#[async_trait]
impl ObjectStore for ForeignStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        let result = {
            let mut bufs: Vec<_> = payload.into_iter().map(bytes_to_abi).collect();
            let attributes = attributes_to_pairs(&opts.attributes);
            let kvs = kv_views(&attributes);
            let options = put_options_to_abi(&opts.mode, &kvs);
            self.call(location.as_ref(), |vt, this, done| unsafe {
                (vt.put)(this, OsiStr::new(location.as_ref()), bufs.as_mut_ptr(), bufs.len(), &options, done)
            })
        };
        Ok(unsafe { put_result_from_abi(&*result.await?) })
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        let upload = {
            let attributes = attributes_to_pairs(&opts.attributes);
            let kvs = kv_views(&attributes);
            let options = put_options_to_abi(&PutMode::Overwrite, &kvs);
            self.call(location.as_ref(), |vt, this, done| unsafe {
                (vt.put_multipart)(this, OsiStr::new(location.as_ref()), &options, done)
            })
        };
        let raw = Arc::new(upload.await?);
        Ok(Box::new(ForeignUpload { raw, path: location.to_string() }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let result = {
            let options = get_options_to_abi(&options);
            self.call(location.as_ref(), |vt, this, done| unsafe {
                (vt.get)(this, OsiStr::new(location.as_ref()), &options, done)
            })
        };
        let mut r = result.await?;
        let meta = unsafe { meta_from_abi(&r.meta) };
        let attributes = attributes_from_abi(unsafe { slice(r.attributes, r.n_attributes) });
        let prefetched = stream::iter(take_buf_list(&mut r.prefetched).into_iter().map(Ok::<_, object_store::Error>));
        let rest = Owned(std::mem::replace(&mut r.stream, OsiStream::NONE));
        let body = if r.prefetched_is_complete {
            prefetched.boxed()
        } else {
            let path = location.to_string();
            let chunks = |mut c: Owned<OsiStreamChunk>| stream::iter(take_buf_list(&mut c.data).into_iter().map(Ok::<_, Owned<OsiError>>));
            let rest = import_stream(rest.into_inner()).map_ok(chunks).try_flatten();
            prefetched.chain(rest.map_err(move |e| error_from_abi(&e, &path))).boxed()
        };
        Ok(make_get_result(GetResultPayload::Stream(body), meta, r.range_start..r.range_end, attributes))
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        let this = self.clone();
        let delete = move |location: Result<Path>| {
            let this = this.clone();
            async move {
                let location = location?;
                let path = location.as_ref();
                this.call(path, |vt, s, done| unsafe { (vt.delete)(s, OsiStr::new(path), done) }).await?;
                Ok(location)
            }
        };
        locations.map(delete).buffered(10).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.list_impl(prefix, None)
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, Result<ObjectMeta>> {
        self.list_impl(prefix, Some(offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let pages: Vec<_> = self.pages(prefix, None, true).try_collect().await?;
        let (mut prefixes, mut objects) = (Vec::new(), Vec::new());
        for page in &pages {
            let common = unsafe { slice(page.common_prefixes, page.n_common_prefixes) };
            prefixes.extend(common.iter().map(|s| path_lossy(unsafe { s.as_str() })));
            objects.extend(unsafe { objects_of(page) });
        }
        Ok(make_list_result(prefixes, objects))
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.copy_or_rename(from, to, matches!(options.mode, CopyMode::Create), false).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.copy_or_rename(from, to, matches!(options.target_mode, RenameTargetMode::Create), true).await
    }
}

struct ForeignUpload {
    raw: Arc<Owned<OsiUpload>>,
    path: String,
}

impl fmt::Debug for ForeignUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ForeignUpload({})", self.path)
    }
}

impl ForeignUpload {
    fn call<T: AbiOwned + 'static>(
        &self,
        f: impl FnOnce(*mut c_void, OsiCompletion<T>) -> OsiOpHandle,
    ) -> impl Future<Output = Result<Owned<T>>> + Send + 'static {
        let op = unsafe { OpFuture::submit(|done| f(self.raw.private_data, done)) };
        let path = self.path.clone();
        async move { op.await.map_err(|e| error_from_abi(&e, &path)) }
    }
}

#[async_trait]
impl MultipartUpload for ForeignUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let Some(put_part) = self.raw.put_part else {
            return Box::pin(async { Err(generic("upload without put_part")) });
        };
        let mut bufs: Vec<_> = data.into_iter().map(bytes_to_abi).collect();
        let op = self.call::<OsiUnit>(|p, done| unsafe { put_part(p, bufs.as_mut_ptr(), bufs.len(), done) });
        Box::pin(async move { op.await.map(drop) })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let complete = self.raw.complete.ok_or_else(|| generic("upload without complete"))?;
        let r = self.call(|p, done| unsafe { complete(p, done) }).await?;
        Ok(unsafe { put_result_from_abi(&r) })
    }

    async fn abort(&mut self) -> Result<()> {
        let abort = self.raw.abort.ok_or_else(|| generic("upload without abort"))?;
        self.call::<OsiUnit>(|p, done| unsafe { abort(p, done) }).await.map(drop)
    }
}
