// Export: a Rust `ObjectStore` behind the ABI (the producer side).

/// `get` bodies up to this size travel complete with the result.
const PREFETCH_LIMIT: u64 = 1 << 20;
/// Local files are read in one blocking call up to this size (as
/// `GetResult::bytes` does), else in `FILE_CHUNK`s. Streaming them via
/// `into_stream` (one blocking task per 8 KiB) is ~6x slower.
const FILE_READ_AT_ONCE: u64 = 8 << 20;
const FILE_CHUNK: u64 = 4 << 20;
const CHUNKS_PER_PAGE: usize = 128;
const LIST_PAGE_SIZE: usize = 1000;

struct Exported {
    store: Arc<dyn ObjectStore>,
    rt: Handle,
    capabilities: OsiCapabilities,
}

/// Exposes `store` through the ABI, running its operations on `rt` (e.g.
/// [`crate::default_runtime`]). `capabilities` are the guarantees the store
/// makes; they cannot be introspected from a `dyn ObjectStore`.
pub fn export_store(store: Arc<dyn ObjectStore>, rt: Handle, capabilities: OsiCapabilities) -> OsiStore {
    let exported = Arc::new(Exported { store, rt, capabilities });
    OsiStore { vtable: &STORE_VTABLE, private_data: Arc::into_raw(exported) as *mut c_void }
}

static STORE_VTABLE: OsiStoreVTable = OsiStoreVTable {
    struct_size: size_of::<OsiStoreVTable>(),
    abi_major: OSI_ABI_MAJOR,
    abi_minor: OSI_ABI_MINOR,
    capabilities: exported::capabilities,
    clone: exported::clone,
    release: exported::release,
    describe: exported::describe,
    get: exported::get,
    put: exported::put,
    put_multipart: exported::put_multipart,
    delete: exported::delete,
    list: exported::list,
    copy: exported::copy,
    rename: exported::rename,
};

impl Exported {
    unsafe fn from_abi<'a>(this: *const OsiStore) -> &'a Self {
        unsafe { &*((*this).private_data as *const Self) }
    }

    /// Runs `op` against the store and completes `done` with `to_abi(result)`.
    fn serve<T: 'static, R, F>(
        this: *const OsiStore,
        done: OsiCompletion<T>,
        op: impl FnOnce(Arc<dyn ObjectStore>) -> F,
        to_abi: impl FnOnce(R) -> T + Send + 'static,
    ) -> OsiOpHandle
    where
        F: Future<Output = std::result::Result<R, AbiError>> + Send + 'static,
    {
        let ex = unsafe { Self::from_abi(this) };
        respond(&ex.rt, done, op(ex.store.clone()), to_abi)
    }
}

/// The vtable functions. Borrowed arguments are converted before returning.
mod exported {
    use super::*;

    pub unsafe extern "C" fn capabilities(this: *const OsiStore) -> OsiCapabilities {
        unsafe { Exported::from_abi(this).capabilities }
    }

    pub unsafe extern "C" fn clone(this: *const OsiStore, out: *mut OsiStore) {
        unsafe {
            Arc::increment_strong_count((*this).private_data as *const Exported);
            out.write(OsiStore { vtable: (*this).vtable, private_data: (*this).private_data });
        }
    }

    pub unsafe extern "C" fn release(this: *mut OsiStore) {
        unsafe {
            drop(Arc::from_raw((*this).private_data as *const Exported));
            (*this).private_data = ptr::null_mut();
        }
    }

    pub unsafe extern "C" fn describe(this: *const OsiStore, out: *mut OsiBuf) {
        unsafe { out.write(bytes_to_abi(Exported::from_abi(this).store.to_string().into())) }
    }

    pub unsafe extern "C" fn get(
        this: *const OsiStore,
        path: OsiStr,
        options: *const OsiGetOptions,
        done: OsiCompletion<OsiGetResult>,
    ) -> OsiOpHandle {
        let (path, options) = (path_from_abi(path), unsafe { get_options_from_abi(options) });
        let rt = unsafe { Exported::from_abi(this) }.rt.clone();
        let op = |store: Arc<dyn ObjectStore>| async move {
            let head = options.head;
            GetParts::read(store.get_opts(&path?, options).await?, head).await
        };
        Exported::serve(this, done, op, move |parts| parts.into_abi(rt))
    }

    pub unsafe extern "C" fn put(
        this: *const OsiStore,
        path: OsiStr,
        bufs: *mut OsiBuf,
        n_bufs: usize,
        options: *const OsiPutOptions,
        done: OsiCompletion<OsiPutResult>,
    ) -> OsiOpHandle {
        let payload: PutPayload = unsafe { take_bufs(bufs, n_bufs) }.into_iter().collect();
        let (path, (mode, attributes)) = (path_from_abi(path), unsafe { put_options_from_abi(options) });
        let options = PutOptions { mode, attributes, ..Default::default() };
        let op = |store: Arc<dyn ObjectStore>| async move { Ok(store.put_opts(&path?, payload, options).await?) };
        Exported::serve(this, done, op, put_result_to_abi)
    }

    pub unsafe extern "C" fn put_multipart(
        this: *const OsiStore,
        path: OsiStr,
        options: *const OsiPutOptions,
        done: OsiCompletion<OsiUpload>,
    ) -> OsiOpHandle {
        let (path, (_, attributes)) = (path_from_abi(path), unsafe { put_options_from_abi(options) });
        let options = PutMultipartOptions { attributes, ..Default::default() };
        let rt = unsafe { Exported::from_abi(this) }.rt.clone();
        let op = |store: Arc<dyn ObjectStore>| async move { Ok(store.put_multipart_opts(&path?, options).await?) };
        Exported::serve(this, done, op, move |upload| export_upload(upload, rt))
    }

    pub unsafe extern "C" fn delete(this: *const OsiStore, path: OsiStr, done: OsiCompletion<OsiUnit>) -> OsiOpHandle {
        let path = path_from_abi(path);
        let op = |store: Arc<dyn ObjectStore>| async move { Ok(store.delete(&path?).await?) };
        Exported::serve(this, done, op, |()| OsiUnit::default())
    }

    pub unsafe extern "C" fn list(
        this: *const OsiStore,
        prefix: OsiStr,
        offset: OsiStr,
        delimiter: bool,
        out: *mut OsiListStream,
    ) {
        let ex = unsafe { Exported::from_abi(this) };
        let entries = match (opt_path_from_abi(prefix), opt_path_from_abi(offset)) {
            (Ok(prefix), Ok(offset)) => list_entries(ex.store.clone(), prefix, offset, delimiter),
            (Err(e), _) | (_, Err(e)) => stream::once(async { Err(e) }).boxed(),
        };
        unsafe { out.write(export_stream(ex.rt.clone(), entries, LIST_PAGE_SIZE, list_page)) }
    }

    pub unsafe extern "C" fn copy(
        this: *const OsiStore,
        from: OsiStr,
        to: OsiStr,
        mode: OsiCopyMode,
        done: OsiCompletion<OsiUnit>,
    ) -> OsiOpHandle {
        copy_or_rename(this, from, to, mode, done, false)
    }

    pub unsafe extern "C" fn rename(
        this: *const OsiStore,
        from: OsiStr,
        to: OsiStr,
        mode: OsiCopyMode,
        done: OsiCompletion<OsiUnit>,
    ) -> OsiOpHandle {
        copy_or_rename(this, from, to, mode, done, true)
    }

    fn copy_or_rename(
        this: *const OsiStore,
        from: OsiStr,
        to: OsiStr,
        mode: OsiCopyMode,
        done: OsiCompletion<OsiUnit>,
        rename: bool,
    ) -> OsiOpHandle {
        let (from, to, create) = (path_from_abi(from), path_from_abi(to), mode == OsiCopyMode::CREATE);
        let op = move |store: Arc<dyn ObjectStore>| async move {
            let (from, to) = (from?, to?);
            if rename {
                let target_mode = if create { RenameTargetMode::Create } else { RenameTargetMode::Overwrite };
                store.rename_opts(&from, &to, RenameOptions { target_mode, ..Default::default() }).await?
            } else {
                let mode = if create { CopyMode::Create } else { CopyMode::Overwrite };
                store.copy_opts(&from, &to, CopyOptions { mode, ..Default::default() }).await?
            }
            Ok(())
        };
        Exported::serve(this, done, op, |()| OsiUnit::default())
    }
}

/// A `get` result on its way out. File descriptors never cross, so the
/// producer picks the read strategy: small bodies travel complete with the
/// result (one round trip), large ones become a pull stream.
struct GetParts {
    meta: ObjectMeta,
    range: Range<u64>,
    attributes: Vec<(String, String)>,
    prefetched: Vec<Bytes>,
    rest: Option<BoxStream<'static, std::result::Result<Bytes, AbiError>>>,
}

impl GetParts {
    async fn read(r: GetResult, head: bool) -> std::result::Result<Self, AbiError> {
        let (meta, range, attributes) = (r.meta.clone(), r.range.clone(), attributes_to_pairs(&r.attributes));
        let len = range.end - range.start;
        let (prefetched, rest) = match r.payload {
            _ if head => (vec![], None),
            GetResultPayload::File(file, _) if len <= FILE_READ_AT_ONCE => {
                (vec![read_file(file, range.start, len).await?.1], None)
            }
            GetResultPayload::File(file, _) => (vec![], Some(file_chunks(file, range.clone()))),
            GetResultPayload::Stream(body) if len <= PREFETCH_LIMIT => (body.try_collect().await?, None),
            GetResultPayload::Stream(body) => (vec![], Some(body.map_err(AbiError::from).boxed())),
        };
        Ok(Self { meta, range, attributes, prefetched, rest })
    }

    fn into_abi(self, rt: Handle) -> OsiGetResult {
        let mut arena = Arena::default();
        let meta = meta_to_abi(&mut arena, self.meta);
        let kvs = self.attributes.into_iter().map(|(k, v)| OsiKeyValue { key: arena.str(k), value: arena.str(v) });
        let (attributes, n_attributes) = { let kvs: Vec<_> = kvs.collect(); arena.slice(kvs) };
        let (owner, release) = arena.finish();
        let chunk_page = |chunks, eof| OsiStreamChunk { eof, data: buf_list(chunks) };
        OsiGetResult {
            struct_size: size_of::<OsiGetResult>(),
            meta,
            range_start: self.range.start,
            range_end: self.range.end,
            attributes,
            n_attributes,
            prefetched: buf_list(self.prefetched),
            prefetched_is_complete: self.rest.is_none(),
            stream: self.rest.map_or(OsiStream::NONE, |rest| export_stream(rt, rest, CHUNKS_PER_PAGE, chunk_page)),
            owner,
            release,
        }
    }
}

async fn read_file(
    mut file: std::fs::File,
    start: u64,
    len: u64,
) -> std::result::Result<(std::fs::File, Bytes), AbiError> {
    use std::io::{Read, Seek, SeekFrom};
    let read = tokio::task::spawn_blocking(move || {
        file.seek(SeekFrom::Start(start))?;
        let mut buf = vec![0u8; len as usize];
        file.read_exact(&mut buf)?;
        Ok::<_, std::io::Error>((file, Bytes::from(buf)))
    });
    match read.await {
        Ok(result) => result.map_err(|e| AbiError::new(OsiStatus::GENERIC, e.to_string())),
        Err(e) => Err(AbiError::new(OsiStatus::GENERIC, e.to_string())),
    }
}

fn file_chunks(file: std::fs::File, range: Range<u64>) -> BoxStream<'static, std::result::Result<Bytes, AbiError>> {
    stream::try_unfold((file, range.start), move |(file, pos)| async move {
        if pos >= range.end {
            return Ok(None);
        }
        let len = FILE_CHUNK.min(range.end - pos);
        let (file, bytes) = read_file(file, pos, len).await?;
        Ok(Some((bytes, (file, pos + len))))
    })
    .boxed()
}

enum Entry {
    Object(ObjectMeta),
    Prefix(Path),
}

fn list_entries(
    store: Arc<dyn ObjectStore>,
    prefix: Option<Path>,
    offset: Option<Path>,
    delimiter: bool,
) -> BoxStream<'static, std::result::Result<Entry, AbiError>> {
    if delimiter {
        let entries = |r: ListResult| {
            let prefixes = r.common_prefixes.into_iter().map(Entry::Prefix);
            stream::iter(prefixes.chain(r.objects.into_iter().map(Entry::Object)).map(Ok::<_, object_store::Error>))
        };
        stream::once(async move { store.list_with_delimiter(prefix.as_ref()).await })
            .map_ok(entries)
            .try_flatten()
            .map_err(AbiError::from)
            .boxed()
    } else {
        let objects = match offset {
            Some(offset) => store.list_with_offset(prefix.as_ref(), &offset),
            None => store.list(prefix.as_ref()),
        };
        objects.map_ok(Entry::Object).map_err(AbiError::from).boxed()
    }
}

fn list_page(entries: Vec<Entry>, eof: bool) -> OsiListPage {
    let mut arena = Arena::default();
    let (mut objects, mut prefixes) = (Vec::new(), Vec::new());
    for entry in entries {
        match entry {
            Entry::Object(m) => objects.push(meta_to_abi(&mut arena, m)),
            Entry::Prefix(p) => prefixes.push(arena.str(String::from(p))),
        }
    }
    let (objects, n_objects) = arena.slice(objects);
    let (common_prefixes, n_common_prefixes) = arena.slice(prefixes);
    let (owner, release) = arena.finish();
    OsiListPage { struct_size: size_of::<OsiListPage>(), objects, n_objects, common_prefixes, n_common_prefixes, eof, owner, release }
}

struct ExportedUpload {
    upload: AsyncMutex<Box<dyn MultipartUpload>>,
    rt: Handle,
}

fn export_upload(upload: Box<dyn MultipartUpload>, rt: Handle) -> OsiUpload {
    unsafe fn upload_ref(p: *mut c_void) -> Arc<ExportedUpload> {
        unsafe {
            Arc::increment_strong_count(p as *const ExportedUpload);
            Arc::from_raw(p as *const ExportedUpload)
        }
    }
    unsafe extern "C" fn put_part(p: *mut c_void, bufs: *mut OsiBuf, n: usize, done: OsiCompletion<OsiUnit>) -> OsiOpHandle {
        let up = unsafe { upload_ref(p) };
        let payload: PutPayload = unsafe { take_bufs(bufs, n) }.into_iter().collect();
        // Called synchronously, so part order == call order.
        let part = up.upload.try_lock().map(|mut u| u.put_part(payload));
        let part = part.ok_or_else(|| AbiError::new(OsiStatus::GENERIC, "put_part called concurrently"));
        respond(&up.rt, done, async move { Ok(part?.await?) }, |()| OsiUnit::default())
    }
    unsafe extern "C" fn complete(p: *mut c_void, done: OsiCompletion<OsiPutResult>) -> OsiOpHandle {
        let up = unsafe { upload_ref(p) };
        let rt = up.rt.clone();
        respond(&rt, done, async move { Ok(up.upload.lock().await.complete().await?) }, put_result_to_abi)
    }
    unsafe extern "C" fn abort(p: *mut c_void, done: OsiCompletion<OsiUnit>) -> OsiOpHandle {
        let up = unsafe { upload_ref(p) };
        let rt = up.rt.clone();
        respond(&rt, done, async move { Ok(up.upload.lock().await.abort().await?) }, |()| OsiUnit::default())
    }
    unsafe extern "C" fn release(p: *mut c_void) {
        drop(unsafe { Arc::from_raw(p as *const ExportedUpload) })
    }
    let up = Arc::new(ExportedUpload { upload: AsyncMutex::new(upload), rt });
    OsiUpload {
        private_data: Arc::into_raw(up) as *mut c_void,
        put_part: Some(put_part),
        complete: Some(complete),
        abort: Some(abort),
        release: Some(release),
    }
}
