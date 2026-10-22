//! Object Store Interface (OSI) v1 — the Rust mirror of `spec/object_store_abi.h`.
//!
//! Only `#[repr(C)]` types and `extern "C"` function pointers, no dependencies.
//! Conventions (the header has the full contract):
//!
//! * Strings are UTF-8 pointer + length; a null pointer means "absent".
//! * Inputs are **borrowed** for the duration of a call. Outputs are **owned** and
//!   carry `release`, to be called exactly once from any thread. Results use one
//!   `owner`/`release` for all strings inside them.
//! * Growable structs start with `struct_size`; bytes beyond it read as zero,
//!   and zero always means "default".
//! * Async operations take an [`OsiCompletion`] that fires exactly once, from any
//!   thread, possibly before the call returns, and return an [`OsiOpHandle`].
#![no_std]

use core::ffi::{CStr, c_void};

pub const OSI_ABI_MAJOR: u32 = 1;
pub const OSI_ABI_MINOR: u32 = 0;
/// Symbol a native plugin exports, of type [`OsiGetFactoryFn`].
pub const OSI_FACTORY_SYMBOL: &[u8] = b"osi_get_store_factory_v1\0";
/// `PyCapsule` names (holding `OsiStore*` / `OsiStoreFactory*`).
pub const OSI_STORE_CAPSULE_NAME: &CStr = c"osi_object_store";
pub const OSI_FACTORY_CAPSULE_NAME: &CStr = c"osi_object_store_factory";

pub type OsiGetFactoryFn = unsafe extern "C" fn(out: *mut OsiStoreFactory) -> OsiStatus;
pub type OsiReleaseFn = unsafe extern "C" fn(owner: *mut c_void);

// ---------------------------------------------------------------------------
// Primitives
// ---------------------------------------------------------------------------

/// Borrowed UTF-8 string; `ptr == null` means absent.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct OsiStr {
    pub ptr: *const u8,
    pub len: usize,
}

impl OsiStr {
    pub const NONE: Self = Self { ptr: core::ptr::null(), len: 0 };

    pub fn new(s: &str) -> Self {
        Self { ptr: s.as_ptr(), len: s.len() }
    }

    pub fn opt(s: Option<&str>) -> Self {
        s.map_or(Self::NONE, Self::new)
    }

    /// # Safety
    /// Must point to valid UTF-8 that outlives `'a` (or be null).
    pub unsafe fn as_opt_str<'a>(&self) -> Option<&'a str> {
        (!self.ptr.is_null()).then(|| unsafe {
            core::str::from_utf8_unchecked(core::slice::from_raw_parts(self.ptr, self.len))
        })
    }

    /// # Safety
    /// See [`OsiStr::as_opt_str`]; absent reads as `""`.
    pub unsafe fn as_str<'a>(&self) -> &'a str {
        unsafe { self.as_opt_str().unwrap_or("") }
    }
}

/// Owned bytes, zero-copy in both directions. `release == None`: static.
#[repr(C)]
#[derive(Debug)]
pub struct OsiBuf {
    pub ptr: *const u8,
    pub len: usize,
    pub owner: *mut c_void,
    pub release: Option<OsiReleaseFn>,
}

/// Owned list of owned buffers. `release` frees the list and every element
/// whose `release` is still set; a consumer moves an element out by clearing it.
#[repr(C)]
#[derive(Debug)]
pub struct OsiBufList {
    pub bufs: *mut OsiBuf,
    pub n_bufs: usize,
    pub owner: *mut c_void,
    pub release: Option<OsiReleaseFn>,
}

impl OsiBufList {
    pub const EMPTY: Self =
        Self { bufs: core::ptr::null_mut(), n_bufs: 0, owner: core::ptr::null_mut(), release: None };
}

/// Attributes (`content-type`, `content-encoding`, `content-disposition`,
/// `content-language`, `cache-control`, `storage-class`, `metadata:<name>`) and
/// factory options. Unknown keys are ignored.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct OsiKeyValue {
    pub key: OsiStr,
    pub value: OsiStr,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OsiTimestamp {
    pub secs: i64,
    pub nanos: u32,
    pub present: bool,
}

/// `#[repr(transparent)]` integer newtypes with named values, like C enums.
macro_rules! c_enum {
    ($(#[$m:meta])* $name:ident: $repr:ty { $($(#[$vm:meta])* $v:ident = $n:expr),* $(,)? }) => {
        $(#[$m])*
        #[repr(transparent)]
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        pub struct $name(pub $repr);
        impl $name { $($(#[$vm])* pub const $v: Self = Self($n);)* }
    };
}

c_enum!(
    /// Stable status codes; consumers map unknown codes to `GENERIC`.
    OsiStatus: u32 {
        OK = 0, GENERIC = 1, NOT_FOUND = 2, INVALID_PATH = 3, NOT_SUPPORTED = 4,
        /// Conditional create / copy lost the race.
        ALREADY_EXISTS = 5,
        /// Conditional update / if-match failed.
        PRECONDITION = 6,
        NOT_MODIFIED = 7, NOT_IMPLEMENTED = 8, PERMISSION_DENIED = 9, UNAUTHENTICATED = 10,
        UNKNOWN_CONFIG_KEY = 11,
        /// Cancelled or producer shut down; for mutations the outcome is unknown.
        CANCELLED = 12,
        INCOMPATIBLE = 13,
    }
);
c_enum!(OsiGetRangeKind: u32 { NONE = 0, BOUNDED = 1, OFFSET = 2, SUFFIX = 3 });
c_enum!(OsiPutMode: u32 { OVERWRITE = 0, CREATE = 1, UPDATE = 2 });
c_enum!(OsiCopyMode: u32 { OVERWRITE = 0, CREATE = 1 });

/// Semantic guarantees a store claims (all vtable functions always exist).
#[repr(transparent)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OsiCapabilities(pub u64);

impl OsiCapabilities {
    /// `put` with `CREATE` is atomic create-if-absent.
    pub const PUT_CREATE: u64 = 1 << 0;
    /// `put` with `UPDATE` is an atomic compare-and-swap.
    pub const PUT_UPDATE: u64 = 1 << 1;
    /// `copy` with `CREATE` is atomic.
    pub const COPY_CREATE: u64 = 1 << 2;
    /// `rename` is atomic, not copy + delete.
    pub const ATOMIC_RENAME: u64 = 1 << 3;
    /// Successful writes are immediately visible to `get` and `list`.
    pub const READ_AFTER_WRITE: u64 = 1 << 4;
    /// `list` returns keys in lexicographic order.
    pub const LIST_SORTED: u64 = 1 << 5;
}

/// An error; `message` lives until `release`.
#[repr(C)]
#[derive(Debug)]
pub struct OsiError {
    pub status: OsiStatus,
    pub message: OsiStr,
    pub owner: *mut c_void,
    pub release: Option<OsiReleaseFn>,
}

// ---------------------------------------------------------------------------
// Async plumbing
// ---------------------------------------------------------------------------

/// Fires exactly once. Exactly one of `error` / `value` is non-null; the
/// receiver moves the pointee out during the call.
#[repr(C)]
pub struct OsiCompletion<T> {
    pub ctx: *mut c_void,
    pub complete: unsafe extern "C" fn(ctx: *mut c_void, error: *mut OsiError, value: *mut T),
}

/// An in-flight operation. `cancel` is best effort (the completion still
/// fires); `release` is called exactly once, at any time.
#[repr(C)]
#[derive(Debug)]
pub struct OsiOpHandle {
    pub ptr: *mut c_void,
    pub cancel: Option<unsafe extern "C" fn(ptr: *mut c_void)>,
    pub release: Option<unsafe extern "C" fn(ptr: *mut c_void)>,
}

impl OsiOpHandle {
    pub const NONE: Self = Self { ptr: core::ptr::null_mut(), cancel: None, release: None };
}

/// Value of operations that return nothing.
#[repr(C)]
#[derive(Debug, Default)]
pub struct OsiUnit {
    pub _reserved: u8,
}

/// A pull-based stream of pages; at most one `next` outstanding. `release`
/// may be called while a `next` is pending (it still completes).
#[repr(C)]
#[derive(Debug)]
pub struct OsiStream<T> {
    pub private_data: *mut c_void,
    pub next: Option<unsafe extern "C" fn(private_data: *mut c_void, done: OsiCompletion<T>) -> OsiOpHandle>,
    pub release: Option<unsafe extern "C" fn(private_data: *mut c_void)>,
}

impl<T> OsiStream<T> {
    pub const NONE: Self = Self { private_data: core::ptr::null_mut(), next: None, release: None };
}

/// Body of a `get`.
pub type OsiByteStream = OsiStream<OsiStreamChunk>;
/// Result of a `list`.
pub type OsiListStream = OsiStream<OsiListPage>;

// ---------------------------------------------------------------------------
// Data
// ---------------------------------------------------------------------------

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct OsiObjectMeta {
    pub location: OsiStr,
    pub last_modified: OsiTimestamp,
    pub size: u64,
    pub e_tag: OsiStr,
    pub version: OsiStr,
}

/// `BOUNDED`: `a..b`; `OFFSET`: `a..`; `SUFFIX`: last `a` bytes.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct OsiGetRange {
    pub kind: OsiGetRangeKind,
    pub a: u64,
    pub b: u64,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct OsiGetOptions {
    pub struct_size: usize,
    pub if_match: OsiStr,
    pub if_none_match: OsiStr,
    pub if_modified_since: OsiTimestamp,
    pub if_unmodified_since: OsiTimestamp,
    pub range: OsiGetRange,
    pub version: OsiStr,
    pub head: bool,
}

/// One page of body bytes (whatever was ready).
#[repr(C)]
#[derive(Debug)]
pub struct OsiStreamChunk {
    pub eof: bool,
    pub data: OsiBufList,
}

/// `prefetched` (often the whole body) and `stream` are owned separately.
#[repr(C)]
#[derive(Debug)]
pub struct OsiGetResult {
    pub struct_size: usize,
    pub meta: OsiObjectMeta,
    pub range_start: u64,
    pub range_end: u64,
    pub attributes: *const OsiKeyValue,
    pub n_attributes: usize,
    pub prefetched: OsiBufList,
    /// `prefetched` is the whole body; `stream` may be all-null then.
    pub prefetched_is_complete: bool,
    pub stream: OsiByteStream,
    pub owner: *mut c_void,
    pub release: Option<OsiReleaseFn>,
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct OsiPutOptions {
    pub struct_size: usize,
    pub mode: OsiPutMode,
    /// For `UPDATE`.
    pub expected_e_tag: OsiStr,
    pub expected_version: OsiStr,
    pub attributes: *const OsiKeyValue,
    pub n_attributes: usize,
}

#[repr(C)]
#[derive(Debug)]
pub struct OsiPutResult {
    pub struct_size: usize,
    pub e_tag: OsiStr,
    pub version: OsiStr,
    pub owner: *mut c_void,
    pub release: Option<OsiReleaseFn>,
}

#[repr(C)]
#[derive(Debug)]
pub struct OsiListPage {
    pub struct_size: usize,
    pub objects: *const OsiObjectMeta,
    pub n_objects: usize,
    /// Only with `delimiter`.
    pub common_prefixes: *const OsiStr,
    pub n_common_prefixes: usize,
    pub eof: bool,
    pub owner: *mut c_void,
    pub release: Option<OsiReleaseFn>,
}

/// A multipart upload. Parts are ordered by `put_part` *calls* (not
/// concurrent); many may be in flight. `complete`/`abort` once all finished.
#[repr(C)]
#[derive(Debug)]
pub struct OsiUpload {
    pub private_data: *mut c_void,
    /// Takes ownership of the elements of `bufs` (the array is borrowed).
    pub put_part: Option<
        unsafe extern "C" fn(
            p: *mut c_void,
            bufs: *mut OsiBuf,
            n_bufs: usize,
            done: OsiCompletion<OsiUnit>,
        ) -> OsiOpHandle,
    >,
    pub complete:
        Option<unsafe extern "C" fn(p: *mut c_void, done: OsiCompletion<OsiPutResult>) -> OsiOpHandle>,
    pub abort: Option<unsafe extern "C" fn(p: *mut c_void, done: OsiCompletion<OsiUnit>) -> OsiOpHandle>,
    pub release: Option<unsafe extern "C" fn(p: *mut c_void)>,
}

// ---------------------------------------------------------------------------
// Store and factory
// ---------------------------------------------------------------------------

/// A shared, thread-safe store handle.
#[repr(C)]
#[derive(Debug)]
pub struct OsiStore {
    pub vtable: *const OsiStoreVTable,
    pub private_data: *mut c_void,
}

/// Append-only: `struct_size` tells which functions a producer has.
#[repr(C)]
pub struct OsiStoreVTable {
    pub struct_size: usize,
    pub abi_major: u32,
    pub abi_minor: u32,
    pub capabilities: unsafe extern "C" fn(this: *const OsiStore) -> OsiCapabilities,
    pub clone: unsafe extern "C" fn(this: *const OsiStore, out: *mut OsiStore),
    pub release: unsafe extern "C" fn(this: *mut OsiStore),
    pub describe: unsafe extern "C" fn(this: *const OsiStore, out: *mut OsiBuf),
    pub get: unsafe extern "C" fn(
        this: *const OsiStore,
        path: OsiStr,
        options: *const OsiGetOptions,
        done: OsiCompletion<OsiGetResult>,
    ) -> OsiOpHandle,
    /// Takes ownership of the elements of `bufs` (the array is borrowed).
    pub put: unsafe extern "C" fn(
        this: *const OsiStore,
        path: OsiStr,
        bufs: *mut OsiBuf,
        n_bufs: usize,
        options: *const OsiPutOptions,
        done: OsiCompletion<OsiPutResult>,
    ) -> OsiOpHandle,
    pub put_multipart: unsafe extern "C" fn(
        this: *const OsiStore,
        path: OsiStr,
        options: *const OsiPutOptions,
        done: OsiCompletion<OsiUpload>,
    ) -> OsiOpHandle,
    pub delete: unsafe extern "C" fn(
        this: *const OsiStore,
        path: OsiStr,
        done: OsiCompletion<OsiUnit>,
    ) -> OsiOpHandle,
    /// Recursive listing of keys `> offset`, or with `delimiter` one level
    /// (objects plus `common_prefixes`; `offset` ignored).
    pub list: unsafe extern "C" fn(
        this: *const OsiStore,
        prefix: OsiStr,
        offset: OsiStr,
        delimiter: bool,
        out: *mut OsiListStream,
    ),
    pub copy: unsafe extern "C" fn(
        this: *const OsiStore,
        from: OsiStr,
        to: OsiStr,
        mode: OsiCopyMode,
        done: OsiCompletion<OsiUnit>,
    ) -> OsiOpHandle,
    pub rename: unsafe extern "C" fn(
        this: *const OsiStore,
        from: OsiStr,
        to: OsiStr,
        mode: OsiCopyMode,
        done: OsiCompletion<OsiUnit>,
    ) -> OsiOpHandle,
}

impl OsiStoreVTable {
    /// The v1.0 vtable ends with `rename`: the smallest `struct_size` a reader
    /// accepts. Frozen; functions appended later are called only when
    /// `struct_size` covers them.
    pub const V1_0_SIZE: usize = core::mem::offset_of!(Self, rename) + size_of::<unsafe extern "C" fn()>();
}

/// Creates stores from a URL plus string options (scheme registration).
#[repr(C)]
#[derive(Debug)]
pub struct OsiStoreFactory {
    pub vtable: *const OsiStoreFactoryVTable,
    pub private_data: *mut c_void,
}

#[repr(C)]
pub struct OsiStoreFactoryVTable {
    pub struct_size: usize,
    pub abi_major: u32,
    pub abi_minor: u32,
    pub clone: unsafe extern "C" fn(this: *const OsiStoreFactory, out: *mut OsiStoreFactory),
    pub release: unsafe extern "C" fn(this: *mut OsiStoreFactory),
    /// Comma separated, e.g. `"hdfs,viewfs"`; lives as long as the factory.
    pub schemes: unsafe extern "C" fn(this: *const OsiStoreFactory) -> OsiStr,
    pub new_store: unsafe extern "C" fn(
        this: *const OsiStoreFactory,
        url: OsiStr,
        options: *const OsiKeyValue,
        n_options: usize,
        done: OsiCompletion<OsiStore>,
    ) -> OsiOpHandle,
    /// Non-secret identity of `url` + `options` for caching stores; `false`:
    /// use the host's default key.
    pub cache_key: unsafe extern "C" fn(
        this: *const OsiStoreFactory,
        url: OsiStr,
        options: *const OsiKeyValue,
        n_options: usize,
        out: *mut OsiBuf,
    ) -> bool,
}

impl OsiStoreFactoryVTable {
    /// The v1.0 vtable ends with `cache_key`; see [`OsiStoreVTable::V1_0_SIZE`].
    pub const V1_0_SIZE: usize = core::mem::offset_of!(Self, cache_key) + size_of::<unsafe extern "C" fn()>();
}
