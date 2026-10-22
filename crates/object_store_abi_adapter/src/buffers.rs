//! Zero-copy bytes, buffer lists, result arenas and versioned struct reads.

use std::any::Any;
use std::ffi::c_void;
use std::mem::{MaybeUninit, size_of};
use std::ptr;

use bytes::Bytes;
use object_store_abi::*;

use crate::owned::Owned;

pub(crate) unsafe extern "C" fn release_box<T>(p: *mut c_void) {
    drop(unsafe { Box::from_raw(p as *mut T) })
}

/// Hands `Bytes` across without copying.
pub fn bytes_to_abi(bytes: Bytes) -> OsiBuf {
    let owner = Box::new(bytes);
    let (ptr, len) = (owner.as_ptr(), owner.len());
    OsiBuf { ptr, len, owner: Box::into_raw(owner) as *mut c_void, release: Some(release_box::<Bytes>) }
}

struct ForeignBuf(Owned<OsiBuf>);

impl AsRef<[u8]> for ForeignBuf {
    fn as_ref(&self) -> &[u8] {
        unsafe { slice(self.0.ptr, self.0.len) }
    }
}

/// Adopts a foreign buffer as `Bytes` without copying.
///
/// # Safety
/// `buf` must be a valid owned buffer.
pub unsafe fn bytes_from_abi(buf: OsiBuf) -> Bytes {
    if buf.len == 0 { Bytes::new() } else { Bytes::from_owner(ForeignBuf(Owned(buf))) }
}

pub fn buf_list(bytes: Vec<Bytes>) -> OsiBufList {
    unsafe extern "C" fn release(p: *mut c_void) {
        // Elements the consumer moved out have `release == None`: no-ops.
        unsafe { Box::from_raw(p as *mut Vec<OsiBuf>) }.into_iter().for_each(|b| drop(Owned(b)));
    }
    let mut bufs = Box::new(bytes.into_iter().map(bytes_to_abi).collect::<Vec<_>>());
    OsiBufList {
        bufs: bufs.as_mut_ptr(),
        n_bufs: bufs.len(),
        owner: Box::into_raw(bufs) as *mut c_void,
        release: Some(release),
    }
}

/// Moves every buffer out of a list (zero-copy).
pub fn take_buf_list(list: &mut OsiBufList) -> Vec<Bytes> {
    (0..list.n_bufs)
        .map(|i| unsafe {
            let elem = list.bufs.add(i);
            let buf = ptr::read(elem);
            (*elem).release = None;
            bytes_from_abi(buf)
        })
        .collect()
}

/// Takes ownership of the elements of a borrowed array (`put` payloads).
///
/// # Safety
/// `bufs` must be valid for `n` owned buffers.
pub unsafe fn take_bufs(bufs: *mut OsiBuf, n: usize) -> Vec<Bytes> {
    unsafe { slice(bufs, n) }.iter().map(|b| unsafe { bytes_from_abi(ptr::read(b)) }).collect()
}

/// Borrowed key/value views of `pairs` (which must outlive them).
pub fn kv_views(pairs: &[(String, String)]) -> Vec<OsiKeyValue> {
    pairs.iter().map(|(k, v)| OsiKeyValue { key: OsiStr::new(k), value: OsiStr::new(v) }).collect()
}

/// # Safety
/// `kvs` must be valid for `n` key/value pairs.
pub unsafe fn pairs_from_abi(kvs: *const OsiKeyValue, n: usize) -> Vec<(String, String)> {
    unsafe { slice(kvs, n) }
        .iter()
        .map(|kv| unsafe { (kv.key.as_str().into(), kv.value.as_str().into()) })
        .collect()
}

/// Keeps strings and arrays of a result alive behind one `owner`.
#[derive(Default)]
pub struct Arena(Vec<Box<dyn Any>>);

impl Arena {
    /// Heap data does not move when its box does, so views stay valid.
    pub fn str(&mut self, s: impl Into<String>) -> OsiStr {
        let s = s.into().into_boxed_str();
        let view = OsiStr::new(&s);
        self.0.push(Box::new(s));
        view
    }

    pub fn opt(&mut self, s: Option<impl Into<String>>) -> OsiStr {
        s.map_or(OsiStr::NONE, |s| self.str(s))
    }

    pub fn slice<T: 'static>(&mut self, items: Vec<T>) -> (*const T, usize) {
        let items = items.into_boxed_slice();
        let view = (items.as_ptr(), items.len());
        self.0.push(Box::new(items));
        view
    }

    pub fn finish(self) -> (*mut c_void, Option<OsiReleaseFn>) {
        (Box::into_raw(Box::new(self)) as *mut c_void, Some(release_box::<Arena>))
    }
}

/// Reads a `struct_size`-prefixed struct from a producer of any minor version:
/// missing trailing fields read as zero, i.e. as defaults. Null reads as all
/// defaults.
///
/// # Safety
/// `ptr` must be null or valid for its declared `struct_size`; all-zero must be
/// a valid `T`.
pub unsafe fn read_sized<T>(ptr: *const T) -> T {
    let mut out = MaybeUninit::<T>::zeroed();
    if !ptr.is_null() {
        let size = unsafe { (ptr as *const usize).read() }.min(size_of::<T>());
        unsafe { ptr::copy_nonoverlapping(ptr as *const u8, out.as_mut_ptr() as *mut u8, size) };
    }
    unsafe { out.assume_init() }
}

/// # Safety
/// `ptr` must be valid for `n` elements (or `n == 0`).
pub unsafe fn slice<'a, T>(ptr: *const T, n: usize) -> &'a [T] {
    if n == 0 { &[] } else { unsafe { std::slice::from_raw_parts(ptr, n) } }
}
