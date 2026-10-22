//! Ownership: every owned ABI value carries its own release callback.

use std::mem::ManuallyDrop;
use std::ops::{Deref, DerefMut};
use std::ptr;

use object_store_abi::*;

/// An ABI value that frees its resources through embedded callbacks.
pub trait AbiOwned {
    /// Frees the resources and marks `self` released (idempotent).
    ///
    /// # Safety
    /// The value must have been produced by a conforming producer.
    unsafe fn release(&mut self);
}

macro_rules! released_via {
    ($field:ident: $($t:ty),*) => {$(
        impl AbiOwned for $t {
            unsafe fn release(&mut self) {
                if let Some(release) = self.release.take() {
                    unsafe { release(self.$field) }
                }
            }
        }
    )*};
}
released_via!(owner: OsiError, OsiBuf, OsiBufList, OsiPutResult, OsiListPage);
released_via!(private_data: OsiUpload);

impl<T> AbiOwned for OsiStream<T> {
    unsafe fn release(&mut self) {
        if let Some(release) = self.release.take() {
            unsafe { release(self.private_data) }
        }
    }
}

impl AbiOwned for OsiStreamChunk {
    unsafe fn release(&mut self) {
        unsafe { self.data.release() }
    }
}

impl AbiOwned for OsiGetResult {
    unsafe fn release(&mut self) {
        unsafe {
            self.prefetched.release();
            self.stream.release();
            if let Some(release) = self.release.take() {
                release(self.owner)
            }
        }
    }
}

impl AbiOwned for OsiUnit {
    unsafe fn release(&mut self) {}
}

macro_rules! released_via_vtable {
    ($($t:ty),*) => {$(
        impl AbiOwned for $t {
            unsafe fn release(&mut self) {
                if !self.vtable.is_null() {
                    unsafe { ((*self.vtable).release)(self) };
                    self.vtable = ptr::null();
                }
            }
        }
    )*};
}
released_via_vtable!(OsiStore, OsiStoreFactory);

/// RAII owner of an ABI value. ABI resources may be released from any thread,
/// hence `Send + Sync`.
pub struct Owned<T: AbiOwned>(pub T);

unsafe impl<T: AbiOwned> Send for Owned<T> {}
unsafe impl<T: AbiOwned> Sync for Owned<T> {}

impl<T: AbiOwned> Owned<T> {
    /// Gives up ownership without releasing.
    pub fn into_inner(self) -> T {
        let this = ManuallyDrop::new(self);
        unsafe { ptr::read(&this.0) }
    }
}

impl<T: AbiOwned> Drop for Owned<T> {
    fn drop(&mut self) {
        unsafe { self.0.release() }
    }
}

impl<T: AbiOwned> Deref for Owned<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: AbiOwned> DerefMut for Owned<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

/// A new strong reference to a store (`vtable->clone`).
///
/// # Safety
/// `store` must be live.
pub unsafe fn clone_store(store: &OsiStore) -> OsiStore {
    let mut out = OsiStore { vtable: ptr::null(), private_data: ptr::null_mut() };
    unsafe { ((*store.vtable).clone)(store, &mut out) };
    out
}

/// A new strong reference to a factory (`vtable->clone`).
///
/// # Safety
/// `factory` must be live.
pub unsafe fn clone_factory(factory: &OsiStoreFactory) -> OsiStoreFactory {
    let mut out = OsiStoreFactory { vtable: ptr::null(), private_data: ptr::null_mut() };
    unsafe { ((*factory.vtable).clone)(factory, &mut out) };
    out
}
