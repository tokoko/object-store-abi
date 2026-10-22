//! Pull-based streams of pages ([`OsiStream`]), both directions.

use std::ffi::c_void;
use std::sync::Arc;

use futures::lock::Mutex;
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt};
use object_store_abi::*;
use tokio::runtime::Handle;

use crate::ops::{AbiError, OpFuture, respond};
use crate::owned::{AbiOwned, Owned};

/// A page that can signal the end of its stream.
pub trait Page: AbiOwned + 'static {
    fn eof(&self) -> bool;
}

impl Page for OsiStreamChunk {
    fn eof(&self) -> bool {
        self.eof
    }
}

impl Page for OsiListPage {
    fn eof(&self) -> bool {
        self.eof
    }
}

type Items<R> = BoxStream<'static, Result<R, AbiError>>;

struct Exported<R, T> {
    /// The source, plus an error held back until the items before it are served.
    items: Mutex<(Items<R>, Option<AbiError>)>,
    rt: Handle,
    max_items: usize,
    page: fn(Vec<R>, bool) -> T,
}

/// Serves `items` as an `OsiStream`. Each `next` waits for one item, then adds
/// whatever else is ready (up to `max_items`) and builds the page with `page`.
pub fn export_stream<R: Send + 'static, T: 'static>(
    rt: Handle,
    items: Items<R>,
    max_items: usize,
    page: fn(Vec<R>, bool) -> T,
) -> OsiStream<T> {
    unsafe extern "C" fn next<R: Send + 'static, T: 'static>(
        p: *mut c_void,
        done: OsiCompletion<T>,
    ) -> OsiOpHandle {
        let this = unsafe {
            Arc::increment_strong_count(p as *const Exported<R, T>);
            Arc::from_raw(p as *const Exported<R, T>)
        };
        let (rt, page) = (this.rt.clone(), this.page);
        respond(&rt, done, async move { this.next_page().await }, move |(items, eof)| page(items, eof))
    }
    unsafe extern "C" fn release<R, T>(p: *mut c_void) {
        drop(unsafe { Arc::from_raw(p as *const Exported<R, T>) })
    }
    let this = Exported { items: Mutex::new((items, None)), rt, max_items, page };
    OsiStream {
        private_data: Arc::into_raw(Arc::new(this)) as *mut c_void,
        next: Some(next::<R, T>),
        release: Some(release::<R, T>),
    }
}

impl<R, T> Exported<R, T> {
    async fn next_page(&self) -> Result<(Vec<R>, bool), AbiError> {
        let mut guard = self.items.lock().await;
        let (items, held_back) = &mut *guard;
        if let Some(e) = held_back.take() {
            return Err(e);
        }
        let mut page = Vec::new();
        match items.next().await {
            None => return Ok((page, true)),
            Some(item) => page.push(item?),
        }
        while page.len() < self.max_items {
            match items.next().now_or_never() {
                Some(Some(Ok(item))) => page.push(item),
                Some(Some(Err(e))) => {
                    *held_back = Some(e);
                    break;
                }
                Some(None) => return Ok((page, true)),
                None => break, // nothing ready; a pending `next()` loses no item
            }
        }
        Ok((page, false))
    }
}

/// Pulls pages from a foreign stream until one says `eof`.
pub fn import_stream<T: Page>(raw: OsiStream<T>) -> BoxStream<'static, Result<Owned<T>, Owned<OsiError>>> {
    let raw = Arc::new(Owned(raw));
    stream::try_unfold((raw, false), |(raw, done)| async move {
        if done {
            return Ok(None);
        }
        let Some(next) = raw.next else {
            return Err(Owned(AbiError::new(OsiStatus::GENERIC, "stream without next").into_abi()));
        };
        let page = unsafe { OpFuture::submit(|cb| next(raw.private_data, cb)) }.await?;
        let eof = page.eof();
        Ok(Some((page, (raw, eof))))
    })
    .boxed()
}
