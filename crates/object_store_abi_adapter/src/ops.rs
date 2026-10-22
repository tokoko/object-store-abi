//! Completion-based operations.
//!
//! * Consumer side: [`OpFuture`] turns a completion into a future. Dropping it
//!   requests cancellation.
//! * Producer side: [`respond`] runs a future and completes exactly once, with
//!   `CANCELLED` if the task is dropped (aborted, or the runtime shut down).

use std::ffi::c_void;
use std::future::Future;
use std::pin::Pin;
use std::ptr;
use std::sync::OnceLock;
use std::task::{Context, Poll};

use futures::channel::oneshot;
use object_store_abi::*;
use tokio::runtime::{Handle, Runtime};

use crate::buffers::{Arena, release_box};
use crate::owned::{AbiOwned, Owned};

/// A status plus message, the error currency of both sides.
#[derive(Debug)]
pub struct AbiError {
    pub status: OsiStatus,
    pub message: String,
}

impl AbiError {
    pub fn new(status: OsiStatus, message: impl Into<String>) -> Self {
        Self { status, message: message.into() }
    }

    pub fn into_abi(self) -> OsiError {
        let mut arena = Arena::default();
        let message = arena.str(self.message);
        let (owner, release) = arena.finish();
        OsiError { status: self.status, message, owner, release }
    }
}

// ---------------------------------------------------------------------------
// Consumer side
// ---------------------------------------------------------------------------

pub type Outcome<T> = Result<Owned<T>, Owned<OsiError>>;

unsafe extern "C" fn complete<T: AbiOwned>(ctx: *mut c_void, error: *mut OsiError, value: *mut T) {
    let tx = unsafe { Box::from_raw(ctx as *mut oneshot::Sender<Outcome<T>>) };
    let outcome =
        unsafe { if error.is_null() { Ok(Owned(ptr::read(value))) } else { Err(Owned(ptr::read(error))) } };
    let _ = tx.send(outcome); // if the future is gone, the outcome is released here
}

/// An in-flight foreign operation.
pub struct OpFuture<T: AbiOwned> {
    rx: oneshot::Receiver<Outcome<T>>,
    handle: OsiOpHandle,
    finished: bool,
}

unsafe impl<T: AbiOwned> Send for OpFuture<T> {}

impl<T: AbiOwned> OpFuture<T> {
    /// Hands a fresh completion to `call` (the vtable call) right away.
    ///
    /// # Safety
    /// `call` must pass the completion to a conforming producer.
    pub unsafe fn submit(call: impl FnOnce(OsiCompletion<T>) -> OsiOpHandle) -> Self {
        let (tx, rx) = oneshot::channel();
        let ctx = Box::into_raw(Box::new(tx)) as *mut c_void;
        let handle = call(OsiCompletion { ctx, complete: complete::<T> });
        Self { rx, handle, finished: false }
    }
}

impl<T: AbiOwned> Future for OpFuture<T> {
    type Output = Outcome<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Outcome<T>> {
        let out = futures::ready!(Pin::new(&mut self.rx).poll(cx));
        self.finished = true;
        Poll::Ready(out.unwrap_or_else(|_| {
            Err(Owned(AbiError::new(OsiStatus::GENERIC, "producer dropped a completion").into_abi()))
        }))
    }
}

impl<T: AbiOwned> Drop for OpFuture<T> {
    fn drop(&mut self) {
        let OsiOpHandle { ptr, cancel, release } = self.handle;
        unsafe {
            if let (false, Some(cancel)) = (self.finished, cancel) {
                cancel(ptr)
            }
            if let Some(release) = release {
                release(ptr)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Producer side
// ---------------------------------------------------------------------------

/// Completes an operation exactly once; dropping it completes with `CANCELLED`.
struct Responder<T>(Option<OsiCompletion<T>>);

unsafe impl<T> Send for Responder<T> {}

impl<T> Responder<T> {
    fn finish(mut self, result: Result<T, AbiError>) {
        let done = self.0.take().unwrap();
        // The receiver moves the value out; ABI types have no drop glue.
        unsafe {
            match result {
                Ok(mut value) => (done.complete)(done.ctx, ptr::null_mut(), &mut value),
                Err(e) => (done.complete)(done.ctx, &mut e.into_abi(), ptr::null_mut()),
            }
        }
    }
}

impl<T> Drop for Responder<T> {
    fn drop(&mut self) {
        if self.0.is_some() {
            Responder(self.0.take()).finish(Err(AbiError::new(OsiStatus::CANCELLED, "operation cancelled")));
        }
    }
}

/// Runs `op` on `rt` and completes `done` with `to_abi` of its result.
///
/// The task is polled once inline first, so operations that need not wait
/// (in-memory stores, cache hits) complete before this returns, without a
/// thread hop. The handle's `cancel` aborts the task.
pub fn respond<T: 'static, R, F, C>(rt: &Handle, done: OsiCompletion<T>, op: F, to_abi: C) -> OsiOpHandle
where
    F: Future<Output = Result<R, AbiError>> + Send + 'static,
    C: FnOnce(R) -> T + Send + 'static,
{
    let responder = Responder(Some(done));
    let mut task = Box::pin(async move { responder.finish(op.await.map(to_abi)) });
    {
        let _guard = rt.enter();
        let waker = futures::task::noop_waker();
        if task.as_mut().poll(&mut Context::from_waker(&waker)).is_ready() {
            return OsiOpHandle::NONE;
        }
    }
    unsafe extern "C" fn abort(p: *mut c_void) {
        unsafe { (*(p as *mut tokio::task::AbortHandle)).abort() }
    }
    OsiOpHandle {
        ptr: Box::into_raw(Box::new(rt.spawn(task).abort_handle())) as *mut c_void,
        cancel: Some(abort),
        release: Some(release_box::<tokio::task::AbortHandle>),
    }
}

/// A runtime private to this binary, for producers that bring none. Worker
/// threads: `OSI_RUNTIME_THREADS` (default 2; I/O-bound stores need few).
pub fn default_runtime() -> Handle {
    static RT: OnceLock<Runtime> = OnceLock::new();
    let threads = || std::env::var("OSI_RUNTIME_THREADS").ok().and_then(|v| v.parse().ok()).unwrap_or(2);
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads())
            .thread_name("osi-producer")
            .enable_all()
            .build()
            .expect("failed to build object store ABI runtime")
    })
    .handle()
    .clone()
}
