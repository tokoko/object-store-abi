// The object_store-specific half of the adapter, compiled once per supported
// release: `lib.rs` includes this file into `v0_13`, `v0_14`, ... where
// `object_store` names that release.

use std::ffi::c_void;
use std::fmt;
use std::future::Future;
use std::mem::size_of;
use std::ops::Range;
use std::ptr;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use futures::lock::Mutex as AsyncMutex;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{
    Attribute, AttributeValue, Attributes, CopyMode, CopyOptions, GetOptions, GetRange, GetResult,
    GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, RenameTargetMode, Result,
    UpdateVersion, UploadPart,
};
use object_store_abi::*;
use tokio::runtime::Handle;

use crate::buffers::*;
use crate::ops::{AbiError, OpFuture, respond};
use crate::owned::{AbiOwned, Owned};
use crate::streams::{export_stream, import_stream};

include!("convert.rs");
include!("export.rs");
include!("import.rs");
include!("factory.rs");
