//! Bridges `object_store::ObjectStore` to and from the OSI C ABI
//! ([`object_store_abi`]), for several `object_store` releases at once.
//!
//! Per release, behind a cargo feature (`object_store_0_13`, `object_store_0_14`):
//!
//! | Rust → ABI (producer) | ABI → Rust (consumer) |
//! | --- | --- |
//! | [`v0_14::export_store`] | [`v0_14::import_store`], [`v0_14::ForeignStore`] |
//! | [`v0_14::export_factory`] + [`v0_14::StoreFactory`] | [`v0_14::ForeignFactory`] |
//!
//! The release-independent machinery lives in [`owned`], [`ops`], [`buffers`]
//! and [`streams`]; the per-release half in `src/versioned/` is compiled once
//! for each enabled release.

pub use object_store_abi as abi;

pub mod buffers;
#[cfg(feature = "load")]
pub mod load;
pub mod ops;
pub mod owned;
pub mod streams;

pub use ops::default_runtime;
pub use owned::{Owned, clone_factory, clone_store};

/// Generates a per-release module: shims for the few struct literals that
/// differ between releases, then the shared implementation.
macro_rules! versioned {
    ($feature:literal, $module:ident, $krate:ident, { $($extensions:tt)* }) => {
        #[cfg(feature = $feature)]
        pub mod $module {
            use ::$krate as object_store;

            fn make_get_result(
                payload: object_store::GetResultPayload,
                meta: object_store::ObjectMeta,
                range: std::ops::Range<u64>,
                attributes: object_store::Attributes,
            ) -> object_store::GetResult {
                object_store::GetResult { payload, meta, range, attributes $($extensions)* }
            }

            fn make_put_result(e_tag: Option<String>, version: Option<String>) -> object_store::PutResult {
                object_store::PutResult { e_tag, version $($extensions)* }
            }

            fn make_list_result(
                common_prefixes: Vec<object_store::path::Path>,
                objects: Vec<object_store::ObjectMeta>,
            ) -> object_store::ListResult {
                object_store::ListResult { common_prefixes, objects $($extensions)* }
            }

            include!("versioned/mod.rs");
        }
    };
}

versioned!("object_store_0_13", v0_13, object_store_0_13, {});
// 0.14 added `extensions`; they are `TypeId`-keyed and cannot cross binaries.
versioned!("object_store_0_14", v0_14, object_store_0_14, { , extensions: Default::default() });
