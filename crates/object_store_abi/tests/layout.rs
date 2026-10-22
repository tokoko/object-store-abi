//! Checks that the Rust definitions match `spec/object_store_abi.h` exactly:
//! every struct's size and alignment, every field offset, and every constant.
//!
//! The C side is generated from the same table, compiled with the system C
//! compiler (`$CC`, default `cc`) and its output compared line by line. The test
//! is skipped (with a note) when no C compiler is available.

use std::fmt::Write as _;
use std::mem::{align_of, offset_of, size_of};
use std::path::PathBuf;
use std::process::Command;

use object_store_abi::*;

struct Layout {
    c_name: &'static str,
    size: usize,
    align: usize,
    /// (C field name, Rust offset)
    fields: Vec<(&'static str, usize)>,
}

/// `RustType => "CType" { rust_field => "c_field", ... }`
macro_rules! layouts {
    ($($rs:ty => $c:literal { $($rf:ident => $cf:literal),* $(,)? })*) => {
        vec![$(Layout {
            c_name: $c,
            size: size_of::<$rs>(),
            align: align_of::<$rs>(),
            fields: vec![$(($cf, offset_of!($rs, $rf))),*],
        }),*]
    };
}

fn layouts() -> Vec<Layout> {
    layouts! {
        OsiStr => "OsiStr" { ptr => "ptr", len => "len" }
        OsiBuf => "OsiBuf" { ptr => "ptr", len => "len", owner => "owner", release => "release" }
        OsiKeyValue => "OsiKeyValue" { key => "key", value => "value" }
        OsiTimestamp => "OsiTimestamp" { secs => "secs", nanos => "nanos", present => "present" }
        OsiStatus => "OsiStatus" {}
        OsiError => "OsiError" { status => "status", message => "message", owner => "owner", release => "release" }
        OsiCompletion<OsiUnit> => "OsiUnitCompletion" { ctx => "ctx", complete => "complete" }
        OsiOpHandle => "OsiOpHandle" { ptr => "ptr", cancel => "cancel", release => "release" }
        OsiUnit => "OsiUnit" { _reserved => "_reserved" }
        OsiObjectMeta => "OsiObjectMeta" {
            location => "location", last_modified => "last_modified", size => "size",
            e_tag => "e_tag", version => "version",
        }
        OsiGetRangeKind => "OsiGetRangeKind" {}
        OsiGetRange => "OsiGetRange" { kind => "kind", a => "a", b => "b" }
        OsiGetOptions => "OsiGetOptions" {
            struct_size => "struct_size", if_match => "if_match", if_none_match => "if_none_match",
            if_modified_since => "if_modified_since", if_unmodified_since => "if_unmodified_since",
            range => "range", version => "version", head => "head",
        }
        OsiBufList => "OsiBufList" { bufs => "bufs", n_bufs => "n_bufs", owner => "owner", release => "release" }
        OsiStreamChunk => "OsiStreamChunk" { eof => "eof", data => "data" }
        OsiByteStream => "OsiByteStream" { private_data => "private_data", next => "next", release => "release" }
        OsiGetResult => "OsiGetResult" {
            struct_size => "struct_size", meta => "meta", range_start => "range_start",
            range_end => "range_end", attributes => "attributes", n_attributes => "n_attributes",
            prefetched => "prefetched", prefetched_is_complete => "prefetched_is_complete",
            stream => "stream", owner => "owner", release => "release",
        }
        OsiPutMode => "OsiPutMode" {}
        OsiPutOptions => "OsiPutOptions" {
            struct_size => "struct_size", mode => "mode", expected_e_tag => "expected_e_tag",
            expected_version => "expected_version", attributes => "attributes",
            n_attributes => "n_attributes",
        }
        OsiPutResult => "OsiPutResult" {
            struct_size => "struct_size", e_tag => "e_tag", version => "version",
            owner => "owner", release => "release",
        }
        OsiListPage => "OsiListPage" {
            struct_size => "struct_size", objects => "objects", n_objects => "n_objects",
            common_prefixes => "common_prefixes", n_common_prefixes => "n_common_prefixes",
            eof => "eof", owner => "owner", release => "release",
        }
        OsiListStream => "OsiListStream" { private_data => "private_data", next => "next", release => "release" }
        OsiUpload => "OsiUpload" {
            private_data => "private_data", put_part => "put_part", complete => "complete",
            abort => "abort", release => "release",
        }
        OsiCopyMode => "OsiCopyMode" {}
        OsiCapabilities => "OsiCapabilities" {}
        OsiStore => "OsiStore" { vtable => "vtable", private_data => "private_data" }
        OsiStoreVTable => "OsiStoreVTable" {
            struct_size => "struct_size", abi_major => "abi_major", abi_minor => "abi_minor",
            capabilities => "capabilities", clone => "clone", release => "release",
            describe => "describe", get => "get", put => "put", put_multipart => "put_multipart",
            delete => "delete_", list => "list", copy => "copy", rename => "rename",
        }
        OsiStoreFactory => "OsiStoreFactory" { vtable => "vtable", private_data => "private_data" }
        OsiStoreFactoryVTable => "OsiStoreFactoryVTable" {
            struct_size => "struct_size", abi_major => "abi_major", abi_minor => "abi_minor",
            clone => "clone", release => "release", schemes => "schemes",
            new_store => "new_store", cache_key => "cache_key",
        }
    }
}

fn constants() -> Vec<(&'static str, u64)> {
    vec![
        ("OSI_ABI_MAJOR", OSI_ABI_MAJOR as u64),
        ("OSI_ABI_MINOR", OSI_ABI_MINOR as u64),
        ("OSI_OK", OsiStatus::OK.0 as u64),
        ("OSI_GENERIC", OsiStatus::GENERIC.0 as u64),
        ("OSI_NOT_FOUND", OsiStatus::NOT_FOUND.0 as u64),
        ("OSI_INVALID_PATH", OsiStatus::INVALID_PATH.0 as u64),
        ("OSI_NOT_SUPPORTED", OsiStatus::NOT_SUPPORTED.0 as u64),
        ("OSI_ALREADY_EXISTS", OsiStatus::ALREADY_EXISTS.0 as u64),
        ("OSI_PRECONDITION", OsiStatus::PRECONDITION.0 as u64),
        ("OSI_NOT_MODIFIED", OsiStatus::NOT_MODIFIED.0 as u64),
        ("OSI_NOT_IMPLEMENTED", OsiStatus::NOT_IMPLEMENTED.0 as u64),
        ("OSI_PERMISSION_DENIED", OsiStatus::PERMISSION_DENIED.0 as u64),
        ("OSI_UNAUTHENTICATED", OsiStatus::UNAUTHENTICATED.0 as u64),
        ("OSI_UNKNOWN_CONFIG_KEY", OsiStatus::UNKNOWN_CONFIG_KEY.0 as u64),
        ("OSI_CANCELLED", OsiStatus::CANCELLED.0 as u64),
        ("OSI_INCOMPATIBLE", OsiStatus::INCOMPATIBLE.0 as u64),
        ("OSI_RANGE_NONE", OsiGetRangeKind::NONE.0 as u64),
        ("OSI_RANGE_BOUNDED", OsiGetRangeKind::BOUNDED.0 as u64),
        ("OSI_RANGE_OFFSET", OsiGetRangeKind::OFFSET.0 as u64),
        ("OSI_RANGE_SUFFIX", OsiGetRangeKind::SUFFIX.0 as u64),
        ("OSI_PUT_OVERWRITE", OsiPutMode::OVERWRITE.0 as u64),
        ("OSI_PUT_CREATE", OsiPutMode::CREATE.0 as u64),
        ("OSI_PUT_UPDATE", OsiPutMode::UPDATE.0 as u64),
        ("OSI_COPY_OVERWRITE", OsiCopyMode::OVERWRITE.0 as u64),
        ("OSI_COPY_CREATE", OsiCopyMode::CREATE.0 as u64),
        ("OSI_CAP_PUT_CREATE", OsiCapabilities::PUT_CREATE),
        ("OSI_CAP_PUT_UPDATE", OsiCapabilities::PUT_UPDATE),
        ("OSI_CAP_COPY_CREATE", OsiCapabilities::COPY_CREATE),
        ("OSI_CAP_ATOMIC_RENAME", OsiCapabilities::ATOMIC_RENAME),
        ("OSI_CAP_READ_AFTER_WRITE", OsiCapabilities::READ_AFTER_WRITE),
        ("OSI_CAP_LIST_SORTED", OsiCapabilities::LIST_SORTED),
    ]
}

fn expected_and_c_source() -> (String, String) {
    let mut expected = String::new();
    let mut c = String::from(
        "#include <stdio.h>\n#include <stddef.h>\n#include \"object_store_abi.h\"\nint main(void) {\n",
    );
    for l in layouts() {
        writeln!(expected, "{} size={} align={}", l.c_name, l.size, l.align).unwrap();
        writeln!(c, "  printf(\"%s size=%zu align=%zu\\n\", \"{0}\", sizeof({0}), _Alignof({0}));", l.c_name)
            .unwrap();
        for (field, offset) in l.fields {
            writeln!(expected, "{}.{} @{}", l.c_name, field, offset).unwrap();
            writeln!(
                c,
                "  printf(\"%s.%s @%zu\\n\", \"{0}\", \"{1}\", offsetof({0}, {1}));",
                l.c_name, field
            )
            .unwrap();
        }
    }
    for (name, value) in constants() {
        writeln!(expected, "{name} = {value}").unwrap();
        writeln!(c, "  printf(\"%s = %llu\\n\", \"{name}\", (unsigned long long)({name}));").unwrap();
    }
    c.push_str("  return 0;\n}\n");
    (expected, c)
}

#[test]
fn rust_layout_matches_c_header() {
    let spec_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../spec");
    let (expected, source) = expected_and_c_source();

    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("layout");
    std::fs::create_dir_all(&dir).unwrap();
    let (src, bin) = (dir.join("layout.c"), dir.join("layout"));
    std::fs::write(&src, source).unwrap();

    let cc = std::env::var("CC").unwrap_or_else(|_| "cc".into());
    let compiled = Command::new(&cc)
        .args(["-std=c11", "-Wall", "-Werror", "-o"])
        .arg(&bin)
        .arg(&src)
        .arg("-I")
        .arg(&spec_dir)
        .status();
    match compiled {
        Err(e) => {
            eprintln!("skipping layout check: cannot run C compiler `{cc}`: {e}");
            return;
        }
        Ok(status) => assert!(status.success(), "compiling {} failed", src.display()),
    }

    let output = Command::new(&bin).output().expect("running layout probe");
    let actual = String::from_utf8(output.stdout).unwrap();
    let mismatches: Vec<_> = expected
        .lines()
        .zip(actual.lines())
        .filter(|(e, a)| e != a)
        .map(|(e, a)| format!("  rust: {e}\n     c: {a}"))
        .collect();
    assert!(
        mismatches.is_empty() && expected.lines().count() == actual.lines().count(),
        "Rust and C layouts differ:\n{}",
        mismatches.join("\n")
    );
}
