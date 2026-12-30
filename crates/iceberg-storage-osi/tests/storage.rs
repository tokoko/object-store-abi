//! `Storage` operations against local files, and RustFS if `RUSTFS_ENDPOINT` is
//! set (see examples/rustfs/with-rustfs.sh). Needs `OBJECT_STORE_DRIVER`.

use std::env::var;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use iceberg::ErrorKind;
use iceberg::io::{FileIO, FileIOBuilder};
use iceberg_storage_osi::OsiStorageFactory;

fn builder() -> FileIOBuilder {
    let driver = var("OBJECT_STORE_DRIVER").expect("OBJECT_STORE_DRIVER");
    FileIOBuilder::new(Arc::new(OsiStorageFactory::new(driver)))
}

fn rustfs() -> Option<(FileIO, String)> {
    let io = builder()
        .with_prop("s3.endpoint", var("RUSTFS_ENDPOINT").ok()?)
        .with_prop("s3.access-key-id", var("RUSTFS_ACCESS_KEY").unwrap())
        .with_prop("s3.secret-access-key", var("RUSTFS_SECRET_KEY").unwrap())
        .with_prop("s3.path-style-access", "true")
        .with_prop("osi.max_retries", "2")
        .build();
    Some((io, format!("s3://{}/iceberg-storage-test", var("RUSTFS_BUCKET").unwrap())))
}

async fn exercise(io: &FileIO, root: &str) {
    let at = |key: &str| format!("{root}/{key}");

    // Whole files, incl. an empty one and an overwrite.
    let file = at("a/x y%20z.txt");
    assert!(!io.exists(&file).await.unwrap());
    for body in ["", "old", "hello"] {
        io.new_output(&file).unwrap().write(Bytes::from(body)).await.unwrap();
        assert_eq!(io.new_input(&file).unwrap().read().await.unwrap(), body);
    }
    assert!(io.exists(&file).await.unwrap());
    let input = io.new_input(&file).unwrap();
    assert_eq!(input.metadata().await.unwrap().size, 5);
    let reader = input.reader().await.unwrap();
    assert_eq!(reader.read(1..3).await.unwrap(), "el");
    assert_eq!(reader.read(2..2).await.unwrap(), "");
    assert!(reader.read(3..9).await.is_err(), "a short read must not pass for a full one");
    assert!(io.new_input(at("missing")).unwrap().read().await.is_err());

    // Streaming writer: nothing, a little, and more than one part.
    for chunks in [0u8, 3, 40] {
        let file = at(&format!("w/{chunks}"));
        let mut writer = io.new_output(&file).unwrap().writer().await.unwrap();
        let mut expected = Vec::new();
        for i in 0..chunks {
            let chunk = vec![i; 600_000];
            expected.extend_from_slice(&chunk);
            writer.write(chunk.into()).await.unwrap();
        }
        assert!(!io.exists(&file).await.unwrap(), "visible before close");
        assert_eq!(writer.close().await.unwrap().size, expected.len() as u64);
        assert!(writer.close().await.is_err());
        assert!(writer.write(Bytes::from("x")).await.is_err());
        assert!(io.new_input(&file).unwrap().read().await.unwrap() == expected);
    }

    // Deletes.
    io.delete(&file).await.unwrap();
    io.delete(&file).await.unwrap(); // idempotent
    for key in ["d/1", "d/e/2", "dx", "s/1", "s/2", "s/3"] {
        io.new_output(at(key)).unwrap().write(Bytes::from("x")).await.unwrap();
    }
    io.delete_prefix(at("d/")).await.unwrap();
    assert!(!io.exists(at("d/1")).await.unwrap() && !io.exists(at("d/e/2")).await.unwrap());
    assert!(io.exists(at("dx")).await.unwrap(), "only whole path segments match");
    let paths = [at("s/1"), at("s/missing"), at("s/2")];
    io.delete_stream(futures::stream::iter(paths).boxed()).await.unwrap();
    assert!(!io.exists(at("s/2")).await.unwrap() && io.exists(at("s/3")).await.unwrap());

    // Another process can rebuild it from its serialized form.
    let copy = FileIO::deserialize_all(&io.serialize_all().unwrap()).unwrap();
    assert!(copy.exists(at("s/3")).await.unwrap());
    io.delete_prefix(root).await.unwrap();
    assert!(!copy.exists(at("s/3")).await.unwrap());
}

#[tokio::test]
async fn local_files() {
    let dir = tempfile::tempdir().unwrap();
    exercise(&builder().build(), &format!("file://{}/t", dir.path().display())).await;
    exercise(&builder().build(), &format!("{}/t", dir.path().display())).await;
}

#[tokio::test]
async fn s3() {
    let Some((io, root)) = rustfs() else {
        eprintln!("skipped: RUSTFS_ENDPOINT is not set");
        return;
    };
    exercise(&io, &root).await;
    assert!(io.delete_prefix(format!("s3://{}/", var("RUSTFS_BUCKET").unwrap())).await.is_err());
}

#[tokio::test]
async fn errors() {
    let missing = FileIOBuilder::new(Arc::new(OsiStorageFactory::new("/no/such/driver.so"))).build();
    let e = missing.exists("file:///x").await.unwrap_err();
    assert!(e.to_string().contains("/no/such/driver.so"), "{e}");

    let io = builder().with_prop("s3.sse.type", "kms").with_prop("s3.secret-access-key", "hunter2").build();
    let e = io.exists("s3://bucket/x").await.unwrap_err();
    assert_eq!(e.kind(), ErrorKind::FeatureUnsupported);
    let input = io.new_input("s3://bucket/x").unwrap();
    assert!(!format!("{input:?}").contains("hunter2"));
    assert!(io.exists("relative/path").await.is_err());
}
