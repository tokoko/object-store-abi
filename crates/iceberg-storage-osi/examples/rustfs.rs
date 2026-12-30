//! An Iceberg table on RustFS: create, append twice, scan, travel in time.
//!
//! Run through examples/rustfs/with-rustfs.sh; see README.md.

use std::collections::HashMap;
use std::env::var;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::{StaticTable, Table};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_storage_osi::OsiStorageFactory;
use parquet::file::properties::WriterProperties;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn append(catalog: &impl Catalog, table: &Table, prefix: &str, ids: std::ops::Range<i64>) -> Result<Table> {
    let metadata = table.metadata();
    let files = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(WriterProperties::default(), metadata.current_schema().clone()),
        table.file_io().clone(),
        DefaultLocationGenerator::new(metadata)?,
        DefaultFileNameGenerator::new(prefix.to_string(), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(files).build(None).await?;
    let schema: arrow_schema::Schema = metadata.current_schema().as_ref().try_into()?;
    let countries: StringArray = ids.clone().map(|i| Some(["GE", "NL", "US"][i as usize % 3])).collect();
    let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(ids)), Arc::new(countries)];
    writer.write(RecordBatch::try_new(Arc::new(schema), columns)?).await?;
    let data_files = writer.close().await?;

    let tx = Transaction::new(table);
    let tx = tx.fast_append().add_data_files(data_files).apply(tx)?;
    Ok(tx.commit(catalog).await?)
}

/// Number of rows and sum of the ids, by reading the data.
async fn scan(table: &Table, snapshot: Option<i64>) -> Result<(usize, i64)> {
    let mut scan = table.scan().select(["id"]);
    if let Some(id) = snapshot {
        scan = scan.snapshot_id(id);
    }
    let batches: Vec<RecordBatch> = scan.build()?.to_arrow().await?.try_collect().await?;
    let sum = batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().iter()).sum();
    Ok((batches.iter().map(RecordBatch::num_rows).sum(), sum))
}

#[tokio::main]
async fn main() -> Result<()> {
    // Iceberg's own property names; the crate translates them for the driver.
    let properties = HashMap::from([
        (MEMORY_CATALOG_WAREHOUSE.to_string(), format!("s3://{}/warehouse", var("RUSTFS_BUCKET")?)),
        ("s3.endpoint".to_string(), var("RUSTFS_ENDPOINT")?),
        ("s3.access-key-id".to_string(), var("RUSTFS_ACCESS_KEY")?),
        ("s3.secret-access-key".to_string(), var("RUSTFS_SECRET_KEY")?),
        ("s3.path-style-access".to_string(), "true".to_string()),
    ]);
    let factory = Arc::new(OsiStorageFactory::new(var("OBJECT_STORE_DRIVER")?));
    let catalog = MemoryCatalogBuilder::default().with_storage_factory(factory).load("demo", properties).await?;

    let namespace = NamespaceIdent::new("shop".to_string());
    catalog.create_namespace(&namespace, HashMap::new()).await?;
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "country", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()?;
    let creation = TableCreation::builder().name("sales".to_string()).schema(schema).build();
    let table = catalog.create_table(&namespace, creation).await?;
    println!("created {}", table.metadata().location());

    let first = append(&catalog, &table, "first", 0..1_000_000).await?;
    let second = append(&catalog, &first, "second", 1_000_000..1_500_000).await?;
    let first_snapshot = first.metadata().current_snapshot_id().ok_or("no snapshot")?;

    let sum = |n: i64| n * (n - 1) / 2;
    let now = scan(&second, None).await?;
    println!("rows and sum(id) now:                {now:?}");
    assert_eq!(now, (1_500_000, sum(1_500_000)));
    let before = scan(&second, Some(first_snapshot)).await?;
    println!("rows and sum(id) in first snapshot:  {before:?}");
    assert_eq!(before, (1_000_000, sum(1_000_000)));

    // Read it back without the catalog, from the metadata file on RustFS.
    let location = second.metadata_location().ok_or("no metadata location")?;
    println!("metadata: {location}");
    let ident = TableIdent::new(namespace, "sales".to_string());
    let reopened = StaticTable::from_metadata_file(location, ident, second.file_io().clone()).await?.into_table();
    assert_eq!(scan(&reopened, None).await?, now);

    println!("\nICEBERG DEMO PASSED");
    Ok(())
}
