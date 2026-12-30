//! DataFusion reading and writing S3 through a driver loaded at run time.
//!
//! Run with examples/rustfs/with-rustfs.sh; see README.md. The driver is the
//! same unmodified library that `osi_driver_manager` loads from Python.

use std::env::var;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::SessionContext;
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store_abi_adapter::load::load_driver;
use object_store_abi_adapter::v0_14::ForeignFactory;
use url::Url;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const ROWS: usize = 4_000_000;
const RUNS: usize = 15;

/// A session that reaches `bucket` through `store`.
fn session(bucket: &Url, store: Arc<dyn ObjectStore>) -> SessionContext {
    let ctx = SessionContext::new();
    ctx.runtime_env().register_object_store(bucket, store);
    ctx
}

async fn sql(ctx: &SessionContext, query: &str) -> Result<String> {
    Ok(pretty_format_batches(&ctx.sql(query).await?.collect().await?)?.to_string())
}

fn median(times: &mut [Duration]) -> f64 {
    times.sort();
    times[times.len() / 2].as_secs_f64() * 1e3
}

#[tokio::main]
async fn main() -> Result<()> {
    let bucket = Url::parse(&format!("s3://{}", var("RUSTFS_BUCKET")?))?;
    let (endpoint, key, secret) = (var("RUSTFS_ENDPOINT")?, var("RUSTFS_ACCESS_KEY")?, var("RUSTFS_SECRET_KEY")?);

    // This runs native code from the file.
    let driver = unsafe { ForeignFactory::try_new(load_driver(var("OBJECT_STORE_DRIVER")?)?)? };
    println!("driver schemes: {:?}", driver.schemes());
    let options = [
        ("endpoint", endpoint.as_str()),
        ("access_key_id", key.as_str()),
        ("secret_access_key", secret.as_str()),
        ("allow_http", "true"),
    ]
    .map(|(k, v)| (k.to_string(), v.to_string()));
    // The bucket itself, without a prefix: DataFusion passes complete keys.
    let through_driver = session(&bucket, driver.new_store(bucket.as_str(), &options).await?);

    let table = format!("{bucket}/datafusion/sales/");
    let create = format!("CREATE EXTERNAL TABLE sales STORED AS PARQUET LOCATION '{table}'");
    println!("\n== write {ROWS} rows as Parquet through the driver");
    let copy = format!(
        "COPY (SELECT value AS id, value % 100 AS customer, value * 0.5 AS amount, \
                      CASE value % 3 WHEN 0 THEN 'GE' WHEN 1 THEN 'NL' ELSE 'US' END AS country \
               FROM generate_series(1, {ROWS})) \
         TO '{table}' STORED AS PARQUET"
    );
    println!("{}", sql(&through_driver, &copy).await?);

    println!("\n== query it");
    sql(&through_driver, &create).await?;
    let grouped = "SELECT country, count(*) AS n, sum(amount) AS total FROM sales GROUP BY country ORDER BY country";
    println!("{}", sql(&through_driver, grouped).await?);

    println!("\n== the same queries with DataFusion's compiled-in S3 client");
    let built_in = AmazonS3Builder::new()
        .with_url(bucket.as_str())
        .with_endpoint(&endpoint)
        .with_access_key_id(&key)
        .with_secret_access_key(&secret)
        .with_allow_http(true)
        .build()?;
    let built_in = session(&bucket, Arc::new(built_in));
    sql(&built_in, &create).await?;

    println!("{:<34} {:>12} {:>12} {:>8}", format!("median of {RUNS} runs"), "built-in", "driver", "ratio");
    // Not count(*) or max(...): those are answered from cached statistics.
    for (name, query) in [
        ("one row by id", "SELECT * FROM sales WHERE id = 1234567"),
        ("group by, two columns", grouped),
        ("read all columns", "SELECT sum(id), sum(customer), sum(amount), sum(length(country)) FROM sales"),
    ] {
        // Warm up, and check that both see the same data.
        assert_eq!(sql(&built_in, query).await?, sql(&through_driver, query).await?);
        let (mut a, mut b) = (Vec::new(), Vec::new());
        for run in 0..RUNS {
            // Alternate the order, so neither side always runs first.
            let mut pair = [(&built_in, &mut a), (&through_driver, &mut b)];
            if run % 2 == 1 {
                pair.reverse();
            }
            for (ctx, times) in pair {
                let start = Instant::now();
                sql(ctx, query).await?;
                times.push(start.elapsed());
            }
        }
        let (a, b) = (median(&mut a), median(&mut b));
        println!("{name:<34} {a:>9.1} ms {b:>9.1} ms {:>7.2}x", b / a);
    }

    println!("\nDATAFUSION DEMO PASSED");
    Ok(())
}
