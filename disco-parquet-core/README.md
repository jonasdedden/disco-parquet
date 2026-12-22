# disco-parquet-core

The Rust core of [disco-parquet](https://github.com/jonasdedden/disco-parquet): Parquet file and dataset
readers and writers with a small memory footprint, built on [arrow-rs](https://github.com/apache/arrow-rs).

It reads and writes local files, S3, GCS and Azure, and also reads from HTTP and memory. Row groups are fetched
ahead and decoded in the background, while you iterate over batches of the size you choose.

```rust,no_run
use disco_parquet_core::errors::DiscoParquetError;
use disco_parquet_core::parquet::parquet_file::ParquetFile;
use disco_parquet_core::parquet::record_data_reader::ReadOptions;

fn main() -> Result<(), DiscoParquetError> {
    let file = ParquetFile::from_url("s3://bucket/events.parquet", [("aws_region", "eu-west-1")])?;
    let options = ReadOptions {
        batch_size: Some(10_000),
        column_names: Some(vec!["id".to_owned(), "value".to_owned()]),
        ..ReadOptions::default()
    };
    for batch in file.iter_row_batches(options)? {
        println!("{} rows", batch?.num_rows());
    }
    Ok(())
}
```

The API mainly serves the [Python package](https://pypi.org/project/disco-parquet/) and may change between
minor versions.

## License

[MIT](https://github.com/jonasdedden/disco-parquet/blob/main/LICENSE-MIT) or
[Apache-2.0](https://github.com/jonasdedden/disco-parquet/blob/main/LICENSE-APACHE), at your option.
