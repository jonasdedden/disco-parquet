//! An [`AsyncFileReader`] over an [`ObjectStore`] object.
//!
//! This replaces parquet's `ParquetObjectReader`, deprecated since arrow-rs 59.2 in favour of
//! implementing [`AsyncFileReader`] directly (apache/arrow-rs#10308). It follows the upstream
//! `parquet/examples/object_store.rs` and keeps only what this crate uses: no page index preloading
//! and no dedicated I/O runtime. The callers already run the whole read on
//! the crate's runtime, so `SpawnedReader` would add nothing.

use crate::utils::metadata::FOOTER_PREFETCH;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, TryFutureExt};
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::{AsyncFileReader, MetadataSuffixFetch};
use parquet::errors::{ParquetError, Result};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use std::ops::Range;
use std::sync::Arc;

/// Wraps an object store failure so that [`crate::errors::DiscoParquetError`] can recover it.
fn to_parquet_err(err: object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(err))
}

/// Reads one Parquet object from an [`ObjectStore`].
#[derive(Clone, Debug)]
pub struct ObjectStoreReader {
    store: Arc<dyn ObjectStore>,
    path: Path,
    /// When known, the footer is read with one ranged request at `file_size - 8`; otherwise it is
    /// read with suffix requests, which need no `HEAD`.
    file_size: Option<u64>,
}

impl ObjectStoreReader {
    pub fn new(store: Arc<dyn ObjectStore>, path: Path, file_size: Option<u64>) -> Self {
        Self {
            store,
            path,
            file_size,
        }
    }
}

impl AsyncFileReader for ObjectStoreReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes>> {
        self.store
            .get_range(&self.path, range)
            .map_err(to_parquet_err)
            .boxed()
    }

    /// Fetches all ranges at once: `get_ranges` coalesces nearby ranges and requests them
    /// concurrently.
    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, Result<Vec<Bytes>>> {
        async move {
            self.store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(to_parquet_err)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
        async move {
            // One request for the end of the object, rather than one for the 8-byte tail and
            // another for the metadata it points to: a round trip saved per file opened.
            let reader = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .with_prefetch_hint(Some(FOOTER_PREFETCH as usize));
            let metadata = match self.file_size {
                Some(file_size) => reader.load_and_finish(self, file_size).await?,
                None => reader.load_via_suffix_and_finish(self).await?,
            };
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

impl MetadataSuffixFetch for &mut ObjectStoreReader {
    fn fetch_suffix(&mut self, suffix: usize) -> BoxFuture<'_, Result<Bytes>> {
        let options = GetOptions {
            range: Some(GetRange::Suffix(suffix as u64)),
            ..Default::default()
        };
        async move {
            let response = self
                .store
                .get_opts(&self.path, options)
                .await
                .map_err(to_parquet_err)?;
            response.bytes().await.map_err(to_parquet_err)
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::DiscoParquetError;
    use crate::utils::metadata::get_metadata_for_path_async;
    use crate::utils::runtime::block_on;
    use arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use futures::TryStreamExt;
    use object_store::memory::InMemory;
    use parquet::arrow::{ArrowWriter, ParquetRecordBatchStreamBuilder};
    use parquet::file::properties::WriterProperties;

    /// Stores a three-row-group file at `test.parquet` and returns the store, path and file size.
    fn store_with_file() -> (Arc<dyn ObjectStore>, Path, u64, RecordBatch) {
        let column = Arc::new(Int64Array::from_iter_values(0..30)) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("a", column)]).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(10))
            .build();
        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("test.parquet");
        let size = buffer.len() as u64;
        block_on(store.put(&path, buffer.into())).unwrap();
        (store, path, size, batch)
    }

    #[test]
    fn reads_the_footer_with_and_without_a_known_file_size() {
        let (store, path, size, _) = store_with_file();
        for file_size in [None, Some(size)] {
            let mut reader = ObjectStoreReader::new(Arc::clone(&store), path.clone(), file_size);
            let metadata = block_on(reader.get_metadata(None)).unwrap();
            assert_eq!(metadata.num_row_groups(), 3);
            assert_eq!(metadata.file_metadata().num_rows(), 30);
        }
    }

    #[test]
    fn streams_every_row_group() {
        let (store, path, size, batch) = store_with_file();
        let reader = ObjectStoreReader::new(store, path, Some(size));
        let batches: Vec<RecordBatch> = block_on(async {
            let builder = ParquetRecordBatchStreamBuilder::new(reader).await?;
            builder.build()?.try_collect().await
        })
        .unwrap();
        assert_eq!(
            arrow::compute::concat_batches(&batch.schema(), &batches).unwrap(),
            batch
        );
    }

    /// The retry in `get_metadata_for_path_async` decides on `DiscoParquetError::ObjectStoreError`,
    /// so an object store failure must arrive as that variant and not as a `ParquetError`.
    #[test]
    fn object_store_failures_arrive_as_object_store_errors() {
        let (store, _, _, _) = store_with_file();
        let mut reader = ObjectStoreReader::new(Arc::clone(&store), Path::from("missing"), None);
        let err = DiscoParquetError::from(block_on(reader.get_metadata(None)).unwrap_err());
        assert!(
            matches!(
                err,
                DiscoParquetError::ObjectStoreError(object_store::Error::NotFound { .. })
            ),
            "{err:?}"
        );

        let err = block_on(get_metadata_for_path_async(store, "missing", None)).unwrap_err();
        assert!(
            matches!(
                err,
                DiscoParquetError::ObjectStoreError(object_store::Error::NotFound { .. })
            ),
            "{err:?}"
        );
    }

    /// Errors that are not object store failures keep their `ParquetError`.
    #[test]
    fn other_parquet_errors_are_kept() {
        let err = DiscoParquetError::from(ParquetError::General("boom".into()));
        assert!(matches!(
            err,
            DiscoParquetError::ParquetError(ParquetError::General(_))
        ));
    }
}
