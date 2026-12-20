use crate::errors::DiscoParquetError;
use crate::parquet::metadata_reader::ParquetMetadata;
use crate::parquet::push_reader::{Tail, read_remote_footer};
use crate::parquet::record_data_reader::{FileRecordBatchIterator, ReadOptions};
use crate::storage::{RemoteFile, store_from_url};
use crate::utils::fileutils::FileReader;
use crate::utils::metadata::{FOOTER_PREFETCH, read_footer_with_file};
use crate::utils::read_at::SharedReadAt;
use crate::utils::retry::{retry_builder, retry_store_error};
use crate::utils::runtime::block_on;
use arrow::array::RecordBatch;
use backon::Retryable;
use bytes::Bytes;
use fs_err;
use object_store::ObjectStore;
use object_store::path::Path as ObjectStorePath;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::PageIndexPolicy;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

/// Where a `ParquetFile` reads from.
///
/// - `Local`: standard local filesystem path; reads use `std::fs::File` directly via arrow-rs's
///   synchronous reader — single fd, no async overhead.
/// - `Remote`: object-store-backed storage (S3, GCS, Azure, HTTP, ...), with row-group read-ahead.
/// - `Reader`: any other random-access source, such as a buffer in memory or a seekable stream
///   supplied by the caller, read on demand with the push decoder.
#[derive(Debug)]
pub enum FileSource {
    Local(PathBuf),
    Reader {
        reader: SharedReadAt,
        /// What to show in place of a path, e.g. `"<bytes>"`.
        name: String,
    },
    Remote {
        store: Arc<dyn ObjectStore>,
        /// Path within the store's namespace, e.g. `"part-0.parquet"`.
        path: String,
        /// Known file size, for stores that do not support suffix requests.
        content_length: Option<u64>,
    },
}

/// Keep the parsed metadata and any useful bytes that arrived with it together. In particular
/// clearing the cache must not leave the previous version of a small file behind.
#[derive(Clone, Debug)]
pub(crate) struct FileFooter {
    pub metadata: ArrowReaderMetadata,
    pub tail: Option<Tail>,
}

impl FileFooter {
    pub(crate) async fn remote(
        store: &Arc<dyn ObjectStore>,
        path: &ObjectStorePath,
        content_length: Option<u64>,
        options: ArrowReaderOptions,
    ) -> Result<Self, DiscoParquetError> {
        let (raw, tail) = (|| read_remote_footer(store, path, content_length))
            .retry(retry_builder())
            .when(retry_store_error)
            .await?;
        Ok(Self {
            metadata: ArrowReaderMetadata::try_new(Arc::new(raw), options)?,
            // A second fetch means the whole buffer is metadata, not column data.
            tail: (tail.data.len() as u64 <= FOOTER_PREFETCH).then_some(tail),
        })
    }
}

#[derive(Debug)]
pub struct ParquetFile {
    pub source: FileSource,
    /// Also shared by remote iterators, which read the footer lazily on a worker.
    pub(crate) footer: Arc<OnceLock<FileFooter>>,
    /// The URL the file was opened from, if it was, to show as its source.
    url: Option<String>,
}

impl ParquetFile {
    /// Open a local Parquet file by path.
    pub fn new(source: PathBuf) -> Result<Self, DiscoParquetError> {
        let meta = fs_err::metadata(&source)?;
        if !meta.is_file() {
            return Err(DiscoParquetError::InvalidParquetFileSource(source));
        }
        Ok(Self {
            source: FileSource::Local(source),
            footer: Arc::default(),
            url: None,
        })
    }

    /// Open a remote Parquet file via an object store.
    pub fn from_remote(remote: RemoteFile) -> Self {
        Self {
            source: FileSource::Remote {
                store: remote.store,
                path: remote.path,
                content_length: remote.content_length,
            },
            footer: Arc::default(),
            url: None,
        }
    }

    /// Open a Parquet file at a URL: `s3://`, `gs://`, `az://`, `http(s)://`, `file://` or
    /// `memory://`. `storage_options` configure the store, as in [`store_from_url`].
    pub fn from_url<I, K, V>(url: &str, storage_options: I) -> Result<Self, DiscoParquetError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let (store, path) = store_from_url(url, storage_options)?;
        let mut file = Self::from_remote(RemoteFile {
            store,
            path: path.to_string(),
            content_length: None,
        });
        file.url = Some(url.to_owned());
        Ok(file)
    }

    /// Open a Parquet file held completely in memory. `name` stands in for the path wherever one
    /// is shown, e.g. `"<bytes>"`.
    pub fn from_bytes(data: impl Into<Bytes>, name: impl Into<String>) -> Self {
        Self::from_reader(SharedReadAt::from(data.into()), name)
    }

    /// Open a Parquet file from any random-access source, read on demand. `name` stands in for
    /// the path wherever one is shown, e.g. `"<file-like>"`.
    pub fn from_reader(reader: SharedReadAt, name: impl Into<String>) -> Self {
        Self {
            source: FileSource::Reader {
                reader,
                name: name.into(),
            },
            footer: Arc::default(),
            url: None,
        }
    }

    /// Return the file location as a string.
    /// For local files this is the filesystem path; for remote files it is the URL they were
    /// opened from, or else the object store key;
    /// for any other source it is the name given to [`Self::from_reader`] or [`Self::from_bytes`].
    pub fn path(&self) -> String {
        match &self.source {
            FileSource::Local(path) => path.to_string_lossy().into_owned(),
            FileSource::Reader { name, .. } => name.clone(),
            FileSource::Remote { path, .. } => self.url.clone().unwrap_or_else(|| path.clone()),
        }
    }

    pub fn populate_metadata_cache(
        &mut self,
        column_index_policy: Option<PageIndexPolicy>,
        offset_index_policy: Option<PageIndexPolicy>,
    ) -> Result<(), DiscoParquetError> {
        let mut reader_options = ArrowReaderOptions::default();
        if let Some(policy) = column_index_policy {
            reader_options = reader_options.with_column_index_policy(policy);
        }
        if let Some(policy) = offset_index_policy {
            reader_options = reader_options.with_offset_index_policy(policy);
        }

        self.footer = Arc::new(OnceLock::from(self.load_footer(reader_options)?));
        Ok(())
    }

    pub fn clear_metadata_cache(&mut self) {
        self.footer = Arc::default();
    }

    /// The footer as the readers need it: the one `populate_metadata_cache` cached, otherwise the
    /// one read before, otherwise read now and kept.
    ///
    /// # Errors
    /// When the footer cannot be read.
    pub fn reader_metadata(&self) -> Result<ArrowReaderMetadata, DiscoParquetError> {
        Ok(self.file_footer()?.metadata.clone())
    }

    pub(crate) fn file_footer(&self) -> Result<&FileFooter, DiscoParquetError> {
        if let Some(footer) = self.footer.get() {
            return Ok(footer);
        }
        let footer = self.load_footer(ArrowReaderOptions::default())?;
        Ok(self.footer.get_or_init(|| footer))
    }

    fn load_footer(&self, options: ArrowReaderOptions) -> Result<FileFooter, DiscoParquetError> {
        match &self.source {
            FileSource::Local(path) => Ok(FileFooter {
                metadata: ArrowReaderMetadata::load(&FileReader::new(path.clone())?, options)?,
                tail: None,
            }),
            FileSource::Reader { reader, .. } => {
                let (raw, data) = read_footer_with_file(reader)?;
                Ok(FileFooter {
                    metadata: ArrowReaderMetadata::try_new(Arc::new(raw), options)?,
                    tail: data.map(|data| Tail { start: 0, data }),
                })
            }
            FileSource::Remote {
                store,
                path,
                content_length,
            } => block_on(FileFooter::remote(
                store,
                &ObjectStorePath::from(path.as_str()),
                *content_length,
                options,
            )),
        }
    }

    /// The footer if it is known without reading it: cached by `populate_metadata_cache`, or read
    /// before.
    pub fn known_metadata(&self) -> Option<ArrowReaderMetadata> {
        self.footer.get().map(|footer| footer.metadata.clone())
    }

    pub fn iter_row_batches(
        &self,
        options: ReadOptions,
    ) -> Result<FileRecordBatchIterator, DiscoParquetError> {
        self.init_row_batch_iterator(Arc::new(options))
    }

    pub fn read_row_group(
        &self,
        row_group_id: usize,
        batch_size: Option<usize>,
        options: ReadOptions,
    ) -> Result<Vec<RecordBatch>, DiscoParquetError> {
        self.read_single_row_group(row_group_id, batch_size, options)
    }

    pub fn metadata(&self) -> Result<ParquetMetadata, DiscoParquetError> {
        self.get_metadata()
    }
}

#[cfg(test)]
mod tests {
    use super::ParquetFile;
    use crate::parquet::constants::{DEFAULT_PREFETCH_FILES, DEFAULT_READ_AHEAD_BATCHES};
    use crate::parquet::parquet_dataset::ParquetDataset;
    use crate::parquet::record_data_reader::ReadOptions;
    use crate::storage::store_from_url;
    use crate::utils::runtime::block_on;
    use arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use object_store::{ObjectStoreExt, PutPayload};
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;

    const NO_OPTIONS: [(&str, &str); 0] = [];

    fn parquet_bytes(values: &[i64]) -> Vec<u8> {
        let column: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        let batch = RecordBatch::try_from_iter([("x", column)]).unwrap();
        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buffer
    }

    fn num_rows(file: &ParquetFile) -> usize {
        file.iter_row_batches(ReadOptions::default())
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .sum()
    }

    #[test]
    fn reads_from_bytes() {
        let mut file = ParquetFile::from_bytes(parquet_bytes(&[1, 2, 3]), "<bytes>");
        assert_eq!(file.path(), "<bytes>");
        assert_eq!(num_rows(&file), 3);
        let row_group = file
            .read_row_group(0, None, ReadOptions::default())
            .unwrap();
        assert_eq!(row_group[0].num_rows(), 3);
        file.populate_metadata_cache(None, None).unwrap();
        assert_eq!(num_rows(&file), 3);
        file.metadata().unwrap();
    }

    #[test]
    fn invalid_bytes_are_an_error() {
        let file = ParquetFile::from_bytes(b"not parquet".to_vec(), "<bytes>");
        assert!(file.metadata().is_err());
        assert!(file.iter_row_batches(ReadOptions::default()).is_err());
    }

    #[test]
    fn reads_file_and_dataset_from_memory_url() {
        let (store, _) = store_from_url("memory:///", NO_OPTIONS).unwrap();
        block_on(async {
            for (key, values) in [
                ("core-test-ds/a.parquet", &[1_i64, 2][..]),
                ("core-test-ds/b.parquet", &[3_i64][..]),
            ] {
                store
                    .put(&key.into(), PutPayload::from(parquet_bytes(values)))
                    .await
                    .unwrap();
            }
        });

        let file = ParquetFile::from_url("memory:///core-test-ds/a.parquet", NO_OPTIONS).unwrap();
        assert_eq!(file.path(), "memory:///core-test-ds/a.parquet");
        assert_eq!(num_rows(&file), 2);

        let dataset = ParquetDataset::from_url(
            "memory:///core-test-ds",
            NO_OPTIONS,
            4,
            None,
            None,
            DEFAULT_PREFETCH_FILES,
            DEFAULT_READ_AHEAD_BATCHES,
        )
        .unwrap();
        assert_eq!(dataset.num_files().unwrap(), 2);
        assert_eq!(dataset.path(), "memory:///core-test-ds");
        assert_eq!(
            dataset.relative_files().unwrap(),
            ["a.parquet", "b.parquet"]
        );

        let excluded = ParquetDataset::from_url(
            "memory:///core-test-ds",
            NO_OPTIONS,
            4,
            Some(vec!["a.parquet".to_owned()]),
            None,
            DEFAULT_PREFETCH_FILES,
            DEFAULT_READ_AHEAD_BATCHES,
        )
        .unwrap();
        assert_eq!(excluded.relative_files().unwrap(), ["b.parquet"]);
        assert_eq!(excluded.exclude_files().unwrap(), ["a.parquet"]);
    }

    #[test]
    fn dataset_over_http_is_rejected() {
        let result = ParquetDataset::from_url(
            "https://example.com/dataset/",
            NO_OPTIONS,
            4,
            None,
            None,
            DEFAULT_PREFETCH_FILES,
            DEFAULT_READ_AHEAD_BATCHES,
        );
        assert!(result.is_err());
    }

    /// A dataset of 20 small files on a store that delays every request by 100 ms. Each file takes
    /// one request, its footer request returning all of it: one file after another, 2 s.
    fn read_slow_dataset(max_concurrent_io_ops: usize) -> (usize, std::time::Duration) {
        use object_store::memory::InMemory;
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use std::time::{Duration, Instant};

        let memory = InMemory::new();
        block_on(async {
            for index in 0..20_i64 {
                let key = format!("slow/{index:02}.parquet");
                let data = parquet_bytes(&[index, index]);
                memory
                    .put(&key.into(), PutPayload::from(data))
                    .await
                    .unwrap();
            }
        });
        let store = ThrottledStore::new(
            memory,
            ThrottleConfig {
                wait_get_per_call: Duration::from_millis(100),
                ..ThrottleConfig::default()
            },
        );
        let dataset = ParquetDataset::from_remote(
            Arc::new(store),
            String::from("slow/"),
            max_concurrent_io_ops,
            None,
            None,
            DEFAULT_PREFETCH_FILES,
            DEFAULT_READ_AHEAD_BATCHES,
        )
        .unwrap();
        let start = Instant::now();
        let read = dataset.read_all(&ReadOptions::default()).unwrap();
        let elapsed = start.elapsed();
        let values: Vec<i64> = read
            .batches
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                column.values().to_vec()
            })
            .collect();
        // In the order the files are listed, whatever order they were read in.
        let expected: Vec<i64> = (0..20).flat_map(|index| [index, index]).collect();
        assert_eq!(values, expected);
        (read.batches.len(), elapsed)
    }

    #[test]
    fn remote_dataset_files_are_read_concurrently() {
        let (_, elapsed) = read_slow_dataset(100);
        assert!(
            elapsed < std::time::Duration::from_millis(1000),
            "the read took {elapsed:?}"
        );
    }

    #[test]
    fn remote_dataset_reads_are_bounded_by_max_concurrent_io_ops() {
        // Two files at a time: 10 rounds of one request.
        let (_, elapsed) = read_slow_dataset(2);
        assert!(
            elapsed >= std::time::Duration::from_millis(1000),
            "the read took {elapsed:?}"
        );
    }

    #[test]
    fn remote_dataset_read_reports_a_broken_file() {
        let (store, _) = store_from_url("memory:///", NO_OPTIONS).unwrap();
        block_on(async {
            for index in 0..10_i64 {
                let key = format!("core-test-broken/{index}.parquet");
                let data = if index == 7 {
                    b"not parquet".to_vec()
                } else {
                    parquet_bytes(&[index])
                };
                store
                    .put(&key.into(), PutPayload::from(data))
                    .await
                    .unwrap();
            }
        });
        let dataset = ParquetDataset::from_url(
            "memory:///core-test-broken",
            NO_OPTIONS,
            4,
            None,
            None,
            DEFAULT_PREFETCH_FILES,
            DEFAULT_READ_AHEAD_BATCHES,
        )
        .unwrap();
        assert!(dataset.read_all(&ReadOptions::default()).is_err());
    }
}
