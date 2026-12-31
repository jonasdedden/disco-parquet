use crate::errors::DiscoParquetError;
use crate::parquet::push_reader::{
    COPIED_PER_NANOSECOND, FAST_CALL_GAP, MAX_COALESCE_GAP, MIN_READ, READ_AHEAD_BYTES, ReadSizes,
    Tail, read_remote_footer,
};
use crate::parquet::table_reader::{MAX_LOCAL_DECODES, local_decodes};
use crate::storage::{RemoteFile, store_from_url};
use crate::utils::fileutils::FileReader;
use crate::utils::metadata::{FOOTER_PREFETCH, read_footer};
use crate::utils::read_at::SharedReadAt;
use crate::utils::retry::retry;
use crate::utils::runtime::block_on;
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::file::metadata::PageIndexPolicy;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OnceCell;

/// Where a `ParquetFile` reads from.
///
/// - `Local`: a local file, read with arrow-rs's synchronous reader through one descriptor.
/// - `Remote`: object-store-backed storage (S3, GCS, Azure, HTTP, ...), with row-group read-ahead.
/// - `Reader`: any other random-access source, such as a buffer in memory or a seekable stream
///   supplied by the caller, read on demand with the push decoder.
#[derive(Clone, Debug)]
pub enum FileSource {
    Local(PathBuf),
    Reader {
        reader: SharedReadAt,
        /// What to show in place of a path, e.g. `"<bytes>"`.
        name: String,
    },
    Remote(RemoteFile),
}

/// Keep the parsed metadata and any useful bytes that arrived with it together. In particular
/// clearing the cache must not leave the previous version of a small file behind.
#[derive(Clone, Debug)]
pub(crate) struct FileFooter {
    pub metadata: ArrowReaderMetadata,
    pub tail: Option<Tail>,
    /// How long a call to a caller's source took, zero for any other.
    pub call: Duration,
}

impl FileFooter {
    /// What to read `reader`'s data from: the tail read with the footer if it holds the whole file.
    pub(crate) fn source(&self, reader: &SharedReadAt) -> SharedReadAt {
        self.tail
            .as_ref()
            .map_or_else(|| Arc::clone(reader), |tail| Arc::new(tail.data.clone()))
    }

    /// How much to read from a caller's source at once: more if its calls are slow, up to `budget`.
    pub(crate) fn read_sizes(&self, budget: u64) -> ReadSizes {
        let copied = self.call.as_nanos() as u64 * COPIED_PER_NANOSECOND;
        let largest = copied.min(budget).max(MIN_READ);
        ReadSizes {
            first: largest,
            largest,
            gap: if copied > MIN_READ {
                MAX_COALESCE_GAP
            } else {
                FAST_CALL_GAP
            },
        }
    }

    async fn remote(
        RemoteFile { store, path }: &RemoteFile,
        options: ArrowReaderOptions,
    ) -> Result<Self, DiscoParquetError> {
        let (raw, tail) = retry(|| read_remote_footer(store, path, &options)).await?;
        Ok(Self {
            metadata: ArrowReaderMetadata::try_new(Arc::new(raw), options)?,
            // A second fetch means the whole buffer is metadata, not column data.
            tail: (tail.data.len() as u64 <= FOOTER_PREFETCH).then_some(tail),
            call: Duration::ZERO,
        })
    }
}

/// How much a read does and holds at once. The defaults favour speed.
#[derive(Clone, Copy, Debug)]
pub struct ReadLimits {
    /// Row groups `read_all` reads and decodes at once, and footers read at once. `None`: up to
    /// [`crate::parquet::table_reader::MAX_LOCAL_DECODES`] for local data,
    /// [`crate::parquet::push_reader::READ_AHEAD_ROW_GROUPS`] for a remote file and
    /// [`crate::parquet::constants::DEFAULT_MAX_CONCURRENT_IO_OPS`] for a remote dataset.
    pub max_concurrent_io_ops: Option<usize>,
    /// Decoded batches iteration buffers ahead of the caller, for every file open. `None`: 1, and
    /// 2 for a single remote file.
    /// 0 decodes a local file on the caller's thread.
    pub read_ahead_batches: Option<usize>,
    /// Bytes of upcoming row groups fetched ahead of decoding from remote files, shared by the
    /// files open at once, in addition to the row group each is decoding. Also the most to read at
    /// once from a caller's source with slow calls, unless a row group is larger.
    pub read_ahead_bytes: u64,
}

impl ReadLimits {
    /// How many threads decode a file at once.
    pub(crate) fn decoders(&self) -> usize {
        local_decodes(self.max_concurrent_io_ops.unwrap_or(MAX_LOCAL_DECODES))
    }
}

impl Default for ReadLimits {
    fn default() -> Self {
        Self {
            max_concurrent_io_ops: None,
            read_ahead_batches: None,
            read_ahead_bytes: READ_AHEAD_BYTES,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ParquetFile {
    pub source: FileSource,
    pub limits: ReadLimits,
    /// Shared with clones, such as the ones iterators read the footer through on a worker.
    pub(crate) footer: Arc<OnceCell<FileFooter>>,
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
        Ok(Self::from_source(FileSource::Local(source)))
    }

    /// The file at `source`, without looking whether there is one.
    pub(crate) fn from_source(source: FileSource) -> Self {
        Self {
            source,
            limits: ReadLimits::default(),
            footer: Arc::default(),
            url: None,
        }
    }

    /// Open a remote Parquet file via an object store.
    pub fn from_remote(remote: RemoteFile) -> Self {
        Self::from_source(FileSource::Remote(remote))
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
        let mut file = Self::from_remote(RemoteFile { store, path });
        file.url = Some(url.to_owned());
        Ok(file)
    }

    /// Open a Parquet file held completely in memory. `name` stands in for the path wherever one
    /// is shown, e.g. `"<bytes>"`.
    pub fn from_bytes(data: impl Into<Bytes>, name: impl Into<String>) -> Self {
        Self::from_reader(Arc::new(data.into()), name)
    }

    /// Open a Parquet file from any random-access source, read on demand. `name` stands in for
    /// the path wherever one is shown, e.g. `"<file-like>"`.
    pub fn from_reader(reader: SharedReadAt, name: impl Into<String>) -> Self {
        Self::from_source(FileSource::Reader {
            reader,
            name: name.into(),
        })
    }

    /// Return the file location as a string.
    /// For local files this is the filesystem path; for remote files it is the URL they were
    /// opened from, or else the object store key;
    /// for any other source it is the name given to [`Self::from_reader`] or [`Self::from_bytes`].
    pub fn path(&self) -> String {
        match &self.source {
            FileSource::Local(path) => path.to_string_lossy().into_owned(),
            FileSource::Reader { name, .. } => name.clone(),
            FileSource::Remote(remote) => {
                (self.url.clone()).unwrap_or_else(|| remote.path.to_string())
            }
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

        self.footer = Arc::new(OnceCell::new_with(Some(self.load_footer(reader_options)?)));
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
        match (self.footer.get(), &self.source) {
            (Some(footer), _) => Ok(footer),
            (None, FileSource::Remote(_)) => block_on(self.fetch_footer()),
            (None, _) => Ok(self.keep_footer(self.load_footer(ArrowReaderOptions::default())?)),
        }
    }

    /// [`Self::file_footer`] without blocking a remote file's caller: whoever asks first reads it.
    pub(crate) async fn fetch_footer(&self) -> Result<&FileFooter, DiscoParquetError> {
        let FileSource::Remote(remote) = &self.source else {
            return self.file_footer();
        };
        self.footer
            .get_or_try_init(|| FileFooter::remote(remote, ArrowReaderOptions::default()))
            .await
    }

    /// Cache `footer`, unless another thread was faster.
    pub(crate) fn keep_footer(&self, footer: FileFooter) -> &FileFooter {
        let _ = self.footer.set(footer);
        self.footer.get().expect("just set, or set before")
    }

    fn load_footer(&self, options: ArrowReaderOptions) -> Result<FileFooter, DiscoParquetError> {
        match &self.source {
            FileSource::Local(path) => Ok(FileFooter {
                metadata: ArrowReaderMetadata::load(&FileReader::new(path.clone())?, options)?,
                tail: None,
                call: Duration::ZERO,
            }),
            FileSource::Reader { reader, .. } => {
                let (raw, data, call) = read_footer(reader, &options)?;
                Ok(FileFooter {
                    metadata: ArrowReaderMetadata::try_new(Arc::new(raw), options)?,
                    tail: data.map(|data| Tail { start: 0, data }),
                    call,
                })
            }
            FileSource::Remote(remote) => block_on(FileFooter::remote(remote, options)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ParquetFile;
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

        let dataset =
            ParquetDataset::from_url("memory:///core-test-ds", NO_OPTIONS, None, None).unwrap();
        assert_eq!(dataset.num_files().unwrap(), 2);
        assert_eq!(dataset.path(), "memory:///core-test-ds");
        assert_eq!(
            dataset.relative_files().unwrap(),
            ["a.parquet", "b.parquet"]
        );

        let excluded = ParquetDataset::from_url(
            "memory:///core-test-ds",
            NO_OPTIONS,
            Some(vec!["a.parquet".to_owned()]),
            None,
        )
        .unwrap();
        assert_eq!(excluded.relative_files().unwrap(), ["b.parquet"]);
        assert_eq!(excluded.exclude_files().unwrap(), ["a.parquet"]);
    }

    #[test]
    fn dataset_over_http_is_rejected() {
        let result =
            ParquetDataset::from_url("https://example.com/dataset/", NO_OPTIONS, None, None);
        assert!(result.is_err());
    }

    /// A dataset of 20 small files on a store that delays every request by 100 ms. Each file takes
    /// one request, its footer request returning all of it: one file after another, 2 s.
    fn read_slow_dataset(max_concurrent_io_ops: usize) -> std::time::Duration {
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
        let mut dataset =
            ParquetDataset::from_remote(Arc::new(store), String::from("slow/"), None, None);
        dataset.limits.max_concurrent_io_ops = Some(max_concurrent_io_ops);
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
        elapsed
    }

    #[test]
    fn remote_dataset_files_are_read_concurrently_up_to_max_concurrent_io_ops() {
        let one_second = std::time::Duration::from_millis(1000);
        let elapsed = read_slow_dataset(100);
        assert!(elapsed < one_second, "the read took {elapsed:?}");
        // Two files at a time: 10 rounds of one request.
        let elapsed = read_slow_dataset(2);
        assert!(elapsed >= one_second, "the read took {elapsed:?}");
    }
}
