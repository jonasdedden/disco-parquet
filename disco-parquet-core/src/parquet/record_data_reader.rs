use crate::utils::fileutils::{FileReader, key_from_path};
use crate::utils::object_store_reader::ObjectStoreReader;
use crate::utils::read_at::SharedReadAt;
use crate::utils::runtime::{block_on, runtime_handle};
use crate::{
    errors::DiscoParquetError,
    parquet::constants::{DEFAULT_BATCH_SIZE, DEFAULT_READ_AHEAD_BATCHES, MAX_BATCH_SIZE},
    parquet::schemas::coerce_record_batch_to_explicit_schema,
    parquet::{
        parquet_dataset::{DatasetSource, ParquetDataset},
        parquet_file::{FileSource, ParquetFile},
    },
};
use arrow::array::RecordBatch;
use arrow::datatypes::Schema;
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::path::Path as ObjectStorePath;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderBuilder, ArrowReaderMetadata, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder, RowSelection, RowSelectionPolicy,
};
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use parquet::file::reader::ChunkReader;
use parquet::schema::types::SchemaDescriptor;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::mpsc;

/// What the caller asked for when reading record batches.
///
/// Kept separate from the properties of the thing being read (buffer sizes, cached footers,
/// read-ahead depth), which belong to the file or dataset rather than to the request.
///
/// Readers hold this behind an `Arc`: a dataset applies one request across every file it opens, so
/// sharing it means opening a file no longer re-clones the projection and target schema.
#[derive(Default, Clone)]
pub struct ReadOptions {
    /// Restrict reading to these row groups. Indices are relative to the file.
    pub row_group_ids: Option<Vec<usize>>,
    /// Rows per emitted `RecordBatch`.
    pub batch_size: Option<usize>,
    /// Read only these columns. `None` reads all of them.
    pub column_names: Option<Vec<String>>,
    /// Coerce each batch to this schema.
    pub schema: Option<Schema>,
    /// Skip rows before fetching column data. For datasets this applies per file.
    pub row_selection: Option<RowSelection>,
    pub row_selection_policy: Option<RowSelectionPolicy>,
}

/// Coerce `batch` to `target_schema` if set and if schemas differ; otherwise return as-is.
fn coerce_batch(
    batch: RecordBatch,
    target_schema: Option<&Schema>,
) -> Result<RecordBatch, DiscoParquetError> {
    match target_schema {
        Some(schema) => {
            if *schema == *batch.schema() {
                return Ok(batch);
            }
            coerce_record_batch_to_explicit_schema(&batch, schema)
        }
        None => Ok(batch),
    }
}

/// Build a `ProjectionMask` selecting exactly `col_names`.
///
/// Errors on a name the file does not have, rather than quietly returning a projection without it:
/// a typo would otherwise produce batches silently missing a column. This matches what the
/// statistics path already does for the same mistake.
fn column_projection_mask(
    parquet_schema: &SchemaDescriptor,
    arrow_schema: &arrow::datatypes::Schema,
    col_names: &[String],
) -> Result<ProjectionMask, DiscoParquetError> {
    let column_idx: Vec<usize> = col_names
        .iter()
        .map(|name| {
            arrow_schema
                .index_of(name)
                .map_err(|_| DiscoParquetError::ColumnNotFound(name.clone()))
        })
        .collect::<Result<_, _>>()?;
    Ok(ProjectionMask::roots(parquet_schema, column_idx))
}

/// Apply a read request to a reader builder.
///
/// Both `ParquetRecordBatchReaderBuilder` and `ParquetRecordBatchStreamBuilder` are aliases of
/// `ArrowReaderBuilder`, so the synchronous and asynchronous readers share this one implementation
/// rather than each carrying its own copy that has to be kept in step.
fn apply_read_options<T>(
    mut builder: ArrowReaderBuilder<T>,
    options: &ReadOptions,
) -> Result<ArrowReaderBuilder<T>, DiscoParquetError> {
    builder = builder.with_batch_size(options.batch_size.unwrap_or(DEFAULT_BATCH_SIZE));

    if let Some(ids) = &options.row_group_ids {
        builder = builder.with_row_groups(ids.clone());
    }
    if let Some(col_names) = &options.column_names {
        let parquet_schema = builder.parquet_schema().clone();
        let arrow_schema = Arc::clone(builder.schema());
        builder = builder.with_projection(column_projection_mask(
            &parquet_schema,
            &arrow_schema,
            col_names,
        )?);
    }
    if let Some(selection) = &options.row_selection {
        builder = builder.with_row_selection(selection.clone());
    }
    if let Some(policy) = options.row_selection_policy {
        builder = builder.with_row_selection_policy(policy);
    }
    Ok(builder)
}

pub struct DatasetRecordBatchIterator {
    /// Remaining files/keys to read.  For local datasets these are absolute `PathBuf`s;
    /// for remote datasets they are object keys stored as `PathBuf`s.
    parquet_paths: VecDeque<PathBuf>,
    /// Present only for remote datasets; `None` means local.
    store: Option<Arc<dyn ObjectStore>>,
    current_batch_reader: Option<FileRecordBatchIterator>,
    /// Pre-constructed readers for upcoming files (remote only).  Each reader's background
    /// fetch task is started eagerly when the reader is added to this buffer.
    prefetched_readers: VecDeque<FileRecordBatchIterator>,
    /// The read request, shared by every file this iterator opens.
    options: Arc<ReadOptions>,
    /// Number of additional files to open concurrently ahead of the current file.
    prefetch_files: usize,
    /// Number of decoded batches to buffer per open file ahead of the consumer.
    read_ahead_batches: usize,
    /// An error captured during prefetch that `next_reader` will surface on its next call.
    prefetch_error: Option<DiscoParquetError>,
}

impl DatasetRecordBatchIterator {
    fn open_reader(&self, path: &Path) -> Result<FileRecordBatchIterator, DiscoParquetError> {
        match &self.store {
            None => LocalFileRecordBatchReader::try_new(path, None, Arc::clone(&self.options))
                .map(FileRecordBatchIterator::Local),
            Some(store) => Ok(FileRecordBatchIterator::Remote(
                RemoteFileRecordBatchReader::new(
                    store,
                    key_from_path(path)?,
                    None,
                    None,
                    self.read_ahead_batches,
                    Arc::clone(&self.options),
                ),
            )),
        }
    }

    /// Fill `prefetched_readers` up to `prefetch_files` entries by popping from
    /// `parquet_paths` and opening readers eagerly.  Each reader's background fetch task
    /// is started immediately so that data fetching for upcoming files runs concurrently
    /// with consumption of the current file.
    ///
    /// Readers are always appended in the same order as `parquet_paths`, so consuming
    /// `prefetched_readers` front-to-back preserves deterministic file ordering.
    fn fill_prefetch_buffer(&mut self) {
        while self.prefetched_readers.len() < self.prefetch_files {
            match self.parquet_paths.pop_front() {
                None => break,
                Some(path) => match self.open_reader(&path) {
                    Ok(mut reader) => {
                        reader.start();
                        self.prefetched_readers.push_back(reader);
                    }
                    Err(err) => {
                        self.prefetch_error = Some(err);
                        break;
                    }
                },
            }
        }
    }

    /// Pop the next reader — from the prefetch buffer if available, otherwise open fresh.
    fn next_reader(&mut self) -> Option<Result<FileRecordBatchIterator, DiscoParquetError>> {
        if let Some(reader) = self.prefetched_readers.pop_front() {
            // Immediately top up the prefetch buffer with the next path.
            self.fill_prefetch_buffer();
            return Some(Ok(reader));
        }
        if let Some(err) = self.prefetch_error.take() {
            return Some(Err(err));
        }
        let path = self.parquet_paths.pop_front()?;
        Some(self.open_reader(path.as_path()))
    }
}

impl Iterator for DatasetRecordBatchIterator {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(current_reader) = self.current_batch_reader.as_mut()
            && let batch @ Some(_) = current_reader.next()
        {
            return batch;
        }

        while let Some(reader_result) = self.next_reader() {
            match reader_result {
                Ok(mut new_reader) => {
                    if let batch @ Some(_) = new_reader.next() {
                        self.current_batch_reader = Some(new_reader);
                        return batch;
                    }
                    self.current_batch_reader = Some(new_reader);
                }
                Err(err) => return Some(Err(err)),
            }
        }
        None
    }
}

pub struct LocalFileRecordBatchReader {
    reader: ParquetRecordBatchReader,
    options: Arc<ReadOptions>,
}

impl LocalFileRecordBatchReader {
    pub fn try_new(
        path: &std::path::Path,
        cached_metadata: Option<ArrowReaderMetadata>,
        options: Arc<ReadOptions>,
    ) -> Result<Self, DiscoParquetError> {
        let file = FileReader::new(path.to_path_buf())?;
        Self::try_from_chunk_reader(file, cached_metadata, options)
    }

    /// Read a Parquet file from a random-access source, such as a buffer or a caller's stream.
    pub fn try_from_reader(
        reader: SharedReadAt,
        cached_metadata: Option<ArrowReaderMetadata>,
        options: Arc<ReadOptions>,
    ) -> Result<Self, DiscoParquetError> {
        Self::try_from_chunk_reader(reader, cached_metadata, options)
    }

    fn try_from_chunk_reader<T: ChunkReader + 'static>(
        reader: T,
        cached_metadata: Option<ArrowReaderMetadata>,
        options: Arc<ReadOptions>,
    ) -> Result<Self, DiscoParquetError> {
        let builder: ParquetRecordBatchReaderBuilder<T> = match cached_metadata {
            Some(meta) => ParquetRecordBatchReaderBuilder::new_with_metadata(reader, meta),
            None => ParquetRecordBatchReaderBuilder::try_new(reader)?,
        };
        let builder = apply_read_options(builder, &options)?;

        Ok(Self {
            reader: builder.build()?,
            options,
        })
    }
}

impl Iterator for LocalFileRecordBatchReader {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.next().map(|res| {
            res.map_err(DiscoParquetError::from)
                .and_then(|batch| coerce_batch(batch, self.options.schema.as_ref()))
        })
    }
}

/// Bridges an async `ParquetRecordBatchStream` to a sync `Iterator` via a bounded channel.
pub struct RemoteFileRecordBatchReader {
    store: Arc<dyn ObjectStore>,
    path: String,
    content_length: Option<u64>,
    cached_metadata: Option<ArrowReaderMetadata>,
    read_ahead_batches: usize,
    options: Arc<ReadOptions>,
    /// Populated on the first call to `next()`.
    receiver: Option<mpsc::Receiver<Result<RecordBatch, DiscoParquetError>>>,
}

impl RemoteFileRecordBatchReader {
    pub fn new(
        store: &Arc<dyn ObjectStore>,
        path: &str,
        content_length: Option<u64>,
        cached_metadata: Option<ArrowReaderMetadata>,
        read_ahead_batches: usize,
        options: Arc<ReadOptions>,
    ) -> Self {
        Self {
            store: Arc::clone(store),
            path: path.to_owned(),
            content_length,
            cached_metadata,
            read_ahead_batches,
            options,
            receiver: None,
        }
    }

    /// Start the background fetch task if it has not been started yet.
    ///
    /// Idempotent: calling it more than once is a no-op.  Called explicitly on prefetched
    /// readers so that fetching begins while the current file is still being consumed, and
    /// implicitly via `next()` for non-prefetched readers.
    pub fn start(&mut self) {
        if self.receiver.is_none() {
            self.receiver = Some(self.spawn_task());
        }
    }

    /// Spawn the background fetch task and return the receiving end of the channel.
    fn spawn_task(&self) -> mpsc::Receiver<Result<RecordBatch, DiscoParquetError>> {
        // Bounded channel: the producer buffers up to `read_ahead_batches` decoded batches
        // ahead of the consumer.
        let (sender, receiver) = mpsc::channel(self.read_ahead_batches.max(1));

        let store = Arc::clone(&self.store);
        let path = self.path.clone();
        let content_length = self.content_length;
        let cached_metadata = self.cached_metadata.clone();
        let options = Arc::clone(&self.options);

        runtime_handle().spawn(async move {
            let result: Result<(), DiscoParquetError> = async {
                let object_path = ObjectStorePath::from(path.as_str());
                let async_reader = ObjectStoreReader::new(store, object_path, content_length);

                let builder = match cached_metadata {
                    Some(meta) => {
                        ParquetRecordBatchStreamBuilder::new_with_metadata(async_reader, meta)
                    }
                    None => ParquetRecordBatchStreamBuilder::new(async_reader).await?,
                };
                let builder = apply_read_options(builder, &options)?;

                let mut stream = builder.build().map_err(DiscoParquetError::from)?;
                while let Some(result) = stream.next().await {
                    let batch = result
                        .map_err(DiscoParquetError::from)
                        .and_then(|b| coerce_batch(b, options.schema.as_ref()));
                    // If the receiver has been dropped (consumer abandoned iteration),
                    // stop producing.
                    if sender.send(batch).await.is_err() {
                        return Ok(());
                    }
                }
                Ok(())
            }
            .await;

            if let Err(e) = result {
                // Best-effort: if the receiver is gone, the error is silently dropped.
                let _ = sender.send(Err(e)).await;
            }
        });

        receiver
    }
}

impl Iterator for RemoteFileRecordBatchReader {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.start();
        block_on(
            self.receiver
                .as_mut()
                .expect("start() guarantees receiver is Some")
                .recv(),
        )
    }
}

pub enum FileRecordBatchIterator {
    Local(LocalFileRecordBatchReader),
    Remote(RemoteFileRecordBatchReader),
}

impl FileRecordBatchIterator {
    /// Start the background fetch task for remote readers.  No-op for local readers.
    pub fn start(&mut self) {
        if let Self::Remote(r) = self {
            r.start();
        }
    }
}

impl Iterator for FileRecordBatchIterator {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Local(r) => r.next(),
            Self::Remote(r) => r.next(),
        }
    }
}

impl ParquetFile {
    pub fn init_row_batch_iterator(
        &self,
        options: Arc<ReadOptions>,
    ) -> Result<FileRecordBatchIterator, DiscoParquetError> {
        match &self.source {
            FileSource::Local(path) => Ok(FileRecordBatchIterator::Local(
                LocalFileRecordBatchReader::try_new(path, self.cached_metadata.clone(), options)?,
            )),
            FileSource::Reader { reader, .. } => Ok(FileRecordBatchIterator::Local(
                LocalFileRecordBatchReader::try_from_reader(
                    reader.clone(),
                    self.cached_metadata.clone(),
                    options,
                )?,
            )),
            FileSource::Remote {
                store,
                path,
                content_length,
            } => Ok(FileRecordBatchIterator::Remote(
                RemoteFileRecordBatchReader::new(
                    store,
                    path,
                    *content_length,
                    self.cached_metadata.clone(),
                    DEFAULT_READ_AHEAD_BATCHES,
                    options,
                ),
            )),
        }
    }

    /// Read one row group as a non-empty series of batches of at most `batch_size` rows each
    /// (as few as possible when `None`).
    ///
    /// Overrides `row_group_ids` and `batch_size` on the supplied options; the rest of the request
    /// (projection, target schema, row selection) is honoured as given.
    pub fn read_single_row_group(
        &self,
        row_group_id: usize,
        batch_size: Option<usize>,
        mut options: ReadOptions,
    ) -> Result<Vec<RecordBatch>, DiscoParquetError> {
        let path_buf = match &self.source {
            FileSource::Local(p) => p.clone(),
            FileSource::Reader { name: path, .. } | FileSource::Remote { path, .. } => {
                PathBuf::from(path)
            }
        };
        options.row_group_ids = Some(vec![row_group_id]);
        options.batch_size = batch_size.or(Some(MAX_BATCH_SIZE));
        let batches: Vec<RecordBatch> = self
            .init_row_batch_iterator(Arc::new(options))?
            .collect::<Result<Vec<_>, _>>()?;

        if batches.is_empty() {
            return Err(DiscoParquetError::UnexpectedParquetDataState {
                path: path_buf,
                message: String::from("No data found"),
            });
        }

        Ok(batches)
    }
}

impl ParquetDataset {
    pub fn try_init_row_batch_iterator(
        &self,
        options: ReadOptions,
    ) -> Result<DatasetRecordBatchIterator, DiscoParquetError> {
        let (store, prefetch_files, read_ahead_batches) = match &self.source {
            DatasetSource::Local(_) => (None, 0, DEFAULT_READ_AHEAD_BATCHES),
            DatasetSource::Remote(s) => (
                Some(Arc::clone(&s.store)),
                s.prefetch_files,
                s.read_ahead_batches,
            ),
        };
        let mut iter = DatasetRecordBatchIterator {
            parquet_paths: self.traverse()?.iter().cloned().collect(),
            store,
            current_batch_reader: None,
            prefetched_readers: VecDeque::new(),
            options: Arc::new(options),
            prefetch_files,
            read_ahead_batches,
            prefetch_error: None,
        };
        // Eagerly construct readers for the first `prefetch_files` files so that their
        // fetch tasks start as soon as iteration begins, before file 1 is exhausted.
        iter.fill_prefetch_buffer();
        Ok(iter)
    }
}
