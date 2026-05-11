use crate::utils::fileutils::FileReader;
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
    ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelectionPolicy,
};
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::schema::types::SchemaDescriptor;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::mpsc;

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

/// Build a `ProjectionMask` from a list of column names, selecting only those columns.
fn column_projection_mask(
    parquet_schema: &SchemaDescriptor,
    arrow_schema: &arrow::datatypes::Schema,
    col_names: &[String],
) -> ProjectionMask {
    let column_idx: Vec<usize> = arrow_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| col_names.contains(field.name()))
        .map(|(idx, _)| idx)
        .collect();
    ProjectionMask::roots(parquet_schema, column_idx)
}

pub enum RowGroupReadResult {
    Single(RecordBatch),
    Chunks(Vec<RecordBatch>),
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
    row_group_ids: Option<Vec<usize>>,
    batch_size: Option<usize>,
    column_names: Option<Vec<String>>,
    schema: Option<Schema>,
    row_selection: Option<RowSelection>,
    /// Buffer size for local file reads. `None` disables buffering.
    file_buffer_size: Option<usize>,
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
            None => LocalFileRecordBatchReader::try_new(
                path,
                self.row_group_ids.clone(),
                self.batch_size,
                self.column_names.clone(),
                self.schema.clone(),
                self.row_selection.clone(),
                None,
                None,
                self.file_buffer_size,
            )
            .map(FileRecordBatchIterator::Local),
            Some(store) => Ok(FileRecordBatchIterator::Remote(
                RemoteFileRecordBatchReader::new(
                    store,
                    path.to_str()
                        .expect("object-store keys are always valid UTF-8"),
                    None,
                    self.row_group_ids.clone(),
                    self.batch_size,
                    self.column_names.clone(),
                    self.schema.clone(),
                    self.row_selection.clone(),
                    None,
                    None,
                    self.read_ahead_batches,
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
    schema: Option<Schema>,
}

impl LocalFileRecordBatchReader {
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        path: &std::path::Path,
        row_group_ids: Option<Vec<usize>>,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<Schema>,
        row_selection: Option<RowSelection>,
        cached_metadata: Option<ArrowReaderMetadata>,
        row_selection_policy: Option<RowSelectionPolicy>,
        file_buffer_size: Option<usize>,
    ) -> Result<Self, DiscoParquetError> {
        let file = FileReader::new(path.to_path_buf(), file_buffer_size)?;

        let mut builder: ParquetRecordBatchReaderBuilder<FileReader> = match cached_metadata {
            Some(meta) => ParquetRecordBatchReaderBuilder::new_with_metadata(file, meta),
            None => ParquetRecordBatchReaderBuilder::try_new(file)?,
        };

        builder = builder.with_batch_size(batch_size.unwrap_or(DEFAULT_BATCH_SIZE));

        if let Some(ids) = row_group_ids {
            builder = builder.with_row_groups(ids);
        }
        if let Some(col_names) = column_names {
            let parquet_schema = builder.parquet_schema().clone();
            let arrow_schema = Arc::clone(builder.schema());
            builder = builder.with_projection(column_projection_mask(
                &parquet_schema,
                &arrow_schema,
                &col_names,
            ));
        }
        if let Some(selection) = row_selection {
            builder = builder.with_row_selection(selection);
        }
        if let Some(policy) = row_selection_policy {
            builder = builder.with_row_selection_policy(policy);
        }

        Ok(Self {
            reader: builder.build()?,
            schema,
        })
    }
}

impl Iterator for LocalFileRecordBatchReader {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.next().map(|res| {
            res.map_err(DiscoParquetError::from)
                .and_then(|batch| coerce_batch(batch, self.schema.as_ref()))
        })
    }
}

/// Bridges an async `ParquetRecordBatchStream` to a sync `Iterator` via a bounded channel.
pub struct RemoteFileRecordBatchReader {
    store: Arc<dyn ObjectStore>,
    path: String,
    content_length: Option<u64>,
    row_group_ids: Option<Vec<usize>>,
    batch_size: Option<usize>,
    column_names: Option<Vec<String>>,
    schema: Option<Schema>,
    row_selection: Option<RowSelection>,
    cached_metadata: Option<ArrowReaderMetadata>,
    row_selection_policy: Option<RowSelectionPolicy>,
    read_ahead_batches: usize,
    /// Populated on the first call to `next()`.
    receiver: Option<mpsc::Receiver<Result<RecordBatch, DiscoParquetError>>>,
}

impl RemoteFileRecordBatchReader {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: &Arc<dyn ObjectStore>,
        path: &str,
        content_length: Option<u64>,
        row_group_ids: Option<Vec<usize>>,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<Schema>,
        row_selection: Option<RowSelection>,
        cached_metadata: Option<ArrowReaderMetadata>,
        row_selection_policy: Option<RowSelectionPolicy>,
        read_ahead_batches: usize,
    ) -> Self {
        Self {
            store: Arc::clone(store),
            path: path.to_owned(),
            content_length,
            row_group_ids,
            batch_size,
            column_names,
            schema,
            row_selection,
            cached_metadata,
            row_selection_policy,
            read_ahead_batches,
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
        let row_group_ids = self.row_group_ids.clone();
        let batch_size = self.batch_size;
        let column_names = self.column_names.clone();
        let schema = self.schema.clone();
        let row_selection = self.row_selection.clone();
        let cached_metadata = self.cached_metadata.clone();
        let row_selection_policy = self.row_selection_policy;

        runtime_handle().spawn(async move {
            let result: Result<(), DiscoParquetError> = async {
                let object_path = ObjectStorePath::from(path.as_str());
                let mut async_reader = ParquetObjectReader::new(store, object_path);
                if let Some(len) = content_length {
                    async_reader = async_reader.with_file_size(len);
                }

                let mut builder = match cached_metadata {
                    Some(meta) => {
                        ParquetRecordBatchStreamBuilder::new_with_metadata(async_reader, meta)
                    }
                    None => ParquetRecordBatchStreamBuilder::new(async_reader).await?,
                };

                builder = builder.with_batch_size(batch_size.unwrap_or(DEFAULT_BATCH_SIZE));

                if let Some(ids) = row_group_ids {
                    builder = builder.with_row_groups(ids);
                }
                if let Some(col_names) = column_names {
                    let parquet_schema = builder.parquet_schema().clone();
                    let arrow_schema = Arc::clone(builder.schema());
                    builder = builder.with_projection(column_projection_mask(
                        &parquet_schema,
                        &arrow_schema,
                        &col_names,
                    ));
                }
                if let Some(selection) = row_selection {
                    builder = builder.with_row_selection(selection);
                }
                if let Some(policy) = row_selection_policy {
                    builder = builder.with_row_selection_policy(policy);
                }

                let mut stream = builder.build().map_err(DiscoParquetError::from)?;
                while let Some(result) = stream.next().await {
                    let batch = result
                        .map_err(DiscoParquetError::from)
                        .and_then(|b| coerce_batch(b, schema.as_ref()));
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
    #[allow(clippy::too_many_arguments)]
    pub fn init_row_batch_iterator(
        &self,
        row_group_ids: Option<Vec<usize>>,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<Schema>,
        row_selection: Option<RowSelection>,
        row_selection_policy: Option<RowSelectionPolicy>,
    ) -> Result<FileRecordBatchIterator, DiscoParquetError> {
        match &self.source {
            FileSource::Local(path) => Ok(FileRecordBatchIterator::Local(
                LocalFileRecordBatchReader::try_new(
                    path,
                    row_group_ids,
                    batch_size,
                    column_names,
                    schema,
                    row_selection,
                    self.cached_metadata.clone(),
                    row_selection_policy,
                    self.file_buffer_size,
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
                    row_group_ids,
                    batch_size,
                    column_names,
                    schema,
                    row_selection,
                    self.cached_metadata.clone(),
                    row_selection_policy,
                    DEFAULT_READ_AHEAD_BATCHES,
                ),
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn read_single_row_group(
        &self,
        row_group_id: usize,
        column_names: Option<Vec<String>>,
        schema: Option<Schema>,
        table_internal_batch_size: Option<usize>,
        row_selection: Option<RowSelection>,
        row_selection_policy: Option<RowSelectionPolicy>,
    ) -> Result<RowGroupReadResult, DiscoParquetError> {
        let path_buf = match &self.source {
            FileSource::Local(p) => p.clone(),
            FileSource::Remote { path, .. } => PathBuf::from(path),
        };
        let batches: Vec<RecordBatch> = self
            .init_row_batch_iterator(
                Some(vec![row_group_id]),
                table_internal_batch_size.or(Some(MAX_BATCH_SIZE)),
                column_names,
                schema,
                row_selection,
                row_selection_policy,
            )?
            .collect::<Result<Vec<_>, _>>()?;

        if batches.is_empty() {
            return Err(DiscoParquetError::UnexpectedParquetDataState {
                path: path_buf,
                message: String::from("No data found"),
            });
        }

        match table_internal_batch_size {
            None => {
                if batches.len() != 1 {
                    return Err(DiscoParquetError::UnexpectedParquetDataState {
                        path: path_buf,
                        message: format!(
                            "Expected single batch but found {} batches",
                            batches.len()
                        ),
                    });
                }
                Ok(RowGroupReadResult::Single(
                    batches.into_iter().next().unwrap(),
                ))
            }
            Some(_) => Ok(RowGroupReadResult::Chunks(batches)),
        }
    }
}

impl ParquetDataset {
    pub fn try_init_row_batch_iterator(
        &mut self,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<Schema>,
        row_selection: Option<RowSelection>,
    ) -> Result<DatasetRecordBatchIterator, DiscoParquetError> {
        let (store, file_buffer_size, prefetch_files, read_ahead_batches) = match &self.source {
            DatasetSource::Local(s) => (None, s.file_buffer_size, 0, DEFAULT_READ_AHEAD_BATCHES),
            DatasetSource::Remote(s) => (
                Some(Arc::clone(&s.store)),
                None,
                s.prefetch_files,
                s.read_ahead_batches,
            ),
        };
        let mut iter = DatasetRecordBatchIterator {
            parquet_paths: self.traverse()?.into(),
            store,
            current_batch_reader: None,
            prefetched_readers: VecDeque::new(),
            row_group_ids: None,
            batch_size,
            column_names,
            schema,
            row_selection,
            file_buffer_size,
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
