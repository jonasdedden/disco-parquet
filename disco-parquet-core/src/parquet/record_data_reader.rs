use crate::parquet::push_reader::{PushReader, READ_AHEAD_BYTES, ReadAhead};
use crate::utils::fileutils::{FileReader, key_from_path};
use crate::utils::metadata::read_footer_with_file;
use crate::utils::read_at::SharedReadAt;
use crate::utils::runtime::{block_on, num_runtime_workers, runtime_handle};
use crate::{
    errors::DiscoParquetError,
    parquet::constants::{DEFAULT_BATCH_SIZE, DEFAULT_READ_AHEAD_BATCHES},
    parquet::schemas::coerce_record_batch_to_explicit_schema,
    parquet::{
        parquet_dataset::{DatasetSource, ParquetDataset},
        parquet_file::{FileFooter, FileSource, ParquetFile},
    },
};
use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::{Schema, SchemaRef};
use futures::{StreamExt, stream};
use object_store::ObjectStore;
use object_store::path::Path as ObjectStorePath;
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderBuilder, ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder, RowSelection, RowSelectionPolicy,
};
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;
use tokio_util::task::AbortOnDropHandle;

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

/// Resolve `col_names` to root indices for both the decoder and the stream schema.
///
/// Errors on a name the file does not have, rather than quietly returning a projection without it:
/// a typo would otherwise produce batches silently missing a column. This matches what the
/// statistics path already does for the same mistake.
fn column_indices(
    arrow_schema: &Schema,
    col_names: &[String],
) -> Result<Vec<usize>, DiscoParquetError> {
    col_names
        .iter()
        .map(|name| {
            arrow_schema
                .index_of(name)
                .map_err(|_| DiscoParquetError::ColumnNotFound(name.clone()))
        })
        .collect()
}

/// Apply a read request to a reader builder.
///
/// The synchronous reader and the push decoder share this builder.
fn apply_read_options<T>(
    mut builder: ArrowReaderBuilder<T>,
    options: &ReadOptions,
    default_batch_size: usize,
) -> Result<ArrowReaderBuilder<T>, DiscoParquetError> {
    builder = builder.with_batch_size(options.batch_size.unwrap_or(default_batch_size));

    // arrow-rs indexes the footer with these unchecked, so an out-of-range id would panic.
    let num_row_groups = builder.metadata().num_row_groups();
    if let Some(bad) = options
        .row_group_ids
        .iter()
        .flatten()
        .find(|&&id| id >= num_row_groups)
    {
        return Err(DiscoParquetError::InvalidParameters(format!(
            "row group {bad} does not exist, the file has {num_row_groups} row group(s)"
        )));
    }

    if let Some(ids) = &options.row_group_ids {
        builder = builder.with_row_groups(ids.clone());
    }
    if let Some(col_names) = &options.column_names {
        let mask = ProjectionMask::roots(
            builder.parquet_schema(),
            column_indices(builder.schema(), col_names)?,
        );
        builder = builder.with_projection(mask);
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
    parquet_paths: Arc<Vec<PathBuf>>,
    next_path: usize,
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
    /// The schema of the emitted batches, once [`Self::schema`] has worked it out.
    schema: Option<SchemaRef>,
}

impl DatasetRecordBatchIterator {
    fn open_reader(&self, path: &Path) -> Result<FileRecordBatchIterator, DiscoParquetError> {
        match &self.store {
            None => LocalFileRecordBatchReader::try_new(path, None, Arc::clone(&self.options))
                .map(FileRecordBatchIterator::Local),
            Some(store) => Ok(FileRecordBatchIterator::Remote(
                RemoteFileRecordBatchReader::with_footer(
                    store,
                    key_from_path(path)?,
                    None,
                    Arc::default(),
                    self.read_ahead_batches,
                    Arc::clone(&self.options),
                    read_ahead_budget(
                        self.prefetch_files
                            .saturating_add(1)
                            .min(self.parquet_paths.len()),
                    ),
                ),
            )),
        }
    }

    /// Fill `prefetched_readers` up to `prefetch_files` entries by advancing through
    /// `parquet_paths` and opening readers eagerly.  Each reader's background fetch task
    /// is started immediately so that data fetching for upcoming files runs concurrently
    /// with consumption of the current file.
    ///
    /// Readers are always appended in the same order as `parquet_paths`, so consuming
    /// `prefetched_readers` front-to-back preserves deterministic file ordering.
    fn fill_prefetch_buffer(&mut self) {
        while self.prefetched_readers.len() < self.prefetch_files && self.prefetch_error.is_none() {
            let Some(path) = self.parquet_paths.get(self.next_path) else {
                break;
            };
            self.next_path += 1;
            match self.open_reader(path) {
                Ok(mut reader) => {
                    reader.start();
                    self.prefetched_readers.push_back(reader);
                }
                Err(err) => self.prefetch_error = Some(err),
            }
        }
    }

    /// The schema of the batches this iterator yields, known before the first batch is pulled.
    ///
    /// The target schema of the read request if there is one, otherwise the (projected) schema of
    /// the first file still to be read: batches are not unified across files, so that is the
    /// schema they all have in a dataset whose files agree. A dataset without files yields an empty
    /// schema.
    ///
    /// Opens the first file if no file is open yet, but consumes nothing: an error opening it is
    /// returned here and raised again by the iteration, rather than the file being skipped.
    pub fn schema(&mut self) -> Result<SchemaRef, DiscoParquetError> {
        if let Some(schema) = &self.schema {
            return Ok(Arc::clone(schema));
        }
        let schema = if let Some(target) = &self.options.schema {
            Arc::new(target.clone())
        } else if let Some(reader) = self.current_batch_reader.as_mut() {
            reader.schema()?
        } else if let Some(reader) = self.prefetched_readers.front_mut() {
            reader.schema()?
        } else if let Some(err) = self.prefetch_error.take() {
            return Err(err);
        } else if let Some(path) = self.parquet_paths.get(self.next_path) {
            let mut reader = self.open_reader(path)?;
            self.next_path += 1;
            let schema = reader.schema();
            self.current_batch_reader = Some(reader);
            schema?
        } else {
            Arc::new(Schema::empty())
        };
        self.schema = Some(Arc::clone(&schema));
        Ok(schema)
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
        let path = self.parquet_paths.get(self.next_path)?;
        self.next_path += 1;
        Some(self.open_reader(path))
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
    reader: LocalReader,
    options: Arc<ReadOptions>,
}

/// How a [`LocalFileRecordBatchReader`] gets at the data.
enum LocalReader {
    /// A local file, read page by page: small reads are cheap there.
    File(ParquetRecordBatchReader),
    /// A buffer or a caller's file object, read with few large reads, see [`PushReader`].
    Push {
        reader: PushReader,
        schema: SchemaRef,
    },
}

impl LocalFileRecordBatchReader {
    pub fn try_new(
        path: &std::path::Path,
        cached_metadata: Option<ArrowReaderMetadata>,
        options: Arc<ReadOptions>,
    ) -> Result<Self, DiscoParquetError> {
        let file = FileReader::new(path.to_path_buf())?;
        let builder: ParquetRecordBatchReaderBuilder<FileReader> = match cached_metadata {
            Some(meta) => ParquetRecordBatchReaderBuilder::new_with_metadata(file, meta),
            None => ParquetRecordBatchReaderBuilder::try_new(file)?,
        };
        let builder = apply_read_options(builder, &options, DEFAULT_BATCH_SIZE)?;
        Ok(Self {
            reader: LocalReader::File(builder.build()?),
            options,
        })
    }

    /// Read a Parquet file from a random-access source, such as a buffer or a caller's stream.
    pub fn try_from_reader(
        reader: SharedReadAt,
        cached_metadata: Option<ArrowReaderMetadata>,
        options: Arc<ReadOptions>,
    ) -> Result<Self, DiscoParquetError> {
        let (reader, metadata) = if let Some(meta) = cached_metadata {
            (reader, meta)
        } else {
            let (raw, file) = read_footer_with_file(&reader)?;
            let metadata =
                ArrowReaderMetadata::try_new(Arc::new(raw), ArrowReaderOptions::default())?;
            (file.map_or(reader, SharedReadAt::from), metadata)
        };
        let schema = projected_schema(&metadata, &options)?;
        let builder = apply_read_options(
            ParquetPushDecoderBuilder::new_with_metadata(metadata),
            &options,
            DEFAULT_BATCH_SIZE,
        )?;
        Ok(Self {
            reader: LocalReader::Push {
                reader: PushReader::new(builder.build()?, reader),
                schema,
            },
            options,
        })
    }
}

impl LocalFileRecordBatchReader {
    /// The schema of the batches this reader yields: the target schema of the read request if
    /// there is one, otherwise the projected schema of the file.
    pub fn schema(&self) -> SchemaRef {
        match (&self.options.schema, &self.reader) {
            (Some(target), _) => Arc::new(target.clone()),
            (None, LocalReader::File(reader)) => reader.schema(),
            (None, LocalReader::Push { schema, .. }) => Arc::clone(schema),
        }
    }
}

impl Iterator for LocalFileRecordBatchReader {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = match &mut self.reader {
            LocalReader::File(reader) => reader.next()?.map_err(DiscoParquetError::from),
            LocalReader::Push { reader, .. } => reader.next()?,
        };
        Some(batch.and_then(|batch| coerce_batch(batch, self.options.schema.as_ref())))
    }
}

/// What the background task of a [`RemoteFileRecordBatchReader`] sends to the consumer.
enum RemoteMessage {
    /// The projected schema of the stream; always the first message of a task that got as far as
    /// building the stream.
    Schema(SchemaRef),
    Batch(Result<RecordBatch, DiscoParquetError>),
}

/// Bridges the remote push decoder to a sync `Iterator` via a bounded channel.
pub struct RemoteFileRecordBatchReader {
    store: Arc<dyn ObjectStore>,
    path: String,
    content_length: Option<u64>,
    footer: Arc<OnceLock<FileFooter>>,
    read_ahead_batches: usize,
    budget: u64,
    options: Arc<ReadOptions>,
    /// Populated on the first call to `next()`.
    receiver: Option<(mpsc::Receiver<RemoteMessage>, AbortOnDropHandle<()>)>,
    /// The projected schema, once the background task has reported it.
    schema: Option<SchemaRef>,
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
        let footer = cached_metadata.map_or_else(OnceLock::new, |metadata| {
            OnceLock::from(FileFooter {
                metadata,
                tail: None,
            })
        });
        Self::with_footer(
            store,
            path,
            content_length,
            Arc::new(footer),
            read_ahead_batches,
            options,
            READ_AHEAD_BYTES,
        )
    }

    fn with_footer(
        store: &Arc<dyn ObjectStore>,
        path: &str,
        content_length: Option<u64>,
        footer: Arc<OnceLock<FileFooter>>,
        read_ahead_batches: usize,
        options: Arc<ReadOptions>,
        budget: u64,
    ) -> Self {
        Self {
            store: Arc::clone(store),
            path: path.to_owned(),
            content_length,
            footer,
            read_ahead_batches,
            budget,
            options,
            receiver: None,
            schema: None,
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
    fn spawn_task(&self) -> (mpsc::Receiver<RemoteMessage>, AbortOnDropHandle<()>) {
        let (sender, receiver) = mpsc::channel(self.read_ahead_batches.max(1));

        let store = Arc::clone(&self.store);
        let path = self.path.clone();
        let content_length = self.content_length;
        let footer = Arc::clone(&self.footer);
        let budget = self.budget;
        let options = Arc::clone(&self.options);

        let task = runtime_handle().spawn(async move {
            let result: Result<(), DiscoParquetError> = async {
                let object_path = ObjectStorePath::from(path.as_str());
                let footer = if let Some(known) = footer.get() {
                    known
                } else {
                    let loaded = FileFooter::remote(
                        &store,
                        &object_path,
                        content_length,
                        ArrowReaderOptions::default(),
                    )
                    .await?;
                    footer.get_or_init(|| loaded)
                };
                let schema = projected_schema(&footer.metadata, &options)?;
                // Fetching starts here, while the consumer is still being told the schema.
                let mut decoder = RemoteDecoder::new(
                    store,
                    object_path,
                    footer,
                    &options,
                    DEFAULT_BATCH_SIZE,
                    budget,
                )?;
                if sender.send(RemoteMessage::Schema(schema)).await.is_err() {
                    return Ok(());
                }
                // Reserve before decoding: a blocked send would hold another entire batch.
                while let Ok(permit) = sender.reserve().await {
                    let Some(batch) = decoder.next_batch().await? else {
                        break;
                    };
                    permit.send(RemoteMessage::Batch(Ok(batch)));
                }
                Ok(())
            }
            .await;

            if let Err(e) = result {
                // Best-effort: if the receiver is gone, the error is silently dropped.
                let _ = sender.send(RemoteMessage::Batch(Err(e))).await;
            }
        });

        (receiver, AbortOnDropHandle::new(task))
    }
}

/// Decodes a remote file with a push decoder, fetching ahead with [`ReadAhead`].
struct RemoteDecoder<'a> {
    decoder: ParquetPushDecoder,
    read_ahead: ReadAhead,
    options: &'a ReadOptions,
}

impl<'a> RemoteDecoder<'a> {
    /// Set up the decoder and start fetching.
    fn new(
        store: Arc<dyn ObjectStore>,
        path: ObjectStorePath,
        footer: &FileFooter,
        options: &'a ReadOptions,
        default_batch_size: usize,
        budget: u64,
    ) -> Result<Self, DiscoParquetError> {
        let decoder = apply_read_options(
            ParquetPushDecoderBuilder::new_with_metadata(footer.metadata.clone()),
            options,
            default_batch_size,
        )?
        .build()?;
        let read_ahead = ReadAhead::with_budget(store, path, &decoder, footer.tail.clone(), budget);
        Ok(Self {
            decoder,
            read_ahead,
            options,
        })
    }

    /// The next batch, coerced to the requested schema, or `None` at the end.
    async fn next_batch(&mut self) -> Result<Option<RecordBatch>, DiscoParquetError> {
        loop {
            match self.decoder.try_decode()? {
                DecodeResult::Data(batch) => {
                    return coerce_batch(batch, self.options.schema.as_ref()).map(Some);
                }
                DecodeResult::Finished => return Ok(None),
                DecodeResult::NeedsData(ranges) => {
                    let data = self.read_ahead.get(&ranges).await?;
                    self.decoder.push_ranges(ranges, data)?;
                }
            }
        }
    }
}

/// Divide speculative reads among open files instead of multiplying 64 MiB by up to 100.
/// Every active decoder can still fetch the row group it needs to make progress.
fn read_ahead_budget(files: usize) -> u64 {
    READ_AHEAD_BYTES / files.max(1) as u64
}

/// Read all of a remote file that `options` asks for, as [`ParquetFile::read_all`] does.
async fn read_remote_file(
    store: Arc<dyn ObjectStore>,
    path: ObjectStorePath,
    footer: &FileFooter,
    options: &ReadOptions,
    budget: u64,
) -> Result<ReadBatches, DiscoParquetError> {
    let size = table_batch_size(&footer.metadata, options.row_group_ids.as_deref());
    let mut decoder = RemoteDecoder::new(store, path, footer, options, size, budget)?;
    let mut batches = Vec::new();
    while let Some(batch) = decoder.next_batch().await? {
        batches.push(batch);
    }
    ReadBatches::from_batches(batches, &footer.metadata, options)
}

impl RemoteFileRecordBatchReader {
    /// Receive the next message of the background task, starting it if necessary.
    fn recv(&mut self) -> Option<RemoteMessage> {
        self.start();
        block_on(
            self.receiver
                .as_mut()
                .expect("start() guarantees receiver is Some")
                .0
                .recv(),
        )
    }

    /// The schema of the batches this reader yields: the target schema of the read request if
    /// there is one, otherwise the projected schema of the file.
    ///
    /// Without a target schema this waits for the background task to read the footer. If that
    /// fails, the error is returned and the task is reset, so that iterating afterwards runs into
    /// (and raises) the same error instead of yielding nothing.
    pub fn schema(&mut self) -> Result<SchemaRef, DiscoParquetError> {
        if let Some(target) = &self.options.schema {
            return Ok(Arc::new(target.clone()));
        }
        if let Some(schema) = &self.schema {
            return Ok(Arc::clone(schema));
        }
        match self.recv() {
            Some(RemoteMessage::Schema(schema)) => {
                self.schema = Some(Arc::clone(&schema));
                Ok(schema)
            }
            // Before the schema, the task only ever sends the error that kept it from building
            // the stream.
            Some(RemoteMessage::Batch(result)) => {
                self.receiver = None;
                Err(result.err().unwrap_or_else(|| self.task_ended_early()))
            }
            None => {
                self.receiver = None;
                Err(self.task_ended_early())
            }
        }
    }

    fn task_ended_early(&self) -> DiscoParquetError {
        DiscoParquetError::UnexpectedParquetDataState {
            path: PathBuf::from(&self.path),
            message: String::from("the reader task ended before reporting the schema"),
        }
    }
}

impl Iterator for RemoteFileRecordBatchReader {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.recv()? {
                RemoteMessage::Schema(schema) => self.schema = Some(schema),
                RemoteMessage::Batch(batch) => return Some(batch),
            }
        }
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

    /// The schema of the batches this iterator yields, known before the first batch is pulled:
    /// the target schema of the read request if there is one, otherwise the projected schema of
    /// the file. For a remote file without a target schema this waits for the footer.
    pub fn schema(&mut self) -> Result<SchemaRef, DiscoParquetError> {
        match self {
            Self::Local(r) => Ok(r.schema()),
            Self::Remote(r) => r.schema(),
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
            FileSource::Local(path) => {
                let (file, metadata) = open_local(path, Some(&self.footer))?;
                let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata);
                Ok(FileRecordBatchIterator::Local(LocalFileRecordBatchReader {
                    reader: LocalReader::File(
                        apply_read_options(builder, &options, DEFAULT_BATCH_SIZE)?.build()?,
                    ),
                    options,
                }))
            }
            FileSource::Reader { reader, .. } => {
                let footer = self.file_footer()?;
                let source = footer
                    .tail
                    .as_ref()
                    .map_or_else(|| reader.clone(), |tail| tail.data.clone().into());
                Ok(FileRecordBatchIterator::Local(
                    LocalFileRecordBatchReader::try_from_reader(
                        source,
                        Some(footer.metadata.clone()),
                        options,
                    )?,
                ))
            }
            FileSource::Remote {
                store,
                path,
                content_length,
            } => Ok(FileRecordBatchIterator::Remote(
                RemoteFileRecordBatchReader::with_footer(
                    store,
                    path,
                    *content_length,
                    Arc::clone(&self.footer),
                    // A standalone stream can double-buffer without multiplying the cost
                    // across files. With one slot the producer must yield after every batch.
                    2,
                    options,
                    READ_AHEAD_BYTES,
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
        options.row_group_ids = Some(vec![row_group_id]);
        options.batch_size = batch_size;
        let batches = self.read_all(options)?.batches;

        if batches.is_empty() {
            let path_buf = match &self.source {
                FileSource::Local(p) => p.clone(),
                FileSource::Reader { name: path, .. } | FileSource::Remote { path, .. } => {
                    PathBuf::from(path)
                }
            };
            return Err(DiscoParquetError::UnexpectedParquetDataState {
                path: path_buf,
                message: String::from("No data found"),
            });
        }

        Ok(batches)
    }
}

/// Everything a read collected at once: the batches, and the schema they all share.
///
/// The schema is carried separately because a read can yield no batches at all (an empty file, a
/// row selection that selects nothing, zero row groups) and still has to say what it would have
/// returned.
pub struct ReadBatches {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

/// The schema before coercion, in file order and without schema-level metadata.
fn projected_schema(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
) -> Result<SchemaRef, DiscoParquetError> {
    let schema = Schema::new(metadata.schema().fields().clone());
    if let Some(names) = &options.column_names {
        // ProjectionMask::roots selects whole fields, in file order, without duplicates.
        let mut indices = column_indices(&schema, names)?;
        indices.sort_unstable();
        indices.dedup();
        return Ok(Arc::new(schema.project(&indices)?));
    }
    Ok(Arc::new(schema))
}

impl ReadBatches {
    /// Only an empty table needs a fallback schema. In particular don't construct empty
    /// arrays and coerce them on every non-empty read.
    fn from_batches(
        batches: Vec<RecordBatch>,
        metadata: &ArrowReaderMetadata,
        options: &ReadOptions,
    ) -> Result<Self, DiscoParquetError> {
        let schema = if let Some(first) = batches.first() {
            first.schema()
        } else {
            let projected = projected_schema(metadata, options)?;
            match &options.schema {
                None => projected,
                Some(target) => {
                    coerce_batch(RecordBatch::new_empty(projected), Some(target))?.schema()
                }
            }
        };
        Ok(Self { schema, batches })
    }
}

/// Rows per batch when reading a whole file into one table: the row count of the largest row group
/// read, so the table ends up with about one chunk per row group, as `pyarrow.parquet` produces.
///
/// One batch for the whole file would be fewer chunks, but a single array that large can overflow
/// the 32-bit offsets of string and list columns, which a row group (the writer's own unit of
/// size) does not.
fn table_batch_size(metadata: &ArrowReaderMetadata, row_group_ids: Option<&[usize]>) -> usize {
    let row_groups = metadata.metadata().row_groups();
    let num_rows = |idx: &usize| {
        row_groups
            .get(*idx)
            .map_or(0, |rg| usize::try_from(rg.num_rows()).unwrap_or(0))
    };
    let largest = match row_group_ids {
        Some(ids) => ids.iter().map(num_rows).max(),
        None => (0..row_groups.len()).map(|idx| num_rows(&idx)).max(),
    };
    largest.unwrap_or(0).max(1)
}

/// Read the footer and pages from the same descriptor. Dataset reads don't need a per-file cache.
fn open_local(
    path: &Path,
    cache: Option<&OnceLock<FileFooter>>,
) -> Result<(FileReader, ArrowReaderMetadata), DiscoParquetError> {
    let file = FileReader::new(path.to_path_buf())?;
    let metadata = if let Some(footer) = cache.and_then(OnceLock::get) {
        footer.metadata.clone()
    } else {
        let metadata = ArrowReaderMetadata::load(&file, ArrowReaderOptions::default())?;
        if let Some(cache) = cache {
            cache.get_or_init(|| FileFooter {
                metadata: metadata.clone(),
                tail: None,
            });
        }
        metadata
    };
    Ok((file, metadata))
}

fn read_local_file(
    path: &Path,
    cache: Option<&OnceLock<FileFooter>>,
    options: &ReadOptions,
) -> Result<ReadBatches, DiscoParquetError> {
    let (file, metadata) = open_local(path, cache)?;
    let size = table_batch_size(&metadata, options.row_group_ids.as_deref());
    let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata.clone());
    let batches = apply_read_options(builder, options, size)?
        .build()?
        .map(|batch| coerce_batch(batch?, options.schema.as_ref()))
        .collect::<Result<_, _>>()?;
    ReadBatches::from_batches(batches, &metadata, options)
}

impl ParquetFile {
    /// Read everything `options` asks for at once, along with the schema of the result.
    ///
    /// The footer is read once, and both used for the schema (which the batches cannot provide
    /// when there are none) and handed to the reader. If `options.batch_size` is `None`, batches
    /// are as large as the largest row group read, see [`table_batch_size`].
    pub fn read_all(&self, mut options: ReadOptions) -> Result<ReadBatches, DiscoParquetError> {
        match &self.source {
            FileSource::Local(path) => read_local_file(path, Some(&self.footer), &options),
            FileSource::Reader { .. } => {
                let metadata = self.reader_metadata()?;
                options.batch_size.get_or_insert_with(|| {
                    table_batch_size(&metadata, options.row_group_ids.as_deref())
                });
                let options = Arc::new(options);
                let batches = self
                    .init_row_batch_iterator(Arc::clone(&options))?
                    .collect::<Result<_, _>>()?;
                ReadBatches::from_batches(batches, &metadata, &options)
            }
            FileSource::Remote { store, path, .. } => block_on(read_remote_file(
                Arc::clone(store),
                ObjectStorePath::from(path.as_str()),
                self.file_footer()?,
                &options,
                READ_AHEAD_BYTES,
            )),
        }
    }
}

impl ParquetDataset {
    /// Read every file of the dataset (in the order `files()` lists them) at once.
    ///
    /// Each file is read as [`ParquetFile::read_all`] does. All of them must
    /// produce the same schema, which they do whenever `options.schema` is given; otherwise a file
    /// that differs is an error that suggests passing one. A dataset without files yields no
    /// batches and `options.schema`, or an empty schema without one.
    pub fn read_all(&self, options: &ReadOptions) -> Result<ReadBatches, DiscoParquetError> {
        let paths = self.traverse()?;
        let options = Arc::new(options.clone());
        let mut schema: Option<SchemaRef> = None;
        let mut batches = Vec::new();
        let mut append = |path: &Path, read: ReadBatches| {
            match &schema {
                None => schema = Some(read.schema),
                Some(expected) if *expected != read.schema => {
                    return Err(DiscoParquetError::SchemaCoercionError {
                        message: format!(
                            "File {} has a different schema than the files before it; pass \
                             `schema` to read them all as one. Expected {expected:?}, found {:?}",
                            path.display(),
                            read.schema,
                        ),
                    });
                }
                Some(_) => {}
            }
            batches.extend(read.batches);
            Ok(())
        };
        if matches!(self.source, DatasetSource::Local(_))
            && (paths.len() <= 1 || self.max_concurrent_io_ops == 1)
        {
            for path in paths.iter() {
                append(path, read_local_file(path, None, &options)?)?;
            }
        } else {
            // Only spawn work inside the window. `buffered` yields in listing order, so errors
            // and schema mismatches are deterministic and stop scheduling further reads.
            let limit = match self.source {
                // Local reads are usually bandwidth-bound; more workers cost CPU and
                // per-decoder memory with diminishing returns.
                DatasetSource::Local(_) => {
                    self.max_concurrent_io_ops.min(num_runtime_workers()).min(4)
                }
                DatasetSource::Remote(_) => self.max_concurrent_io_ops,
            };
            let budget = read_ahead_budget(limit.min(paths.len()));
            let handle = runtime_handle();
            let mut reads = stream::iter(paths.iter())
                .map(|path| {
                    let options = Arc::clone(&options);
                    let task = match &self.source {
                        DatasetSource::Local(_) => {
                            let path = path.clone();
                            handle.spawn_blocking(move || read_local_file(&path, None, &options))
                        }
                        DatasetSource::Remote(s) => {
                            let store = Arc::clone(&s.store);
                            let key = key_from_path(path).map(ObjectStorePath::from);
                            handle.spawn(async move {
                                let key = key?;
                                let footer = FileFooter::remote(
                                    &store,
                                    &key,
                                    None,
                                    ArrowReaderOptions::default(),
                                )
                                .await?;
                                read_remote_file(store, key, &footer, &options, budget).await
                            })
                        }
                    };
                    AbortOnDropHandle::new(task)
                })
                .buffered(limit.max(1));
            block_on(async {
                for path in paths.iter() {
                    let read = reads.next().await.expect("one task per path")??;
                    append(path, read)?;
                }
                Ok::<_, DiscoParquetError>(())
            })?;
        }
        let schema = schema
            .unwrap_or_else(|| Arc::new(options.schema.clone().unwrap_or_else(Schema::empty)));
        Ok(ReadBatches { schema, batches })
    }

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
            parquet_paths: self.traverse()?,
            next_path: 0,
            store,
            current_batch_reader: None,
            prefetched_readers: VecDeque::new(),
            options: Arc::new(options),
            prefetch_files,
            read_ahead_batches,
            prefetch_error: None,
            schema: None,
        };
        // Eagerly construct readers for the first `prefetch_files` files so that their
        // fetch tasks start as soon as iteration begins, before file 1 is exhausted.
        iter.fill_prefetch_buffer();
        Ok(iter)
    }
}
