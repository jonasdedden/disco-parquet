use crate::parquet::push_reader::{PushReader, ReadAhead, Tail, read_remote_footer};
use crate::utils::fileutils::{FileReader, key_from_path};
use crate::utils::metadata::read_footer;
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
use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::{Schema, SchemaRef};
use object_store::ObjectStore;
use object_store::path::Path as ObjectStorePath;
use parquet::DecodeResult;
use parquet::arrow::arrow_reader::{
    ArrowReaderBuilder, ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder, RowSelection, RowSelectionPolicy,
};
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use parquet::arrow::{ProjectionMask, parquet_to_arrow_schema_by_columns};
use parquet::schema::types::SchemaDescriptor;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;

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
    /// The schema of the emitted batches, once [`Self::schema`] has worked it out.
    schema: Option<SchemaRef>,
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
        } else if let Some(path) = self.parquet_paths.front() {
            let mut reader = self.open_reader(path)?;
            self.parquet_paths.pop_front();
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
        let builder = apply_read_options(builder, &options)?;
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
        let metadata = match cached_metadata {
            Some(meta) => meta,
            None => ArrowReaderMetadata::try_new(
                Arc::new(read_footer(&reader)?),
                ArrowReaderOptions::default(),
            )?,
        };
        let schema = read_output_schema(
            &metadata,
            &ReadOptions {
                schema: None,
                ..(*options).clone()
            },
        )?;
        let builder = apply_read_options(
            ParquetPushDecoderBuilder::new_with_metadata(metadata),
            &options,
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

/// Bridges an async `ParquetRecordBatchStream` to a sync `Iterator` via a bounded channel.
pub struct RemoteFileRecordBatchReader {
    store: Arc<dyn ObjectStore>,
    path: String,
    content_length: Option<u64>,
    cached_metadata: Option<ArrowReaderMetadata>,
    read_ahead_batches: usize,
    options: Arc<ReadOptions>,
    /// Populated on the first call to `next()`.
    receiver: Option<mpsc::Receiver<RemoteMessage>>,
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
        Self {
            store: Arc::clone(store),
            path: path.to_owned(),
            content_length,
            cached_metadata,
            read_ahead_batches,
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
    fn spawn_task(&self) -> mpsc::Receiver<RemoteMessage> {
        // Bounded channel: the producer buffers up to `read_ahead_batches` decoded batches
        // ahead of the consumer (plus the schema message that precedes them).
        let (sender, receiver) = mpsc::channel(self.read_ahead_batches.max(1) + 1);

        let store = Arc::clone(&self.store);
        let path = self.path.clone();
        let content_length = self.content_length;
        let cached_metadata = self.cached_metadata.clone();
        let options = Arc::clone(&self.options);

        runtime_handle().spawn(async move {
            let result: Result<(), DiscoParquetError> = async {
                let object_path = ObjectStorePath::from(path.as_str());
                let (metadata, tail) = if let Some(meta) = cached_metadata {
                    (meta, None)
                } else {
                    let (meta, tail) = remote_footer(&store, &object_path, content_length).await?;
                    (meta, Some(tail))
                };
                let schema = read_output_schema(
                    &metadata,
                    &ReadOptions {
                        schema: None,
                        ..(*options).clone()
                    },
                )?;
                // Fetching starts here, while the consumer is still being told the schema.
                let mut decoder = RemoteDecoder::new(store, object_path, metadata, tail, options)?;
                if sender.send(RemoteMessage::Schema(schema)).await.is_err() {
                    return Ok(());
                }
                while let Some(batch) = decoder.next_batch().await.transpose() {
                    // If the receiver has been dropped (consumer abandoned iteration),
                    // stop producing.
                    if sender.send(RemoteMessage::Batch(batch)).await.is_err() {
                        return Ok(());
                    }
                }
                Ok(())
            }
            .await;

            if let Err(e) = result {
                // Best-effort: if the receiver is gone, the error is silently dropped.
                let _ = sender.send(RemoteMessage::Batch(Err(e))).await;
            }
        });

        receiver
    }
}

/// Read the footer of a remote file, with one request, keeping the bytes fetched for the data.
async fn remote_footer(
    store: &Arc<dyn ObjectStore>,
    path: &ObjectStorePath,
    content_length: Option<u64>,
) -> Result<(ArrowReaderMetadata, Tail), DiscoParquetError> {
    let (footer, tail) = read_remote_footer(store, path, content_length).await?;
    let metadata = ArrowReaderMetadata::try_new(Arc::new(footer), ArrowReaderOptions::default())?;
    Ok((metadata, tail))
}

/// Decodes a remote file with a push decoder, fetching ahead with [`ReadAhead`].
struct RemoteDecoder {
    decoder: ParquetPushDecoder,
    read_ahead: ReadAhead,
    options: Arc<ReadOptions>,
}

impl RemoteDecoder {
    /// Set up the decoder and start fetching.
    fn new(
        store: Arc<dyn ObjectStore>,
        path: ObjectStorePath,
        metadata: ArrowReaderMetadata,
        tail: Option<Tail>,
        options: Arc<ReadOptions>,
    ) -> Result<Self, DiscoParquetError> {
        let decoder = apply_read_options(
            ParquetPushDecoderBuilder::new_with_metadata(metadata),
            &options,
        )?
        .build()?;
        let read_ahead = ReadAhead::new(store, path, &decoder, tail);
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

/// Read all of a remote file that `options` asks for, as [`ParquetFile::read_all`] does.
async fn read_remote_file(
    store: Arc<dyn ObjectStore>,
    path: ObjectStorePath,
    mut options: ReadOptions,
) -> Result<ReadBatches, DiscoParquetError> {
    let (metadata, tail) = remote_footer(&store, &path, None).await?;
    let schema = read_output_schema(&metadata, &options)?;
    if options.batch_size.is_none() {
        options.batch_size = Some(table_batch_size(
            &metadata,
            options.row_group_ids.as_deref(),
        ));
    }
    let mut decoder = RemoteDecoder::new(store, path, metadata, Some(tail), Arc::new(options))?;
    let mut batches = Vec::new();
    while let Some(batch) = decoder.next_batch().await? {
        batches.push(batch);
    }
    let schema = batches.first().map_or(schema, RecordBatch::schema);
    Ok(ReadBatches { schema, batches })
}

impl RemoteFileRecordBatchReader {
    /// Receive the next message of the background task, starting it if necessary.
    fn recv(&mut self) -> Option<RemoteMessage> {
        self.start();
        block_on(
            self.receiver
                .as_mut()
                .expect("start() guarantees receiver is Some")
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
            FileSource::Local(path) => Ok(FileRecordBatchIterator::Local(
                LocalFileRecordBatchReader::try_new(path, self.known_metadata(), options)?,
            )),
            FileSource::Reader { reader, .. } => Ok(FileRecordBatchIterator::Local(
                LocalFileRecordBatchReader::try_from_reader(
                    reader.clone(),
                    self.known_metadata(),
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
                    self.known_metadata(),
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

/// Everything a read collected at once: the batches, and the schema they all share.
///
/// The schema is carried separately because a read can yield no batches at all (an empty file, a
/// row selection that selects nothing, zero row groups) and still has to say what it would have
/// returned.
pub struct ReadBatches {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

/// The schema a read with `options` produces from a file with `metadata`, without reading data.
///
/// This is the projection of the file schema the reader itself would decode (file order, with the
/// file's embedded Arrow schema as the hint, and like the reader without schema-level metadata),
/// then pushed through the same coercion as every batch, so that it matches the batches exactly.
fn read_output_schema(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
) -> Result<SchemaRef, DiscoParquetError> {
    let parquet_schema = metadata.parquet_schema();
    let mask = match &options.column_names {
        Some(names) => column_projection_mask(parquet_schema, metadata.schema(), names)?,
        None => ProjectionMask::all(),
    };
    let projected = parquet_to_arrow_schema_by_columns(
        parquet_schema,
        mask,
        metadata.metadata().file_metadata().key_value_metadata(),
    )?;
    let projected = Schema::new(projected.fields().clone());
    let empty = coerce_batch(
        RecordBatch::new_empty(Arc::new(projected)),
        options.schema.as_ref(),
    )?;
    Ok(empty.schema())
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

impl ParquetFile {
    /// Read everything `options` asks for at once, along with the schema of the result.
    ///
    /// The footer is read once, and both used for the schema (which the batches cannot provide
    /// when there are none) and handed to the reader. If `options.batch_size` is `None`, batches
    /// are as large as the largest row group read, see [`table_batch_size`].
    pub fn read_all(&self, options: ReadOptions) -> Result<ReadBatches, DiscoParquetError> {
        self.read_all_with_read_ahead(DEFAULT_READ_AHEAD_BATCHES, options)
    }

    /// [`Self::read_all`], buffering `read_ahead_batches` decoded batches if the file is remote.
    fn read_all_with_read_ahead(
        &self,
        read_ahead_batches: usize,
        mut options: ReadOptions,
    ) -> Result<ReadBatches, DiscoParquetError> {
        let metadata = self.reader_metadata()?;
        let schema = read_output_schema(&metadata, &options)?;
        if options.batch_size.is_none() {
            options.batch_size = Some(table_batch_size(
                &metadata,
                options.row_group_ids.as_deref(),
            ));
        }
        let options = Arc::new(options);
        let reader = match &self.source {
            FileSource::Local(path) => FileRecordBatchIterator::Local(
                LocalFileRecordBatchReader::try_new(path, Some(metadata), options)?,
            ),
            FileSource::Reader { reader, .. } => {
                FileRecordBatchIterator::Local(LocalFileRecordBatchReader::try_from_reader(
                    reader.clone(),
                    Some(metadata),
                    options,
                )?)
            }
            FileSource::Remote {
                store,
                path,
                content_length,
            } => FileRecordBatchIterator::Remote(RemoteFileRecordBatchReader::new(
                store,
                path,
                *content_length,
                Some(metadata),
                read_ahead_batches,
                options,
            )),
        };
        let batches = reader.collect::<Result<Vec<_>, _>>()?;
        // The batches are what the table is made of, so their schema is authoritative; the one
        // derived from the footer stands in only when there are none.
        let schema = batches.first().map_or(schema, RecordBatch::schema);
        Ok(ReadBatches { schema, batches })
    }
}

impl ParquetDataset {
    /// Read every file of the dataset (in the order `files()` lists them) at once.
    ///
    /// Each file is read as [`ParquetFile::read_all`] does; remote files concurrently, see
    /// [`Self::read_remote_files`]. All of them must
    /// produce the same schema, which they do whenever `options.schema` is given; otherwise a file
    /// that differs is an error that suggests passing one. A dataset without files yields no
    /// batches and `options.schema`, or an empty schema without one.
    pub fn read_all(&self, options: &ReadOptions) -> Result<ReadBatches, DiscoParquetError> {
        let paths = self.traverse()?;
        let reads: Box<dyn Iterator<Item = Result<ReadBatches, DiscoParquetError>>> =
            match &self.source {
                DatasetSource::Local(_) => Box::new(paths.iter().map(|path| {
                    ParquetFile::new(path.clone())?
                        .read_all_with_read_ahead(DEFAULT_READ_AHEAD_BATCHES, options.clone())
                })),
                DatasetSource::Remote(s) => Box::new(
                    self.read_remote_files(&s.store, &paths, options)?
                        .into_iter()
                        .map(Ok),
                ),
            };
        let mut schema: Option<SchemaRef> = None;
        let mut batches = Vec::new();
        for (path, read) in paths.iter().zip(reads) {
            let read = read?;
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
        }
        let schema = schema
            .unwrap_or_else(|| Arc::new(options.schema.clone().unwrap_or_else(Schema::empty)));
        Ok(ReadBatches { schema, batches })
    }

    /// Read the remote files at `paths` at once, up to `max_concurrent_io_ops` of them
    /// concurrently, each on its own task: a dataset of many small files then costs a few round
    /// trips rather than two per file, and large files are decoded in parallel.
    fn read_remote_files(
        &self,
        store: &Arc<dyn ObjectStore>,
        paths: &[PathBuf],
        options: &ReadOptions,
    ) -> Result<Vec<ReadBatches>, DiscoParquetError> {
        let keys = paths
            .iter()
            .map(|path| key_from_path(path).map(ObjectStorePath::from))
            .collect::<Result<Vec<_>, _>>()?;
        let semaphore = Arc::new(Semaphore::new(self.max_concurrent_io_ops.max(1)));
        block_on(async {
            // A `JoinSet`, so that an error aborts the reads still running when it is dropped.
            let mut tasks = JoinSet::new();
            for (index, key) in keys.into_iter().enumerate() {
                let store = Arc::clone(store);
                let options = options.clone();
                let semaphore = Arc::clone(&semaphore);
                tasks.spawn_on(
                    async move {
                        let _permit = semaphore.acquire_owned().await;
                        (index, read_remote_file(store, key, options).await)
                    },
                    &runtime_handle(),
                );
            }
            let mut reads: Vec<Option<ReadBatches>> = (0..paths.len()).map(|_| None).collect();
            // The first error in file order, as reading them one after the other would report.
            let mut first_error: Option<(usize, DiscoParquetError)> = None;
            while let Some(joined) = tasks.join_next().await {
                let (index, read) = joined?;
                match read {
                    Ok(read) => reads[index] = Some(read),
                    Err(err) => {
                        if first_error.as_ref().is_none_or(|(first, _)| index < *first) {
                            first_error = Some((index, err));
                        }
                    }
                }
            }
            if let Some((_, err)) = first_error {
                return Err(err);
            }
            Ok(reads
                .into_iter()
                .map(|read| read.expect("every task reported"))
                .collect())
        })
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
            parquet_paths: self.traverse()?.iter().cloned().collect(),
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
