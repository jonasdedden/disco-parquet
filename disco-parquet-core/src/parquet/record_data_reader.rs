use crate::errors::DiscoParquetError;
use crate::parquet::constants::{DEFAULT_BATCH_SIZE, DEFAULT_READ_AHEAD_BATCHES};
use crate::parquet::parquet_dataset::ParquetDataset;
use crate::parquet::parquet_file::{FileFooter, FileSource, ParquetFile, ReadLimits};
use crate::parquet::push_reader::{PushReader, ReadAhead};
use crate::parquet::schemas::coerce_record_batch_to_explicit_schema;
use crate::storage::RemoteFile;
use crate::utils::fileutils::FileReader;
use crate::utils::read_at::SharedReadAt;
use crate::utils::runtime::{block_on, runtime_handle, spawn_blocking};
use arrow::array::RecordBatch;
use arrow::datatypes::{Schema, SchemaRef};
use object_store::ObjectStore;
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderBuilder, ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
    RowSelection, RowSelectionPolicy,
};
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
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
    pub schema: Option<SchemaRef>,
    /// Skip rows before fetching column data. For datasets this applies per file.
    pub row_selection: Option<RowSelection>,
    pub row_selection_policy: Option<RowSelectionPolicy>,
}

/// Coerce `batch` to `target_schema` if set and if schemas differ; otherwise return as-is.
pub(crate) fn coerce_batch(
    batch: RecordBatch,
    target_schema: Option<&SchemaRef>,
) -> Result<RecordBatch, DiscoParquetError> {
    match target_schema {
        Some(schema) if schema != batch.schema_ref() => {
            coerce_record_batch_to_explicit_schema(&batch, schema)
        }
        _ => Ok(batch),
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
pub(crate) fn apply_read_options<T>(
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

/// Iterates over the batches of a dataset's files, in the order they are listed.
pub struct DatasetRecordBatchIterator {
    paths: Arc<Vec<PathBuf>>,
    /// Index of the next path to open.
    next_path: usize,
    /// Where `paths` are keys; `None` for local files.
    store: Option<Arc<dyn ObjectStore>>,
    options: Arc<ReadOptions>,
    /// The limits of each open file.
    limits: ReadLimits,
    /// The file being consumed and up to `prefetch_files` after it, which fetch and decode in the
    /// meantime. A file that failed to open is the last one, until its error was raised.
    open: VecDeque<Result<FileRecordBatchIterator, DiscoParquetError>>,
    prefetch_files: usize,
    /// The schema of the emitted batches, once [`Self::schema`] has worked it out.
    schema: Option<SchemaRef>,
}

impl DatasetRecordBatchIterator {
    /// Open files until `count` are open.
    fn open_files(&mut self, count: usize) {
        while self.open.len() < count && !matches!(self.open.back(), Some(Err(_))) {
            let Some(path) = self.paths.get(self.next_path) else {
                break;
            };
            self.next_path += 1;
            let file = ParquetFile::listed(self.store.as_ref(), path, self.limits);
            let options = Arc::clone(&self.options);
            self.open
                .push_back(file.and_then(|file| file.iter_row_batches(options)));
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
        if let Some(schema) = self.options.schema.as_ref().or(self.schema.as_ref()) {
            return Ok(Arc::clone(schema));
        }
        self.open_files(1);
        let schema = match self.open.front() {
            Some(Ok(reader)) => reader.schema()?,
            None => Arc::new(Schema::empty()),
            Some(Err(_)) => {
                // Iteration opens the file, the last one taken, again.
                self.next_path -= 1;
                return self
                    .open
                    .pop_front()
                    .expect("just seen")
                    .and_then(|file| file.schema());
            }
        };
        Ok(Arc::clone(self.schema.insert(schema)))
    }
}

impl Iterator for DatasetRecordBatchIterator {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            // Files are opened from the first batch asked for on, not when the iterator is created.
            self.open_files(self.prefetch_files.saturating_add(1));
            if let Ok(reader) = self.open.front_mut()?
                && let batch @ Some(_) = reader.next()
            {
                return batch;
            }
            if let Err(err) = self.open.pop_front()? {
                return Some(Err(err));
            }
        }
    }
}

/// Decodes a local file, a buffer or a caller's file object on the caller's thread.
pub struct LocalFileRecordBatchReader {
    batches: Box<dyn Iterator<Item = Result<RecordBatch, DiscoParquetError>> + Send>,
    schema: SchemaRef,
    options: Arc<ReadOptions>,
}

impl LocalFileRecordBatchReader {
    /// Read a local file whose footer was read already, see [`open_local`], page by page: small
    /// reads are cheap there.
    pub(crate) fn new(
        file: FileReader,
        metadata: ArrowReaderMetadata,
        options: Arc<ReadOptions>,
    ) -> Result<Self, DiscoParquetError> {
        let schema = output_schema(&metadata, &options)?;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, metadata);
        let reader = apply_read_options(builder, &options)?.build()?;
        Ok(Self {
            batches: Box::new(reader.map(|batch| Ok(batch?))),
            schema,
            options,
        })
    }

    /// Read a Parquet file from a random-access source, such as a buffer or a caller's stream, with
    /// few large reads, see [`PushReader`].
    pub fn try_from_reader(
        reader: SharedReadAt,
        metadata: ArrowReaderMetadata,
        options: Arc<ReadOptions>,
    ) -> Result<Self, DiscoParquetError> {
        let schema = output_schema(&metadata, &options)?;
        let builder = ParquetPushDecoderBuilder::new_with_metadata(metadata);
        let decoder = apply_read_options(builder, &options)?.build()?;
        Ok(Self {
            batches: Box::new(PushReader::new(decoder, reader)),
            schema,
            options,
        })
    }
}

impl Iterator for LocalFileRecordBatchReader {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.batches.next()?;
        Some(batch.and_then(|batch| coerce_batch(batch, self.options.schema.as_ref())))
    }
}

/// Batches decoded by a task of the runtime ahead of the consumer, so that fetching and decoding
/// overlap with whatever the consumer does with a batch. The task starts right away, and stops
/// when this is dropped.
pub struct BackgroundBatches {
    /// Waits for the next batch; `None` once the task is done.
    receive: Box<dyn FnMut() -> Option<RecordBatch> + Send>,
    /// How decoding ended, once there are no more batches. `None` once that was reported.
    task: Option<AbortOnDropHandle<Result<(), DiscoParquetError>>>,
}

impl BackgroundBatches {
    /// Decode a local file on a blocking thread, up to `read_ahead_batches` batches ahead.
    fn local(reader: LocalFileRecordBatchReader, read_ahead_batches: usize) -> Self {
        // Not tokio's channel, which parks a waiting thread at once: std's spins first, which is a
        // seventh faster for small batches. The blocked send holds the last batch read ahead.
        let (sender, receiver) = std::sync::mpsc::sync_channel(read_ahead_batches.max(1) - 1);
        let task = spawn_blocking(move || {
            for batch in reader {
                if sender.send(batch?).is_err() {
                    break;
                }
            }
            Ok(())
        });
        Self {
            receive: Box::new(move || receiver.recv().ok()),
            task: Some(AbortOnDropHandle::new(task)),
        }
    }

    /// Fetch and decode the remote `file`, up to `read_ahead_batches` batches ahead.
    fn remote(
        file: ParquetFile,
        remote: RemoteFile,
        options: Arc<ReadOptions>,
        read_ahead_batches: usize,
    ) -> Self {
        let (sender, mut receiver) = mpsc::channel(read_ahead_batches.max(1));
        let task = runtime_handle().spawn(async move {
            let footer = file.fetch_footer().await?;
            let mut decoder =
                RemoteDecoder::new(remote, footer, options, file.limits.read_ahead_bytes)?;
            while let Ok(permit) = sender.reserve().await {
                let Some(batch) = decoder.next_batch().await? else {
                    break;
                };
                permit.send(batch);
            }
            Ok(())
        });
        Self {
            receive: Box::new(move || block_on(receiver.recv())),
            task: Some(AbortOnDropHandle::new(task)),
        }
    }
}

impl Iterator for BackgroundBatches {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(batch) = (self.receive)() {
            return Some(Ok(batch));
        }
        // An error, or a panic, which must not be mistaken for the end of the file.
        match block_on(self.task.take()?) {
            Ok(result) => result.err().map(Err),
            Err(err) => Some(Err(err.into())),
        }
    }
}

/// Decodes a remote file with a push decoder, fetching ahead with [`ReadAhead`].
pub(crate) struct RemoteDecoder {
    decoder: ParquetPushDecoder,
    read_ahead: ReadAhead,
    options: Arc<ReadOptions>,
}

impl RemoteDecoder {
    /// Set up the decoder and start fetching.
    pub(crate) fn new(
        file: RemoteFile,
        footer: &FileFooter,
        options: Arc<ReadOptions>,
        budget: u64,
    ) -> Result<Self, DiscoParquetError> {
        let builder = ParquetPushDecoderBuilder::new_with_metadata(footer.metadata.clone());
        let decoder = apply_read_options(builder, &options)?.build()?;
        let read_ahead = ReadAhead::new(file, &decoder, footer.tail.clone(), budget);
        Ok(Self {
            decoder,
            read_ahead,
            options,
        })
    }

    /// The next batch, coerced to the requested schema, or `None` at the end.
    pub(crate) async fn next_batch(&mut self) -> Result<Option<RecordBatch>, DiscoParquetError> {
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

/// Divide speculative reads among open files instead of multiplying `bytes` by up to 100.
/// Every active decoder can still fetch the row group it needs to make progress.
pub(crate) fn read_ahead_budget(bytes: u64, files: usize) -> u64 {
    bytes / files.max(1) as u64
}

pub enum FileRecordBatchIterator {
    /// Decoded on the consumer's thread.
    Direct(LocalFileRecordBatchReader),
    /// A local file decoded in the background.
    Local(SchemaRef, BackgroundBatches),
    /// A remote file, with what its schema follows from once the footer is read.
    Remote(ParquetFile, Arc<ReadOptions>, BackgroundBatches),
}

impl FileRecordBatchIterator {
    /// The schema of the batches this iterator yields, known before the first batch is pulled:
    /// the target schema of the read request if there is one, otherwise the projected schema of
    /// the file. For a remote file without a target schema this waits for the footer; an error
    /// reading it is raised by the iteration too.
    pub fn schema(&self) -> Result<SchemaRef, DiscoParquetError> {
        match self {
            Self::Direct(reader) => Ok(Arc::clone(&reader.schema)),
            Self::Local(schema, _) => Ok(Arc::clone(schema)),
            Self::Remote(file, options, _) => match &options.schema {
                Some(target) => Ok(Arc::clone(target)),
                None => projected_schema(&file.file_footer()?.metadata, options),
            },
        }
    }
}

impl Iterator for FileRecordBatchIterator {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Direct(reader) => reader.next(),
            Self::Local(_, batches) | Self::Remote(_, _, batches) => batches.next(),
        }
    }
}

impl ParquetFile {
    /// Iterate over the file's batches. A file decoded in the background starts right away.
    pub fn iter_row_batches(
        &self,
        options: impl Into<Arc<ReadOptions>>,
    ) -> Result<FileRecordBatchIterator, DiscoParquetError> {
        let options = options.into();
        let read_ahead_batches = self.limits.read_ahead_batches;
        Ok(match &self.source {
            FileSource::Local(path) => {
                let (file, metadata) = open_local(self, path)?;
                let reader = LocalFileRecordBatchReader::new(file, metadata, options)?;
                match read_ahead_batches.unwrap_or(DEFAULT_READ_AHEAD_BATCHES) {
                    0 => FileRecordBatchIterator::Direct(reader),
                    batches => FileRecordBatchIterator::Local(
                        Arc::clone(&reader.schema),
                        BackgroundBatches::local(reader, batches),
                    ),
                }
            }
            FileSource::Reader { reader, .. } => {
                let footer = self.file_footer()?;
                let (reader, metadata) = (footer.source(reader), footer.metadata.clone());
                FileRecordBatchIterator::Direct(LocalFileRecordBatchReader::try_from_reader(
                    reader, metadata, options,
                )?)
            }
            FileSource::Remote(remote) => {
                let batches = BackgroundBatches::remote(
                    self.clone(),
                    remote.clone(),
                    Arc::clone(&options),
                    // A standalone stream can double-buffer without multiplying the cost across
                    // files. With one slot the producer must yield after every batch.
                    read_ahead_batches.unwrap_or(2),
                );
                FileRecordBatchIterator::Remote(self.clone(), options, batches)
            }
        })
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

/// The schema of the batches a read returns.
fn output_schema(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
) -> Result<SchemaRef, DiscoParquetError> {
    let projected = projected_schema(metadata, options)?;
    Ok(options.schema.clone().unwrap_or(projected))
}

impl ReadBatches {
    /// Only an empty table needs a fallback schema. In particular don't construct empty
    /// arrays and coerce them on every non-empty read.
    pub(crate) fn from_batches(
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
pub(crate) fn table_batch_size(
    metadata: &ArrowReaderMetadata,
    row_group_ids: Option<&[usize]>,
) -> usize {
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

/// Open the local `file` at `path`, reading footer and pages from the same descriptor.
pub(crate) fn open_local(
    file: &ParquetFile,
    path: &Path,
) -> Result<(FileReader, ArrowReaderMetadata), DiscoParquetError> {
    let reader = FileReader::new(path.to_path_buf())?;
    let footer = match file.footer.get() {
        Some(footer) => footer,
        None => file.keep_footer(FileFooter {
            metadata: ArrowReaderMetadata::load(&reader, ArrowReaderOptions::default())?,
            tail: None,
        }),
    };
    Ok((reader, footer.metadata.clone()))
}

impl ParquetDataset {
    /// Iterate over the batches of every file, in the order the files are listed.
    pub fn iter_row_batches(
        &self,
        options: ReadOptions,
    ) -> Result<DatasetRecordBatchIterator, DiscoParquetError> {
        let paths = self.files()?;
        let open_files = self.prefetch_files.saturating_add(1).min(paths.len());
        let limits = ReadLimits {
            read_ahead_batches: self
                .limits
                .read_ahead_batches
                .or(Some(DEFAULT_READ_AHEAD_BATCHES)),
            read_ahead_bytes: read_ahead_budget(self.limits.read_ahead_bytes, open_files),
            ..self.limits
        };
        Ok(DatasetRecordBatchIterator {
            paths,
            next_path: 0,
            store: self.source.store().cloned(),
            options: Arc::new(options),
            limits,
            open: VecDeque::new(),
            prefetch_files: self.prefetch_files,
            schema: None,
        })
    }
}
