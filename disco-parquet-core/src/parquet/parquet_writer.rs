use crate::errors::DiscoParquetError;
use crate::parquet::constants::DEFAULT_PARQUET_FILE_EXTENSION;
use crate::parquet::metadata_sidecar::{PartFileMetadata, encode_metadata_sidecar};
use crate::parquet::output_sink::{OutputSink, child_path};
use crate::utils::runtime::{block_on, num_runtime_workers, runtime_handle, spawn_blocking};
use arrow::array::{Array, ArrayData, ArrayRef, RecordBatch, make_array};
use arrow::buffer::Buffer;
use arrow::compute::interleave;
use arrow::datatypes::{DataType, Metadata, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::row::{RowConverter, SortField};
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::{
    ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, compute_leaves,
};
use parquet::basic::Compression;
use parquet::errors::ParquetError;
use parquet::file::metadata::{KeyValue, ParquetMetaData};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::ColumnPath;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{Write, sink};
use std::num::NonZeroUsize;
use std::path::{Component, Path, PathBuf};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

/// Copies Arrow schema metadata into Parquet footer key-value pairs.
///
/// Each key and value is cloned once. That cannot be avoided: `KeyValue` owns its strings, and the
/// schema keeps its metadata, because the writer also embeds it in the footer's `ARROW:schema`.
pub fn convert_arrow_metadata_to_parquet_metadata(metadata: &Metadata) -> Vec<KeyValue> {
    metadata
        .iter()
        .map(|(key, value)| KeyValue::new(key.clone(), value.clone()))
        .collect()
}

/// Parquet writer settings shared by the single-file and dataset writers.
#[derive(Clone)]
pub struct WriterOptions {
    pub writer_version: WriterVersion,
    pub target_rows_per_row_group: NonZeroUsize,
    /// Per-column compression. Takes precedence over `compression`.
    pub column_compression: Option<HashMap<ColumnPath, Compression>>,
    /// Compression applied to every column not named in `column_compression`.
    pub compression: Option<Compression>,
    pub statistics_enabled: Option<EnabledStatistics>,
    pub statistics_truncate_length: Option<NonZeroUsize>,
    pub column_index_truncate_length: Option<NonZeroUsize>,
    /// Size at which a data page is flushed. `None` keeps the arrow-rs default of 1 MiB.
    ///
    /// Matters for columns whose individual values are larger than the limit: since parquet 59 each
    /// such value lands in its own data page, and `DELTA_BYTE_ARRAY` resets its prefix state per
    /// page, so values that share long prefixes stop being compressed and the encoding degenerates
    /// to `PLAIN`. Raising this above the largest expected value restores that compression at the
    /// cost of buffering more per page.
    ///
    /// The threshold is measured against encoded size, so it only has to exceed the largest single
    /// value, not the column total: once the first value fits, further values that share its prefix
    /// add almost nothing and stay in the same page.
    pub data_page_size_limit: Option<NonZeroUsize>,
    /// Size at which dictionary encoding is abandoned for a column. `None` keeps the arrow-rs
    /// default of 1 MiB.
    ///
    /// A column of large repeated values builds a dictionary bigger than this and falls back to a
    /// non-dictionary encoding, which since parquet 59 means no compression at all for such values.
    /// Raising it above the expected dictionary size keeps the deduplication, at the cost of holding
    /// a larger dictionary in memory.
    pub dictionary_page_size_limit: Option<NonZeroUsize>,
    pub coerce_types: Option<bool>,
}

/// Settings that only apply when writing a dataset rather than a single file.
#[derive(Clone, Copy)]
pub struct DatasetWriterOptions {
    pub target_rows_per_file: NonZeroUsize,
    /// Zero-padding width for the index in output filenames. Inferred from
    /// `num_expected_files` when `None`.
    pub filename_index_digits: Option<usize>,
    /// When set, output filenames gain a `-of-{n}` suffix.
    pub num_expected_files: Option<usize>,
    /// How many part files are open at once: the one being written to, and full ones being
    /// finished. At most two of them are still encoding, each holding a row group in progress; the
    /// others only complete their uploads.
    pub max_concurrent_files: NonZeroUsize,
    /// How many parts of each file are uploaded at once to an object store, see
    /// [`OutputSink::remote`].
    pub max_concurrent_io_ops: NonZeroUsize,
}

/// The default of [`DatasetWriterOptions::max_concurrent_files`].
pub const DEFAULT_MAX_CONCURRENT_FILES: NonZeroUsize = NonZeroUsize::new(4).unwrap();

/// Translate [`WriterOptions`] into arrow-rs `WriterProperties`.
///
/// `schema` contributes only its key-value metadata, which is copied into the Parquet footer.
fn build_writer_properties(options: &WriterOptions, schema: &Schema) -> WriterProperties {
    let mut builder = WriterProperties::builder()
        .set_writer_version(options.writer_version)
        .set_max_row_group_row_count(Some(options.target_rows_per_row_group.get()))
        .set_key_value_metadata(Some(convert_arrow_metadata_to_parquet_metadata(
            &schema.metadata,
        )))
        .set_statistics_truncate_length(
            options
                .statistics_truncate_length
                .map(std::num::NonZero::get),
        )
        .set_column_index_truncate_length(
            options
                .column_index_truncate_length
                .map(std::num::NonZero::get),
        );

    if let Some(limit) = options.data_page_size_limit {
        builder = builder.set_data_page_size_limit(limit.get());
    }
    if let Some(limit) = options.dictionary_page_size_limit {
        builder = builder.set_dictionary_page_size_limit(limit.get());
    }

    if let Some(compression) = options.compression {
        builder = builder.set_compression(compression);
    }
    if let Some(column_compression) = &options.column_compression {
        for (column_path, compression) in column_compression {
            builder = builder.set_column_compression(column_path.clone(), *compression);
        }
    }
    if let Some(statistics_enabled) = options.statistics_enabled {
        builder = builder.set_statistics_enabled(statistics_enabled);
    }
    if let Some(coerce_types) = options.coerce_types {
        builder = builder.set_coerce_types(coerce_types);
    }

    builder.build()
}

/// Refuse data whose columns are not the writer's, by name and position.
///
/// arrow-rs only compares column types, so a batch with the same types under different names or
/// in a different order would otherwise be written into the wrong columns. pyarrow's
/// `ParquetWriter` refuses that as well.
fn check_column_names(expected: &Schema, actual: &Schema) -> Result<(), DiscoParquetError> {
    let names = |schema: &Schema| schema.fields().iter().map(|f| f.name().clone()).collect();
    if expected.fields().len() != actual.fields().len()
        || (expected.fields().iter().zip(actual.fields())).any(|(e, a)| e.name() != a.name())
    {
        let (expected, actual): (Vec<String>, Vec<String>) = (names(expected), names(actual));
        return Err(DiscoParquetError::InvalidParameters(format!(
            "the data's columns {actual:?} do not match the writer's schema columns {expected:?}"
        )));
    }
    Ok(())
}

/// Batches wait to be encoded until they have this many values, so that small ones are worth handing
/// to other threads, or
const MIN_ENCODED_VALUES: usize = 32 * 1024;
/// this many bytes so that little input is held.
const MAX_PENDING_BYTES: usize = 4 * 1024 * 1024;

/// How many of those wait for the threads encoding, at most, and
const MAX_QUEUED_INPUTS: usize = 4;
/// how many complete row groups wait to be written while the next one is encoded.
const MAX_FINISHING_ROW_GROUPS: usize = 1;

/// A column of the row group in progress.
struct ColumnEncoder {
    index: usize,
    /// Of its leaves, with and without dictionaries. The first rows tell which to use.
    writers: [Vec<ArrowColumnWriter>; 2],
}

/// Encodes some columns, one job after the other. The last one of a row group returns the finished
/// chunks.
type Job = JoinHandle<Result<(Vec<ColumnEncoder>, Vec<ArrowColumnChunk>), DiscoParquetError>>;

/// Encodes a Parquet file. Columns are encoded in parallel, and those of the next row group start
/// while the last ones of a row group are finished.
pub struct FileEncoder {
    file: SerializedFileWriter<OutputSink>,
    /// With and without dictionaries.
    row_groups: [ArrowRowGroupWriterFactory; 2],
    schema: SchemaRef,
    /// The row group in progress: its columns, its rows, and the batches of them that are not
    /// handed to the jobs yet.
    columns: Vec<Job>,
    rows: usize,
    pending: Vec<RecordBatch>,
    pending_bytes: usize,
    /// Complete row groups to write to the file, oldest first.
    finishing: VecDeque<Vec<Job>>,
    /// A permit for each input the jobs may hold.
    inputs: Arc<Semaphore>,
}

impl FileEncoder {
    fn try_new(
        file: OutputSink,
        schema: SchemaRef,
        properties: WriterProperties,
    ) -> Result<Self, DiscoParquetError> {
        let mut plain = properties.clone().into_builder();
        plain = plain.set_dictionary_enabled(false);
        let plain = ArrowWriter::try_new(sink(), Arc::clone(&schema), Some(plain.build()))?;
        let writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))?;
        let (file, row_groups) = writer.into_serialized_writer()?;
        Ok(Self {
            file,
            row_groups: [row_groups, plain.into_serialized_writer()?.1],
            schema,
            columns: Vec::new(),
            rows: 0,
            pending: Vec::new(),
            pending_bytes: 0,
            finishing: VecDeque::new(),
            inputs: Arc::new(Semaphore::new(MAX_QUEUED_INPUTS)),
        })
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<(), DiscoParquetError> {
        let max_rows = self.max_rows();
        let mut offset = 0;
        while offset < batch.num_rows() {
            let rows = (batch.num_rows() - offset).min(max_rows - self.rows);
            let part = batch.slice(offset, rows);
            self.pending_bytes += held_bytes(&part);
            self.pending.push(part);
            self.rows += rows;
            offset += rows;
            let values = self.pending.iter().map(|b| b.num_rows() * b.num_columns());
            if self.rows == max_rows {
                self.encode(true)?;
            // The first rows decide about dictionaries: the more, the better.
            } else if self.pending_bytes >= MAX_PENDING_BYTES
                || !self.columns.is_empty() && values.sum::<usize>() >= MIN_ENCODED_VALUES
            {
                self.encode(false)?;
            }
        }
        Ok(())
    }

    fn max_rows(&self) -> usize {
        let max_rows = self.file.properties().max_row_group_row_count();
        max_rows.unwrap_or(usize::MAX)
    }

    /// Hand the pending batches to the columns' jobs. If this is the `end` of the row group, it is
    /// written to the file later.
    fn encode(&mut self, end: bool) -> Result<(), DiscoParquetError> {
        if self.rows == 0 {
            return Ok(());
        }
        if self.columns.is_empty() {
            self.start_row_group()?;
        }
        let permit = block_on(Arc::clone(&self.inputs).acquire_owned()).expect("never closed");
        let input = Arc::new((std::mem::take(&mut self.pending), permit));
        self.pending_bytes = 0;
        // Of the row group, as far as known.
        let rows = if end { self.rows } else { self.max_rows() };
        let jobs = std::mem::take(&mut self.columns).into_iter().map(|job| {
            let (input, schema) = (Arc::clone(&input), Arc::clone(&self.schema));
            runtime_handle().spawn(async move {
                let (columns, _) = job.await??;
                Ok(encode_columns(columns, &schema, &input.0, rows, end)?)
            })
        });
        self.columns = jobs.collect();
        if end {
            self.finishing.push_back(std::mem::take(&mut self.columns));
            self.rows = 0;
            self.write_row_groups(MAX_FINISHING_ROW_GROUPS)?;
        }
        Ok(())
    }

    /// Divide the columns among jobs: one or two per thread, however many columns there are.
    fn start_row_group(&mut self) -> Result<(), DiscoParquetError> {
        let index = self.file.flushed_row_groups().len() + self.finishing.len();
        let mut columns = Vec::new();
        columns.resize_with(self.schema.fields().len(), Default::default);
        for (choice, row_groups) in self.row_groups.iter().enumerate() {
            for (leaf, writer) in row_groups
                .create_column_writers(index)?
                .into_iter()
                .enumerate()
            {
                let column: &mut [Vec<_>; 2] =
                    &mut columns[self.file.schema_descr().get_column_root_idx(leaf)];
                column[choice].push(writer);
            }
        }
        let per_job = columns.len().div_ceil(2 * num_runtime_workers()).max(1);
        let mut columns = columns.into_iter().enumerate();
        while columns.len() > 0 {
            let run = columns.by_ref().take(per_job);
            let run = run.map(|(index, writers)| ColumnEncoder { index, writers });
            let start = std::future::ready(Ok((run.collect(), Vec::new())));
            self.columns.push(runtime_handle().spawn(start));
        }
        Ok(())
    }

    /// Write complete row groups to the file, except the last `keep`.
    fn write_row_groups(&mut self, keep: usize) -> Result<(), DiscoParquetError> {
        while self.finishing.len() > keep
            && let Some(jobs) = self.finishing.pop_front()
        {
            let mut row_group = self.file.next_row_group()?;
            for job in jobs {
                for chunk in block_on(job)??.1 {
                    chunk.append_to_row_group(&mut row_group)?;
                }
            }
            row_group.close()?;
        }
        Ok(())
    }

    /// Write the footer and make the file visible, returning the footer.
    fn finish(mut self) -> Result<ParquetMetaData, DiscoParquetError> {
        self.encode(true)?;
        self.write_row_groups(0)?;
        let metadata = self.file.finish()?;
        self.file.inner_mut().finish()?;
        Ok(metadata)
    }
}

/// The bytes of the rows of `batch`, but whole buffers of string views, which can't tell which part
/// of them is theirs.
fn held_bytes(batch: &RecordBatch) -> usize {
    fn views(data: &ArrayData) -> usize {
        let buffers = match data.data_type() {
            DataType::Utf8View | DataType::BinaryView => &data.buffers()[1..],
            _ => &[],
        };
        buffers.iter().map(Buffer::len).sum::<usize>()
            + data.child_data().iter().map(views).sum::<usize>()
    }
    let columns = batch.columns().iter().map(Array::to_data);
    columns
        .map(|data| data.get_slice_memory_size().unwrap_or(0) + views(&data))
        .sum()
}

/// Encode some columns of `batches`, which are of a row group of `rows` rows. Returns them to go on
/// with, or at the `end` of the row group the finished chunks.
fn encode_columns(
    mut columns: Vec<ColumnEncoder>,
    schema: &Schema,
    batches: &[RecordBatch],
    rows: usize,
    end: bool,
) -> Result<(Vec<ColumnEncoder>, Vec<ArrowColumnChunk>), ParquetError> {
    let mut chunks = Vec::new();
    for ColumnEncoder { index, writers } in &mut columns {
        let [writers, plain] = writers;
        let arrays: Vec<_> = batches.iter().map(|b| b.column(*index).as_ref()).collect();
        if !plain.is_empty() {
            let choices = writers.iter_mut().zip(plain.drain(..));
            // Values that cannot be sampled keep their dictionaries.
            let repetitive = repetitive_leaves(&arrays, rows).unwrap_or_default();
            for ((writer, plain), repeat) in choices.zip(repetitive) {
                if !repeat {
                    *writer = plain;
                }
            }
        }
        for batch in batches {
            let leaves = compute_leaves(schema.field(*index), batch.column(*index))?;
            for (writer, leaf) in writers.iter_mut().zip(&leaves) {
                writer.write(leaf)?;
            }
        }
        if end {
            for writer in writers.drain(..) {
                chunks.push(writer.close()?);
            }
        }
    }
    Ok((columns, chunks))
}

/// Whether the values of each leaf of a column repeat, so that a dictionary makes it smaller. For
/// others a dictionary only adds to the file, and to the time it takes to write and to read.
///
/// `arrays` are the first of the column's `rows` rows in the row group. Of `8 * sqrt(rows)` values
/// drawn from `rows` different ones, about 32 repeat another, however many rows there are. With
/// fewer than half of that, at least three quarters of the values are different.
fn repetitive_leaves(arrays: &[&dyn Array], rows: usize) -> Result<Vec<bool>, ArrowError> {
    /// Rows next to each other in the sample, as that is where some columns repeat.
    const RUN: usize = 8;
    let available: usize = arrays.iter().map(|array| array.len()).sum();
    let mut sample = 8 * rows.isqrt();
    if available < sample.min(rows) {
        return Ok(Vec::new());
    }
    let mut distance = RUN;
    if 2 * sample > available {
        sample = available;
    } else {
        distance = available / sample.div_ceil(RUN);
    }
    // Somewhere in each stretch of that `distance`, by a linear congruential generator: runs at
    // regular distances can all miss each other in a column that repeats at another distance.
    let mut random = 0_u64;
    let mut indices = Vec::with_capacity(sample);
    let (mut array, mut start) = (0, 0);
    for first in (0..sample.div_ceil(RUN)).map(|run| run * distance) {
        random = random.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(1);
        let first = first + (random >> 32) as usize % (distance - RUN + 1);
        for row in first..(first + RUN).min(available) {
            while row >= start + arrays[array].len() {
                start += arrays[array].len();
                array += 1;
            }
            indices.push((array, row - start));
        }
    }
    let sampled = interleave(arrays, &indices)?;

    fn leaves(data: &ArrayData) -> Vec<ArrayRef> {
        if data.data_type().is_nested() {
            data.child_data().iter().flat_map(leaves).collect()
        } else {
            vec![make_array(data.clone())]
        }
    }
    let repeats = |leaf: ArrayRef| {
        // PyArrow reads these back as dictionaries, which it cannot from the other encodings.
        if matches!(leaf.data_type(), DataType::Dictionary(..)) {
            return Ok(true);
        }
        let converter = RowConverter::new(vec![SortField::new(leaf.data_type().clone())])?;
        let values = converter.convert_columns(&[Arc::clone(&leaf)])?;
        let valid = leaf.len() - leaf.logical_null_count();
        let different: HashSet<_> = values.iter().collect();
        let repeated = valid.saturating_sub(different.len());
        Ok(4 * rows * repeated >= sample * valid)
    };
    leaves(&sampled.to_data())
        .into_iter()
        .map(repeats)
        .collect()
}

/// Refuse a batch whose column types are not the writer's. arrow-rs does as well, but only once the
/// batch is encoded, which can be after the call that passed it.
fn check_column_types(schema: &Schema, batch: &RecordBatch) -> Result<(), DiscoParquetError> {
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        if !field.data_type().equals_datatype(column.data_type()) {
            return Err(DiscoParquetError::InvalidParameters(format!(
                "Incompatible type. Field '{}' has type {}, array has type {}",
                field.name(),
                field.data_type(),
                column.data_type()
            )));
        }
    }
    Ok(())
}

pub struct ParquetFileWriter {
    writer: Mutex<Option<FileEncoder>>,
    schema: SchemaRef,
}

impl ParquetFileWriter {
    pub fn try_new(
        file: OutputSink,
        schema: Schema,
        options: &WriterOptions,
    ) -> Result<Self, DiscoParquetError> {
        let props = build_writer_properties(options, &schema);
        let schema = SchemaRef::new(schema);

        Ok(Self {
            writer: Mutex::new(Some(FileEncoder::try_new(
                file,
                Arc::clone(&schema),
                props,
            )?)),
            schema,
        })
    }

    pub fn write_batch(&self, batch: &RecordBatch) -> Result<(), DiscoParquetError> {
        let mut guard = self.writer.lock()?;
        let Some(file) = guard.as_mut() else {
            return Err(DiscoParquetError::WriterClosed);
        };
        // Nothing was written yet, so the writer stays usable.
        check_column_names(&self.schema, batch.schema_ref())?;
        if let Err(err) = check_column_types(&self.schema, batch).and_then(|()| file.write(batch)) {
            // A failed write can leave the file partially written, so drop the writer: later
            // writes then refuse instead of appending onto it, and finalising it would produce a
            // file that reads as though it were complete.
            guard.take();
            return Err(err);
        }
        Ok(())
    }

    /// Finalise the file, writing its footer.
    ///
    /// Idempotent. Closing twice is not an error because `__exit__` on the Python side calls this
    /// unconditionally, so raising here would mask whatever error caused the block to exit early.
    pub fn close(&mut self) -> Result<(), DiscoParquetError> {
        if let Some(file) = self.writer.get_mut()?.take() {
            file.finish()?;
        }
        Ok(())
    }

    /// Close the writer after the producer failed, e.g. on an exception inside a `with` block.
    ///
    /// Sinks that can discard their output ([`OutputSink::discards_on_error`], i.e. object store
    /// uploads) are aborted, so no partial object becomes visible. Others are finalised as by
    /// [`Self::close`]. Idempotent, like `close`.
    pub fn close_after_error(&mut self) -> Result<(), DiscoParquetError> {
        let slot = self.writer.get_mut()?;
        if slot
            .as_ref()
            .is_some_and(|writer| writer.file.inner().discards_on_error())
        {
            return self.abandon();
        }
        self.close()
    }

    pub fn is_closed(&self) -> Result<bool, DiscoParquetError> {
        Ok(self.writer.lock()?.is_none())
    }

    /// Check that data with `schema` could be written: its columns must be the writer's, by name
    /// and position.
    pub fn check_schema(&self, schema: &Schema) -> Result<(), DiscoParquetError> {
        check_column_names(&self.schema, schema)
    }

    /// Give up on the file without finalising it, leaving the writer in the same state as a failed
    /// [`Self::write_batch`]: later writes refuse, and [`Self::close`] is a no-op.
    ///
    /// For callers whose own input failed half-way, e.g. an Arrow stream that errored after some
    /// of its batches were written: finalising would produce a file that reads as complete. No
    /// footer is written, and an object store upload is aborted (blocking until it is).
    pub fn abandon(&self) -> Result<(), DiscoParquetError> {
        self.writer.lock()?.take();
        Ok(())
    }
}

/// How many batches, or slices of one, may wait for a part's encoder before `write_batch` blocks.
const QUEUED_BATCHES_PER_PART: usize = 4;

type PartResult = Result<ParquetMetaData, DiscoParquetError>;

/// A part file encoded on a thread of its own, fed through a bounded channel. `None` on the channel
/// finishes the file; a channel closed without it abandons the file.
struct PartWorker {
    index: usize,
    /// Rows sent to the encoder so far.
    rows: usize,
    /// `None` once the part is finished or abandoned.
    sender: Option<SyncSender<Option<RecordBatch>>>,
    /// Closed once every row is encoded, and only the file is left to finish.
    encoded: Receiver<()>,
    /// The encoder, until it was waited for.
    encoder: Option<JoinHandle<PartResult>>,
}

impl PartWorker {
    fn spawn(mut writer: FileEncoder, index: usize) -> Self {
        let (sender, receiver) = sync_channel(QUEUED_BATCHES_PER_PART);
        let (encoding, encoded) = sync_channel(0);
        // On the runtime's blocking threads, which outlive a part: a fresh thread for every part
        // would also start with a fresh allocator heap, and fault all of its memory in again.
        let encoder = spawn_blocking(move || {
            loop {
                match receiver.recv() {
                    Ok(Some(batch)) => writer.write(&batch)?,
                    Ok(None) => {
                        writer.encode(true)?;
                        drop(encoding);
                        return writer.finish();
                    }
                    Err(_) => return Err(DiscoParquetError::WriterClosed),
                }
            }
        });
        Self {
            index,
            rows: 0,
            sender: Some(sender),
            encoded,
            encoder: Some(encoder),
        }
    }

    /// Queue `batch` for the encoder. Fails with the encoder's error if it stopped on one.
    fn write(&mut self, batch: RecordBatch) -> Result<(), DiscoParquetError> {
        self.rows += batch.num_rows();
        match &self.sender {
            Some(sender) if sender.send(Some(batch)).is_ok() => Ok(()),
            // The encoder only stops reading early on an error.
            _ => Err(self.join().err().unwrap_or(DiscoParquetError::WriterClosed)),
        }
    }

    /// Let the encoder finish the file once it has encoded what is queued.
    fn close_input(&mut self) {
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(None);
        }
    }

    /// Let the encoder finish the file, and return its footer.
    fn finish(mut self) -> PartResult {
        self.close_input();
        self.join()
    }

    /// Wait for the encoder, abandoning the file unless its input was closed.
    fn join(&mut self) -> PartResult {
        self.sender = None;
        let encoder = self.encoder.take().ok_or(DiscoParquetError::WriterClosed)?;
        block_on(encoder)?
    }
}

impl Drop for PartWorker {
    /// Wait for the encoder. A part still being written to is abandoned, one that is full is
    /// finished, like rolling over did before parts were encoded in parallel.
    fn drop(&mut self) {
        let _ = self.join();
    }
}

/// The part files of a [`ParquetDatasetWriter`] being encoded.
struct OpenParts {
    /// Full parts whose encoders are still finishing them, oldest first.
    finishing: VecDeque<PartWorker>,
    /// The part being written to.
    current: PartWorker,
}

/// Where a [`ParquetDatasetWriter`] puts its files.
pub enum DatasetLocation {
    /// A local directory, created if missing.
    Local(PathBuf),
    /// A prefix in an object store. Object stores have no directories, so nothing is created
    /// up front; every file becomes visible only once it is complete.
    Remote {
        store: Arc<dyn ObjectStore>,
        prefix: ObjectPath,
    },
}

/// Lifecycle of the dataset writer's output files: unlike an `Option`, tells "nothing written yet"
/// apart from "closed".
enum DatasetWriterState {
    /// Nothing written yet. The first `write_batch` — or `close`, which still has to emit one
    /// empty output file — opens the first part.
    Unopened,
    Open(OpenParts),
    /// Finalised, or abandoned after a failed write. Either way, no further writes are accepted.
    Closed,
}

struct DatasetWriterProperties {
    file_writer_properties: WriterProperties,
    target_rows_per_file: NonZeroUsize,
    filename_index_digits: Option<usize>,
    num_expected_files: Option<usize>,
    max_concurrent_files: NonZeroUsize,
    max_concurrent_io_ops: NonZeroUsize,
}

pub struct ParquetDatasetWriter {
    location: DatasetLocation,
    state: Mutex<DatasetWriterState>,
    schema: SchemaRef,
    props: DatasetWriterProperties,
    /// File name, inside `output_directory`, of the `_metadata` sidecar written on `close`. `None`
    /// writes no sidecar.
    metadata_sidecar_file: Option<String>,
    /// The footer of every part file finalised so far, in order. Only collected when a sidecar is
    /// going to be written.
    part_metadata: Mutex<Vec<PartFileMetadata>>,
}

impl ParquetDatasetWriter {
    pub fn try_new(
        location: DatasetLocation,
        schema: SchemaRef,
        options: &WriterOptions,
        dataset_options: DatasetWriterOptions,
    ) -> Result<Self, DiscoParquetError> {
        if dataset_options.target_rows_per_file < options.target_rows_per_row_group {
            return Err(DiscoParquetError::InvalidParameters(format!(
                "'target_rows_per_file' can't be less than 'target_rows_per_row_group'! \
                (it was {} vs. {})",
                dataset_options.target_rows_per_file, options.target_rows_per_row_group
            )));
        }

        let props = DatasetWriterProperties {
            file_writer_properties: build_writer_properties(options, &schema),
            target_rows_per_file: dataset_options.target_rows_per_file,
            filename_index_digits: dataset_options.filename_index_digits.or(dataset_options
                .num_expected_files
                .map(|num| num.to_string().len())),
            num_expected_files: dataset_options.num_expected_files,
            max_concurrent_files: dataset_options.max_concurrent_files,
            max_concurrent_io_ops: dataset_options.max_concurrent_io_ops,
        };

        // Create the output directory once, here, rather than each time a part file is opened.
        // It has to exist before the first file is opened, and `close` opens one even when no batch
        // was ever written — but doing it per part file costs a redundant syscall per output file.
        if let DatasetLocation::Local(directory) = &location {
            fs_err::create_dir_all(directory)?;
        }

        Ok(Self {
            location,
            state: Mutex::new(DatasetWriterState::Unopened),
            schema,
            props,
            metadata_sidecar_file: None,
            part_metadata: Mutex::new(Vec::new()),
        })
    }

    /// Also write a `_metadata` sidecar named `file_name` into the dataset directory on `close`.
    ///
    /// The sidecar lists the row groups of every part file (see
    /// [`encode_metadata_sidecar`]), so readers can plan the dataset from a single footer. It is
    /// written only once every part file has been finalised successfully. `file_name` must be a
    /// plain file name: the column chunks' `file_path`s are relative to the directory the sidecar
    /// sits in, which therefore has to be the dataset directory itself.
    pub fn with_metadata_sidecar_file(
        mut self,
        file_name: Option<String>,
    ) -> Result<Self, DiscoParquetError> {
        if let Some(name) = &file_name {
            let mut components = Path::new(name).components();
            if !matches!(
                (components.next(), components.next()),
                (Some(Component::Normal(_)), None)
            ) {
                return Err(DiscoParquetError::InvalidParameters(format!(
                    "'metadata_sidecar_file' must be a plain file name inside the dataset \
                    directory, got '{name}'"
                )));
            }
            // Readers that are not told the sidecar's name list every `.parquet` file as data, so
            // such a name would make the sidecar look like a (row-less, footer-only) data file.
            // This also rules out clashing with a part file, which are all `.parquet` files.
            if Path::new(name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case(DEFAULT_PARQUET_FILE_EXTENSION))
            {
                return Err(DiscoParquetError::InvalidParameters(format!(
                    "'metadata_sidecar_file' must not end in '.parquet', or readers that are not \
                    given its name take it for a data file, got '{name}'"
                )));
            }
        }
        self.metadata_sidecar_file = file_name;
        Ok(self)
    }

    /// `part-{index + 1}[-of-{num_expected_files}].parquet`, the index zero-padded if asked to.
    fn part_file_name(&self, index: usize) -> String {
        let width = self.props.filename_index_digits.unwrap_or(0);
        let suffix =
            (self.props.num_expected_files).map_or_else(String::new, |n| format!("-of-{n}"));
        format!("part-{:0width$}{suffix}.parquet", index + 1)
    }

    /// Create the output file `relative_name` within the dataset: a file in the local directory,
    /// or an upload under the object store prefix. `relative_name` may contain `/`.
    ///
    /// Part files are created through this, and so can any other file that belongs to the dataset.
    /// Whatever is written becomes visible only after [`OutputSink::finish`] for remote datasets;
    /// dropping the sink unfinished aborts the upload.
    pub fn create_output(&self, relative_name: &str) -> Result<OutputSink, DiscoParquetError> {
        match &self.location {
            DatasetLocation::Local(directory) => {
                OutputSink::create_local(directory.join(relative_name))
            }
            DatasetLocation::Remote { store, prefix } => Ok(OutputSink::remote(
                Arc::clone(store),
                child_path(prefix, relative_name),
                self.props.max_concurrent_io_ops,
            )),
        }
    }

    pub fn write_batch(&self, record_batch: &RecordBatch) -> Result<(), DiscoParquetError> {
        // Nothing was written yet, so the writer stays usable.
        self.check_schema(record_batch.schema_ref())?;
        // Hold the lock for the entirety of this call: two concurrent writers must not both decide
        // to roll over to a new file.
        let mut state = self.state.lock()?;

        // Take ownership of the writer, since rolling over means closing and replacing it. The
        // slot is left `Closed` for now so that any failure below leaves the writer unusable: a
        // later `write_batch` then refuses rather than appending onto a half-written file, while
        // `close` stays a no-op and so never masks the original error.
        let mut parts = match std::mem::replace(&mut *state, DatasetWriterState::Closed) {
            DatasetWriterState::Open(parts) => parts,
            DatasetWriterState::Unopened => OpenParts {
                finishing: VecDeque::new(),
                current: self.spawn_part(0)?,
            },
            DatasetWriterState::Closed => return Err(DiscoParquetError::WriterClosed),
        };

        self.write_batch_into(&mut parts, record_batch)?;
        *state = DatasetWriterState::Open(parts);
        Ok(())
    }

    fn spawn_part(&self, index: usize) -> Result<PartWorker, DiscoParquetError> {
        let writer = FileEncoder::try_new(
            self.create_output(&self.part_file_name(index))?,
            Arc::clone(&self.schema),
            self.props.file_writer_properties.clone(),
        )?;
        Ok(PartWorker::spawn(writer, index))
    }

    /// Queue `record_batch` for the current part, rolling over to fresh parts whenever
    /// `target_rows_per_file` is reached.
    fn write_batch_into(
        &self,
        parts: &mut OpenParts,
        record_batch: &RecordBatch,
    ) -> Result<(), DiscoParquetError> {
        check_column_types(&self.schema, record_batch)?;
        let target_rows_per_file = self.props.target_rows_per_file.get();
        let total_rows = record_batch.num_rows();
        let mut offset = 0;
        while offset < total_rows {
            let capacity_left = target_rows_per_file.saturating_sub(parts.current.rows);
            if capacity_left == 0 {
                // Only roll over once there are rows for the next part: closing never leaves an
                // empty last part behind.
                self.roll_over(parts)?;
                continue;
            }
            let rows = (total_rows - offset).min(capacity_left);
            parts.current.write(if rows == total_rows {
                record_batch.clone()
            } else {
                record_batch.slice(offset, rows)
            })?;
            if rows == capacity_left {
                // Full: the encoder can finish the file while the caller produces more rows.
                parts.current.close_input();
            }
            offset += rows;
        }
        Ok(())
    }

    /// Let the current part's encoder finish its file, and open the next part. Waits for the
    /// oldest parts if more than [`DatasetWriterOptions::max_concurrent_files`] would be encoded at
    /// once.
    fn roll_over(&self, parts: &mut OpenParts) -> Result<(), DiscoParquetError> {
        let next = self.spawn_part(parts.current.index + 1)?;
        let full = std::mem::replace(&mut parts.current, next);
        if let Some(previous) = parts.finishing.back() {
            let _ = previous.encoded.recv();
        }
        parts.finishing.push_back(full);
        while parts.finishing.len() >= self.props.max_concurrent_files.get() {
            if let Some(oldest) = parts.finishing.pop_front() {
                self.finish_part(oldest)?;
            }
        }
        Ok(())
    }

    /// Finish every part, in order, keeping their footers if a metadata sidecar is to be written.
    fn finish_parts(&self, parts: OpenParts) -> Result<(), DiscoParquetError> {
        let OpenParts { finishing, current } = parts;
        for part in finishing.into_iter().chain([current]) {
            self.finish_part(part)?;
        }
        Ok(())
    }

    /// Wait for `part`'s file to be finished, keeping its footer if a metadata sidecar is to be
    /// written.
    fn finish_part(&self, part: PartWorker) -> Result<(), DiscoParquetError> {
        let index = part.index;
        let metadata = part.finish()?;
        if self.metadata_sidecar_file.is_some() {
            self.part_metadata.lock()?.push(PartFileMetadata {
                // Relative to the dataset directory, which is what `file_path` in the sidecar means.
                relative_path: self.part_file_name(index),
                // The sidecar has no page indexes; don't hold them for every part until `close`.
                metadata: metadata.into_builder().set_page_index(None).build(),
            });
        }
        Ok(())
    }

    /// Encode and write the metadata sidecar, if one was requested, from the footers of all part
    /// files. Called once every part file has been finalised.
    fn write_metadata_sidecar(&mut self) -> Result<(), DiscoParquetError> {
        let Some(file_name) = &self.metadata_sidecar_file else {
            return Ok(());
        };
        let parts = std::mem::take(self.part_metadata.get_mut()?);
        // Dropped unfinished on an error, the sink removes the file or aborts the upload.
        let mut sink = self.create_output(file_name)?;
        sink.write_all(&encode_metadata_sidecar(parts)?)?;
        sink.finish()
    }

    /// Finalise the dataset, writing the footer of the currently open file and then, if requested,
    /// the metadata sidecar.
    ///
    /// Idempotent. Closing twice is not an error because `__exit__` on the Python side calls this
    /// unconditionally, so raising here would mask whatever error caused the block to exit early.
    pub fn close(&mut self) -> Result<(), DiscoParquetError> {
        // Replace in a statement of its own so the borrow of `self.state` ends before
        // `spawn_part` needs to borrow `self` again.
        let previous = std::mem::replace(self.state.get_mut()?, DatasetWriterState::Closed);
        match previous {
            DatasetWriterState::Open(parts) => self.finish_parts(parts)?,
            // Not a single row was written, but still emit one empty output file: downstream
            // workflows generally expect a dataset directory to exist and to be readable.
            DatasetWriterState::Unopened => {
                self.finish_part(self.spawn_part(0)?)?;
            }
            // Already closed, or abandoned after a failed write: either way there is no complete
            // dataset to describe, so no sidecar is written.
            DatasetWriterState::Closed => return Ok(()),
        }
        self.write_metadata_sidecar()
    }

    /// Close the dataset after the producer failed, e.g. on an exception inside a `with` block.
    ///
    /// For an object store dataset the currently open part is aborted, so no partial object
    /// becomes visible. A local dataset keeps the rows written so far, as it always has: the open
    /// part is finalised. Either way no empty part is created and no metadata sidecar is written,
    /// since the dataset is incomplete and a sidecar would present it as complete. Parts that were
    /// already completed when rolling over stay. Idempotent.
    pub fn close_after_error(&mut self) -> Result<(), DiscoParquetError> {
        if matches!(self.location, DatasetLocation::Remote { .. }) {
            return self.abandon();
        }
        let previous = std::mem::replace(self.state.get_mut()?, DatasetWriterState::Closed);
        match previous {
            DatasetWriterState::Open(parts) => self.finish_parts(parts),
            _ => Ok(()),
        }
    }

    pub fn is_closed(&self) -> Result<bool, DiscoParquetError> {
        Ok(matches!(*self.state.lock()?, DatasetWriterState::Closed))
    }

    /// Check that data with `schema` could be written: its columns must be the writer's, by name
    /// and position.
    pub fn check_schema(&self, schema: &Schema) -> Result<(), DiscoParquetError> {
        check_column_names(&self.schema, schema)
    }

    /// Give up on the currently open file without finalising it, leaving the writer in the same
    /// state as a failed [`Self::write_batch`]: later writes refuse, and [`Self::close`] is a no-op.
    ///
    /// For callers whose own input failed half-way, e.g. an Arrow stream that errored after some
    /// of its batches were written: finalising would produce a file that reads as complete. No
    /// footer is written, and an object store upload of the open part is aborted.
    pub fn abandon(&self) -> Result<(), DiscoParquetError> {
        *self.state.lock()? = DatasetWriterState::Closed;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;

    const VALUE_LEN: usize = 8 * 1024 * 1024;
    const NUM_ROWS: usize = 4;

    fn options() -> WriterOptions {
        WriterOptions {
            writer_version: crate::parquet::constants::DEFAULT_WRITER_VERSION,
            target_rows_per_row_group: crate::parquet::constants::DEFAULT_NUM_ROWS_PER_ROW_GROUP,
            column_compression: None,
            compression: Some(crate::parquet::constants::DEFAULT_COMPRESSION),
            statistics_enabled: None,
            // The library's own defaults. Leaving these unset means *unbounded* truncation, which
            // for 8 MiB values would store them whole in the min/max statistics and swamp the
            // encoding effect this test is about.
            statistics_truncate_length: Some(
                crate::parquet::constants::DEFAULT_STATISTICS_TRUNCATE_LENGTH,
            ),
            column_index_truncate_length: Some(
                crate::parquet::constants::DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
            ),
            data_page_size_limit: None,
            dictionary_page_size_limit: None,
            coerce_types: None,
        }
    }

    /// One distinct, incompressible value repeated. Any size reduction can only come from the
    /// encoder recognising the repetition.
    fn repeated_large_values() -> RecordBatch {
        let mut state: u64 = 0x2545F4914F6CDD1D;
        let value: String = std::iter::repeat_with(|| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (b'!' + (state % 90) as u8) as char
        })
        .take(VALUE_LEN)
        .collect();
        let array: ArrayRef = Arc::new(StringArray::from(vec![value.as_str(); NUM_ROWS]));
        let schema = Arc::new(Schema::new(vec![Field::new("A", DataType::Utf8, false)]));
        RecordBatch::try_new(schema, vec![array]).unwrap()
    }

    fn written_size(options: &WriterOptions) -> usize {
        let batch = repeated_large_values();
        let mut buffer: Vec<u8> = Vec::new();
        let mut writer = ArrowWriter::try_new(
            &mut buffer,
            batch.schema(),
            Some(build_writer_properties(options, batch.schema().as_ref())),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buffer.len()
    }

    /// With the default limits, a column of large repeated values starts dictionary-encoded, and
    /// the dictionary is abandoned once it outgrows its limit. Its page is still written, though,
    /// so it costs one full copy of the value. Since arrow-rs 60 the values after the fallback
    /// share a single DELTA_BYTE_ARRAY data page, which deduplicates them by prefix, so they cost
    /// one more copy. That makes two in total. (arrow-rs 59 gave each value larger than the data
    /// page size limit its own page, and DELTA_BYTE_ARRAY resets its prefix state at every page
    /// boundary, so nothing was deduplicated and the output was the full raw size.) Getting down to
    /// a single copy still needs the dictionary page size limit raised.
    ///
    /// This test exists so that a future arrow-rs upgrade which changes the behaviour again is
    /// noticed here rather than in the output size of real datasets.
    #[test]
    fn large_repeated_values_need_a_raised_page_or_dictionary_limit() {
        let raw = NUM_ROWS * VALUE_LEN;

        // The dictionary has to hold every distinct value. Parquet encodes one entry as a 4 byte
        // length prefix plus the value's bytes and abandons the dictionary once that estimate
        // exceeds the limit, so one distinct value needs `VALUE_LEN + 4`. The estimate also counts
        // the index buffer as it grows, so exactly `VALUE_LEN + 4` crosses the limit partway through
        // the batch and the remaining values still fall back; `VALUE_LEN + 8` is the measured
        // minimum. 1 KiB of slack keeps this off that boundary without being a blanket "×2".
        let sized_for_one_value = NonZeroUsize::new(VALUE_LEN + 4 + 1024).unwrap();

        // With the arrow-rs defaults: the abandoned dictionary page plus one deduplicated
        // DELTA_BYTE_ARRAY page, i.e. about two copies of the value.
        let default_size = written_size(&options());
        assert!(
            (2 * VALUE_LEN - VALUE_LEN / 10..2 * VALUE_LEN + VALUE_LEN / 10)
                .contains(&default_size),
            "expected about two {VALUE_LEN} byte copies at default limits, \
             got {default_size} for {raw} raw bytes"
        );

        // Sized to the dictionary, output collapses to a single copy of the value plus indices.
        // `data_page_size_limit` is the other lever, but only helps with the dictionary disabled:
        // with it enabled and overflowing you pay for the dictionary page *and* the fallback data,
        // so it is documented rather than asserted here.
        let size = written_size(&WriterOptions {
            dictionary_page_size_limit: Some(sized_for_one_value),
            ..options()
        });
        assert!(
            size < VALUE_LEN + VALUE_LEN / 10,
            "expected output to collapse to about one {VALUE_LEN} byte copy, \
             got {size} for {raw} raw bytes"
        );
    }
}
