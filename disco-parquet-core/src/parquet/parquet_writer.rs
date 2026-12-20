use crate::errors::DiscoParquetError;
use crate::parquet::constants::DEFAULT_PARQUET_FILE_EXTENSION;
use crate::parquet::metadata_sidecar::{PartFileMetadata, encode_metadata_sidecar};
use crate::parquet::output_sink::{FinishWrite, OutputSink, child_path};
use crate::utils::runtime::runtime_handle;
use arrow::array::RecordBatch;
use arrow::datatypes::{Metadata, Schema, SchemaRef};
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::Compression;
use parquet::file::metadata::{KeyValue, ParquetMetaData};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};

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
}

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
    let names = |schema: &Schema| {
        schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>()
    };
    let (expected, actual) = (names(expected), names(actual));
    if expected != actual {
        return Err(DiscoParquetError::InvalidParameters(format!(
            "the data's columns {actual:?} do not match the writer's schema columns {expected:?}"
        )));
    }
    Ok(())
}

pub struct ParquetFileWriter<W: Write + Send> {
    pub writer: Mutex<Option<ArrowWriter<W>>>,
    schema: SchemaRef,
}

impl<W: FinishWrite> ParquetFileWriter<W> {
    pub fn try_new(
        file: W,
        schema: Schema,
        options: &WriterOptions,
    ) -> Result<Self, DiscoParquetError> {
        let props = build_writer_properties(options, &schema);
        let schema = SchemaRef::new(schema);

        Ok(Self {
            writer: Mutex::new(Some(ArrowWriter::try_new_with_options(
                file,
                Arc::clone(&schema),
                ArrowWriterOptions::new().with_properties(props),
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
        check_column_names(&self.schema, &batch.schema())?;
        if let Err(err) = file.write(batch) {
            // A failed write can leave the file partially written, so drop the writer: later
            // writes then refuse instead of appending onto it, and finalising it would produce a
            // file that reads as though it were complete.
            guard.take();
            return Err(err.into());
        }
        Ok(())
    }

    /// Finalise the file, writing its footer.
    ///
    /// Idempotent. Closing twice is not an error because `__exit__` on the Python side calls this
    /// unconditionally, so raising here would mask whatever error caused the block to exit early.
    pub fn close(&mut self) -> Result<(), DiscoParquetError> {
        if let Some(file) = self.writer.get_mut()?.take() {
            // `into_inner` writes the footer, like `close`, but hands back the sink so that it can
            // make the file visible (complete an object store upload).
            file.into_inner()?.finish()?;
        }
        Ok(())
    }

    /// Close the writer after the producer failed, e.g. on an exception inside a `with` block.
    ///
    /// Sinks that can discard their output ([`FinishWrite::discards_on_error`], i.e. object store
    /// uploads) are aborted, so no partial object becomes visible. Others are finalised as by
    /// [`Self::close`]. Idempotent, like `close`.
    pub fn close_after_error(&mut self) -> Result<(), DiscoParquetError> {
        let slot = self.writer.get_mut()?;
        if slot
            .as_ref()
            .is_some_and(|writer| writer.inner().discards_on_error())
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

// TODO: Move this somewhere else
// TODO: Generalize this over any Integer
pub trait Log10Ceil {
    fn log10_ceil(self) -> Self;
}

impl Log10Ceil for usize {
    /// Returns 0 for an input of 0, whose logarithm is undefined. `ilog10` would panic there.
    fn log10_ceil(self) -> Self {
        // Calculate floor(log10(n)) using integer division
        let Some(floor_log10) = self.checked_ilog10() else {
            return 0;
        };

        // Check if n is exactly a power of 10
        if self == 10_usize.pow(floor_log10) {
            floor_log10 as Self
        } else {
            // Otherwise, add 1 for ceiling
            (floor_log10 + 1) as Self
        }
    }
}

pub struct IndexedWriter {
    pub writer: ArrowWriter<OutputSink>,
    pub index: usize,
}

impl IndexedWriter {
    /// Write the footer and make the part file visible, returning the footer.
    ///
    /// `ArrowWriter::finish` hands back the footer but keeps the sink, and `into_inner` would write
    /// the footer a second time, so the sink is completed in place.
    fn finish(mut self) -> Result<ParquetMetaData, DiscoParquetError> {
        let metadata = self.writer.finish()?;
        self.writer.inner_mut().finish_in_place()?;
        Ok(metadata)
    }
}

/// How many part files a [`ParquetDatasetWriter`] encodes at once, each on a thread of its own: the
/// one being written to, and those full ones still being finished. Each holds a row group in
/// progress. With 1, the current part is still encoded on a thread of its own, while the caller
/// produces the next batches.
///
/// Writing 8 parts of 250 k rows (8 columns, row groups of 128 k rows): 581 ms with 1, 386 ms with
/// 2 and 277 ms with 4, for 576, 719 and 983 ms of CPU and 96, 165 and 227 MiB of peak memory. The
/// extra CPU is mostly the kernel's, faulting in the memory of the additional row groups.
const MAX_PARTS_IN_FLIGHT: usize = 2;
/// How many batches, or slices of one, may wait for a part's encoder before `write_batch` blocks.
const QUEUED_BATCHES_PER_PART: usize = 4;

type PartResult = Result<ParquetMetaData, DiscoParquetError>;

/// A part file encoded on a thread of its own, fed through a bounded channel.
struct PartWorker {
    index: usize,
    /// Rows sent to the encoder so far.
    rows: usize,
    /// `None` once the part is full: the encoder then finishes the file.
    sender: Option<SyncSender<RecordBatch>>,
    /// Set when the file is abandoned: the encoder then drops it unfinished.
    abort: Arc<AtomicBool>,
    /// Where the encoder reports how it ended.
    result: Option<Receiver<PartResult>>,
}

impl PartWorker {
    fn spawn(writer: IndexedWriter) -> Self {
        let index = writer.index;
        let (sender, receiver) = sync_channel::<RecordBatch>(QUEUED_BATCHES_PER_PART);
        let abort = Arc::new(AtomicBool::new(false));
        let aborted = Arc::clone(&abort);
        let (report, result) = sync_channel(1);
        // On the runtime's blocking threads, which outlive a part: a fresh thread for every part
        // would also start with a fresh allocator heap, and fault all of its memory in again.
        drop(runtime_handle().spawn_blocking(move || {
            let encode = || {
                let mut writer = writer;
                for batch in receiver {
                    if aborted.load(Ordering::Acquire) {
                        break;
                    }
                    writer.writer.write(&batch)?;
                }
                if aborted.load(Ordering::Acquire) {
                    return Err(DiscoParquetError::WriterClosed);
                }
                writer.finish()
            };
            let _ = report.send(encode());
        }));
        Self {
            index,
            rows: 0,
            sender: Some(sender),
            abort,
            result: Some(result),
        }
    }

    /// Queue `batch` for the encoder. Fails with the encoder's error if it stopped on one.
    fn write(&mut self, batch: RecordBatch) -> Result<(), DiscoParquetError> {
        self.rows += batch.num_rows();
        match &self.sender {
            Some(sender) if sender.send(batch).is_ok() => Ok(()),
            // The encoder only stops reading early on an error.
            _ => Err(self.join().err().unwrap_or(DiscoParquetError::WriterClosed)),
        }
    }

    /// Let the encoder finish the file, and return its footer.
    fn finish(mut self) -> PartResult {
        self.join()
    }

    fn join(&mut self) -> PartResult {
        self.sender = None;
        let result = self.result.take().ok_or(DiscoParquetError::WriterClosed)?;
        result.recv().unwrap_or_else(|_| {
            Err(std::io::Error::other(format!(
                "the encoder of part file {} panicked",
                self.index + 1
            ))
            .into())
        })
    }
}

impl Drop for PartWorker {
    /// Wait for the encoder. A part still being written to is abandoned, one that is full is
    /// finished, like rolling over did before parts were encoded in parallel.
    fn drop(&mut self) {
        if self.sender.is_some() {
            self.abort.store(true, Ordering::Release);
        }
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

/// Lifecycle of the dataset writer's current output file.
///
/// A bare `Option<IndexedWriter>` cannot express this: `None` would mean both "no batch written
/// yet" and "already closed". That conflation made `is_closed` report `true` for a brand-new
/// writer, and let `write_batch` after `close` silently reopen and truncate the first part file.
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
        directory: PathBuf,
        schema: SchemaRef,
        options: &WriterOptions,
        dataset_options: DatasetWriterOptions,
    ) -> Result<Self, DiscoParquetError> {
        Self::try_new_at(
            DatasetLocation::Local(directory),
            schema,
            options,
            dataset_options,
        )
    }

    /// Like [`Self::try_new`], but writing to any [`DatasetLocation`], e.g. an object store prefix.
    pub fn try_new_at(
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
                .map(|num| (num + 1).log10_ceil())),
            num_expected_files: dataset_options.num_expected_files,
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

    fn part_file_name(
        index: usize,
        index_padding: Option<usize>,
        total_files: Option<usize>,
    ) -> String {
        let suffix_str = match total_files {
            Some(total_fs) => format!("-of-{total_fs}"),
            None => String::new(),
        };
        let part_number = index + 1;
        let part_index_str = match index_padding {
            Some(padding) => format!("{part_number:0padding$}"),
            None => part_number.to_string(),
        };
        format!("part-{part_index_str}{suffix_str}.parquet")
    }

    /// Create the output file `relative_name` within the dataset: a file in the local directory,
    /// or an upload under the object store prefix. `relative_name` may contain `/`.
    ///
    /// Part files are created through this, and so can any other file that belongs to the dataset.
    /// Whatever is written becomes visible only after [`FinishWrite::finish`] for remote datasets;
    /// dropping the sink unfinished aborts the upload.
    pub fn create_output(&self, relative_name: &str) -> Result<OutputSink, DiscoParquetError> {
        match &self.location {
            // Unbuffered on purpose: arrow-rs already wraps every sink in a `BufWriter`
            // (`TrackedWrite`), so a second buffer here only copied the bytes once more.
            DatasetLocation::Local(directory) => {
                OutputSink::create_local(directory.join(relative_name))
            }
            DatasetLocation::Remote { store, prefix } => Ok(OutputSink::remote(
                Arc::clone(store),
                child_path(prefix, relative_name),
            )),
        }
    }

    pub fn try_get_indexed_writer(&self, index: usize) -> Result<IndexedWriter, DiscoParquetError> {
        Ok(IndexedWriter {
            writer: ArrowWriter::try_new(
                self.create_output(&Self::part_file_name(
                    index,
                    self.props.filename_index_digits,
                    self.props.num_expected_files,
                ))?,
                Arc::clone(&self.schema),
                Some(self.props.file_writer_properties.clone()),
            )?,
            index,
        })
    }

    pub fn write_batch(&self, record_batch: &RecordBatch) -> Result<(), DiscoParquetError> {
        // Nothing was written yet, so the writer stays usable.
        self.check_schema(&record_batch.schema())?;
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
        Ok(PartWorker::spawn(self.try_get_indexed_writer(index)?))
    }

    /// Queue `record_batch` for the current part, rolling over to fresh parts whenever
    /// `target_rows_per_file` is reached.
    fn write_batch_into(
        &self,
        parts: &mut OpenParts,
        record_batch: &RecordBatch,
    ) -> Result<(), DiscoParquetError> {
        // The encoders run on other threads, so a batch they would refuse is refused here, while
        // the caller still waits for the outcome. This is the check `ArrowWriter::write` makes.
        for (field, column) in self.schema.fields().iter().zip(record_batch.columns()) {
            if !field.data_type().equals_datatype(column.data_type()) {
                return Err(DiscoParquetError::InvalidParameters(format!(
                    "Incompatible type. Field '{}' has type {}, array has type {}",
                    field.name(),
                    field.data_type(),
                    column.data_type()
                )));
            }
        }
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
            offset += rows;
        }
        Ok(())
    }

    /// Let the current part's encoder finish its file, and open the next part. Waits for the
    /// oldest parts if more than [`MAX_PARTS_IN_FLIGHT`] would be encoded at once.
    fn roll_over(&self, parts: &mut OpenParts) -> Result<(), DiscoParquetError> {
        let next = self.spawn_part(parts.current.index + 1)?;
        let mut full = std::mem::replace(&mut parts.current, next);
        full.sender = None;
        parts.finishing.push_back(full);
        while parts.finishing.len() >= MAX_PARTS_IN_FLIGHT {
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
            // Relative to the dataset directory, which is what `file_path` in the sidecar means.
            let relative_path = Self::part_file_name(
                index,
                self.props.filename_index_digits,
                self.props.num_expected_files,
            );
            self.part_metadata.lock()?.push(PartFileMetadata {
                relative_path,
                metadata,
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
        let bytes = encode_metadata_sidecar(&parts)?;
        self.put_metadata_sidecar(file_name, &bytes)
    }

    /// Store the encoded sidecar as `file_name` in the dataset, locally or in the object store.
    fn put_metadata_sidecar(&self, file_name: &str, bytes: &[u8]) -> Result<(), DiscoParquetError> {
        let mut sink = self.create_output(file_name)?;
        let written = sink
            .write_all(bytes)
            .map_err(DiscoParquetError::from)
            .and_then(|()| sink.finish());
        if written.is_err()
            && let DatasetLocation::Local(directory) = &self.location
        {
            // Don't leave a truncated sidecar behind for readers to trip over. (An upload that
            // failed is aborted by the sink and never becomes visible.)
            let _ = fs_err::remove_file(directory.join(file_name));
        }
        written
    }

    /// Finalise the dataset, writing the footer of the currently open file and then, if requested,
    /// the metadata sidecar.
    ///
    /// Idempotent. Closing twice is not an error because `__exit__` on the Python side calls this
    /// unconditionally, so raising here would mask whatever error caused the block to exit early.
    pub fn close(&mut self) -> Result<(), DiscoParquetError> {
        // Replace in a statement of its own so the borrow of `self.state` ends before
        // `try_get_indexed_writer` needs to borrow `self` again.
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
        if let DatasetWriterState::Open(parts) = previous {
            let OpenParts { finishing, current } = parts;
            for part in finishing.into_iter().chain([current]) {
                part.finish()?;
            }
        }
        Ok(())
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
