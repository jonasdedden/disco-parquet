use crate::errors::{DiscoParquetError, IntoPyResult};
use crate::parquet::parquet_dataset::{
    PyDatasetSource, PyUseMetadataFileParam, reject_storage_options,
};
use crate::parquet::write_options::{
    PyColumnPath, PyCompression, PyEnabledStatistics, PyWriterVersion,
};
use crate::utils::pyarrow::PyArrow;
use arrow::array::{RecordBatch, RecordBatchReader};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::ffi_stream::RecordBatchStreamReader;
use arrow::pyarrow::FromPyArrow;
use disco_parquet_core::parquet::constants::{
    DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH, DEFAULT_COMPRESSION, DEFAULT_METADATA_FILE_NAME,
    DEFAULT_NUM_ROWS_PER_FILE, DEFAULT_NUM_ROWS_PER_ROW_GROUP, DEFAULT_STATISTICS_TRUNCATE_LENGTH,
    DEFAULT_WRITER_VERSION,
};
use disco_parquet_core::parquet::output_sink::{FinishWrite, OutputSink};
use disco_parquet_core::parquet::parquet_writer::{
    DatasetLocation, DatasetWriterOptions, ParquetDatasetWriter, ParquetFileWriter, WriterOptions,
};
use disco_parquet_core::storage::{is_url, store_from_url};
#[cfg(feature = "experimental-inspect")]
use pyo3::inspect::PyStaticExpr;
use pyo3::types::PyAnyMethods;
use pyo3::{
    Borrowed, FromPyObject, Py, PyAny, PyErr, PyResult, Python, intern, pyclass, pymethods,
};
#[cfg(feature = "experimental-inspect")]
use pyo3::{type_hint_identifier, type_hint_subscript, type_hint_union};
use pyo3_io::PyBinaryWrite;
use std::collections::HashMap;
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::PathBuf;

/// Where a `ParquetFileWriter` writes to: a local file or object store upload, or a binary Python
/// file-like object. Arrow's 8 KiB buffer is fine for local files, but still sends thousands of
/// writes across the Python boundary. Batch only those writes, up to a typical Parquet page.
enum PyFileWriter {
    Sink(OutputSink),
    FileLike(std::io::BufWriter<PyBinaryWrite>),
}

impl Write for PyFileWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Sink(sink) => sink.write(buf),
            Self::FileLike(file) => file.write(buf),
        }
    }

    fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Sink(sink) => sink.write_all(buf),
            Self::FileLike(file) => file.write_all(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Sink(sink) => sink.flush(),
            Self::FileLike(file) => file.flush(),
        }
    }
}

impl FinishWrite for PyFileWriter {
    fn finish(self) -> Result<(), DiscoParquetError> {
        match self {
            Self::Sink(sink) => sink.finish(),
            // Drain the Rust buffer and propagate errors without closing the caller's file. On an
            // error, `into_parts` drops the buffer without trying to write it a second time.
            Self::FileLike(file) => match file.into_inner() {
                Ok(_) => Ok(()),
                Err(err) => {
                    let (err, file) = err.into_parts();
                    drop(file.into_parts());
                    Err(err.into())
                }
            },
        }
    }

    fn discards_on_error(&self) -> bool {
        match self {
            Self::Sink(sink) => sink.discards_on_error(),
            Self::FileLike(_) => false,
        }
    }
}

/// Convert the Python-facing writer keyword arguments into core [`WriterOptions`].
///
/// The Python API deliberately keeps flat keyword arguments — that is the natural interface for an
/// extension module, and options objects would only get in the way there — so the grouping happens
/// here, at the boundary, and every writer entry point shares this one conversion.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_writer_options(
    writer_version: PyWriterVersion,
    target_rows_per_row_group: NonZeroUsize,
    column_compression: Option<HashMap<PyColumnPath, PyCompression>>,
    compression: Option<PyCompression>,
    statistics_enabled: Option<PyEnabledStatistics>,
    statistics_truncate_length: Option<NonZeroUsize>,
    column_index_truncate_length: Option<NonZeroUsize>,
    data_page_size_limit: Option<NonZeroUsize>,
    dictionary_page_size_limit: Option<NonZeroUsize>,
    coerce_types: Option<bool>,
) -> WriterOptions {
    WriterOptions {
        writer_version: writer_version.into(),
        target_rows_per_row_group,
        column_compression: column_compression.map(|compression| {
            compression
                .into_iter()
                .map(|(key, value)| (key.0, value.0))
                .collect()
        }),
        compression: compression.map(|item| item.0),
        statistics_enabled: statistics_enabled.map(std::convert::Into::into),
        statistics_truncate_length,
        column_index_truncate_length,
        data_page_size_limit,
        dictionary_page_size_limit,
        coerce_types,
    }
}

/// What `ParquetFileWriter(file)` accepts: a local path or URL, or a binary file-like object.
pub enum PyFileWriterInput {
    /// A path, or a URL: a `str` is extracted as a `PathBuf`, which keeps its text as given.
    Path(PathBuf),
    FileLike(PyBinaryWrite),
}

impl<'a, 'py> FromPyObject<'a, 'py> for PyFileWriterInput {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: PyStaticExpr = type_hint_union!(
        <PathBuf as FromPyObject<'_, '_>>::INPUT_TYPE,
        type_hint_subscript!(
            type_hint_identifier!("_typeshed", "SupportsWrite"),
            type_hint_identifier!("builtins", "bytes")
        )
    );

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if let Ok(path) = obj.extract::<PathBuf>() {
            return Ok(Self::Path(path));
        }
        // Rejects text streams, closed files and ones that are not writable, before anything
        // has been written.
        Ok(Self::FileLike(PyBinaryWrite::py_new(obj.to_owned())?))
    }
}

/// An Arrow stream, imported through `__arrow_c_stream__` (or pyarrow's `_export_to_c` for a
/// `pyarrow.RecordBatchReader` that predates the PyCapsule interface).
///
/// No `requested_schema` is passed: like a batch given to `write_batch`, every batch is checked
/// against the writer's schema by the writer itself, so both paths fail the same way.
pub struct PyArrowStream(RecordBatchStreamReader);

impl<'a, 'py> FromPyObject<'a, 'py> for PyArrowStream {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: PyStaticExpr = type_hint_union!(
        type_hint_identifier!("pyarrow", "Table"),
        type_hint_identifier!("disco.parquet.protocols", "ArrowStreamExportable")
    );

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        Ok(Self(RecordBatchStreamReader::from_pyarrow_bound(&obj)?))
    }
}

/// Anything `write` accepts: an Arrow stream, or a single record batch.
///
/// An object exporting both `__arrow_c_stream__` and `__arrow_c_array__` (a `pyarrow.RecordBatch`,
/// for one) is read as a stream, which yields the same rows.
pub enum PyWriteData {
    Stream(RecordBatchStreamReader),
    Batch(RecordBatch),
}

impl<'a, 'py> FromPyObject<'a, 'py> for PyWriteData {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: PyStaticExpr = type_hint_union!(
        type_hint_identifier!("pyarrow", "RecordBatch"),
        type_hint_identifier!("pyarrow", "Table"),
        type_hint_identifier!("disco.parquet.protocols", "ArrowArrayExportable"),
        type_hint_identifier!("disco.parquet.protocols", "ArrowStreamExportable")
    );

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if obj.hasattr(intern!(obj.py(), "__arrow_c_stream__"))? {
            Ok(Self::Stream(RecordBatchStreamReader::from_pyarrow_bound(
                &obj,
            )?))
        } else {
            Ok(Self::Batch(RecordBatch::from_pyarrow_bound(&obj)?))
        }
    }
}

/// Write every batch of `stream` with `write_batch`, the very function a single `write_batch`
/// call goes through, so batches are validated, split and written exactly as they are there.
///
/// Meant to run detached from the GIL. A producer backed by Python objects (a
/// `pyarrow.RecordBatchReader` over a generator, say) takes the GIL itself inside its callback, so
/// pulling from it needs no GIL here, and other Python threads can run while batches are encoded.
///
/// If the stream itself fails part-way, `abandon` leaves the writer exactly as a failed
/// `write_batch` does: the rows already written must not be finalised as if they were complete.
fn write_stream(
    stream: RecordBatchStreamReader,
    check_schema: impl FnOnce(&Schema) -> Result<(), DiscoParquetError>,
    write_batch: impl Fn(&RecordBatch) -> Result<(), DiscoParquetError>,
    abandon: impl FnOnce() -> Result<(), DiscoParquetError>,
) -> Result<(), DiscoParquetError> {
    // Up front, so that a stream of the wrong shape fails even when it has no batches.
    check_schema(&stream.schema())?;
    for batch in stream {
        match batch {
            Ok(batch) => write_batch(&batch)?,
            Err(err) => {
                abandon()?;
                return Err(err.into());
            }
        }
    }
    Ok(())
}

/// Writer interface for a single Parquet file.
///
/// This allows you to write Parquet files that are larger than memory.
///
/// This writer will buffer rows internally and/or split given RecordBatches to always ensure that
/// the given `target_rows_per_row_group` can be ensured, even across multiple `.write_batch` calls.
///
/// Finalizing the writer can lead to the last row group having less than expected rows,
/// if you didn't write enough rows to allow for this.
///
/// Always make sure to use this writer as a context manager, since omitting a final call to
/// `.close()` (which the context manager will do automatically) will have a high probability of
/// broken output.
///
/// Examples:
///     ```python
///     path: pathlib.Path
///     schema: pyarrow.Schema
///     record_batch: pyarrow.RecordBatch
///     with ParquetFileWriter(path, schema) as writer:
///         writer.write_batch(record_batch)
///     ```
///     or
///     ```python
///     buffer: io.BytesIO
///     schema: pyarrow.Schema
///     record_batch: pyarrow.RecordBatch
///     with ParquetFileWriter(buffer, schema) as writer:
///         writer.write_batch(record_batch)
///     ```
///
/// ---
///
/// `__init__`: Initialize a new ParquetFileWriter.
///
/// Args:
///     file: Where to write the file: a local path, a binary file-like object, or a URL such as
///         `"s3://bucket/path/file.parquet"`. Supported URL schemes are `s3://`, `gs://`,
///         `az://`/`abfs://`/`abfss://`, `file://` and `memory://` (`http(s)://` is accepted too,
///         but HTTP stores cannot take the multipart upload a file larger than 10 MiB needs). A
///         URL is uploaded while it is written, with a multipart upload once it outgrows a 10 MiB
///         buffer, so memory use stays bounded. The object only becomes visible when `close()`
///         completes the upload. If writing fails, or the `with` block exits with an exception,
///         the upload is aborted instead, so no partial object is left behind. A file-like object
///         needs a `write()` taking `bytes` (`flush()` is called if it has one); a text-mode
///         stream or one that cannot be written raises `TypeError`, a closed file `ValueError`,
///         before anything is written.
///     schema: The schema in which the RecordBatches are encoded in.
///     storage_options: Options for the object store of a URL `file`, passed to its
///         `object_store` builder, e.g. `{"aws_region": "eu-west-1", "aws_endpoint":
///         "http://localhost:9000"}`. Credentials not given here are read from the environment.
///         Not allowed for any other `file`.
///     writer_version: Which parquet version will be written. Currently available are V1_0
///         and V2_0, while libraries such as `pyarrow` & others seem to default to version 2, as
///         this can have significant benefits on both compression and performance metrics.
///         Defaults to `V2_0`.
///     target_rows_per_row_group: How many rows each row group ideally shall have.
///         Defaults to 5120.
///     column_compression: Which compression to use for which column. Has precedence over
///         `compression` if that's also used. If `None` (and `compression` is also `None`), no
///         compression will be used.
///     compression: Which compression to use for all columns. Can be overridden for specific
///         columns with `column_compression`. If `None`, no compression will be used.
///         Defaults to `SNAPPY`.
///     statistics_enabled: Sets default statistics level for all columns (defaults to `PAGE`).
///     statistics_truncate_length: Sets the max length of min/max value fields for page or row
///         group level statistics, if enabled (when `statistics_enabled` is set to `CHUNK` or
///         `PAGE`).
///         `None` means that there will be no limit. Defaults to 1024.
///     column_index_truncate_length: Sets the max length of min/max value fields for column index,
///         if enabled (when `statistics_enabled` is set to `PAGE`).
///         `None` means that there will be no limit. Defaults to 1024.
///     data_page_size_limit: Size at which a data page is flushed, defaulting to arrow-rs's 1 MiB.
///         Raise this above your largest expected value if a column holds values bigger than the
///         limit: each such value then occupies its own page, which stops `DELTA_BYTE_ARRAY` from
///         sharing prefixes between them and can inflate output substantially.
///     dictionary_page_size_limit: Size at which dictionary encoding is abandoned for a column,
///         defaulting to arrow-rs's 1 MiB. Raise this above the expected dictionary size to keep
///         deduplicating large repeated values, at the cost of a larger in-memory dictionary.
///     coerce_types: Should the writer coerce types to parquet native types.
///         - Leaving this option the default `false` will ensure the exact same data
///           written to parquet using this library will be read.
///         - Setting this option to `true` will result in parquet files that can be
///           read by more readers, but potentially lose information in the process, for example by
///           renaming the internal field names of `List` and `Map` types if necessary to match what
///           is required by the newest Parquet specification.
#[pyclass(module = "disco.parquet")]
#[pyo3(name = "ParquetFileWriter")]
pub struct PyParquetFileWriter(ParquetFileWriter<PyFileWriter>);

/// A writer garbage-collected without `close()` drops its output unfinished, as it always has.
/// For an object store that means aborting the upload over the network, which must not hold the
/// GIL: the store may well be served from this very process (as in tests).
impl Drop for PyParquetFileWriter {
    fn drop(&mut self) {
        if matches!(self.0.is_closed(), Ok(false)) {
            Python::attach(|py| {
                // A writer is often collected while an exception propagates (e.g. a failed call on
                // a temporary). Abandoning can still call into Python, writing out what a
                // file-like object's buffer holds, which must not run with that exception set.
                let pending = PyErr::take(py);
                py.detach(|| drop(self.0.abandon()));
                if let Some(err) = pending {
                    err.restore(py);
                }
            });
        }
    }
}

#[pymethods]
impl PyParquetFileWriter {
    #[new]
    #[pyo3(signature=(
        file,
        schema,
        *,
        storage_options = None,
        writer_version = PyWriterVersion::from(DEFAULT_WRITER_VERSION),
        target_rows_per_row_group = DEFAULT_NUM_ROWS_PER_ROW_GROUP,
        column_compression = None,
        compression = Some(PyCompression(DEFAULT_COMPRESSION)),
        statistics_enabled = None,
        statistics_truncate_length = DEFAULT_STATISTICS_TRUNCATE_LENGTH,
        column_index_truncate_length = DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
        data_page_size_limit = None,
        dictionary_page_size_limit = None,
        coerce_types = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn try_new(
        file: PyFileWriterInput,
        schema: PyArrow<Schema>,
        storage_options: Option<HashMap<String, String>>,
        writer_version: PyWriterVersion,
        target_rows_per_row_group: NonZeroUsize,
        column_compression: Option<HashMap<PyColumnPath, PyCompression>>,
        compression: Option<PyCompression>,
        statistics_enabled: Option<PyEnabledStatistics>,
        statistics_truncate_length: Option<NonZeroUsize>,
        column_index_truncate_length: Option<NonZeroUsize>,
        data_page_size_limit: Option<NonZeroUsize>,
        dictionary_page_size_limit: Option<NonZeroUsize>,
        coerce_types: Option<bool>,
    ) -> PyResult<Self> {
        let url = match &file {
            PyFileWriterInput::Path(path) => path.to_str().filter(|text| is_url(text)),
            PyFileWriterInput::FileLike(_) => None,
        };
        let output = if let Some(url) = url {
            let (store, path) =
                store_from_url(url, storage_options.unwrap_or_default()).into_py()?;
            PyFileWriter::Sink(OutputSink::remote(store, path))
        } else {
            reject_storage_options(storage_options.as_ref())?;
            match file {
                PyFileWriterInput::Path(path) => {
                    PyFileWriter::Sink(OutputSink::create_local(path).into_py()?)
                }
                PyFileWriterInput::FileLike(file) => {
                    PyFileWriter::FileLike(std::io::BufWriter::with_capacity(1024 * 1024, file))
                }
            }
        };
        Ok(Self(
            ParquetFileWriter::try_new(
                output,
                schema.0,
                &build_writer_options(
                    writer_version,
                    target_rows_per_row_group,
                    column_compression,
                    compression,
                    statistics_enabled,
                    statistics_truncate_length,
                    column_index_truncate_length,
                    data_page_size_limit,
                    dictionary_page_size_limit,
                    coerce_types,
                ),
            )
            .into_py()?,
        ))
    }

    /// Close this file.
    ///
    /// The recommended use of this class is as a context manager, which will close the file
    /// automatically.
    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.0.close().into_py())
    }

    /// Returns True if the file has already been closed.
    fn is_closed(&self) -> PyResult<bool> {
        self.0.is_closed().into_py()
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Closes the writer. When the block raised, an object store upload is aborted instead of
    /// completed, so that no partial object becomes visible; a local file is finalised as usual.
    fn __exit__(
        &mut self,
        py: Python<'_>,
        exc_type: Py<PyAny>,
        _exc_val: Py<PyAny>,
        _exc_tb: Py<PyAny>,
    ) -> PyResult<()> {
        if exc_type.is_none(py) {
            self.close(py)
        } else {
            py.detach(|| self.0.close_after_error().into_py())
        }
    }

    /// Write a single RecordBatch to the Parquet file.
    ///
    /// Args:
    ///     batch: The RecordBatch to write.
    #[pyo3(name = "write_batch")]
    fn write_batch_py(&self, py: Python<'_>, batch: PyArrow<RecordBatch>) -> PyResult<()> {
        py.detach(|| self.0.write_batch(&batch.0).into_py())
    }

    /// Write every RecordBatch of a Table, or of any other Arrow stream, to the Parquet file.
    ///
    /// The stream is consumed batch by batch, each written as `write_batch` would write it, so
    /// it never has to fit into memory as a whole. An empty stream writes nothing.
    ///
    /// The stream's columns have to be the writer's, by name and position, even when it is empty;
    /// otherwise a `ValueError` is raised before anything is written.
    ///
    /// If the stream itself raises part-way, a `ValueError` carrying its message is raised here
    /// (the original exception type does not survive the Arrow C stream interface), and the writer
    /// is left as after a failed `write_batch`: it refuses further writes, and the rows written so
    /// far are not finalised.
    ///
    /// Args:
    ///     table: The Table, or any object implementing `__arrow_c_stream__` (e.g. a
    ///         `pyarrow.RecordBatchReader` or a polars DataFrame), to write.
    fn write_table(&self, py: Python<'_>, table: PyArrowStream) -> PyResult<()> {
        py.detach(|| {
            write_stream(
                table.0,
                |schema| self.0.check_schema(schema),
                |batch| self.0.write_batch(batch),
                || self.0.abandon(),
            )
            .into_py()
        })
    }

    /// Write a RecordBatch, a Table or any other Arrow data to the Parquet file.
    ///
    /// An object implementing `__arrow_c_stream__` is written as `write_table` does, otherwise one
    /// implementing `__arrow_c_array__` is written as `write_batch` does.
    ///
    /// Args:
    ///     data: The data to write.
    fn write(&self, py: Python<'_>, data: PyWriteData) -> PyResult<()> {
        match data {
            PyWriteData::Stream(stream) => self.write_table(py, PyArrowStream(stream)),
            PyWriteData::Batch(batch) => self.write_batch_py(py, PyArrow(batch)),
        }
    }
}

/// Writer interface for a Parquet dataset.
///
/// This allows you to write Parquet datasets that are larger than memory.
///
/// This writer will buffer rows internally and/or split given RecordBatches to always ensure that
/// the given `target_rows_per_row_group` and `target_rows_per_file` can be ensured, even across
/// multiple `.write_batch` calls.
///
/// Part files are encoded on threads of their own, two at once, while you produce the next
/// batches. A failure while encoding or writing a file, such as a full disk, is therefore raised by a
/// later `.write_batch` or by `.close()`.
///
/// Finalizing the writer can lead to the last row group and/or file having less than expected rows,
/// if you didn't write enough rows to allow for this.
///
/// Always make sure to use this writer as a context manager, since omitting a final call to
/// `.close()` (which the context manager will do automatically) will have a high probability of
/// broken output.
///
/// Examples:
///     ```python
///     directory: pathlib.Path
///     schema: pyarrow.Schema
///     record_batch: pyarrow.RecordBatch
///     with ParquetDatasetWriter(directory, schema) as writer:
///         writer.write_batch(record_batch)
///     ```
///
/// ---
///
/// `__init__`: Initialize a new ParquetDatasetWriter.
///
/// Args:
///     directory: Where to write the dataset: a local directory, created if missing, or the URL
///         of a prefix, such as `"s3://bucket/path/dataset/"`. Supported URL schemes are `s3://`,
///         `gs://`, `az://`/`abfs://`/`abfss://`, `file://` and `memory://` (`http(s)://` is
///         accepted too, but HTTP stores cannot take the multipart upload a part file larger than
///         10 MiB needs). Under a URL, each part file is uploaded while it is written, with a
///         multipart upload once it outgrows a 10 MiB buffer, and only becomes visible once it is
///         complete: when the writer rolls over to the next part, or on `close()`. If writing
///         fails, or the `with` block exits with an exception, the open part's upload is aborted
///         instead; parts completed before stay.
///     schema: The schema in which the RecordBatches are encoded in.
///     storage_options: Options for the object store of a URL `directory`, passed to its
///         `object_store` builder, e.g. `{"aws_region": "eu-west-1", "aws_endpoint":
///         "http://localhost:9000"}`. Credentials not given here are read from the environment.
///         Not allowed for a local `directory`.
///     writer_version: Which parquet version will be written. Currently available are V1_0
///         and V2_0, while libraries such as `pyarrow` & others seem to default to version 2, as
///         this can have significant benefits on both compression and performance metrics.
///         Defaults to `V2_0`.
///     target_rows_per_row_group: How many rows each row group ideally shall have.
///         Defaults to 5120.
///     target_rows_per_file: How many rows each file ideally shall have.
///         Defaults to 1310720 (256 row groups of the default size).
///     column_compression: Which compression to use for which column. Has precedence over
///         `compression` if that's also used. If `None` (and `compression` is also `None`), no
///         compression will be used.
///     compression: Which compression to use for all columns. Can be overridden for specific
///         columns with `column_compression`. If `None` (and `column_compression` is also `None`),
///         no compression will be used. Defaults to `SNAPPY`.
///     statistics_enabled: Sets default statistics level for all columns (defaults to `PAGE`).
///     statistics_truncate_length: Sets the max length of min/max value fields for page or row
///         group level statistics, if enabled (when `statistics_enabled` is set to `CHUNK` or
///         `PAGE`).
///         `None` means that there will be no limit. Defaults to 1024.
///     column_index_truncate_length: Sets the max length of min/max value fields for column index,
///         if enabled (when `statistics_enabled` is set to `PAGE`).
///         `None` means that there will be no limit. Defaults to 1024.
///     data_page_size_limit: Size at which a data page is flushed, defaulting to arrow-rs's 1 MiB.
///         Raise this above your largest expected value if a column holds values bigger than the
///         limit: each such value then occupies its own page, which stops `DELTA_BYTE_ARRAY` from
///         sharing prefixes between them and can inflate output substantially.
///     dictionary_page_size_limit: Size at which dictionary encoding is abandoned for a column,
///         defaulting to arrow-rs's 1 MiB. Raise this above the expected dictionary size to keep
///         deduplicating large repeated values, at the cost of a larger in-memory dictionary.
///     coerce_types: Should the writer coerce types to parquet native types.
///         - Leaving this option the default `false` will ensure the exact same data
///           written to parquet using this library will be read.
///         - Setting this option to `true` will result in parquet files that can be
///           read by more readers, but potentially lose information in the process, for example by
///           renaming the internal field names of `List` and `Map` types if necessary to match what
///           is required by the newest Parquet specification.
///     filename_index_digits: How many digits every index of the resulting parquet file names
///         shall have, which is achieved by padding the index with 0s, if required. For example, a
///         value of "3" will result in these file names: `part-001.parquet`, `parquet-002.parquet`,
///         ..., `part-010.parquet`, ..., `part-100.parquet` and so on. Can be left on `None` to
///         either not use any padding at all or left it be automatically inferred by
///         `num_expected_files`.
///     num_expected_files: If set, this will result in a suffix in the parquet file names such as
///         `part-[idx]-of-[num_expected_files].parquet`.
///         Note that leaving `filename_index_digits` on `None` will result in the index part of
///         the filenames being padded with as many 0s as required to have the same number of digits
///         as `num_expected_files`.
///         For example, `num_expected_files` of 10 & `filename_index_digits` of `None` will result
///         in the filenames `part-01-of-10.parquet`, `part-02-of-10.parquet`,
///         `part-03-of-10.parquet`, ..., `part-09-of-10.parquet` and `part-10-of-10.parquet`.
///     metadata_sidecar_file: Also write a metadata sidecar file into `directory` on `close()`: a
///         Parquet file without data whose footer lists the row groups of every part file, with
///         each column chunk's `file_path` pointing at its part file. This is the `_metadata`
///         convention of `pyarrow.parquet.write_metadata`, also understood by Dask, Spark and
///         `pyarrow.dataset.parquet_dataset`. `True` writes it as `_metadata`, a string writes it
///         under that file name, which must not end in `.parquet` (readers not given the name would
///         take it for a data file), `False` (the default) writes none. Use the same value for
///         `ParquetDataset`'s `metadata_sidecar_file` to read the dataset back through it. The
///         sidecar is only written once every part file has been finalised successfully, so a
///         failed write leaves none behind.
#[pyclass(module = "disco.parquet")]
#[pyo3(name = "ParquetDatasetWriter")]
pub struct PyParquetDatasetWriter(ParquetDatasetWriter);

/// See `Drop for PyParquetFileWriter`.
impl Drop for PyParquetDatasetWriter {
    fn drop(&mut self) {
        if matches!(self.0.is_closed(), Ok(false)) {
            Python::attach(|py| {
                // A writer is often collected while an exception propagates (e.g. a failed call on
                // a temporary). Abandoning can still call into Python, writing out what a
                // file-like object's buffer holds, which must not run with that exception set.
                let pending = PyErr::take(py);
                py.detach(|| drop(self.0.abandon()));
                if let Some(err) = pending {
                    err.restore(py);
                }
            });
        }
    }
}

/// The sidecar file name `metadata_sidecar_file` asks for, if any.
fn sidecar_name(metadata_sidecar_file: PyUseMetadataFileParam) -> Option<String> {
    match metadata_sidecar_file {
        PyUseMetadataFileParam::PathLike(name) => Some(name),
        PyUseMetadataFileParam::Bool(true) => Some(DEFAULT_METADATA_FILE_NAME.to_owned()),
        PyUseMetadataFileParam::Bool(false) => None,
    }
}

#[pymethods]
impl PyParquetDatasetWriter {
    #[allow(clippy::too_many_arguments)]
    #[new]
    #[pyo3(signature=(
        directory,
        schema,
        *,
        storage_options = None,
        writer_version = PyWriterVersion::from(DEFAULT_WRITER_VERSION),
        target_rows_per_row_group = DEFAULT_NUM_ROWS_PER_ROW_GROUP,
        target_rows_per_file = DEFAULT_NUM_ROWS_PER_FILE,
        column_compression = None,
        compression = Some(PyCompression(DEFAULT_COMPRESSION)),
        statistics_enabled = None,
        statistics_truncate_length = DEFAULT_STATISTICS_TRUNCATE_LENGTH,
        column_index_truncate_length = DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
        data_page_size_limit = None,
        dictionary_page_size_limit = None,
        coerce_types = None,
        filename_index_digits = None,
        num_expected_files = None,
        metadata_sidecar_file = PyUseMetadataFileParam::Bool(false),
    ))]
    fn try_new(
        directory: PyDatasetSource,
        schema: PyArrow<Schema>,
        storage_options: Option<HashMap<String, String>>,
        writer_version: PyWriterVersion,
        target_rows_per_row_group: NonZeroUsize,
        target_rows_per_file: NonZeroUsize,
        column_compression: Option<HashMap<PyColumnPath, PyCompression>>,
        compression: Option<PyCompression>,
        statistics_enabled: Option<PyEnabledStatistics>,
        statistics_truncate_length: Option<NonZeroUsize>,
        column_index_truncate_length: Option<NonZeroUsize>,
        data_page_size_limit: Option<NonZeroUsize>,
        dictionary_page_size_limit: Option<NonZeroUsize>,
        coerce_types: Option<bool>,
        filename_index_digits: Option<usize>,
        num_expected_files: Option<usize>,
        metadata_sidecar_file: PyUseMetadataFileParam,
    ) -> PyResult<Self> {
        let location = match directory {
            PyDatasetSource::Url(url) => {
                let (store, prefix) =
                    store_from_url(&url, storage_options.unwrap_or_default()).into_py()?;
                DatasetLocation::Remote { store, prefix }
            }
            PyDatasetSource::Path(path) => {
                reject_storage_options(storage_options.as_ref())?;
                DatasetLocation::Local(path)
            }
        };
        Ok(Self(
            ParquetDatasetWriter::try_new_at(
                location,
                SchemaRef::new(schema.0),
                &build_writer_options(
                    writer_version,
                    target_rows_per_row_group,
                    column_compression,
                    compression,
                    statistics_enabled,
                    statistics_truncate_length,
                    column_index_truncate_length,
                    data_page_size_limit,
                    dictionary_page_size_limit,
                    coerce_types,
                ),
                DatasetWriterOptions {
                    target_rows_per_file,
                    filename_index_digits,
                    num_expected_files,
                },
            )
            .and_then(|writer| {
                writer.with_metadata_sidecar_file(sidecar_name(metadata_sidecar_file))
            })
            .into_py()?,
        ))
    }

    /// Close this dataset writer. Will finalize the last (i.e. currently open) file of the dataset
    /// (all others should already be finalized), then write the metadata sidecar file if
    /// `metadata_sidecar_file` was set.
    ///
    /// The recommended use of this class is as a context manager, which will close the file
    /// automatically.
    pub fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| self.0.close().into_py())
    }

    /// Returns True if the dataset writer has already been closed.
    fn is_closed(&self) -> PyResult<bool> {
        self.0.is_closed().into_py()
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    /// Closes the writer. When the block raised, an object store upload is aborted instead of
    /// completed, so that no partial object becomes visible; a local file is finalised as usual.
    fn __exit__(
        &mut self,
        py: Python<'_>,
        exc_type: Py<PyAny>,
        _exc_val: Py<PyAny>,
        _exc_tb: Py<PyAny>,
    ) -> PyResult<()> {
        if exc_type.is_none(py) {
            self.close(py)
        } else {
            py.detach(|| self.0.close_after_error().into_py())
        }
    }

    /// Write a single RecordBatch to the Parquet dataset.
    ///
    /// Args:
    ///     batch: The RecordBatch to write.
    #[pyo3(name = "write_batch")]
    fn write_batch_py(&self, py: Python<'_>, batch: PyArrow<RecordBatch>) -> PyResult<()> {
        py.detach(|| self.0.write_batch(&batch.0).into_py())
    }

    /// Write every RecordBatch of a Table, or of any other Arrow stream, to the Parquet dataset.
    ///
    /// The stream is consumed batch by batch, each written as `write_batch` would write it, so
    /// it never has to fit into memory as a whole. An empty stream writes nothing.
    ///
    /// The stream's columns have to be the writer's, by name and position, even when it is empty;
    /// otherwise a `ValueError` is raised before anything is written.
    ///
    /// If the stream itself raises part-way, a `ValueError` carrying its message is raised here
    /// (the original exception type does not survive the Arrow C stream interface), and the writer
    /// is left as after a failed `write_batch`: it refuses further writes, and the rows written so
    /// far are not finalised.
    ///
    /// Args:
    ///     table: The Table, or any object implementing `__arrow_c_stream__` (e.g. a
    ///         `pyarrow.RecordBatchReader` or a polars DataFrame), to write.
    fn write_table(&self, py: Python<'_>, table: PyArrowStream) -> PyResult<()> {
        py.detach(|| {
            write_stream(
                table.0,
                |schema| self.0.check_schema(schema),
                |batch| self.0.write_batch(batch),
                || self.0.abandon(),
            )
            .into_py()
        })
    }

    /// Write a RecordBatch, a Table or any other Arrow data to the Parquet dataset.
    ///
    /// An object implementing `__arrow_c_stream__` is written as `write_table` does, otherwise one
    /// implementing `__arrow_c_array__` is written as `write_batch` does.
    ///
    /// Args:
    ///     data: The data to write.
    fn write(&self, py: Python<'_>, data: PyWriteData) -> PyResult<()> {
        match data {
            PyWriteData::Stream(stream) => self.write_table(py, PyArrowStream(stream)),
            PyWriteData::Batch(batch) => self.write_batch_py(py, PyArrow(batch)),
        }
    }
}
