use arrow::datatypes::Schema;
use arrow::pyarrow::PyArrowType;
use disco_parquet_core::parquet::metadata_reader::MetadataReader;
use pyo3;
use pyo3::{PyResult, Python, pyclass, pymethods};
use std::{collections::HashMap, path::PathBuf};

use crate::errors::{IntoPyResult, PyDiscoParquetError};
use crate::parquet::metadata_reader::{PyParquetFileInfo, PyParquetMetadata};
use crate::parquet::record_data_reader::PyDatasetRecordBatchIterator;
use crate::parquet::row_selection::PyRowSelection;
use crate::parquet::statistics::PyStatistics;
use crate::utils::python::PyUseMetadataFileParam;
use disco_parquet_compute::statistics::{accumulate_statistics, extrapolate_statistics};
use disco_parquet_core::parquet::constants::{
    DEFAULT_BATCH_SIZE, DEFAULT_FILE_BUFFER_SIZE, DEFAULT_MAX_CONCURRENT_IO_OPS,
    DEFAULT_METADATA_FILE_NAME, DEFAULT_PREFETCH_FILES, DEFAULT_READ_AHEAD_BATCHES,
};
use disco_parquet_core::parquet::parquet_dataset::ParquetDataset;
use disco_parquet_core::parquet::record_data_reader::ReadOptions;
use disco_parquet_core::utils::itertools::TakeOptIterator;

/// Reader for a directory of parquet files (a parquet dataset).
///
/// This reader can consume larger than memory parquet datasets.
///
/// Examples:
///     ```python
///     dataset = ParquetDataset("dataset/")
///
///     record_batch: pyarrow.RecordBatch
///     for record_batch in dataset.read_row_batches():
///         ...
///     ```
///
/// ---
///
/// `__init__`: Initialize a `ParquetDataset` reader.
///
/// Args:
///     source: A `Path` or `str` pointing to a Parquet dataset.
///     metadata_sidecar_file: `bool` or `string`/`Path` value. Provide a filename or `True` to use
///         a single metadata sidecar file when computing metadata for a multi-file dataset. Using
///         this setting makes sense if the parquet directory contains many files and the filesystem
///         has slow file access (for example, MooseFS). In that case, using this setting may result
///         in faster computation of multi-file metadata (like number of row groups per file), at
///         the cost of greater memory consumption (the full `_metadata` file will be loaded into
///         memory). Provide `True` as a value to use the metadata sidecar file at the default
///         location `_metadata`, and provide an explicit string or `Path` to specify a non-default
///         name of the metadata file.
///     max_concurrent_io_ops: How many concurrent IO operations to do at maximum. Can be used to
///         stabilize concurrent async operations on filesystems which easily overload (network
///         filesystems for example).
///     exclude_files: Files to exclude from the dataset, either relative to the dataset `source`
///         or absolute.
///     file_buffer_size: Buffer size for local file reads. Setting this to `None` will disable
///         buffering. Buffering can increase throughput massively on latency-heavy filesystems,
///         such as distributed network-based file systems.
#[pyclass(subclass)]
#[pyo3(name = "ParquetDataset")]
pub struct PyParquetDataset(pub ParquetDataset);

#[pymethods]
impl PyParquetDataset {
    /// The source location of the ParquetDataset.
    /// For local datasets this is the directory path; for remote datasets it is the key prefix.
    #[getter]
    pub fn source(&self) -> String {
        self.0.path()
    }

    /// Optional sidecar metadata file/key.
    /// For local datasets: filename relative to the dataset directory.
    /// For remote datasets: full object key.
    #[getter(metadata_sidecar_file)]
    fn metadata_sidecar_file(&self) -> Option<&str> {
        self.0.metadata_sidecar_file.as_deref()
    }

    #[setter(metadata_sidecar_file)]
    fn set_metadata_sidecar_file(&mut self, metadata_sidecar_file: PyUseMetadataFileParam) {
        let metadata_file = match metadata_sidecar_file {
            PyUseMetadataFileParam::PathLike(path) => Some(path),
            PyUseMetadataFileParam::Bool(use_default) => {
                if use_default {
                    Some(DEFAULT_METADATA_FILE_NAME.to_owned())
                } else {
                    None
                }
            }
        };
        self.0.set_metadata_sidecar_file(metadata_file);
    }

    /// How many concurrent IO operations to do at maximum.
    #[getter]
    fn max_concurrent_io_ops(&self) -> usize {
        self.0.max_concurrent_io_ops
    }

    /// Files to exclude from the dataset, either relative to the dataset `source` or absolute
    #[getter]
    fn exclude_files(&self) -> Option<Vec<PathBuf>> {
        self.0.exclude_files()
    }

    /// Setter for 'exclude_files', which converts all paths to absolute and validates that the
    /// excluded files actually exist in the dataset
    #[setter(exclude_files)]
    fn py_set_exclude_files(&mut self, exclude_files: Option<Vec<PathBuf>>) -> PyResult<()> {
        self.0.set_exclude_files(exclude_files).into_py()
    }

    #[new]
    #[pyo3(signature = (
        source,
        metadata_sidecar_file=PyUseMetadataFileParam::Bool(false),
        max_concurrent_io_ops=DEFAULT_MAX_CONCURRENT_IO_OPS,
        exclude_files=None,
        file_buffer_size=DEFAULT_FILE_BUFFER_SIZE,
    ))]
    fn new(
        source: PathBuf,
        metadata_sidecar_file: PyUseMetadataFileParam,
        max_concurrent_io_ops: usize,
        exclude_files: Option<Vec<PathBuf>>,
        file_buffer_size: Option<usize>,
    ) -> Result<Self, PyDiscoParquetError> {
        Ok(Self(ParquetDataset::new(
            source,
            metadata_sidecar_file.into(),
            max_concurrent_io_ops,
            exclude_files,
            file_buffer_size,
        )?))
    }

    /// Open a Parquet dataset stored in S3 (or an S3-compatible store).
    ///
    /// Args:
    ///     config: An `S3Config` describing the bucket and credentials.
    ///     prefix: The key prefix shared by all objects in the dataset, e.g.
    ///         `"datasets/my-dataset/"`.  Must end in `"/"` if non-empty.
    ///     max_concurrent_io_ops: Maximum number of concurrent S3 requests.
    ///     exclude_keys: Optional list of full object keys to exclude from the
    ///         dataset (exact match).
    ///     metadata_sidecar_key: Full object key of a `_metadata` sidecar file, e.g.
    ///         `"datasets/my-dataset/_metadata"`.  When set, metadata is read from this
    ///         single object instead of scanning all file footers.
    ///     prefetch_files: Number of additional files to open and start fetching concurrently
    ///         ahead of the file currently being consumed. Setting this to 1 or more causes
    ///         the next file's tokio download task to start while the current file is still
    ///         being decoded, hiding per-file startup latency. Defaults to 0 (no prefetch).
    ///     read_ahead_batches: Number of decoded batches to buffer between the async fetch
    ///         task and the Python consumer for each open file. A value of 1 (the default)
    ///         gives one batch of overlap between decoding and consumption. Increase this to
    ///         smooth out decoding stalls at the cost of higher peak RSS.
    #[staticmethod]
    #[pyo3(signature = (config, prefix, max_concurrent_io_ops=DEFAULT_MAX_CONCURRENT_IO_OPS, exclude_keys=None, metadata_sidecar_key=None, prefetch_files=DEFAULT_PREFETCH_FILES, read_ahead_batches=DEFAULT_READ_AHEAD_BATCHES))]
    pub fn from_s3(
        config: crate::storage::PyS3Config,
        prefix: String,
        max_concurrent_io_ops: usize,
        exclude_keys: Option<Vec<String>>,
        metadata_sidecar_key: Option<String>,
        prefetch_files: usize,
        read_ahead_batches: usize,
    ) -> PyResult<Self> {
        let store = config.build_store()?;
        Ok(Self(ParquetDataset::from_remote(
            store,
            prefix,
            max_concurrent_io_ops,
            exclude_keys,
            metadata_sidecar_key,
            prefetch_files,
            read_ahead_batches,
        )))
    }

    /// Given a parquet directory, return a batched iterator over batches of rows
    ///
    /// The RecordBatches don't necessarily have to be as large as row groups, but almost arbitrary
    /// sizes can be requested. This can be very helpful in RAM constrained environments.
    /// Note that the lower limit for the yielded batch size is the used data page size of the file
    /// (https://parquet.apache.org/docs/file-format/configurations/), but loading so small chunks
    /// of data comes with considerable overhead.
    ///
    /// Args:
    ///     batch_size: Numer of rows each record batch shall have. Defaults to 1024.
    ///     column_names: An optional list of column names to load. Defaults to None, which means
    ///         every column is loaded.
    ///     schema: An optional schema to which to coerce RecordBatch data, if possible. In the
    ///         case that the explicit schema differs in unresolvable ways from the contents of
    ///         the actual dataset's data, this will result in a SchemaCoercionError.
    ///     row_selection: An optional RowSelection to specify which rows to read. This allows
    ///         efficient skipping of rows during reading (applied before fetching column data).
    ///         Use `RowSelection.range([start], [end])`,
    ///         `RowSelection.from_indices([list of indices])` or
    ///         `RowSelection.from_selectors([list of RowSelectors])` to create selections.
    ///
    ///         IMPORTANT: the selection is applied **per file**, not across the dataset as a
    ///         whole. `RowSelection.range(0, 5)` therefore yields the first 5 rows of *every*
    ///         file in the dataset, not the first 5 rows overall. Row indices are relative to
    ///         the start of each file.
    #[pyo3(signature = (batch_size=1024, column_names=None, schema=None, row_selection=None))]
    fn read_row_batches(
        &mut self,
        py: Python<'_>,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<PyArrowType<Schema>>,
        row_selection: Option<PyRowSelection>,
    ) -> PyResult<PyDatasetRecordBatchIterator> {
        py.detach(|| {
            self.0
                .read_row_batches(ReadOptions {
                    batch_size,
                    column_names,
                    schema: schema.map(|py_schema| py_schema.0),
                    row_selection: row_selection.map(|sel| sel.0),
                    ..Default::default()
                })
                .into_py()
                .map(PyDatasetRecordBatchIterator)
        })
    }

    /// Given a dataset, return a list of ParquetFileInfo objects,
    /// containing the file name and the number of row groups for each file in the dataset.
    fn gather_parquet_file_info(&mut self, py: Python<'_>) -> PyResult<Vec<PyParquetFileInfo>> {
        py.detach(|| {
            Ok(self
                .0
                .gather_parquet_file_info()
                .into_py()?
                .into_iter()
                .map(PyParquetFileInfo)
                .collect())
        })
    }

    /// Calculate approximate number of rows in the dataset by reading `num_footers` file
    /// footers and extrapolating from the number of parquet files found in the filesystem.
    ///
    /// Args:
    ///     num_footers: If `int`, read at most `num_footers` file footers. If `None`, it will
    ///         read all file footers in the dataset and the result of this will no longer be an
    ///         approximation.
    #[pyo3(signature = (num_footers=10))]
    pub fn approx_num_rows(&mut self, py: Python<'_>, num_footers: Option<usize>) -> PyResult<i64> {
        py.detach(|| self.0.approx_num_rows(num_footers).into_py())
    }

    /// Get precise or approximated metadata for the dataset.
    ///
    /// Args:
    ///     max_files: Optional maximum number of file footers to use to compute the metadata. If an
    ///         integer is supplied, the returned metadata will contain values extrapolated from a
    ///         subset of the files in the dataset. In order to get a precise metadata object, omit
    ///         the parameter or explicitly provide `None`.
    #[pyo3(signature = (max_files=None))]
    pub fn metadata(
        &mut self,
        py: Python<'_>,
        max_files: Option<usize>,
    ) -> PyResult<PyParquetMetadata> {
        py.detach(|| Ok(PyParquetMetadata(self.0.get_metadata(max_files).into_py()?)))
    }

    /// Calculate statistics (line, byte and/or UTF8 character count) of given columns.
    ///
    /// The columns have to be of `ListArray[Utf8Array]` or `ListArray[BinaryArray]` type
    /// (or `LargeListArray`, `LargeUtf8Array` / `LargeBinaryArray` respectively) for most features
    /// to work. This call per default will calculate the inquired statistics on the given amount
    /// of rows (`num_rows`) and then extrapolate that result to an approximate number of rows that
    /// the entire dataset has (which is determined by querying `num_footers` file footers).
    ///
    /// Args:
    ///     column_names: A list of column names to load and calculate statistics for.
    ///     num_rows: If `int`, read at least `num_rows` rows to extrapolate statistics. If
    ///         `None`, it will read all rows in the dataset. Defaults to 5120.
    ///     count_lines: Whether to count number of lines (elements in the lists). Works on all
    ///         `ListArray` or `LargeListArray` types.
    ///     count_bytes: Whether to count number of bytes across the lines in the dataset. Works on
    ///         `ListArray[Utf8Array]` or `ListArray[BinaryArray]` (or `LargeListArray`,
    ///         `LargeUtf8Array` / `LargeBinaryArray` respectively).
    ///     count_chars: Whether to count number of Unicode characters across the lines in the
    ///         dataset. Works on `ListArray[Utf8Array]` (or `LargeListArray`, `LargeUtf8Array`
    ///         respectively).
    ///     extrapolate: Whether to extrapolate the statistics to the entire dataset by comparing
    ///         how many rows have been read in this function with how many rows there probably in
    ///         the entire dataset (determined with `.approx_num_rows`). Defaults to True.
    ///     num_footers: Only used when `extrapolate==True`: If `int`, read at most `num_footers`
    ///         file footers. If `None`, it will read all file footers in the dataset and the result
    ///         of this will no longer be an approximation.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
            column_names,
            num_rows=5120,
            count_lines=true,
            count_bytes=true,
            count_chars=true,
            extrapolate=true,
            num_footers=10
        ))]
    fn column_statistics(
        &mut self,
        py: Python<'_>,
        column_names: Vec<String>,
        num_rows: Option<usize>,
        count_lines: bool,
        count_bytes: bool,
        count_chars: bool,
        extrapolate: bool,
        num_footers: usize,
    ) -> PyResult<HashMap<String, PyStatistics>> {
        py.detach(|| {
            let num_row_batches = num_rows.map(|rows| rows.div_ceil(DEFAULT_BATCH_SIZE));

            let raw_result = accumulate_statistics(
                self.0
                    .try_init_row_batch_iterator(ReadOptions {
                        batch_size: Some(DEFAULT_BATCH_SIZE),
                        column_names: Some(column_names.clone()),
                        // No row selection for statistics.
                        ..Default::default()
                    })
                    .into_py()?
                    .take_opt(num_row_batches),
                &column_names,
                count_lines,
                count_bytes,
                count_chars,
            )
            .into_py()?;

            Ok(if extrapolate {
                let approx_num_rows = self.0.approx_num_rows(Some(num_footers)).into_py()?;

                extrapolate_statistics(&raw_result, approx_num_rows)
            } else {
                raw_result
            }
            .into_iter()
            .map(|(key, stats)| (key, PyStatistics(stats)))
            .collect())
        })
    }

    /// Determine how many files the dataset consists of. Its underlying implementation is cached.
    #[getter]
    pub fn num_files(&mut self, py: Python<'_>) -> PyResult<usize> {
        py.detach(|| self.0.num_files().into_py())
    }

    /// Return all parquet data files that the dataset consists of. Its underlying implementation is
    /// cached.
    #[getter]
    pub fn files(&mut self, py: Python<'_>) -> PyResult<Vec<PathBuf>> {
        py.detach(|| self.0.files().into_py())
    }

    fn __str__(&self) -> String {
        format!("ParquetDataset:('{}')", self.0.path())
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}
