use crate::utils::pyarrow::PyArrow;
use arrow::datatypes::Schema;
use disco_parquet_core::parquet::metadata_reader::UseMetadataFileParam;
use pyo3;
use pyo3::FromPyObject;
use pyo3::{PyResult, Python, pyclass, pymethods};
use std::collections::HashMap;
use std::path::PathBuf;

use crate::errors::{IntoPyResult, PyDiscoParquetError};
use crate::parquet::metadata_reader::PyParquetMetadata;
use crate::parquet::record_data_reader::PyDatasetRecordBatchIterator;
use crate::parquet::row_selection::PyRowSelection;
use disco_parquet_core::parquet::constants::{
    DEFAULT_MAX_CONCURRENT_IO_OPS, DEFAULT_METADATA_FILE_NAME, DEFAULT_PREFETCH_FILES,
    DEFAULT_READ_AHEAD_BATCHES,
};
use disco_parquet_core::parquet::parquet_dataset::ParquetDataset;
use disco_parquet_core::parquet::record_data_reader::ReadOptions;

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
#[pyclass(subclass, module = "disco.parquet")]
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
    ))]
    fn new(
        source: PathBuf,
        metadata_sidecar_file: PyUseMetadataFileParam,
        max_concurrent_io_ops: usize,
        exclude_files: Option<Vec<PathBuf>>,
    ) -> Result<Self, PyDiscoParquetError> {
        Ok(Self(ParquetDataset::new(
            source,
            metadata_sidecar_file.into(),
            max_concurrent_io_ops,
            exclude_files,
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
        Ok(Self(
            ParquetDataset::from_remote(
                store,
                prefix,
                max_concurrent_io_ops,
                exclude_keys,
                metadata_sidecar_key,
                prefetch_files,
                read_ahead_batches,
            )
            .into_py()?,
        ))
    }

    /// Open a Parquet dataset at a URL, the URL's path being the prefix shared by its files.
    ///
    /// Supported are `s3://bucket/prefix/`, `gs://bucket/prefix/`, `az://container/prefix/` (also
    /// `abfs[s]://`), `file:///absolute/directory/` and `memory:///prefix/`. All `memory://` URLs
    /// share one in-memory store for the lifetime of the process. `http[s]://` is not supported,
    /// as plain HTTP cannot list a dataset's files; open those with `ParquetFile.from_url`.
    ///
    /// Args:
    ///     url: The URL of the dataset.
    ///     storage_options: Options for the store, passed to `object_store`'s builder for the
    ///         URL's scheme, e.g. `{"aws_region": "eu-west-1", "aws_endpoint": "http://..."}`,
    ///         `{"aws_session_token": ...}` or `{"google_service_account": ...}`. Credentials not
    ///         given here are read from the environment.
    ///     max_concurrent_io_ops: Maximum number of concurrent requests to the store.
    ///     exclude_keys: Optional list of full object keys to exclude from the dataset (exact
    ///         match). Keys are relative to the store, not to the URL: for
    ///         `s3://bucket/datasets/my-dataset/` a key is e.g.
    ///         `"datasets/my-dataset/part-0.parquet"`, and for `file:///data/ds/` it is
    ///         `"data/ds/part-0.parquet"`.
    ///     metadata_sidecar_key: Full object key of a `_metadata` sidecar file, relative to the
    ///         store like `exclude_keys`, e.g. `"datasets/my-dataset/_metadata"`. When set,
    ///         metadata is read from this single object instead of scanning all file footers.
    ///     prefetch_files: Number of additional files to open and start fetching concurrently
    ///         ahead of the file currently being consumed. Defaults to 0 (no prefetch).
    ///     read_ahead_batches: Number of decoded batches to buffer between the async fetch
    ///         task and the Python consumer for each open file. Defaults to 1.
    ///
    /// Returns:
    ///     A `ParquetDataset` reading from the URL.
    #[staticmethod]
    #[pyo3(signature = (url, *, storage_options=None, max_concurrent_io_ops=DEFAULT_MAX_CONCURRENT_IO_OPS, exclude_keys=None, metadata_sidecar_key=None, prefetch_files=DEFAULT_PREFETCH_FILES, read_ahead_batches=DEFAULT_READ_AHEAD_BATCHES))]
    pub fn from_url(
        url: &str,
        storage_options: Option<HashMap<String, String>>,
        max_concurrent_io_ops: usize,
        exclude_keys: Option<Vec<String>>,
        metadata_sidecar_key: Option<String>,
        prefetch_files: usize,
        read_ahead_batches: usize,
    ) -> PyResult<Self> {
        Ok(Self(
            ParquetDataset::from_url(
                url,
                storage_options.unwrap_or_default(),
                max_concurrent_io_ops,
                exclude_keys,
                metadata_sidecar_key,
                prefetch_files,
                read_ahead_batches,
            )
            .into_py()?,
        ))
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
        &self,
        py: Python<'_>,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<PyArrow<Schema>>,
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

    /// Metadata for the dataset: read from the sidecar file if one is configured, otherwise
    /// aggregated from every file footer. Computed once and then cached.
    pub fn metadata(&self, py: Python<'_>) -> PyResult<PyParquetMetadata> {
        py.detach(|| Ok(PyParquetMetadata(self.0.get_metadata().into_py()?)))
    }

    /// Determine how many files the dataset consists of. Its underlying implementation is cached.
    #[getter]
    pub fn num_files(&self, py: Python<'_>) -> PyResult<usize> {
        py.detach(|| self.0.num_files().into_py())
    }

    /// Return all parquet data files that the dataset consists of. Its underlying implementation is
    /// cached.
    #[getter]
    pub fn files(&self, py: Python<'_>) -> PyResult<Vec<PathBuf>> {
        py.detach(|| Ok(self.0.files().into_py()?.as_ref().clone()))
    }

    fn __str__(&self) -> String {
        format!("ParquetDataset:('{}')", self.0.path())
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}

/// `metadata_sidecar_file`: a path to the sidecar file, or whether to use the default one.
#[derive(FromPyObject)]
pub enum PyUseMetadataFileParam {
    PathLike(String),
    Bool(bool),
}

impl From<PyUseMetadataFileParam> for UseMetadataFileParam {
    fn from(val: PyUseMetadataFileParam) -> Self {
        match val {
            PyUseMetadataFileParam::PathLike(path) => Self::PathLike(path),
            PyUseMetadataFileParam::Bool(b) => Self::Bool(b),
        }
    }
}
