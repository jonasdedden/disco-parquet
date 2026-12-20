use crate::utils::pyarrow::PyArrow;
use arrow::datatypes::Schema;
use arrow::pyarrow::Table;
use disco_parquet_core::parquet::metadata_reader::UseMetadataFileParam;
use disco_parquet_core::storage::is_url;
use pyo3;
use pyo3::exceptions::PyValueError;
use pyo3::types::{PyString, PyStringMethods};
use pyo3::{Borrowed, FromPyObject, PyAny, PyErr, PyResult, Python, pyclass, pymethods};
use std::collections::HashMap;
use std::path::PathBuf;

use crate::errors::{IntoPyResult, PyDiscoParquetError};
use crate::parquet::filters::PyFilters;
use crate::parquet::metadata_reader::PyParquetMetadata;
use crate::parquet::parquet_file::into_table;
use crate::parquet::record_data_reader::PyDatasetRecordBatchIterator;
use crate::parquet::row_selection::PyRowSelection;
use disco_parquet_core::parquet::constants::{
    DEFAULT_MAX_CONCURRENT_IO_OPS, DEFAULT_PREFETCH_FILES, DEFAULT_READ_AHEAD_BATCHES,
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
///     table: pyarrow.Table = dataset.read()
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
/// Files are named relative to `source` (`"part-1.parquet"`, `"year=2024/part-1.parquet"`), in
/// `exclude_files`, `metadata_sidecar_file` and `files` alike. A name starting with `/` is taken
/// from the root of the filesystem, or of the object store, instead.
///
/// Args:
///     source: The dataset: a local directory as a `Path` or `str`, or a URL whose path is the
///         prefix shared by its files: `s3://bucket/prefix/`, `gs://bucket/prefix/`,
///         `az://container/prefix/` (also `abfs[s]://`), `file:///absolute/directory/` or
///         `memory:///prefix/`. All `memory://` URLs share one in-memory store for the lifetime of
///         the process. `http[s]://` is not supported, as plain HTTP cannot list a dataset's files.
///     storage_options: Options for the object store of a URL `source`, passed to
///         `object_store`'s builder for its scheme, e.g. `{"aws_region": "eu-west-1",
///         "aws_endpoint": "http://localhost:9000", "aws_allow_http": "true"}`,
///         `{"aws_session_token": ...}` or `{"google_service_account": ...}`. Credentials not
///         given here are read from the environment. Not allowed for a local `source`.
///     metadata_sidecar_file: Read the dataset's metadata from a single `_metadata` sidecar file
///         instead of every file's footer: `True` for `_metadata`, or the sidecar's name. This
///         pays off for datasets of many files on storage with slow access, at the cost of
///         holding the whole sidecar in memory.
///     exclude_files: Files to leave out of the dataset.
///     max_concurrent_io_ops: How many IO operations to run concurrently at most, e.g. footer
///         reads. Lower it for storage that is easily overloaded, such as network filesystems.
///     prefetch_files: For a URL `source`: how many files to open and start fetching ahead of the
///         one being read, hiding the latency of opening each. Defaults to 0.
///     read_ahead_batches: For a URL `source`: how many decoded batches to buffer per open file
///         ahead of the consumer. More smooth out decoding stalls, at the cost of memory.
///         Defaults to 1.
#[pyclass(subclass, module = "disco.parquet")]
#[pyo3(name = "ParquetDataset")]
pub struct PyParquetDataset(pub ParquetDataset);

#[pymethods]
impl PyParquetDataset {
    /// The source the dataset was opened from: its directory, or its URL.
    #[getter]
    pub fn source(&self) -> String {
        self.0.path()
    }

    /// The metadata sidecar file, relative to `source` (or from the root if it starts with `/`).
    #[getter(metadata_sidecar_file)]
    fn metadata_sidecar_file(&self) -> Option<&str> {
        self.0.metadata_sidecar_file.as_deref()
    }

    #[setter(metadata_sidecar_file)]
    fn set_metadata_sidecar_file(&mut self, metadata_sidecar_file: PyUseMetadataFileParam) {
        self.0.set_metadata_sidecar_file(
            UseMetadataFileParam::from(metadata_sidecar_file).file_name(),
        );
    }

    /// How many concurrent IO operations to do at maximum.
    #[getter]
    fn max_concurrent_io_ops(&self) -> usize {
        self.0.max_concurrent_io_ops
    }

    /// Files left out of the dataset, relative to `source` as `files` names them (or from the
    /// root, starting with `/`, if outside of it).
    #[getter]
    fn exclude_files(&self) -> Option<Vec<String>> {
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
        *,
        storage_options=None,
        metadata_sidecar_file=PyUseMetadataFileParam::Bool(false),
        exclude_files=None,
        max_concurrent_io_ops=DEFAULT_MAX_CONCURRENT_IO_OPS,
        prefetch_files=DEFAULT_PREFETCH_FILES,
        read_ahead_batches=DEFAULT_READ_AHEAD_BATCHES,
    ))]
    fn new(
        source: PyDatasetSource,
        storage_options: Option<HashMap<String, String>>,
        metadata_sidecar_file: PyUseMetadataFileParam,
        exclude_files: Option<Vec<PathBuf>>,
        max_concurrent_io_ops: usize,
        prefetch_files: usize,
        read_ahead_batches: usize,
    ) -> PyResult<Self> {
        match source {
            PyDatasetSource::Url(url) => Ok(Self(
                ParquetDataset::from_url(
                    &url,
                    storage_options.unwrap_or_default(),
                    max_concurrent_io_ops,
                    exclude_files.map(|names| {
                        names
                            .iter()
                            .map(|name| name.to_string_lossy().into_owned())
                            .collect()
                    }),
                    UseMetadataFileParam::from(metadata_sidecar_file).file_name(),
                    prefetch_files,
                    read_ahead_batches,
                )
                .into_py()?,
            )),
            PyDatasetSource::Path(path) => {
                reject_storage_options(storage_options.as_ref())?;
                Ok(Self(
                    ParquetDataset::new(
                        path,
                        metadata_sidecar_file.into(),
                        max_concurrent_io_ops,
                        exclude_files,
                    )
                    .map_err(PyDiscoParquetError::from)?,
                ))
            }
        }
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
    ///     filters: Only return rows matching these predicates, in the list-of-tuples (DNF) form
    ///         of `pyarrow.parquet.read_table(filters=...)`: `[("col", op, value), ...]` is an
    ///         AND of predicates, `[[...], [...]]` an OR of such ANDs. `op` is one of `==` (or
    ///         `=`), `!=`, `<`, `<=`, `>`, `>=`, `in` and `not in`; values are `None`, `bool`,
    ///         `int`, `float`, `str`, `bytes`, `datetime.date` or `datetime.datetime`, and a
    ///         collection of those for `in`/`not in`. Null handling follows pyarrow: comparisons
    ///         never match a null, `in` matches one only if the values contain `None`, and
    ///         `not in` keeps nulls unless they do. Columns are top-level column names (no dotted
    ///         paths into nested columns), and need not be among `column_names`. Values are
    ///         compared with the column's type in the file, before any `schema` coercion. Row
    ///         groups whose footer statistics rule out a match are not read at all; the remaining
    ///         filter columns are decoded first, the other columns only for matching rows.
    ///         `pyarrow.compute.Expression` filters are not supported.
    ///         The filter applies per file, after that file's `row_selection`. Every file has to
    ///         have the filter columns.
    #[pyo3(signature = (batch_size=1024, column_names=None, schema=None, row_selection=None, *, filters=None))]
    fn read_row_batches(
        &self,
        py: Python<'_>,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<PyArrow<Schema>>,
        row_selection: Option<PyRowSelection>,
        filters: Option<PyFilters>,
    ) -> PyResult<PyDatasetRecordBatchIterator> {
        let options = Self::read_options(batch_size, column_names, schema, row_selection, filters);
        py.detach(|| {
            self.0
                .read_row_batches(options)
                .into_py()
                .map(PyDatasetRecordBatchIterator::new)
        })
    }

    /// Read the whole dataset as one `pyarrow.Table`, like `pyarrow.parquet.ParquetDataset.read`.
    ///
    /// Files are read in the order `files` lists them, skipping `exclude_files`. The table has
    /// the schema of the selected columns (or `schema`) even if no row is read; a dataset without
    /// any file yields `schema`, or a table without columns if none is given. Without `schema`,
    /// all files have to have the same schema; pass one to read files whose schemas differ.
    /// Each file's columns are split into chunks of at most as many rows as its largest row group
    /// has.
    ///
    /// Args:
    ///     column_names: An optional list of column names to load. Defaults to None, which means
    ///         every column is loaded.
    ///     schema: An optional schema to which to coerce the data, if possible. In the
    ///         case that the explicit schema differs in unresolvable ways from the contents of
    ///         the actual dataset's data, this will result in a SchemaCoercionError.
    ///     row_selection: An optional RowSelection to specify which rows to read. As with
    ///         `read_row_batches`, the selection is applied **per file**, with row indices
    ///         relative to the start of each file.
    ///     filters: Only return rows matching these predicates, in the same list-of-tuples form
    ///         `read_row_batches` takes, applied per file (that of `pyarrow.parquet.read_table(filters=...)`).
    ///
    /// Returns:
    ///     All selected rows of the dataset as a `pyarrow.Table`.
    #[pyo3(signature = (*, column_names=None, schema=None, row_selection=None, filters=None))]
    fn read(
        &self,
        py: Python<'_>,
        column_names: Option<Vec<String>>,
        schema: Option<PyArrow<Schema>>,
        row_selection: Option<PyRowSelection>,
        filters: Option<PyFilters>,
    ) -> PyResult<PyArrow<Table>> {
        // No `batch_size`: `read_all` then sizes the table's chunks by row group.
        let options = Self::read_options(None, column_names, schema, row_selection, filters);
        py.detach(|| into_table(self.0.read_all(&options)))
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

    /// The dataset's Parquet files, relative to `source` and with `/` separators, as
    /// `exclude_files` takes them. Listed once, then cached.
    #[getter]
    pub fn files(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        py.detach(|| self.0.relative_files().into_py())
    }

    fn __str__(&self) -> String {
        format!("ParquetDataset:('{}')", self.0.path())
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}

/// What `ParquetDataset(source)` accepts: a local directory, or a URL.
pub enum PyDatasetSource {
    Path(PathBuf),
    Url(String),
}

impl<'a, 'py> FromPyObject<'a, 'py> for PyDatasetSource {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: pyo3::inspect::PyStaticExpr = <PathBuf as FromPyObject<'_, '_>>::INPUT_TYPE;

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
        if let Ok(source) = obj.cast::<PyString>()
            && is_url(source.to_str()?)
        {
            return Ok(Self::Url(source.to_str()?.to_owned()));
        }
        Ok(Self::Path(obj.extract()?))
    }
}

/// `storage_options` configure an object store, so they make no sense for a local path.
pub fn reject_storage_options(storage_options: Option<&HashMap<String, String>>) -> PyResult<()> {
    if storage_options.is_some_and(|options| !options.is_empty()) {
        return Err(PyValueError::new_err(
            "`storage_options` only apply to a URL source, not to a local path",
        ));
    }
    Ok(())
}

impl PyParquetDataset {
    /// The read request the reading methods' keyword arguments describe.
    ///
    /// Every reading method builds its `ReadOptions` here, so that an option is threaded through
    /// in exactly one place.
    fn read_options(
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<PyArrow<Schema>>,
        row_selection: Option<PyRowSelection>,
        filters: Option<PyFilters>,
    ) -> ReadOptions {
        ReadOptions {
            batch_size,
            column_names,
            schema: schema.map(|py_schema| py_schema.0),
            row_selection: row_selection.map(|sel| sel.0),
            filters: filters.map(|f| f.0),
            ..Default::default()
        }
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
