use crate::errors::IntoPyResult;
use crate::parquet::metadata_reader::PyParquetMetadata;
use crate::parquet::read_options::{PyPageIndexPolicy, PyRowSelectionPolicy};
use crate::parquet::record_data_reader::PyFileRecordBatchIterator;
use crate::parquet::row_selection::PyRowSelection;
use crate::storage::PyS3Config;
use crate::utils::pyarrow::PyArrow;
use arrow::datatypes::Schema;
use arrow::pyarrow::Table;
use disco_parquet_core::errors::DiscoParquetError;
use disco_parquet_core::parquet::parquet_file::{FileSource, ParquetFile};
use disco_parquet_core::parquet::record_data_reader::ReadOptions;
use disco_parquet_core::storage::RemoteFile;
use pyo3::exceptions::PyTypeError;
use pyo3::types::{PyAnyMethods, PyBytes, PyBytesMethods, PyMemoryView, PyString, PyTypeMethods};
use pyo3::{Borrowed, FromPyObject, PyAny, PyErr, PyResult, Python, intern, pyclass, pymethods};
#[cfg(feature = "experimental-inspect")]
use pyo3::{type_hint_identifier, type_hint_subscript, type_hint_union};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

/// What `ParquetFile(source)` accepts: a local path, the bytes of a file, or a binary file-like
/// object. The latter two are copied into memory once, at construction.
pub enum PyParquetFileSource {
    Path(PathBuf),
    /// The file's bytes, and what to show in place of a path.
    Memory(Vec<u8>, &'static str),
}

impl<'a, 'py> FromPyObject<'a, 'py> for PyParquetFileSource {
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const INPUT_TYPE: pyo3::inspect::PyStaticExpr = type_hint_union!(
        <PathBuf as FromPyObject<'_, '_>>::INPUT_TYPE,
        type_hint_identifier!("collections.abc", "Buffer"),
        type_hint_subscript!(
            type_hint_identifier!("_typeshed", "SupportsRead"),
            type_hint_identifier!("builtins", "bytes")
        )
    );

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
        let py = obj.py();
        // Paths first: `os.fspath` would also take `bytes`, which here are the file's contents.
        if obj.is_instance_of::<PyString>() || obj.hasattr(intern!(py, "__fspath__"))? {
            return Ok(Self::Path(obj.extract()?));
        }
        if let Ok(data) = buffer_to_vec(obj) {
            return Ok(Self::Memory(data, "<bytes>"));
        }
        if obj.hasattr(intern!(py, "read"))? {
            // Like `pyarrow`, read the whole file regardless of where the stream currently is,
            // e.g. at the end of a `BytesIO` just written to.
            if obj.hasattr(intern!(py, "seek"))? {
                obj.call_method1(intern!(py, "seek"), (0,))?;
            }
            let content = obj.call_method0(intern!(py, "read"))?;
            let data = buffer_to_vec(content.as_borrowed()).map_err(|_| {
                PyTypeError::new_err(
                    "The file-like object's `read()` must return bytes: open it in binary mode",
                )
            })?;
            return Ok(Self::Memory(data, "<file-like>"));
        }
        Err(PyTypeError::new_err(format!(
            "Expected a path, a bytes-like object or a binary file-like object, got {}",
            obj.get_type().name()?
        )))
    }
}

/// Copy the contents of any object supporting the buffer protocol.
fn buffer_to_vec(obj: Borrowed<'_, '_, PyAny>) -> PyResult<Vec<u8>> {
    if let Ok(bytes) = obj.cast::<PyBytes>() {
        return Ok(bytes.as_bytes().to_vec());
    }
    let view = PyMemoryView::from(&obj)?;
    // `tobytes` flattens any shape and item format into the raw bytes, in C order.
    let bytes = view.call_method0(intern!(obj.py(), "tobytes"))?;
    Ok(bytes.cast::<PyBytes>()?.as_bytes().to_vec())
}

/// Reader for a single parquet file.
///
/// This reader can consume larger than memory parquet files.
///
/// Examples:
///     ```python
///     file = ParquetFile("input.parquet")
///
///     row_group: pyarrow.Table = file.read_row_group(0)
///
///     record_batch: pyarrow.RecordBatch
///     for record_batch in file.read_row_batches():
///         ...
///     ```
///
/// ---
///
/// `__init__`: Initialize a `ParquetFile` reader.
///
/// Args:
///     source: A `Path` or `str` pointing to a local Parquet file; the file's contents as `bytes`,
///         `bytearray`, `memoryview` or any other object supporting the buffer protocol; or a
///         binary file-like object such as `io.BytesIO` or a file opened in `"rb"` mode. Contents
///         and file-like objects are copied into memory once, here: a file-like object is read
///         completely, from its start. For files in object storage, see `from_url`.
#[pyclass(subclass, module = "disco.parquet")]
#[pyo3(name = "ParquetFile")]
pub struct PyParquetFile(ParquetFile);

#[pymethods]
impl PyParquetFile {
    /// The source location of the ParquetFile.
    /// For local files this is the filesystem path; for remote files it is the object store key;
    /// for in-memory sources it is `"<bytes>"` or `"<file-like>"`.
    #[getter]
    fn source(&self) -> String {
        self.0.path()
    }

    #[new]
    pub fn new(source: PyParquetFileSource) -> PyResult<Self> {
        match source {
            PyParquetFileSource::Path(path) => Ok(Self(ParquetFile::new(path).into_py()?)),
            PyParquetFileSource::Memory(data, name) => {
                Ok(Self(ParquetFile::from_bytes(data, name)))
            }
        }
    }

    /// Open a Parquet file at a URL.
    ///
    /// Supported are `s3://bucket/key`, `gs://bucket/key`, `az://container/key` (also
    /// `abfs[s]://`), `http[s]://host/path`, `file:///absolute/path` and `memory:///key`. All
    /// `memory://` URLs share one in-memory store for the lifetime of the process.
    ///
    /// Args:
    ///     url: The URL of the file.
    ///     storage_options: Options for the store, passed to `object_store`'s builder for the
    ///         URL's scheme, e.g. `{"aws_region": "eu-west-1", "aws_endpoint": "http://..."}`,
    ///         `{"aws_session_token": ...}` or `{"google_service_account": ...}`. Credentials not
    ///         given here are read from the environment.
    ///
    /// Returns:
    ///     A `ParquetFile` reading from the URL.
    #[staticmethod]
    #[pyo3(signature = (url, *, storage_options=None))]
    pub fn from_url(url: &str, storage_options: Option<HashMap<String, String>>) -> PyResult<Self> {
        Ok(Self(
            ParquetFile::from_url(url, storage_options.unwrap_or_default()).into_py()?,
        ))
    }

    /// Open a Parquet file stored in S3 (or an S3-compatible store).
    ///
    /// Args:
    ///     config: An `S3Config` describing the bucket and credentials.
    ///     path: The object key within the bucket, e.g. `"prefix/part-0.parquet"`.
    #[staticmethod]
    #[pyo3(signature = (config, path))]
    pub fn from_s3(config: PyS3Config, path: String) -> PyResult<Self> {
        let store = config.build_store()?;
        Ok(Self(ParquetFile::from_remote(RemoteFile {
            store,
            path,
            content_length: None,
        })))
    }

    /// Experimental: Populate the metadata cache for faster repeated access to rows or row groups
    /// of the same parquet file.
    ///
    /// Regarding `[column/offset]_index_policy`:
    ///   Enable reading the `PageIndex` from the metadata, if present (defaults to false)
    ///   The `PageIndex` can be used to push down predicates to the parquet scan, potentially
    ///   eliminating unnecessary IO, by some query engines.
    ///
    /// Args:
    ///     column_index_policy: Sets the `PageIndexPolicy` for the Parquet `ColumnIndex` structure.
    ///         The `ColumnIndex` contains min/max statistics for each page, which can be used for
    ///         predicate pushdown and page-level pruning.
    ///     offset_index_policy: Sets the `PageIndexPolicy` for the Parquet `OffsetIndex` structure.
    ///         The `OffsetIndex` contains the locations and sizes of each page, which enables
    ///         efficient page-level skipping and random access within column chunks.
    #[pyo3(signature = (column_index_policy=None, offset_index_policy=None))]
    pub fn populate_metadata_cache(
        &mut self,
        column_index_policy: Option<PyPageIndexPolicy>,
        offset_index_policy: Option<PyPageIndexPolicy>,
    ) -> PyResult<()> {
        self.0
            .populate_metadata_cache(
                column_index_policy.map(std::convert::Into::into),
                offset_index_policy.map(std::convert::Into::into),
            )
            .into_py()
    }

    /// Experimental: Clear the metadata cache populated with `.populate_metadata_cache()`.
    pub fn clear_metadata_cache(&mut self) {
        self.0.clear_metadata_cache()
    }

    /// Given a parquet file, return an iterator over RecordBatches.
    ///
    /// The RecordBatches don't necessarily have to be as large as row groups, but almost arbitrary
    /// sizes can be requested. This can be very helpful in RAM constrained environments.
    /// Note that the lower limit for the yielded batch size is the used data page size of the file
    /// (https://parquet.apache.org/docs/file-format/configurations/), but loading so small chunks
    /// of data comes with considerable overhead.
    ///
    /// Args:
    ///     row_group_ids: If given, only load the row groups with the specified ids.
    ///     batch_size: Numer of rows each record batch shall have. Defaults to 1024.
    ///     column_names: An optional list of column names to load. Defaults to None, which means
    ///         every column is loaded.
    ///     schema: An optional schema to which to coerce RecordBatch data, if possible. In the
    ///         case that the explicit schema differs in unresolvable ways from the contents of
    ///         the actual file's data, this will result in a SchemaCoercionError.
    ///     row_selection: An optional RowSelection to specify which rows to read. This allows
    ///         efficient skipping of rows during reading (applied before fetching column data).
    ///         Use `RowSelection.range([start], [end])`,
    ///         `RowSelection.from_indices([list of indices])` or
    ///         `RowSelection.from_selectors([list of RowSelectors])` to create selections.
    ///         Note that when applying `row_selection` together with `row_group_ids`, the
    ///         `row_selection` *after* the `row_group_ids` filtering was applied. In a practical
    ///         example this means that when filtering for row groups 3 and 6,
    ///         a `RowSelector.select(25)` will select the first 25 rows of the concatenation
    ///         of row groups 3 and 6.
    ///     row_selection_policy: [Experimental] Configure how row selections should be materialised
    ///         during execution.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (row_group_ids=None, batch_size=1024, column_names=None, schema=None, row_selection=None, row_selection_policy=None))]
    fn read_row_batches(
        &self,
        py: Python<'_>,
        row_group_ids: Option<Vec<usize>>,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<PyArrow<Schema>>,
        row_selection: Option<PyRowSelection>,
        row_selection_policy: Option<PyRowSelectionPolicy>,
    ) -> PyResult<PyFileRecordBatchIterator> {
        py.detach(|| {
            self.0
                .iter_row_batches(ReadOptions {
                    row_group_ids,
                    batch_size,
                    column_names,
                    schema: schema.map(|py_schema| py_schema.0),
                    row_selection: row_selection.map(|sel| sel.0),
                    row_selection_policy: row_selection_policy.map(std::convert::Into::into),
                })
                .into_py()
                .map(PyFileRecordBatchIterator)
        })
    }

    /// Read all rows of a single row group as a `pyarrow.Table`, like
    /// `pyarrow.parquet.ParquetFile.read_row_group`.
    ///
    /// Args:
    ///     row_group_id: Index of the row group to load.
    ///     column_names: An optional list of column names to load. Defaults to None, which means
    ///         every column is loaded.
    ///     schema: An optional schema to which to coerce RecordBatch data, if possible. In the
    ///         case that the explicit schema differs in unresolvable ways from the contents of
    ///         the actual file's data, this will result in a SchemaCoercionError.
    ///     table_batch_size: Maximum number of rows per chunk of the returned table's columns.
    ///         Defaults to None, which reads the row group in as few chunks as possible (usually
    ///         one).
    ///     row_selection: An optional RowSelection to specify which rows to read. This allows
    ///         efficient skipping of rows during reading (applied before fetching column data).
    ///         Note that the `row_selection` will be applied relative to the start of
    ///         the row group, which means that a `RowSelector.select(5)` would select the first 5
    ///         rows of your specified row group.
    ///     row_selection_policy: [Experimental] Configure how row selections should be materialised
    ///         during execution.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (row_group_id, column_names=None, schema=None, *, table_batch_size=None, row_selection=None, row_selection_policy=None))]
    fn read_row_group(
        &self,
        py: Python<'_>,
        row_group_id: usize,
        column_names: Option<Vec<String>>,
        schema: Option<PyArrow<Schema>>,
        table_batch_size: Option<usize>,
        row_selection: Option<PyRowSelection>,
        row_selection_policy: Option<PyRowSelectionPolicy>,
    ) -> PyResult<PyArrow<Table>> {
        py.detach(|| {
            let batches = self
                .0
                .read_row_group(
                    row_group_id,
                    table_batch_size,
                    ReadOptions {
                        column_names,
                        schema: schema.map(|py_schema| py_schema.0),
                        row_selection: row_selection.map(|py_selection| py_selection.0),
                        row_selection_policy: row_selection_policy.map(std::convert::Into::into),
                        ..Default::default()
                    },
                )
                .into_py()?;
            // `read_row_group` never returns an empty `Vec`, so `batches[0]` exists.
            let schema = batches[0].schema();
            Ok(PyArrow(
                Table::try_new(batches, schema)
                    .map_err(DiscoParquetError::from)
                    .into_py()?,
            ))
        })
    }

    /// Will read & parse the parquet file footer and store it in a queryable Python object.
    fn metadata(&self, py: Python<'_>) -> PyResult<PyParquetMetadata> {
        py.detach(|| {
            self.0
                .metadata()
                .into_py()
                .map(|m| PyParquetMetadata(Arc::new(m)))
        })
    }

    fn __str__(&self) -> String {
        match &self.0.source {
            FileSource::Local(path) => format!("ParquetFile:('{}')", path.display()),
            FileSource::Memory { name, .. } => format!("ParquetFile:({name})"),
            FileSource::Remote { store, path, .. } => format!("ParquetFile:({store}, '{path}')"),
        }
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}
