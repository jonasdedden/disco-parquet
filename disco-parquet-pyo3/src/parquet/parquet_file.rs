use crate::errors::IntoPyResult;
use crate::parquet::metadata_reader::PyParquetMetadata;
use crate::parquet::parquet_dataset::reject_storage_options;
use crate::parquet::read_options::{PyPageIndexPolicy, PyRowSelectionPolicy};
use crate::parquet::record_data_reader::PyFileRecordBatchIterator;
use crate::parquet::row_selection::PyRowSelection;
use crate::utils::pyarrow::PyArrow;
use arrow::datatypes::Schema;
use arrow::pyarrow::Table;
use bytes::Bytes;
use disco_parquet_core::errors::DiscoParquetError;
use disco_parquet_core::parquet::parquet_file::{FileSource, ParquetFile, ReadLimits};
use disco_parquet_core::parquet::push_reader::READ_AHEAD_BYTES;
use disco_parquet_core::parquet::record_data_reader::{ReadBatches, ReadOptions};
use disco_parquet_core::storage::is_url;
use disco_parquet_core::utils::read_at::{ReadAt, SharedReadAt};
use pyo3::exceptions::PyTypeError;
use pyo3::pybacked::PyBackedBytes;
use pyo3::sync::{MutexExt, PyOnceLock};
use pyo3::types::{
    PyAnyMethods, PyBytes, PyMemoryView, PyString, PyStringMethods, PyType, PyTypeMethods,
};
use pyo3::{
    Borrowed, FromPyObject, Py, PyAny, PyErr, PyResult, Python, intern, pyclass, pymethods,
};
#[cfg(feature = "experimental-inspect")]
use pyo3::{type_hint_identifier, type_hint_subscript, type_hint_union};
use pyo3_io::{BoundPyBinaryReadSeek, PyBinaryRead, PyBinaryReadSeek};
use std::collections::HashMap;
use std::io::{self, Read, Seek, SeekFrom};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

/// What `ParquetFile(source)` accepts: a local path, a URL, the bytes of a file, or a binary
/// file-like object.
pub enum PyParquetFileSource {
    Path(PathBuf),
    Url(String),
    /// A source read on demand, and what to show in place of a path.
    Reader(SharedReadAt, &'static str),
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
        if let Ok(source) = obj.cast::<PyString>()
            && is_url(source.to_str()?)
        {
            return Ok(Self::Url(source.to_str()?.to_owned()));
        }
        // Paths first: `os.fspath` would also take `bytes`, which here are the file's contents.
        if obj.is_instance_of::<PyString>() || obj.hasattr(intern!(py, "__fspath__"))? {
            return Ok(Self::Path(obj.extract()?));
        }
        if let Ok(data) = buffer_to_bytes(obj) {
            return Ok(Self::Reader(Arc::new(data), "<bytes>"));
        }
        // Python shares the contents of a `BytesIO`, and copies them if it is written to later.
        static BYTES_IO: PyOnceLock<Py<PyType>> = PyOnceLock::new();
        if obj.is_exact_instance(BYTES_IO.import(py, "io", "BytesIO")?) {
            let data = buffer_to_bytes(obj.call_method0(intern!(py, "getvalue"))?.as_borrowed())?;
            return Ok(Self::Reader(Arc::new(data), "<file-like>"));
        }
        if obj.hasattr(intern!(py, "read"))? {
            return match PyBinaryReadSeek::py_new(obj.to_owned()) {
                Ok(file) => Ok(Self::Reader(
                    Arc::new(PyFileLikeReadAt::new(py, file)?),
                    "<file-like>",
                )),
                // A stream without random access (a pipe, a socket, a decompressing reader):
                // Parquet is read from the end first, so the only way is to read all of it, from
                // wherever the stream is. Bound to this thread, which holds the GIL anyway, the
                // whole read runs without attaching to Python per chunk.
                Err(
                    pyo3_io::Error::RefusesCapability {
                        query: "seekable", ..
                    }
                    | pyo3_io::Error::MissingMethod { method: "seek", .. },
                ) => {
                    let mut data = Vec::new();
                    PyBinaryRead::py_new(obj.to_owned())?
                        .into_bound(py)
                        .read_to_end(&mut data)?;
                    Ok(Self::Reader(Arc::new(Bytes::from(data)), "<file-like>"))
                }
                Err(err) => Err(err.into()),
            };
        }
        Err(PyTypeError::new_err(format!(
            "Expected a path, a bytes-like object or a binary file-like object, got {}",
            obj.get_type().name()?
        )))
    }
}

/// The contents of any object supporting the buffer protocol. `bytes` are immutable, so they are
/// referenced rather than copied; any other buffer may change after the call, so it is copied.
fn buffer_to_bytes(obj: Borrowed<'_, '_, PyAny>) -> PyResult<Bytes> {
    if obj.is_instance_of::<PyBytes>() {
        return Ok(Bytes::from_owner(obj.extract::<PyBackedBytes>()?));
    }
    let view = PyMemoryView::from(&obj)?;
    // `tobytes` flattens any shape and item format into the raw bytes, in C order.
    let bytes = view.call_method0(intern!(obj.py(), "tobytes"))?;
    Ok(Bytes::from_owner(bytes.extract::<PyBackedBytes>()?))
}

/// A seekable binary Python file-like object, read on demand at whatever offset the Parquet
/// reader asks for, as `pyarrow` reads one.
///
/// Reads come from threads that run without the GIL, so each one attaches to Python once, then
/// seeks and reads on the bound object until it has every byte it asked for: a raw stream's short
/// reads cost no further attaching. The seek and the reads run under a lock, as the object has
/// only the one position. Waiting for that lock detaches from Python again: a file's `read()` may
/// let other threads run in the middle, and one of them waiting for the lock while attached would
/// deadlock with it.
struct PyFileLikeReadAt {
    file: Mutex<PyBinaryReadSeek>,
    size: u64,
}

impl PyFileLikeReadAt {
    fn new(py: Python<'_>, file: PyBinaryReadSeek) -> PyResult<Self> {
        let size = file.bind(py).seek(SeekFrom::End(0))?;
        Ok(Self {
            file: Mutex::new(file),
            size,
        })
    }

    /// Runs `read` on the file, positioned at `offset`, with Python attached and the lock held.
    fn read_from<T>(
        &self,
        offset: u64,
        read: impl FnOnce(&mut BoundPyBinaryReadSeek<'_>) -> io::Result<T>,
    ) -> io::Result<T> {
        Python::attach(|py| {
            let file = self.file.lock_py_attached(py).map_err(|_| {
                io::Error::other("a previous read of the file-like object panicked")
            })?;
            let mut file = file.bind(py);
            file.seek(SeekFrom::Start(offset))?;
            read(&mut file)
        })
    }
}

impl ReadAt for PyFileLikeReadAt {
    fn size(&self) -> u64 {
        self.size
    }

    fn bytes_at(&self, offset: u64, length: usize) -> io::Result<Bytes> {
        // Keep the `bytes` Python returns (or that a readinto-only file-like filled) instead of
        // copying it into a zeroed Vec.
        self.read_from(offset, |file| {
            let data = file.read_bytes_exact(length)?;
            Ok(Bytes::from_owner(PyBackedBytes::from(data)))
        })
        .map_err(|err| match err.kind() {
            io::ErrorKind::UnexpectedEof => io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("expected {length} bytes at offset {offset}, the file ended before"),
            ),
            _ => err,
        })
    }
}

/// Reader for a single parquet file.
///
/// This reader can consume larger than memory parquet files.
///
/// Examples:
///     ```python
///     file = ParquetFile("input.parquet")
///
///     table: pyarrow.Table = file.read()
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
///     source: A `Path` or `str` pointing to a local Parquet file; a URL (`s3://bucket/key`,
///         `gs://bucket/key`, `az://container/key`, also `abfs[s]://`, `http[s]://host/path`,
///         `file:///absolute/path` or `memory:///key`, all `memory://` URLs sharing one in-memory
///         store for the lifetime of the process); the file's contents as `bytes`,
///         `bytearray`, `memoryview` or any other object supporting the buffer protocol; or a
///         binary file-like object such as `io.BytesIO` or a file opened in `"rb"` mode. `bytes`
///         are used in place, and so is what an `io.BytesIO` holds at this point; other buffers,
///         which could change later, are copied once, here. Any other seekable file-like object is
///         read on demand, as `pyarrow` reads one: only the footer and the column chunks a read
///         needs, so it must stay open while the `ParquetFile` is used, and its position is moved
///         by every read. A file-like object that cannot seek
///         is read completely, here, from its current position. A text-mode stream or one that cannot be
///         read raises `TypeError`, a closed file `ValueError`.
///     storage_options: Options for the object store of a URL `source`, passed to
///         `object_store`'s builder for its scheme, e.g. `{"aws_region": "eu-west-1",
///         "aws_endpoint": "http://localhost:9000", "aws_allow_http": "true"}`,
///         `{"aws_session_token": ...}` or `{"google_service_account": ...}`. Credentials not
///         given here are read from the environment. Not allowed for any other `source`.
///     max_concurrent_io_ops: How many row groups `read()` reads and decodes at once, each holding
///         its share of memory while it is decoded. Defaults to 4 for a local file (also the most
///         it uses) and to 8 for a URL; 1 reads one row group after another.
///         With fewer row groups than that, and in `read_row_batches()`, up to 4 threads decode
///         different columns of a row group instead, which 1 turns off as well.
///     read_ahead_batches: How many decoded batches `read_row_batches()` buffers ahead of you.
///         Defaults to 1, and to 2 for a URL, or 3 more next to a busy Python thread. Batches of
///         less than 32768 rows count together. 0 decodes on your thread alone, unless `source` is a
///         URL. Other file-like objects than `io.BytesIO` are only read when you ask for a batch.
///     read_ahead_bytes: How many bytes of upcoming row groups to fetch from a URL while the
///         current one is decoded, in addition to that row group. Defaults to 64 MiB. It is also the
///         most that small row groups are joined to, to read them from a file-like object at once: the
///         slower its calls, the more, and 4 MiB if they are fast.
#[pyclass(subclass, module = "disco.parquet")]
#[pyo3(name = "ParquetFile")]
pub struct PyParquetFile(ParquetFile);

#[pymethods]
impl PyParquetFile {
    /// The source the file was opened from: its path, its URL, or `"<bytes>"` or
    /// `"<file-like>"`.
    #[getter]
    fn source(&self) -> String {
        self.0.path()
    }

    #[new]
    #[pyo3(signature = (
        source,
        *,
        storage_options=None,
        max_concurrent_io_ops=None,
        read_ahead_batches=None,
        read_ahead_bytes=READ_AHEAD_BYTES,
    ))]
    pub fn new(
        source: PyParquetFileSource,
        storage_options: Option<HashMap<String, String>>,
        max_concurrent_io_ops: Option<NonZeroUsize>,
        read_ahead_batches: Option<usize>,
        read_ahead_bytes: u64,
    ) -> PyResult<Self> {
        if !matches!(source, PyParquetFileSource::Url(_)) {
            reject_storage_options(storage_options.as_ref())?;
        }
        let mut file = match source {
            PyParquetFileSource::Url(url) => {
                ParquetFile::from_url(&url, storage_options.unwrap_or_default()).into_py()?
            }
            PyParquetFileSource::Path(path) => ParquetFile::new(path).into_py()?,
            PyParquetFileSource::Reader(reader, name) => ParquetFile::from_reader(reader, name),
        };
        file.limits = ReadLimits {
            max_concurrent_io_ops: max_concurrent_io_ops.map(NonZeroUsize::get),
            read_ahead_batches,
            read_ahead_bytes,
        };
        Ok(Self(file))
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
        py: Python<'_>,
        column_index_policy: Option<PyPageIndexPolicy>,
        offset_index_policy: Option<PyPageIndexPolicy>,
    ) -> PyResult<()> {
        py.detach(|| {
            self.0.populate_metadata_cache(
                column_index_policy.map(std::convert::Into::into),
                offset_index_policy.map(std::convert::Into::into),
            )
        })
        .into_py()
    }

    /// Experimental: Clear the metadata cache populated with `.populate_metadata_cache()`, and
    /// forget the footer read before.
    ///
    /// A `ParquetFile` reads its footer once and keeps it for `metadata()` and every read. Clear it
    /// if the file was rewritten since.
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
        let options = read_options(
            row_group_ids,
            batch_size,
            column_names,
            schema,
            row_selection,
            row_selection_policy,
        );
        let ahead = self.0.limits.read_ahead_batches;
        py.detach(|| {
            self.0
                .iter_row_batches(options)
                .into_py()
                .map(|batches| PyFileRecordBatchIterator::new(batches, ahead))
        })
    }

    /// Read the whole file, or the parts of it that the arguments select, as one
    /// `pyarrow.Table`, like `pyarrow.parquet.ParquetFile.read`.
    ///
    /// The table has the schema of the selected columns (or `schema`) even if no row is read,
    /// e.g. for a file without rows, an empty `row_group_ids` list or a `row_selection` that
    /// selects nothing. Its columns are split into chunks of at most as many rows as the largest
    /// row group read has, so there is about one chunk per row group.
    ///
    /// Args:
    ///     row_group_ids: If given, only read the row groups with the specified ids.
    ///     column_names: An optional list of column names to load. Defaults to None, which means
    ///         every column is loaded.
    ///     schema: An optional schema to which to coerce the data, if possible. In the
    ///         case that the explicit schema differs in unresolvable ways from the contents of
    ///         the actual file's data, this will result in a SchemaCoercionError.
    ///     row_selection: An optional RowSelection to specify which rows to read. This allows
    ///         efficient skipping of rows during reading (applied before fetching column data).
    ///         As with `read_row_batches`, it applies to the concatenation of the row groups
    ///         selected by `row_group_ids`.
    ///     row_selection_policy: [Experimental] Configure how row selections should be materialised
    ///         during execution.
    ///
    /// Returns:
    ///     All selected rows as a `pyarrow.Table`.
    #[pyo3(signature = (*, row_group_ids=None, column_names=None, schema=None, row_selection=None, row_selection_policy=None))]
    fn read(
        &self,
        py: Python<'_>,
        row_group_ids: Option<Vec<usize>>,
        column_names: Option<Vec<String>>,
        schema: Option<PyArrow<Schema>>,
        row_selection: Option<PyRowSelection>,
        row_selection_policy: Option<PyRowSelectionPolicy>,
    ) -> PyResult<PyArrow<Table>> {
        // No `batch_size`: `read_all` then sizes the table's chunks by row group.
        let options = read_options(
            row_group_ids,
            None,
            column_names,
            schema,
            row_selection,
            row_selection_policy,
        );
        py.detach(|| into_table(self.0.read_all(options)))
    }

    /// Read the given row groups as one `pyarrow.Table`, like
    /// `pyarrow.parquet.ParquetFile.read_row_groups`. The same as `read(row_group_ids=...)`; see
    /// `read` for the other arguments.
    ///
    /// Args:
    ///     row_group_ids: The ids of the row groups to read, in the order to read them in.
    ///
    /// Returns:
    ///     The rows of the given row groups as a `pyarrow.Table`.
    #[pyo3(signature = (row_group_ids, *, column_names=None, schema=None, row_selection=None, row_selection_policy=None))]
    fn read_row_groups(
        &self,
        py: Python<'_>,
        row_group_ids: Vec<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<PyArrow<Schema>>,
        row_selection: Option<PyRowSelection>,
        row_selection_policy: Option<PyRowSelectionPolicy>,
    ) -> PyResult<PyArrow<Table>> {
        self.read(
            py,
            Some(row_group_ids),
            column_names,
            schema,
            row_selection,
            row_selection_policy,
        )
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
        let options = read_options(
            Some(vec![row_group_id]),
            table_batch_size,
            column_names,
            schema,
            row_selection,
            row_selection_policy,
        );
        py.detach(|| into_table(self.0.read_all(options)))
    }

    /// Will read & parse the parquet file footer and store it in a queryable Python object.
    ///
    /// The footer is read once, by the first call or read, and kept.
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
            FileSource::Reader { name, .. } => format!("ParquetFile:({name})"),
            FileSource::Local(_) | FileSource::Remote(_) => {
                format!("ParquetFile:('{}')", self.0.path())
            }
        }
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}

/// The read request the reading methods' keyword arguments describe.
///
/// Every reading method builds its `ReadOptions` here, so that an option is threaded through in
/// exactly one place.
pub(crate) fn read_options(
    row_group_ids: Option<Vec<usize>>,
    batch_size: Option<usize>,
    column_names: Option<Vec<String>>,
    schema: Option<PyArrow<Schema>>,
    row_selection: Option<PyRowSelection>,
    row_selection_policy: Option<PyRowSelectionPolicy>,
) -> ReadOptions {
    ReadOptions {
        row_group_ids,
        batch_size,
        column_names,
        schema: schema.map(|py_schema| Arc::new(py_schema.0)),
        row_selection: row_selection.map(|sel| sel.0),
        row_selection_policy: row_selection_policy.map(std::convert::Into::into),
    }
}

/// Turn the result of a whole-table read into a `pyarrow.Table`.
pub fn into_table(read: Result<ReadBatches, DiscoParquetError>) -> PyResult<PyArrow<Table>> {
    let ReadBatches { schema, batches } = read.into_py()?;
    Ok(PyArrow(
        Table::try_new(batches, schema)
            .map_err(DiscoParquetError::from)
            .into_py()?,
    ))
}
