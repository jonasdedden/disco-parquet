use crate::errors::IntoPyResult;
use crate::parquet::metadata_reader::{PyParquetFileInfo, PyParquetMetadata};
use crate::parquet::record_data_reader::PyFileRecordBatchIterator;
use crate::parquet::row_selection::PyRowSelection;
use crate::parquet::statistics::{PyStatistics, StatisticsRequest, collect_column_statistics};
use crate::storage::PyS3Config;
use crate::utils::python::{PyPageIndexPolicy, PyRowGroupReadResult, PyRowSelectionPolicy};
use arrow::datatypes::Schema;
use arrow::pyarrow::{PyArrowType, Table};
use disco_parquet_core::errors::DiscoParquetError;
use disco_parquet_core::parquet::constants::{DEFAULT_BATCH_SIZE, DEFAULT_FILE_BUFFER_SIZE};
use disco_parquet_core::parquet::parquet_file::{FileSource, ParquetFile};
use disco_parquet_core::parquet::record_data_reader::{ReadOptions, RowGroupReadResult};
use disco_parquet_core::storage::RemoteFile;
use pyo3::{PyResult, Python, pyclass, pymethods};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

/// Reader for a single parquet file.
///
/// This reader can consume larger than memory parquet files.
///
/// Examples:
///     ```python
///     file = ParquetFile("input.parquet")
///
///     row_group_batch: pyarrow.RecordBatch = file.read_row_group(0)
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
///     source: A `Path` or `str` pointing to a local Parquet file.
///     file_buffer_size: Read-ahead for the small structural reads (footer, page headers) of a
///         local file. Column data is fetched exactly, in one positioned read per range, so it is
///         unaffected by this. Values above 64 KiB are clamped, because read-ahead beyond that
///         buys no syscalls and only transfers bytes that are then discarded. `None` disables
///         read-ahead entirely.
#[pyclass(subclass)]
#[pyo3(name = "ParquetFile")]
pub struct PyParquetFile(ParquetFile);

#[pymethods]
impl PyParquetFile {
    /// The source location of the ParquetFile.
    /// For local files this is the filesystem path; for remote files it is the object store key.
    #[getter]
    fn source(&self) -> String {
        self.0.path()
    }

    #[new]
    #[pyo3(signature = (source, file_buffer_size=Some(DEFAULT_FILE_BUFFER_SIZE)))]
    pub fn new(source: PathBuf, file_buffer_size: Option<usize>) -> PyResult<Self> {
        Ok(Self(ParquetFile::new(source, file_buffer_size).into_py()?))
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

    /// Given a parquet file, return a list of ParquetFileInfo objects,
    /// containing the file name and the number of row groups in that file.
    ///
    /// This call mainly exists for providing an exact match to the API of `ParquetDataset`, but
    /// `.file_info` can be more canonical to use for a single file and is returning the same data.
    fn gather_parquet_file_info(&self, py: Python<'_>) -> PyResult<Vec<PyParquetFileInfo>> {
        // A single file has exactly one entry. The list only exists so that the signature matches
        // `ParquetDataset`, so it is built here at the boundary rather than in the core crate.
        py.detach(|| Ok(vec![PyParquetFileInfo(self.0.file_info().into_py()?)]))
    }

    /// Given a parquet file, return a ParquetFileInfo object,
    /// containing the file name and the number of row groups in that file.
    fn file_info(&self, py: Python<'_>) -> PyResult<PyParquetFileInfo> {
        py.detach(|| self.0.file_info().into_py().map(PyParquetFileInfo))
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
    ///         Use `ParquetFile.head([N])`, `ParquetFile.tail([N])`,
    ///         `RowSelection.range([start], [end])`,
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
        schema: Option<PyArrowType<Schema>>,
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

    /// Create a RowSelection that selects the first N rows.
    ///
    /// Args:
    ///     n: Number of rows to select from the beginning
    fn head(&self, n: usize) -> PyResult<PyRowSelection> {
        self.0.head(n).into_py().map(PyRowSelection)
    }

    /// Create a RowSelection that selects the last N rows.
    ///
    /// Args:
    ///     n: Number of rows to select from the end
    fn tail(&self, n: usize) -> PyResult<PyRowSelection> {
        self.0.tail(n).into_py().map(PyRowSelection)
    }

    /// Read all rows of a single row group as a single `pyarrow.RecordBatch`.
    ///
    /// Note that when `table_batch_size` is set, the return type will be `pyarrow.Table` instead.
    ///
    /// Args:
    ///     row_group_id: Index of the row group to load.
    ///     column_names: An optional list of column names to load. Defaults to None, which means
    ///         every column is loaded.
    ///     schema: An optional schema to which to coerce RecordBatch data, if possible. In the
    ///         case that the explicit schema differs in unresolvable ways from the contents of
    ///         the actual file's data, this will result in a SchemaCoercionError.
    ///     table_batch_size: If this value is set to some `int`, it will lead to the return
    ///         value of this function being a `pyarrow.Table` instead of `pyarrow.RecordBatch`.
    ///         This can help in circumstances where a file has very large row groups that are not
    ///         expressible as a single `RecordBatch` anymore because of index overflows of internal
    ///         column `Array`. `pyarrow.Table` solves this by representing the row group columns as
    ///         `ChunkedArray`, which are split up representations of each column, such that
    ///         index overflows don't happen anymore.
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
        schema: Option<PyArrowType<Schema>>,
        table_batch_size: Option<usize>,
        row_selection: Option<PyRowSelection>,
        row_selection_policy: Option<PyRowSelectionPolicy>,
    ) -> PyResult<PyRowGroupReadResult> {
        py.detach(|| {
            let result = self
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
            Ok(match result {
                RowGroupReadResult::Single(batch) => {
                    PyRowGroupReadResult::Single(PyArrowType(batch))
                }
                RowGroupReadResult::Chunks(chunks) => {
                    // We can access `chunks[0]` since it was checked before
                    // that it's a non-empty `Vec<RecordBatch>`.
                    let schema = chunks[0].schema();
                    PyRowGroupReadResult::Chunks(PyArrowType(
                        Table::try_new(chunks, schema)
                            .map_err(DiscoParquetError::from)
                            .into_py()?,
                    ))
                }
            })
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

    /// Calculate statistics (line, byte and/or UTF8 character count) of given columns.
    ///
    /// The columns have to be of `ListArray[Utf8Array]` or `ListArray[BinaryArray]` type
    /// (or `LargeListArray`, `LargeUtf8Array` / `LargeBinaryArray` respectively) for most features
    /// to work. This call per default will calculate the inquired statistics on the given amount
    /// of rows (`num_rows`) and then extrapolate that measurement to the number of rows that
    /// the entire file has (which is determined by the file footer).
    ///
    /// Args:
    ///     column_names: A list of column names to load and calculate statistics for.
    ///     num_rows: If `int`, read at least `num_rows` rows to extrapolate statistics. If
    ///         None, it will read all rows in the dataset. Defaults to 5120.
    ///     count_lines: Whether to count number of lines (elements in the lists). Works on all
    ///         `ListArray` or `LargeListArray` types.
    ///     count_bytes: Whether to count number of bytes across the lines in the dataset. Works on
    ///         `ListArray[Utf8Array]` or `ListArray[BinaryArray]` (or `LargeListArray`,
    ///         `LargeUtf8Array` / `LargeBinaryArray` respectively).
    ///     count_chars: Whether to count number of Unicode characters across the lines in the
    ///         dataset. Works on `ListArray[Utf8Array]` (or `LargeListArray`, `LargeUtf8Array`
    ///         respectively).
    ///     extrapolate: Whether to extrapolate the statistics to the entire file by comparing
    ///         how many rows have been read in this function with how many rows there are in
    ///         the file. Defaults to True.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
            column_names,
            num_rows=5120,
            count_lines=true,
            count_bytes=true,
            count_chars=true,
            extrapolate=true,
        ))]
    fn column_statistics(
        &self,
        py: Python<'_>,
        column_names: Vec<String>,
        num_rows: Option<usize>,
        count_lines: bool,
        count_bytes: bool,
        count_chars: bool,
        extrapolate: bool,
    ) -> PyResult<HashMap<String, PyStatistics>> {
        py.detach(|| {
            let request = StatisticsRequest {
                column_names,
                num_rows,
                count_lines,
                count_bytes,
                count_chars,
            };
            let batches = self
                .0
                .init_row_batch_iterator(Arc::new(ReadOptions {
                    batch_size: Some(DEFAULT_BATCH_SIZE),
                    column_names: Some(request.column_names.clone()),
                    // No row selection for statistics.
                    ..Default::default()
                }))
                .into_py()?;
            collect_column_statistics(
                batches,
                &request,
                // A single file knows its exact row count from the footer.
                extrapolate.then_some(|| Ok(self.0.metadata().into_py()?.num_rows)),
            )
        })
    }

    fn __str__(&self) -> String {
        match &self.0.source {
            FileSource::Local(path) => format!("ParquetFile:('{}')", path.display()),
            FileSource::Remote { path, .. } => format!("ParquetFile:(s3:'{path}')"),
        }
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}
