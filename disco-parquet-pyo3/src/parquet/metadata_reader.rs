use crate::errors::IntoPyResult;
use crate::parquet::write_options::PyCompression;
use crate::utils::pyarrow::PyArrow;
use arrow::array::Array;
use arrow::datatypes::Schema;
use arrow::pyarrow::ToPyArrow;
use disco_parquet_core::parquet::column_statistics::{
    decode_statistics_value, effective_logical_type, footer_statistics, has_min_max,
    logical_type_name,
};
use disco_parquet_core::parquet::metadata_reader::ParquetMetadata;
use disco_parquet_core::parquet::metadata_reader::RowGroupMetadata;
use parquet::basic::Compression;
use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescPtr;
use pyo3::exceptions::PyIndexError;
#[cfg(feature = "experimental-inspect")]
use pyo3::inspect::{PyStaticConstant, PyStaticExpr};
use pyo3::types::{PyAnyMethods, PyBytes, PyTuple};
use pyo3::{Bound, IntoPyObject, Py, PyAny, PyErr, PyResult, Python, pyclass, pymethods};
// The `type_hint_*` macros recurse into themselves unqualified, so they have to be in scope by name.
#[cfg(feature = "experimental-inspect")]
use pyo3::{type_hint_identifier, type_hint_subscript};
use std::collections::HashMap;
use std::sync::Arc;

/// Strings handed to Python as a `tuple[str, ...]`, as pyarrow returns `encodings`. A `Vec` would
/// become a `list`, and a bare `PyTuple` would be stubbed as an unparametrized `tuple`.
pub struct StrTuple(Vec<String>);

impl<'py> IntoPyObject<'py> for StrTuple {
    type Target = PyTuple;
    type Output = Bound<'py, PyTuple>;
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const OUTPUT_TYPE: PyStaticExpr = type_hint_subscript!(
        type_hint_identifier!("builtins", "tuple"),
        type_hint_identifier!("builtins", "str"),
        PyStaticExpr::Constant {
            value: PyStaticConstant::Ellipsis
        }
    );

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        PyTuple::new(py, self.0)
    }
}

/// A decoded statistics value, of whichever Python type the column's logical type maps to. Stubbed
/// as `object` rather than `Any`, so that callers narrow it before use.
pub struct PyValue(Py<PyAny>);

impl<'py> IntoPyObject<'py> for PyValue {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    #[cfg(feature = "experimental-inspect")]
    const OUTPUT_TYPE: PyStaticExpr = type_hint_identifier!("builtins", "object");

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        Ok(self.0.into_bound(py))
    }
}

/// `"None"` for a missing value, else the value's `Display`, for the `__repr__`s below.
fn display_or_none<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| String::from("None"), |value| value.to_string())
}

/// Statistics about one column chunk, as stored in the Parquet footer.
///
/// Tries to be similar to `pyarrow.parquet.Statistics`. These are the statistics the writer stored
/// in the footer, so reading them costs no IO beyond the footer; the data is never scanned. Any
/// statistic the writer did not store is `None`, never a made-up `0`.
#[pyclass(module = "disco.parquet")]
#[pyo3(name = "Statistics")]
pub struct PyStatistics {
    statistics: Statistics,
    descr: ColumnDescPtr,
}

impl PyStatistics {
    /// `min` or `max` decoded to a Python value, `None` unless both are present.
    fn decode(&self, py: Python<'_>, bytes: Option<&[u8]>) -> PyResult<Option<PyValue>> {
        let Some(bytes) = bytes.filter(|_| has_min_max(&self.statistics)) else {
            return Ok(None);
        };
        // A one-element Arrow array of the value's logical type, handed to pyarrow, so that the
        // Python value is exactly the one `pyarrow.parquet.Statistics.min` would return.
        let array = decode_statistics_value(&self.descr, bytes).into_py()?;
        let value = array
            .to_data()
            .to_pyarrow(py)?
            .get_item(0)?
            .call_method0("as_py")?;
        Ok(Some(PyValue(value.unbind())))
    }

    /// The encoded bytes of `min` or `max`, `None` unless both are present.
    fn raw<'py>(&self, py: Python<'py>, bytes: Option<&[u8]>) -> Option<Bound<'py, PyBytes>> {
        bytes
            .filter(|_| has_min_max(&self.statistics))
            .map(|bytes| PyBytes::new(py, bytes))
    }
}

#[pymethods]
impl PyStatistics {
    /// Whether both a min and a max are stored.
    #[getter]
    fn has_min_max(&self) -> bool {
        has_min_max(&self.statistics)
    }

    /// Smallest value of the column chunk, as the Python equivalent of the column's logical type.
    ///
    /// For example `int`, `float`, `bool`, `str` for strings, `bytes` for other binary data,
    /// `datetime.date`, `datetime.time`, `datetime.datetime` and `decimal.Decimal`; the same value
    /// `pyarrow.parquet.Statistics.min` returns. A writer may store a truncated min for long string
    /// or binary values, which is returned as stored. `None` unless both min and max are stored.
    #[getter]
    fn min(&self, py: Python<'_>) -> PyResult<Option<PyValue>> {
        self.decode(py, self.statistics.min_bytes_opt())
    }

    /// Largest value of the column chunk, decoded like `min`.
    #[getter]
    fn max(&self, py: Python<'_>) -> PyResult<Option<PyValue>> {
        self.decode(py, self.statistics.max_bytes_opt())
    }

    /// `min` as the bytes stored in the footer, the value's plain encoding.
    ///
    /// Unlike `pyarrow.parquet.Statistics.min_raw`, which decodes to the physical type, this is
    /// always the undecoded `bytes`. `None` unless both min and max are stored.
    #[getter]
    fn min_raw<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.raw(py, self.statistics.min_bytes_opt())
    }

    /// `max` as the bytes stored in the footer, see `min_raw`.
    #[getter]
    fn max_raw<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.raw(py, self.statistics.max_bytes_opt())
    }

    /// Number of null values in the column chunk, if stored.
    #[getter]
    fn null_count(&self) -> Option<u64> {
        self.statistics.null_count_opt()
    }

    /// Number of distinct values in the column chunk, if stored. Few writers store it.
    #[getter]
    fn distinct_count(&self) -> Option<u64> {
        self.statistics.distinct_count_opt()
    }

    /// Physical type of the column, e.g. `"INT64"` or `"BYTE_ARRAY"`.
    #[getter]
    fn physical_type(&self) -> String {
        self.statistics.physical_type().to_string()
    }

    /// Name of the column's logical type, e.g. `"STRING"`, `"TIMESTAMP"` or `"DECIMAL"`, spelled as
    /// `pyarrow.parquet.ParquetLogicalType.type` spells it, or `None` if the column has none.
    #[getter]
    fn logical_type(&self) -> Option<&'static str> {
        logical_type_name(effective_logical_type(&self.descr).as_ref())
    }

    fn __repr__(&self, py: Python<'_>) -> String {
        let repr = |value: PyResult<Option<PyValue>>| match value {
            Ok(Some(value)) => value
                .0
                .bind(py)
                .repr()
                .map_or_else(|_| String::from("?"), |repr| repr.to_string()),
            Ok(None) => String::from("None"),
            Err(_) => String::from("?"),
        };
        format!(
            "Statistics(has_min_max={}, min={}, max={}, null_count={}, distinct_count={}, \
             physical_type={}, logical_type={})",
            if self.has_min_max() { "True" } else { "False" },
            repr(self.min(py)),
            repr(self.max(py)),
            display_or_none(self.null_count()),
            display_or_none(self.distinct_count()),
            self.physical_type(),
            display_or_none(self.logical_type()),
        )
    }
}

/// Metadata about one column chunk: one leaf column within one row group.
///
/// Tries to be similar to `pyarrow.parquet.ColumnChunkMetaData`.
#[pyclass(module = "disco.parquet")]
#[pyo3(name = "ColumnChunkMetadata")]
pub struct PyColumnChunkMetadata {
    /// The whole row group, shared with its `RowGroupMetadata`, so a column chunk costs no copy.
    row_group: Arc<RowGroupMetaData>,
    /// Always in bounds: checked when this is created.
    index: usize,
}

impl PyColumnChunkMetadata {
    fn chunk(&self) -> &ColumnChunkMetaData {
        self.row_group.column(self.index)
    }

    fn encoding_names(&self) -> Vec<String> {
        self.chunk()
            .encodings()
            .map(|encoding| encoding.to_string())
            .collect()
    }
}

/// The codec's name as `pyarrow.parquet.ColumnChunkMetaData.compression` spells it.
fn compression_name(compression: Compression) -> &'static str {
    match compression {
        Compression::UNCOMPRESSED => "UNCOMPRESSED",
        Compression::SNAPPY => "SNAPPY",
        Compression::GZIP(_) => "GZIP",
        Compression::LZO => "LZO",
        Compression::BROTLI(_) => "BROTLI",
        // pyarrow calls `LZ4_RAW` "LZ4", and has no name for the deprecated, Hadoop-framed `LZ4`
        // ("UNKNOWN"). That one is called "LZ4_LEGACY" here, as `Compression("lz4_legacy")` is.
        Compression::LZ4_RAW => "LZ4",
        Compression::LZ4 => "LZ4_LEGACY",
        Compression::ZSTD(_) => "ZSTD",
    }
}

#[pymethods]
impl PyColumnChunkMetadata {
    /// Path of the column in the schema, its nested field names joined by periods, e.g.
    /// `"a.list.element"`.
    #[getter]
    fn path_in_schema(&self) -> String {
        self.chunk().column_path().string()
    }

    /// File holding the column chunk's data, relative to the file holding the footer. Only set in
    /// a `_metadata` sidecar file, otherwise `None` (where pyarrow gives `""`).
    #[getter]
    fn file_path(&self) -> Option<&str> {
        self.chunk().file_path()
    }

    /// Physical type of the column, e.g. `"INT64"` or `"BYTE_ARRAY"`.
    #[getter]
    fn physical_type(&self) -> String {
        self.chunk().column_type().to_string()
    }

    /// Compression codec of the column chunk, spelled as pyarrow spells it: `"UNCOMPRESSED"`,
    /// `"SNAPPY"`, `"GZIP"`, `"LZO"`, `"BROTLI"`, `"LZ4"` (the `LZ4_RAW` codec), `"ZSTD"`, or
    /// `"LZ4_LEGACY"` for the deprecated Hadoop-framed `LZ4` codec, which pyarrow calls
    /// `"UNKNOWN"`.
    ///
    /// Unlike `ParquetMetadata.column_compression`, which names codecs as `Compression` does
    /// (lowercase, `"uncompressed"`, `"lz4"`, `"lz4_legacy"`, ...).
    #[getter]
    fn compression(&self) -> &'static str {
        compression_name(self.chunk().compression())
    }

    /// Encodings used in the column chunk, e.g. `("PLAIN", "RLE", "RLE_DICTIONARY")`.
    ///
    /// The footer stores them as a set, so they come in the order of the Parquet specification's
    /// encoding ids, which may differ from the order pyarrow reports.
    #[getter]
    fn encodings(&self) -> StrTuple {
        StrTuple(self.encoding_names())
    }

    /// Number of values in the column chunk, nulls included.
    #[getter]
    fn num_values(&self) -> i64 {
        self.chunk().num_values()
    }

    /// Size of the column chunk in bytes, compressed, as stored in the file.
    #[getter]
    fn total_compressed_size(&self) -> i64 {
        self.chunk().compressed_size()
    }

    /// Size of the column chunk in bytes, uncompressed.
    #[getter]
    fn total_uncompressed_size(&self) -> i64 {
        self.chunk().uncompressed_size()
    }

    /// Offset in bytes of the first data page in the file.
    #[getter]
    fn data_page_offset(&self) -> i64 {
        self.chunk().data_page_offset()
    }

    /// Offset in bytes of the dictionary page in the file, `None` if there is none.
    #[getter]
    fn dictionary_page_offset(&self) -> Option<i64> {
        self.chunk().dictionary_page_offset()
    }

    /// Whether the column chunk has a dictionary page.
    #[getter]
    fn has_dictionary_page(&self) -> bool {
        self.chunk().dictionary_page_offset().is_some()
    }

    /// Whether the file holds a column index (page-level min/max) for the column chunk.
    #[getter]
    fn has_column_index(&self) -> bool {
        let chunk = self.chunk();
        chunk.column_index_offset().is_some() && chunk.column_index_length().is_some()
    }

    /// Whether the file holds an offset index (page locations) for the column chunk.
    #[getter]
    fn has_offset_index(&self) -> bool {
        let chunk = self.chunk();
        chunk.offset_index_offset().is_some() && chunk.offset_index_length().is_some()
    }

    /// Offset in bytes of the column chunk's bloom filter in the file, `None` if there is none.
    #[getter]
    fn bloom_filter_offset(&self) -> Option<i64> {
        self.chunk().bloom_filter_offset()
    }

    /// Length in bytes of the column chunk's bloom filter, `None` if unknown or there is none.
    #[getter]
    fn bloom_filter_length(&self) -> Option<i32> {
        self.chunk().bloom_filter_length()
    }

    /// Statistics stored in the footer for the column chunk.
    ///
    /// `None` if none were written, or, as in pyarrow, if the column's sort order is undefined
    /// (e.g. `INT96`), which makes its min and max meaningless.
    #[getter]
    fn statistics(&self) -> Option<PyStatistics> {
        let chunk = self.chunk();
        footer_statistics(chunk).map(|statistics| PyStatistics {
            statistics: statistics.clone(),
            descr: chunk.column_descr_ptr(),
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "ColumnChunkMetadata(path_in_schema={}, physical_type={}, compression={}, \
             encodings=({}), num_values={}, total_compressed_size={}, \
             total_uncompressed_size={}, has_statistics={})",
            self.path_in_schema(),
            self.physical_type(),
            self.compression(),
            self.encoding_names().join(", "),
            self.num_values(),
            self.total_compressed_size(),
            self.total_uncompressed_size(),
            if footer_statistics(self.chunk()).is_some() {
                "True"
            } else {
                "False"
            },
        )
    }
}

/// RowGroupMetadata class for metadata about a row group.
///
/// Tries to be similar to `pyarrow.parquet.RowGroupMetaData`.
#[pyclass(module = "disco.parquet")]
#[pyo3(name = "RowGroupMetadata")]
#[derive(Clone)]
pub struct PyRowGroupMetadata(pub RowGroupMetadata);

#[pymethods]
impl PyRowGroupMetadata {
    /// Location of the file holding this row group, relative to the dataset.
    ///
    /// A `str` rather than a `Path` for the same reason `ParquetDataset.source` is: for a remote
    /// dataset this is an object-store key, which has no filesystem-path semantics.
    #[getter]
    fn file_name(&self) -> String {
        self.0.file_name.to_string_lossy().into_owned()
    }

    /// Number of rows in the row group.
    #[getter]
    fn num_rows(&self) -> i64 {
        self.0.num_rows
    }

    /// Size of the row group's data in bytes.
    #[getter]
    fn total_byte_size(&self) -> i64 {
        self.0.total_byte_size
    }

    /// Offset in bytes where the row group begins in the file.
    #[getter]
    fn file_offset(&self) -> Option<i64> {
        self.0.file_offset
    }

    /// One-indexed ordinal location of the row group in the file.
    #[getter]
    fn ordinal(&self) -> Option<i32> {
        self.0.ordinal
    }

    /// Number of column chunks in the row group, one per leaf column of the schema.
    #[getter]
    fn num_columns(&self) -> usize {
        self.0.row_group.num_columns()
    }

    /// Size of the row group's data in bytes, compressed, as stored in the file: the sum of its
    /// column chunks' `total_compressed_size`.
    #[getter]
    fn total_compressed_size(&self) -> i64 {
        self.0.row_group.compressed_size()
    }

    /// Metadata of every column chunk in the row group, in schema order.
    #[getter]
    fn columns(&self) -> Vec<PyColumnChunkMetadata> {
        (0..self.0.row_group.num_columns())
            .map(|index| PyColumnChunkMetadata {
                row_group: Arc::clone(&self.0.row_group),
                index,
            })
            .collect()
    }

    /// Metadata of one column chunk in the row group.
    ///
    /// Args:
    ///     i: Index of the column chunk, i.e. of the leaf column in the schema.
    ///
    /// Returns:
    ///     The column chunk's metadata.
    ///
    /// Raises:
    ///     IndexError: If `i` is not in `range(num_columns)`.
    fn column(&self, i: isize) -> PyResult<PyColumnChunkMetadata> {
        let num_columns = self.0.row_group.num_columns();
        match usize::try_from(i) {
            Ok(index) if index < num_columns => Ok(PyColumnChunkMetadata {
                row_group: Arc::clone(&self.0.row_group),
                index,
            }),
            _ => Err(PyIndexError::new_err(format!(
                "Column index {i} out of range for a row group with {num_columns} columns"
            ))),
        }
    }

    fn __str__(&self) -> String {
        format!(
            "RowGroupMetadata(file={}, num_rows={}, total_byte_size={}, file_offset={}, ordinal={})",
            self.0.file_name.display(),
            self.0.num_rows,
            self.0.total_byte_size,
            self.0
                .file_offset
                .map_or(String::from("None"), |x| x.to_string()),
            self.0
                .ordinal
                .map_or(String::from("None"), |x| x.to_string())
        )
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}

/// ParquetMetadata class for metadata contained in either a single parquet file footer
/// or the aggregation of the data in many parquet file footers.
///
/// Tries to be similar to `pyarrow.parquet.FileMetaData`.
#[pyclass(module = "disco.parquet")]
#[pyo3(name = "ParquetMetadata")]
#[derive(Clone)]
pub struct PyParquetMetadata(pub Arc<ParquetMetadata>);

#[pymethods]
impl PyParquetMetadata {
    /// Parquet version of the file (currently expected is '1' or '2').
    #[getter]
    fn version(&self) -> i32 {
        self.0.version
    }

    /// Information about the library which wrote the parquet file or dataset.
    #[getter]
    fn created_by(&self) -> Option<String> {
        self.0.created_by.clone()
    }

    /// Number of rows in the file or dataset.
    #[getter]
    fn num_rows(&self) -> i64 {
        self.0.num_rows
    }

    /// Number of row groups in the file or dataset.
    #[getter]
    fn num_row_groups(&self) -> usize {
        self.0.num_row_groups
    }

    /// Schema for the file or dataset.
    #[getter]
    fn schema(&self) -> PyArrow<Schema> {
        PyArrow(self.0.schema.clone())
    }

    /// Information about each row group of the file or dataset.
    #[getter]
    fn row_groups(&self) -> Vec<PyRowGroupMetadata> {
        self.0
            .row_groups
            .iter()
            .cloned()
            .map(PyRowGroupMetadata)
            .collect()
    }

    /// Details about which column used which compression.
    #[getter]
    fn column_compression(&self) -> Option<HashMap<String, String>> {
        self.0.column_compression.as_ref().map(|compression_map| {
            compression_map
                .0
                .iter()
                .map(|(path, compression)| {
                    (path.string(), PyCompression(*compression).compression())
                })
                .collect::<HashMap<String, String>>()
        })
    }

    fn __str__(&self) -> String {
        format!(
            "ParquetMetadata(created_by={}, num_rows={}, num_row_groups={})",
            self.0.created_by.clone().unwrap_or(String::from("None")),
            self.0.num_rows,
            self.0.num_row_groups,
        )
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}
