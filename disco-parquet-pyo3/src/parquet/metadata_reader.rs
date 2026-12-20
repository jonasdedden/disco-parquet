use crate::parquet::write_options::PyCompression;
use crate::utils::pyarrow::PyArrow;
use arrow::datatypes::Schema;
use disco_parquet_core::parquet::metadata_reader::ParquetMetadata;
use disco_parquet_core::parquet::metadata_reader::RowGroupMetadata;
use pyo3::{pyclass, pymethods};
use std::collections::HashMap;
use std::sync::Arc;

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
