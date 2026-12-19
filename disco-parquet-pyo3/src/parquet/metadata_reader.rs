use crate::parquet::write_options::PyCompression;
use crate::utils::pyarrow::PyArrow;
use arrow::datatypes::Schema;
use disco_parquet_core::parquet::metadata_reader::ParquetMetadata;
use disco_parquet_core::parquet::metadata_reader::{ParquetFileInfo, RowGroupMetadata};
use pyo3::{pyclass, pymethods};
use std::sync::Arc;
use std::{collections::HashMap, path::PathBuf};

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

    /// Number of rows in the file (if computed for a file) or dataset. If dataset, the value may be
    /// approximated. Check whether `approximated_with_num_files` is equal to `total_num_files` to
    /// determine if it is precise or not.
    #[getter]
    fn num_rows(&self) -> i64 {
        self.0.num_rows
    }

    /// Number of rows groups in the file (if computed for a file) or dataset. If
    /// dataset, the value may be approximated. Check whether `approximated_with_num_files`
    /// is equal to `total_num_files` to determine if it is precise or not.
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

    /// Estimate of the bytes allocated to store the file or dataset metadata.
    #[getter]
    fn memory_size(&self) -> usize {
        self.0.memory_size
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

    /// How many files were used to approximate the values `num_rows`, `num_row_groups`, and
    /// `memory_size`. If the value for `approximated_with_num_files` is equal to the value for
    /// `total_num_files`, the metadata can be considered precise.
    #[getter]
    pub fn approximated_with_num_files(&self) -> usize {
        self.0.approximated_with_files.len()
    }

    /// Exact value for how many files are in the dataset. If metadata is only computed for a single
    /// file, the value will be 1.
    #[getter]
    fn total_num_files(&self) -> usize {
        self.0.total_num_files
    }

    /// Additional schemas in dataset, if any exist which are not exactly equivalent
    /// to the primary schema stored in `schema`. This field is only relevant for datasets.
    #[getter]
    fn additional_schemas(&self) -> Vec<PyArrow<Schema>> {
        self.0
            .additional_schemas
            .iter()
            .map(|schema| PyArrow(schema.clone()))
            .collect()
    }

    fn __str__(&self) -> String {
        format!(
            "ParquetMetadata(created_by={}, num_rows={}, num_row_groups={}, memory_size={}, total_num_files={})",
            self.0.created_by.clone().unwrap_or(String::from("None")),
            self.0.num_rows,
            self.0.num_row_groups,
            self.0.memory_size,
            self.0.total_num_files,
        )
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}

/// A class containing information about how many row groups and how many rows per row group a
/// Parquet files contains.
#[pyclass(eq, hash, frozen, module = "disco.parquet")]
#[pyo3(name = "ParquetFileInfo")]
#[derive(Clone, PartialEq, Hash)]
pub struct PyParquetFileInfo(pub ParquetFileInfo);

#[pymethods]
impl PyParquetFileInfo {
    #[new]
    fn new(path: PathBuf, num_row_groups: usize, num_rows_per_row_group: Vec<i64>) -> Self {
        let file_info = ParquetFileInfo {
            path,
            num_row_groups,
            num_rows_per_row_group,
        };
        Self(file_info)
    }

    /// The `Path` of the Parquet file.
    #[getter]
    fn path(&self) -> PathBuf {
        self.0.path.clone()
    }

    /// How many row groups the Parquet file has.
    #[getter]
    fn num_row_groups(&self) -> usize {
        self.0.num_row_groups
    }

    /// Ordered vector of `num_rows` for each row group of the Parquet file.
    #[getter]
    fn num_rows_per_row_group(&self) -> Vec<i64> {
        self.0.num_rows_per_row_group.clone()
    }

    fn __str__(&self) -> String {
        format!(
            "ParquetFileInfo(path={}, num_row_groups={}, num_rows_per_row_group={:?})",
            self.0.path.display(),
            self.0.num_row_groups,
            self.0.num_rows_per_row_group,
        )
    }

    fn __repr__(&self) -> String {
        self.__str__()
    }
}
