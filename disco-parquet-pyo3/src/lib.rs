// The PyO3 boundary layer doesn't allow receiving references/slices from Python,
// but everything has to be moved instead
#![allow(clippy::needless_pass_by_value)]
mod errors;
mod parquet;
mod storage;
mod utils;

use crate::parquet::metadata_reader::{PyParquetFileInfo, PyParquetMetadata, PyRowGroupMetadata};
use crate::parquet::parquet_dataset::PyParquetDataset;
use crate::parquet::parquet_file::PyParquetFile;
use crate::parquet::parquet_writer::{PyParquetDatasetWriter, PyParquetFileWriter};
use crate::parquet::repartition::repartition_dataset;
use crate::parquet::row_selection::{PyRowSelection, PyRowSelector};
use crate::parquet::schemas::{cast_array, cast_record_batch};
use crate::parquet::statistics::PyStatistics;
use crate::storage::PyS3Config;
use crate::utils::python::{
    PyColumnPath, PyCompression, PyEnabledStatistics, PyPageIndexPolicy, PyRowSelectionPolicy,
    PyWriterVersion,
};
use disco_parquet_core::parquet::constants::{
    DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH, DEFAULT_COMPRESSION, DEFAULT_FILE_BUFFER_SIZE,
    DEFAULT_NUM_ROWS_PER_FILE, DEFAULT_NUM_ROWS_PER_ROW_GROUP, DEFAULT_STATISTICS_TRUNCATE_LENGTH,
    DEFAULT_WRITER_VERSION,
};
use pyo3::prelude::{PyModule, PyModuleMethods};
use pyo3::{Bound, PyResult, pymodule, wrap_pyfunction};

/// `disco.parquet` is a package offering both readers and writers for individual Parquet files
/// as well as Parquet datasets (directories of parquet files).
///
/// This package is written in pure Rust, and its main intention is to be as small as possible in
/// terms of resource footprint, specifically RAM consumption. Performance is only of
/// second-highest importance as we're mostly single-threaded right now.
///
/// While we right now are hardcoded to `pyarrow.RecordBatch` as our main means for input
/// and output interactions with Python, in the long term we aim to support the general PyCapsule
/// (https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html) interface, which
/// would allow us to interact with a broad array of other tools and frameworks (notable mentions
/// are `numpy`, `pandas`, `polars` and others) without having to do a roundtrip through `pyarrow`.
#[pymodule]
fn _lib(m: &Bound<'_, PyModule>) -> PyResult<()> {
    pyo3_log::init();
    m.add_class::<PyParquetFile>()?;
    m.add_class::<PyParquetDataset>()?;
    m.add_class::<PyParquetFileInfo>()?;
    m.add_class::<PyParquetMetadata>()?;
    m.add_class::<PyRowGroupMetadata>()?;
    m.add_class::<PyRowSelector>()?;
    m.add_class::<PyRowSelection>()?;
    m.add_class::<PyStatistics>()?;
    m.add_function(wrap_pyfunction!(repartition_dataset, m)?)?;
    m.add_class::<PyParquetFileWriter>()?;
    m.add_class::<PyParquetDatasetWriter>()?;
    m.add(
        "DEFAULT_NUM_ROWS_PER_ROW_GROUP",
        DEFAULT_NUM_ROWS_PER_ROW_GROUP,
    )?;
    m.add("DEFAULT_NUM_ROWS_PER_FILE", DEFAULT_NUM_ROWS_PER_FILE)?;
    m.add("DEFAULT_COMPRESSION", DEFAULT_COMPRESSION.to_string())?;
    m.add(
        "DEFAULT_STATISTICS_TRUNCATE_LENGTH",
        DEFAULT_STATISTICS_TRUNCATE_LENGTH,
    )?;
    m.add(
        "DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH",
        DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
    )?;
    m.add("DEFAULT_FILE_BUFFER_SIZE", DEFAULT_FILE_BUFFER_SIZE)?;
    m.add_class::<PyCompression>()?;
    m.add_class::<PyColumnPath>()?;
    m.add_class::<PyEnabledStatistics>()?;
    m.add_class::<PyWriterVersion>()?;
    m.add(
        "DEFAULT_WRITER_VERSION",
        PyWriterVersion::from(DEFAULT_WRITER_VERSION),
    )?;
    m.add_class::<PyPageIndexPolicy>()?;
    m.add_class::<PyRowSelectionPolicy>()?;
    m.add_class::<PyS3Config>()?;
    m.add_function(wrap_pyfunction!(cast_record_batch, m)?)?;
    m.add_function(wrap_pyfunction!(cast_array, m)?)?;
    Ok(())
}
