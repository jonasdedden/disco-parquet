// The PyO3 boundary layer doesn't allow receiving references/slices from Python,
// but everything has to be moved instead
#![allow(clippy::needless_pass_by_value)]
mod errors;
mod parquet;
mod storage;
mod utils;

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
//
// Declared as an inline Rust module rather than as a function, because the `experimental-inspect`
// introspection data that `maturin generate-stubs` reads back out of the built binary can only
// describe the members of a declarative module. A function body is opaque to the macro, so the
// function form produces an empty, `__getattr__`-tagged stub no matter what the function adds.
#[pyo3::pymodule]
mod _lib {
    use disco_parquet_core::parquet::constants as core_constants;
    use pyo3::PyResult;

    #[pymodule_export]
    use crate::parquet::metadata_reader::{
        PyParquetFileInfo, PyParquetMetadata, PyRowGroupMetadata,
    };
    #[pymodule_export]
    use crate::parquet::parquet_dataset::PyParquetDataset;
    #[pymodule_export]
    use crate::parquet::parquet_file::PyParquetFile;
    #[pymodule_export]
    use crate::parquet::parquet_writer::{PyParquetDatasetWriter, PyParquetFileWriter};
    // Exported from `_lib` only, not re-exported from `disco.parquet`: nobody constructs these, but
    // they are what `read_row_batches` returns, and a `#[pyclass]` that no module exports is
    // introspected as `Any` because the stub has no name to point at.
    #[pymodule_export]
    use crate::parquet::record_data_reader::{
        PyDatasetRecordBatchIterator, PyFileRecordBatchIterator,
    };
    #[pymodule_export]
    use crate::parquet::repartition::repartition_dataset;
    #[pymodule_export]
    use crate::parquet::row_selection::{PyRowSelection, PyRowSelector};
    #[pymodule_export]
    use crate::parquet::schemas::{cast_array, cast_record_batch};
    #[pymodule_export]
    use crate::parquet::statistics::PyStatistics;
    #[pymodule_export]
    use crate::storage::PyS3Config;
    #[pymodule_export]
    use crate::utils::python::{
        PyColumnPath, PyCompression, PyEnabledStatistics, PyPageIndexPolicy, PyRowSelectionPolicy,
        PyWriterVersion,
    };

    /// Number of rows a row group is targeted to hold by default.
    #[pymodule_export]
    const DEFAULT_NUM_ROWS_PER_ROW_GROUP: usize =
        core_constants::DEFAULT_NUM_ROWS_PER_ROW_GROUP.get();
    /// Number of rows a single file of a dataset is targeted to hold by default.
    #[pymodule_export]
    const DEFAULT_NUM_ROWS_PER_FILE: usize = core_constants::DEFAULT_NUM_ROWS_PER_FILE.get();
    /// Maximum length that statistics values are truncated to by default.
    #[pymodule_export]
    const DEFAULT_STATISTICS_TRUNCATE_LENGTH: usize =
        core_constants::DEFAULT_STATISTICS_TRUNCATE_LENGTH.get();
    /// Maximum length that column index values are truncated to by default.
    #[pymodule_export]
    const DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH: usize =
        core_constants::DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH.get();
    /// Size in bytes of the buffer used for the structural IO of a file.
    #[pymodule_export]
    const DEFAULT_FILE_BUFFER_SIZE: usize = core_constants::DEFAULT_FILE_BUFFER_SIZE;

    /// Name of the compression codec used by default.
    #[pymodule_export]
    const DEFAULT_COMPRESSION: &str = crate::utils::python::DEFAULT_COMPRESSION_NAME;
    /// Parquet format version written by default.
    #[pymodule_export]
    const DEFAULT_WRITER_VERSION: PyWriterVersion = PyWriterVersion::from_core_default();

    // `pyo3_log` has to be wired up while the module is initialising, which needs a
    // `#[pymodule_init]`. Declared without the module argument on purpose: PyO3 then knows it
    // cannot add members, so the generated stub stays complete (no `__getattr__` catch-all) and
    // keeps its `__all__`. The macro expands the call as `init()?`, so the return type has to be a
    // `Result` even though nothing in here can fail.
    #[allow(clippy::unnecessary_wraps)]
    #[pymodule_init]
    fn init() -> PyResult<()> {
        pyo3_log::init();
        Ok(())
    }
}
