// The PyO3 boundary layer doesn't allow receiving references/slices from Python,
// but everything has to be moved instead
#![allow(clippy::needless_pass_by_value)]

// Opt-in, see the `mimalloc` feature in Cargo.toml.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(feature = "mimalloc")]
unsafe extern "C" {
    /// mimalloc's: frees what other threads freed into this thread's heap, and returns memory
    /// that has stayed unused to the operating system.
    fn mi_collect(force: bool);
}

/// Run by a runtime thread out of work. Without it, an idle thread keeps the memory it allocated
/// and others freed (a decoded row group, a fetched range) until it next allocates.
#[cfg(feature = "mimalloc")]
fn collect_idle_thread() {
    // SAFETY: mi_collect only touches the calling thread's own heap.
    unsafe { mi_collect(false) }
}
mod errors;
mod parquet;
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
    use pyo3::PyResult;

    #[pymodule_export]
    use crate::parquet::metadata_reader::{
        PyColumnChunkMetadata, PyParquetMetadata, PyRowGroupMetadata, PyStatistics,
    };
    #[pymodule_export]
    use crate::parquet::parquet_dataset::PyParquetDataset;
    #[pymodule_export]
    use crate::parquet::parquet_file::PyParquetFile;
    #[pymodule_export]
    use crate::parquet::parquet_writer::{PyParquetDatasetWriter, PyParquetFileWriter};
    #[pymodule_export]
    use crate::parquet::read_options::{PyPageIndexPolicy, PyRowSelectionPolicy};
    // Nobody constructs these, but they are what `read_row_batches` returns, so callers need their
    // names to annotate with.
    #[pymodule_export]
    use crate::parquet::record_data_reader::{
        PyDatasetRecordBatchIterator, PyFileRecordBatchIterator,
    };
    #[pymodule_export]
    use crate::parquet::row_selection::{PyRowSelection, PyRowSelector};
    #[pymodule_export]
    use crate::parquet::write_options::{PyCompression, PyEnabledStatistics, PyWriterVersion};

    // `pyo3_log` has to be wired up while the module is initialising, which needs a
    // `#[pymodule_init]`. Declared without the module argument on purpose: PyO3 then knows it
    // cannot add members, so the generated stub stays complete (no `__getattr__` catch-all) and
    // keeps its `__all__`. The macro expands the call as `init()?`, so the return type has to be a
    // `Result` even though nothing in here can fail.
    #[allow(clippy::unnecessary_wraps)]
    #[pymodule_init]
    fn init() -> PyResult<()> {
        pyo3_log::init();
        #[cfg(feature = "mimalloc")]
        disco_parquet_core::utils::runtime::set_idle_hook(crate::collect_idle_thread);
        Ok(())
    }
}
