//! The policies the readers take for page indexes and row selections.

use parquet::arrow::arrow_reader::RowSelectionPolicy;
use parquet::file::metadata::PageIndexPolicy;
use pyo3::pyclass;

/// Describes the policy for reading page indexes
#[pyclass(
    name = "PageIndexPolicy",
    rename_all = "UPPERCASE",
    from_py_object,
    module = "disco.parquet"
)]
#[derive(Clone)]
pub enum PyPageIndexPolicy {
    /// Do not read the page index.
    Skip,
    /// Read the page index if it exists, otherwise do not error.
    Optional,
    /// Require the page index to exist, and error if it does not.
    Required,
}

impl From<PyPageIndexPolicy> for PageIndexPolicy {
    fn from(value: PyPageIndexPolicy) -> Self {
        match value {
            PyPageIndexPolicy::Skip => Self::Skip,
            PyPageIndexPolicy::Optional => Self::Optional,
            PyPageIndexPolicy::Required => Self::Required,
        }
    }
}

/// Policy for picking a strategy to materialise [`RowSelection`] during execution.
///
/// Note that this is a user-provided preference, and the actual strategy used
/// may differ based on safety considerations (e.g. page skipping).
#[pyclass(
    name = "RowSelectionPolicy",
    rename_all = "UPPERCASE",
    from_py_object,
    module = "disco.parquet"
)]
#[derive(Clone)]
pub enum PyRowSelectionPolicy {
    /// Use a queue of [`RowSelector`] values
    Selectors,
    /// Use a boolean mask to materialise the selection
    Mask,
}

impl From<PyRowSelectionPolicy> for RowSelectionPolicy {
    fn from(value: PyRowSelectionPolicy) -> Self {
        match value {
            PyRowSelectionPolicy::Selectors => Self::Selectors,
            PyRowSelectionPolicy::Mask => Self::Mask,
        }
    }
}
