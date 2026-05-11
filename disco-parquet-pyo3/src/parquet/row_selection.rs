use crate::errors::IntoPyResult;
use disco_parquet_core::parquet::row_selection::RowSelectionBuilder;
use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
use pyo3::types::PyType;
use pyo3::{Bound, PyResult, pyclass, pymethods};

/// A row selector that specifies whether to select or skip a number of rows.
///
/// This is a building block for creating row selections.
///
/// This class wraps `parquet::arrow::arrow_reader::RowSelector`
/// (https://arrow.apache.org/rust/parquet/arrow/arrow_reader/struct.RowSelector.html).
///
/// Examples:
///     ```python
///     from disco.parquet import RowSelector
///
///     # Select 10 rows
///     select = RowSelector.select(10)
///
///     # Skip 5 rows
///     skip = RowSelector.skip(5)
///     ```
#[pyclass(from_py_object)]
#[pyo3(name = "RowSelector")]
#[derive(Clone)]
pub struct PyRowSelector(pub RowSelector);

#[pymethods]
impl PyRowSelector {
    /// Create a RowSelector that selects the specified number of rows.
    ///
    /// Args:
    ///     row_count: Number of rows to select
    #[classmethod]
    fn select(_: &Bound<'_, PyType>, row_count: usize) -> Self {
        Self(RowSelector::select(row_count))
    }

    /// Create a RowSelector that skips the specified number of rows.
    ///
    /// Args:
    ///     row_count: Number of rows to skip
    #[classmethod]
    fn skip(_: &Bound<'_, PyType>, row_count: usize) -> Self {
        Self(RowSelector::skip(row_count))
    }

    /// Get the number of rows this selector applies to.
    #[getter]
    fn row_count(&self) -> usize {
        self.0.row_count
    }

    /// Check if this selector skips rows (True) or selects rows (False).
    #[getter]
    fn is_skip(&self) -> bool {
        self.0.skip
    }

    fn __repr__(&self) -> String {
        if self.0.skip {
            format!("RowSelector.skip({})", self.0.row_count)
        } else {
            format!("RowSelector.select({})", self.0.row_count)
        }
    }
}

/// A row selection that specifies which rows to read from a Parquet file.
///
/// RowSelection allows you to efficiently skip rows during reading, which is applied
/// before fetching column data, minimizing IO.
///
/// This class wraps `parquet::arrow::arrow_reader::RowSelection` but also adds a few helper functions.
/// (https://arrow.apache.org/rust/parquet/arrow/arrow_reader/struct.RowSelection.html)
/// Examples:
///     ```python
///     from disco.parquet import RowSelection
///
///     # Select specific range
///     selection = RowSelection.range(2, 6, 2)
///
///     # Select specific row indices
///     selection = RowSelection.from_indices([0, 5, 10, 15])
///
///     # Build from row selectors
///     selection = RowSelection.from_selectors([
///         RowSelector.skip(10),
///         RowSelector.select(5),
///         RowSelector.skip(5),
///         RowSelector.select(10),
///     ])
///     ```
#[pyclass(from_py_object)]
#[pyo3(name = "RowSelection")]
#[derive(Clone)]
pub struct PyRowSelection(pub RowSelection);

#[pymethods]
impl PyRowSelection {
    /// Create a RowSelection from a range.
    ///
    /// Args:
    ///     start: Start of the range
    ///     end: End of the range (exclusive)
    ///     step: Step size between two indices (optional, will be 1 if not set)
    #[classmethod]
    #[pyo3(signature = (start, end, step=None))]
    fn range(
        _: &Bound<'_, PyType>,
        start: usize,
        end: usize,
        step: Option<usize>,
    ) -> PyResult<Self> {
        RowSelectionBuilder::range(start, end, step)
            .into_py()
            .map(Self)
    }

    /// Create a RowSelection from specific row indices.
    ///
    /// Args:
    ///     indices: Sorted list of row indices to select (must be sorted and unique)
    ///     total_rows: Total number of rows in the dataset
    #[classmethod]
    fn from_indices(_: &Bound<'_, PyType>, indices: Vec<usize>) -> PyResult<Self> {
        RowSelectionBuilder::from_indices(indices.as_slice())
            .into_py()
            .map(Self)
    }

    /// Create a RowSelection from a list of RowSelectors.
    ///
    /// Args:
    ///     selectors: List of RowSelector objects
    #[classmethod]
    fn from_selectors(_: &Bound<'_, PyType>, selectors: Vec<PyRowSelector>) -> Self {
        Self(
            selectors
                .into_iter()
                .map(|s| s.0)
                .collect::<Vec<_>>()
                .into(),
        )
    }

    /// Compute the intersection of two [`RowSelection`]
    ///
    /// For example:
    /// ```
    /// self:      NNYYYYNNYYNYN
    /// other:     NYNNYNNNY
    ///
    /// returned:  NNNNYNNNYYNYN
    /// ```
    ///
    /// Args:
    ///     other: Other RowSelection to intersect with.
    pub fn intersection(&self, other: Self) -> Self {
        Self(self.0.intersection(&other.0))
    }

    /// Compute the union of two [`RowSelection`]
    ///
    /// For example:
    /// ```
    /// self:      NNYYYYNNYYNYN
    /// other:     NYNNYNNNN
    ///
    /// returned:  NYYYYYNNYYNYN
    /// ```
    ///
    /// Args:
    ///     other: Other RowSelection to union with.
    pub fn union(&self, other: Self) -> Self {
        Self(self.0.union(&other.0))
    }

    /// Retrieve the RowSelectors this RowSelection consists of.
    fn selectors(&self) -> Vec<PyRowSelector> {
        self.0.iter().copied().map(PyRowSelector).collect()
    }

    /// Get the total number of rows that will be selected.
    fn row_count(&self) -> usize {
        self.0.row_count()
    }

    /// Get the total number of rows that will be skipped.
    fn skipped_row_count(&self) -> usize {
        self.0.skipped_row_count()
    }

    fn __repr__(&self) -> String {
        format!(
            "RowSelection(selected={}, skipped={})",
            self.row_count(),
            self.skipped_row_count()
        )
    }
}
