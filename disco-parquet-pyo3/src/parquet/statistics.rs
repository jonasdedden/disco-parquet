use disco_parquet_compute::statistics::Statistics;
use pyo3::{pyclass, pymethods};

/// Statistics of how many lines, bytes and/or UTF-8 chars a certain column of a file or dataset is
/// estimated to have.
///
/// Examples:
///     A column consisting of
///     ```python
///     [
///         ["Hi!", None, "👮"],
///         [],
///         None,
///         ["foo", None, "bar"],
///         ["😁", "ä"],  # NFKD normalized 'ä' - U+0061 & U+0308
///     ]
///     ```
///     has
///     - `num_rows`: `5`
///     - `num_lines`: `3+0+0+3+2 = 8`
///     - `num_bytes`: `(3+0+4)+(0)+(0)+(3+0+3)+(4+3) = 20`
///     - `num_chars`: `(3+0+1)+(0)+(0)+(3+0+3)+(1+2) = 13`
#[pyclass(eq, frozen, hash)]
#[pyo3(name = "Statistics")]
#[derive(PartialEq, Hash)]
pub struct PyStatistics(pub Statistics);

#[pymethods]
impl PyStatistics {
    /// How many rows this `Statistics` object correspond to.
    #[getter]
    fn num_rows(&self) -> i64 {
        self.0.num_rows
    }

    /// How many lines / list items there were across `num_rows` rows, summed.
    #[getter]
    fn num_lines(&self) -> Option<i64> {
        self.0.num_lines
    }

    /// How many bytes there were across `num_rows` rows, summed.
    #[getter]
    fn num_bytes(&self) -> Option<i64> {
        self.0.num_bytes
    }

    /// How many UTF-8 characters there were across `num_rows` rows, summed. No Unicode
    /// normalization is applied, but characters are counted as-is.
    #[getter]
    fn num_chars(&self) -> Option<i64> {
        self.0.num_chars
    }

    fn __str__(&self) -> String {
        format!("{:?}", self.0)
    }

    fn __repr__(&self) -> String {
        format!("{:?}", self.0)
    }
}
