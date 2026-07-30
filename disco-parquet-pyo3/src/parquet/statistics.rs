use crate::errors::IntoPyResult;
use arrow::array::RecordBatch;
use disco_parquet_compute::statistics::{
    Statistics, accumulate_statistics, extrapolate_statistics,
};
use disco_parquet_core::errors::DiscoParquetError;
use disco_parquet_core::parquet::constants::DEFAULT_BATCH_SIZE;
use disco_parquet_core::utils::itertools::TakeOptIterator;
use pyo3::{PyResult, pyclass, pymethods};
use std::collections::HashMap;

/// Which columns to measure and what to count, shared by the file and dataset entry points.
pub(crate) struct StatisticsRequest {
    pub column_names: Vec<String>,
    /// Read at least this many rows before extrapolating. `None` reads everything.
    pub num_rows: Option<usize>,
    pub count_lines: bool,
    pub count_bytes: bool,
    pub count_chars: bool,
}

/// Accumulate column statistics over `batches`, then optionally scale them up to `total_num_rows`.
///
/// `total_num_rows` is produced lazily, and only when extrapolating, because obtaining it costs a
/// metadata read: the file reader takes it from the footer while the dataset reader extrapolates
/// from a sample of footers.
///
/// Shared by `ParquetFile.column_statistics` and `ParquetDataset.column_statistics`, which
/// otherwise differ only in that row count.
pub(crate) fn collect_column_statistics<I>(
    batches: I,
    request: &StatisticsRequest,
    total_num_rows: Option<impl FnOnce() -> PyResult<i64>>,
) -> PyResult<HashMap<String, PyStatistics>>
where
    I: Iterator<Item = Result<RecordBatch, DiscoParquetError>>,
{
    let num_row_batches = request
        .num_rows
        .map(|rows| rows.div_ceil(DEFAULT_BATCH_SIZE));
    let raw_result = accumulate_statistics(
        batches.take_opt(num_row_batches),
        &request.column_names,
        request.count_lines,
        request.count_bytes,
        request.count_chars,
    )
    .into_py()?;

    let result: HashMap<String, Statistics> = match total_num_rows {
        Some(total_num_rows) => extrapolate_statistics(&raw_result, total_num_rows()?),
        None => raw_result,
    };
    Ok(result
        .into_iter()
        .map(|(key, stats)| (key, PyStatistics(stats)))
        .collect())
}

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
