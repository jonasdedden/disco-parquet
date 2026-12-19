use crate::errors::IntoPyResult;
use crate::parquet::parquet_dataset::PyParquetDataset;
use crate::parquet::write_options::{
    PyColumnPath, PyCompression, PyEnabledStatistics, PyWriterVersion,
};
use crate::utils::pyarrow::PyArrow;
use arrow::datatypes::Schema;
use disco_parquet_core::errors::DiscoParquetError;
use disco_parquet_core::parquet::constants::{
    DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH, DEFAULT_FILE_BUFFER_SIZE,
    DEFAULT_STATISTICS_TRUNCATE_LENGTH, DEFAULT_WRITER_VERSION,
};
use disco_parquet_core::parquet::parquet_writer::{
    DatasetWriterOptions, ParquetDatasetWriter, WriterOptions,
};
use disco_parquet_core::parquet::record_data_reader::ReadOptions;
use log::{info, warn};
use parquet::basic::Compression;
use parquet::schema::types::ColumnPath;
use pyo3::exceptions::PyValueError;
use pyo3::{PyResult, Python, pyfunction};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::path::PathBuf;

/// Repartition a given `ParquetDataset` into a new `output_dir`.
///
/// This will try to ensure that every row group has `target_rows_per_row_group` rows and that every
/// file has `target_rows_per_file` rows. Note that the last row group of each file can have less
/// than expected rows if `target_rows_per_row_group` does not divide nicely into
/// `target_rows_per_file`. Also, depending on the total size of the dataset, the last file in the
/// output dataset can have less than expected rows if the total number of input rows does not
/// divide nicely into `target_rows_per_file`.
///
/// This function will traverse the input dataset first to find out how many rows it has. Given this
/// information and `target_rows_per_file`, it will infer the expected number of part files in the
/// output dataset to determine how their filenames shall be formatted.
///
/// Example: A 10_000 row input dataset repartitioned with `target_rows_per_file` == 1_000 will lead
/// to 10 output files, named `part-01-of-10.parquet`, `part-02-of-10.parquet`, ...,
/// `part-10-of-10.parquet`.
///
/// Args:
///     dataset: A `ParquetDataset` object referring to the input dataset which shall be
///         repartitioned
///     output_dir: A `Path` pointing to where this function shall write the repartitioned dataset
///         output to
///     target_rows_per_row_group: How many rows each row group ideally shall have.
///     target_rows_per_file: How many rows each file ideally shall have.
///     preserve_compression: Whether to use the same compression on the output dataset as the input
///         dataset uses, on a column-by-column level (infers the used compression from the first
///         row group of the input dataset). Can't be `True` at the same time as `column_compression`
///         or `compression` is explicitly set.
///     column_compression: Which compression to use for which column. Has precedence over
///         `compression` if that's also used. If `None` and `preserve_compression` == `False` (and
///         `compression` is also `None`), no compression will be used.
///     compression: Which compression to use for all columns. Can be overridden for specific
///         columns with `column_compression`. If `None` and `preserve_compression` == `False` (and
///         `column_compression` is also `None`), no compression will be used.
///     statistics_enabled: Sets default statistics level for all columns (defaults to `PAGE`).
///     statistics_truncate_length: Sets the max length of min/max value fields for page or row
///         group level statistics, if enabled (when `statistics_enabled` is set to `CHUNK` or
///         `PAGE`).
///         `None` means that there will be no limit.
///     column_index_truncate_length: Sets the max length of min/max value fields for column index,
///         if enabled (when `statistics_enabled` is set to `PAGE`).
///         `None` means that there will be no limit.
///     coerce_types: Should the writer coerce types to parquet native types.
///         - Leaving this option the default `false` will ensure the exact same data
///           written to parquet using this library will be read.
///         - Setting this option to `true` will result in parquet files that can be
///           read by more readers, but potentially lose information in the process, for example by
///           renaming the internal field names of `List` and `Map` types if necessary to match what
///           is required by the newest Parquet specification.
///     schema: Optional schema to use for target dataset. Data types should be compatible with
///         source data. Missing columns from source data will be injected as nulls, assuming
///         column type is nullable.
///     batch_size: Optional integer describing with which batch size data shall be read from the
///         input dataset. If not set, it will be set on the same value as `target_rows_per_file`
///     logging_frequency: How often the status of the repartitioning shall be logged. The default
///         is 10, which will mean that on every 10th record batch written, a status message will be
///         logged. Setting this to `None` will disable logging *during* repartitioning, although a
///         status message on start and end of the repartitioning will be logged regardless.
#[allow(clippy::too_many_arguments)]
#[pyfunction]
#[pyo3(signature=(
    dataset,
    output_dir,
    *,
    target_rows_per_row_group,
    target_rows_per_file,
    writer_version = PyWriterVersion::from(DEFAULT_WRITER_VERSION),
    preserve_compression = true,
    column_compression = None,
    compression = None,
    statistics_enabled = None,
    statistics_truncate_length = DEFAULT_STATISTICS_TRUNCATE_LENGTH,
    column_index_truncate_length = DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
    coerce_types = None,
    schema = None,
    batch_size = None,
    logging_frequency = 10,
))]
pub fn repartition_dataset(
    py: Python<'_>,
    dataset: &PyParquetDataset,
    output_dir: PathBuf,
    target_rows_per_row_group: NonZeroUsize,
    target_rows_per_file: NonZeroUsize,
    writer_version: PyWriterVersion,
    preserve_compression: bool,
    column_compression: Option<HashMap<PyColumnPath, PyCompression>>,
    compression: Option<PyCompression>,
    statistics_enabled: Option<PyEnabledStatistics>,
    statistics_truncate_length: Option<NonZeroUsize>,
    column_index_truncate_length: Option<NonZeroUsize>,
    coerce_types: Option<bool>,
    schema: Option<PyArrow<Schema>>,
    batch_size: Option<usize>,
    logging_frequency: Option<usize>,
) -> PyResult<()> {
    if target_rows_per_file < target_rows_per_row_group {
        return Err(DiscoParquetError::InvalidParameters(format!(
            "'target_rows_per_file' can't be less than 'target_rows_per_row_group'! \
                (it was {target_rows_per_file} vs. {target_rows_per_row_group})"
        )))
        .into_py();
    }

    // A frequency of 0 would divide by zero below, so treat it as "disabled", same as `None`.
    let logging_frequency = logging_frequency.filter(|frequency| *frequency > 0);

    let explicit_schema = schema.map(|py_schema| py_schema.0);
    let metadata = dataset.0.get_metadata(None).into_py()?;

    // Clamp rather than fail: a negative row count means corrupt metadata, and treating it as an
    // empty input still writes a valid (empty) output dataset.
    let total_num_rows = usize::try_from(metadata.num_rows).unwrap_or(0);
    let expected_amount_of_files = total_num_rows.div_ceil(target_rows_per_file.get()).max(1);

    let mut dataset_writer = {
        let (column_compression, compression) = {
            if preserve_compression {
                if column_compression.is_some() || compression.is_some() {
                    Err(PyValueError::new_err(
                        "If `preserve_compression` is `True`, \
                    make sure to not set `column_compression` or `compression` explicitly.",
                    ))?;
                }
                if metadata.num_row_groups == 0 {
                    let input_path = dataset.source();
                    warn!(
                        "The input dataset at {input_path:?} seems to be empty. \
                    There is no way to infer which compression shall be used. Will write an empty \
                    output dataset with no compression."
                    );
                    (None, None)
                } else {
                    let column_compression_from_source_dataset = metadata
                        .column_compression
                        .as_ref()
                        .ok_or(DiscoParquetError::InvalidMetadata(String::from(
                            "Unable to determine compression of source dataset from parquet metadata",
                        ))).into_py()?
                        .0
                        .iter()
                        .map(|(path, compression)| (path.clone(), *compression)).collect::<HashMap<ColumnPath, Compression>>();
                    (Some(column_compression_from_source_dataset), None)
                }
            } else {
                (
                    column_compression.map(|compression| {
                        compression
                            .into_iter()
                            .map(|(key, value)| (key.0, value.0))
                            .collect()
                    }),
                    compression.map(|item| item.0),
                )
            }
        };

        ParquetDatasetWriter::try_new(
            output_dir,
            explicit_schema
                .clone()
                .unwrap_or_else(|| metadata.schema.clone())
                .into(),
            &WriterOptions {
                writer_version: writer_version.into(),
                target_rows_per_row_group,
                column_compression,
                compression,
                statistics_enabled: statistics_enabled.map(std::convert::Into::into),
                statistics_truncate_length,
                column_index_truncate_length,
                // Repartitioning copies an existing dataset, so leave page sizing at the defaults.
                data_page_size_limit: None,
                dictionary_page_size_limit: None,
                coerce_types,
            },
            DatasetWriterOptions {
                target_rows_per_file,
                filename_index_digits: None,
                num_expected_files: Some(expected_amount_of_files),
                file_buffer_size: Some(DEFAULT_FILE_BUFFER_SIZE),
            },
        )
        .into_py()?
    };

    let mut record_batch_iterator = dataset
        .0
        .try_init_row_batch_iterator(ReadOptions {
            batch_size: batch_size.or(Some(target_rows_per_row_group.into())),
            schema: explicit_schema,
            ..Default::default()
        })
        .into_py()?
        .enumerate();

    let mut rows_written = 0;

    info!(
        "Repartitioning started ({} rows across {} files will be written)",
        total_num_rows, expected_amount_of_files,
    );

    loop {
        py.check_signals()?;
        let result = py.detach(|| -> PyResult<Option<(usize, usize)>> {
            let Some((iterations, record_batch)) = record_batch_iterator.next() else {
                return Ok(None);
            };

            let record_batch = record_batch.into_py()?;
            dataset_writer.write_batch(&record_batch).into_py()?;
            Ok(Some((iterations, record_batch.num_rows())))
        })?;
        let Some((iterations, num_rows)) = result else {
            break;
        };
        rows_written += num_rows;
        if let Some(frequency) = logging_frequency
            && iterations % frequency == 0
        {
            info!(
                "Repartitioning {:.2}% complete ({} / {} rows and {} / {} files written)",
                rows_written as f64 / total_num_rows as f64 * 100.0,
                rows_written,
                total_num_rows,
                rows_written / target_rows_per_file,
                expected_amount_of_files,
            );
        }
    }

    dataset_writer.close().into_py()?;

    info!(
        "Repartitioning done ({} rows across {} files written)",
        total_num_rows, expected_amount_of_files,
    );

    Ok(())
}
