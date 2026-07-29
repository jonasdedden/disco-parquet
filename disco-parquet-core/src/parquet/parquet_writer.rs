use crate::errors::DiscoParquetError;
use crate::utils::fileutils::FileWriter;
use arrow::array::RecordBatch;
use arrow::datatypes::{Schema, SchemaRef};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use std::collections::HashMap;
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

pub fn convert_arrow_metadata_to_parquet_metadata(
    metadata: HashMap<String, String>,
) -> Vec<KeyValue> {
    metadata
        .into_iter()
        .map(|(key, value)| KeyValue::new(key, value))
        .collect()
}

pub struct ParquetFileWriter<W: Write + Send> {
    pub writer: Mutex<Option<ArrowWriter<W>>>,
}

impl<W: Write + Send> ParquetFileWriter<W> {
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        file: W,
        schema: Schema,
        writer_version: WriterVersion,
        target_rows_per_row_group: NonZeroUsize,
        column_compression: Option<HashMap<ColumnPath, Compression>>,
        compression: Option<Compression>,
        statistics_enabled: Option<EnabledStatistics>,
        statistics_truncate_length: Option<NonZeroUsize>,
        column_index_truncate_length: Option<NonZeroUsize>,
        coerce_types: Option<bool>,
    ) -> Result<Self, DiscoParquetError> {
        let props = {
            let mut builder = WriterProperties::builder()
                .set_writer_version(writer_version)
                .set_max_row_group_row_count(Some(target_rows_per_row_group.get()))
                .set_key_value_metadata(Some(convert_arrow_metadata_to_parquet_metadata(
                    schema.metadata.clone(),
                )))
                .set_statistics_truncate_length(
                    statistics_truncate_length.map(std::num::NonZero::get),
                )
                .set_column_index_truncate_length(
                    column_index_truncate_length.map(std::num::NonZero::get),
                );

            if let Some(compression) = compression {
                builder = builder.set_compression(compression);
            }
            if let Some(column_compression) = column_compression {
                for (column_path, compression) in column_compression {
                    builder = builder.set_column_compression(column_path, compression);
                }
            }
            if let Some(statistics_enabled) = statistics_enabled {
                builder = builder.set_statistics_enabled(statistics_enabled);
            }
            if let Some(coerce_types) = coerce_types {
                builder = builder.set_coerce_types(coerce_types);
            }

            builder.build()
        };

        Ok(Self {
            writer: Mutex::new(Some(ArrowWriter::try_new_with_options(
                file,
                SchemaRef::new(schema),
                ArrowWriterOptions::new().with_properties(props),
            )?)),
        })
    }

    pub fn write_batch(&self, batch: &RecordBatch) -> Result<(), DiscoParquetError> {
        let mut guard = self.writer.lock()?;
        let Some(file) = guard.as_mut() else {
            return Err(DiscoParquetError::WriterClosed);
        };
        if let Err(err) = file.write(batch) {
            // A failed write can leave the file partially written, so drop the writer: later
            // writes then refuse instead of appending onto it, and finalising it would produce a
            // file that reads as though it were complete.
            guard.take();
            return Err(err.into());
        }
        Ok(())
    }

    /// Finalise the file, writing its footer.
    ///
    /// Idempotent. Closing twice is not an error because `__exit__` on the Python side calls this
    /// unconditionally, so raising here would mask whatever error caused the block to exit early.
    pub fn close(&mut self) -> Result<(), DiscoParquetError> {
        if let Some(file) = self.writer.get_mut()?.take() {
            file.close()?;
        }
        Ok(())
    }

    pub fn is_closed(&self) -> Result<bool, DiscoParquetError> {
        Ok(self.writer.lock()?.is_none())
    }
}

// TODO: Move this somewhere else
// TODO: Generalize this over any Integer
pub trait Log10Ceil {
    fn log10_ceil(self) -> Self;
}

impl Log10Ceil for usize {
    /// Returns 0 for an input of 0, whose logarithm is undefined. `ilog10` would panic there.
    fn log10_ceil(self) -> Self {
        // Calculate floor(log10(n)) using integer division
        let Some(floor_log10) = self.checked_ilog10() else {
            return 0;
        };

        // Check if n is exactly a power of 10
        if self == 10_usize.pow(floor_log10) {
            floor_log10 as Self
        } else {
            // Otherwise, add 1 for ceiling
            (floor_log10 + 1) as Self
        }
    }
}

pub struct IndexedWriter {
    pub writer: ArrowWriter<FileWriter>,
    pub index: usize,
}

/// Lifecycle of the dataset writer's current output file.
///
/// A bare `Option<IndexedWriter>` cannot express this: `None` would mean both "no batch written
/// yet" and "already closed". That conflation made `is_closed` report `true` for a brand-new
/// writer, and let `write_batch` after `close` silently reopen and truncate the first part file.
enum DatasetWriterState {
    /// Nothing written yet. The first `write_batch` — or `close`, which still has to emit one
    /// empty output file — opens the first part.
    Unopened,
    /// Boxed only to keep the variants a similar size; an `IndexedWriter` is several hundred
    /// bytes, and this costs one allocation per output file.
    Open(Box<IndexedWriter>),
    /// Finalised, or abandoned after a failed write. Either way, no further writes are accepted.
    Closed,
}

struct DatasetWriterProperties {
    file_writer_properties: WriterProperties,
    target_rows_per_file: NonZeroUsize,
    filename_index_digits: Option<usize>,
    num_expected_files: Option<usize>,
    file_buffer_size: Option<usize>,
}

pub struct ParquetDatasetWriter {
    output_directory: PathBuf,
    state: Mutex<DatasetWriterState>,
    schema: SchemaRef,
    props: DatasetWriterProperties,
}

impl ParquetDatasetWriter {
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        directory: PathBuf,
        schema: SchemaRef,
        writer_version: WriterVersion,
        target_rows_per_row_group: NonZeroUsize,
        target_rows_per_file: NonZeroUsize,
        column_compression: Option<HashMap<ColumnPath, Compression>>,
        compression: Option<Compression>,
        statistics_enabled: Option<EnabledStatistics>,
        statistics_truncate_length: Option<NonZeroUsize>,
        column_index_truncate_length: Option<NonZeroUsize>,
        coerce_types: Option<bool>,
        filename_index_digits: Option<usize>,
        num_expected_files: Option<usize>,
        file_buffer_size: Option<usize>,
    ) -> Result<Self, DiscoParquetError> {
        if target_rows_per_file < target_rows_per_row_group {
            return Err(DiscoParquetError::InvalidParameters(format!(
                "'target_rows_per_file' can't be less than 'target_rows_per_row_group'! \
                (it was {target_rows_per_file} vs. {target_rows_per_row_group})"
            )));
        }

        let props = {
            let writer_props = {
                let mut props_builder = WriterProperties::builder()
                    .set_writer_version(writer_version)
                    .set_max_row_group_row_count(Some(target_rows_per_row_group.get()))
                    .set_key_value_metadata(Some(convert_arrow_metadata_to_parquet_metadata(
                        schema.metadata.clone(),
                    )))
                    .set_statistics_truncate_length(
                        statistics_truncate_length.map(std::num::NonZero::get),
                    )
                    .set_column_index_truncate_length(
                        column_index_truncate_length.map(std::num::NonZero::get),
                    );

                if let Some(compression) = compression {
                    props_builder = props_builder.set_compression(compression);
                }
                if let Some(column_compression) = column_compression {
                    for (column, compression) in column_compression {
                        props_builder = props_builder.set_column_compression(column, compression)
                    }
                }
                if let Some(statistics_enabled) = statistics_enabled {
                    props_builder = props_builder.set_statistics_enabled(statistics_enabled);
                }
                if let Some(coerce_types) = coerce_types {
                    props_builder = props_builder.set_coerce_types(coerce_types);
                }

                props_builder.build()
            };

            DatasetWriterProperties {
                file_writer_properties: writer_props,
                target_rows_per_file,
                filename_index_digits: filename_index_digits
                    .or(num_expected_files.map(|num| (num + 1).log10_ceil())),
                num_expected_files,
                file_buffer_size,
            }
        };

        Ok(Self {
            output_directory: directory,
            state: Mutex::new(DatasetWriterState::Unopened),
            schema,
            props,
        })
    }

    fn get_parquet_path(
        output_directory: &Path,
        index: usize,
        index_padding: Option<usize>,
        total_files: Option<usize>,
    ) -> PathBuf {
        let suffix_str = match total_files {
            Some(total_fs) => format!("-of-{total_fs}"),
            None => String::new(),
        };
        let part_number = index + 1;
        let part_index_str = match index_padding {
            Some(padding) => format!("{part_number:0padding$}"),
            None => part_number.to_string(),
        };
        output_directory.join(format!("part-{part_index_str}{suffix_str}.parquet"))
    }

    pub fn try_get_indexed_writer(&self, index: usize) -> Result<IndexedWriter, DiscoParquetError> {
        // Create the directory here rather than in `write_batch`, so that closing a writer which
        // never received a batch can still emit its empty output file.
        fs_err::create_dir_all(&self.output_directory)?;
        Ok(IndexedWriter {
            writer: ArrowWriter::try_new(
                {
                    let path = Self::get_parquet_path(
                        &self.output_directory,
                        index,
                        self.props.filename_index_digits,
                        self.props.num_expected_files,
                    );
                    FileWriter::new(path, self.props.file_buffer_size)?
                },
                Arc::clone(&self.schema),
                Some(self.props.file_writer_properties.clone()),
            )?,
            index,
        })
    }

    pub fn write_batch(&self, record_batch: &RecordBatch) -> Result<(), DiscoParquetError> {
        // Hold the lock for the entirety of this call: two concurrent writers must not both decide
        // to roll over to a new file.
        let mut state = self.state.lock()?;

        // Take ownership of the writer, since rolling over means closing and replacing it. The
        // slot is left `Closed` for now so that any failure below leaves the writer unusable: a
        // later `write_batch` then refuses rather than appending onto a half-written file, while
        // `close` stays a no-op and so never masks the original error.
        let writer = match std::mem::replace(&mut *state, DatasetWriterState::Closed) {
            DatasetWriterState::Open(writer) => *writer,
            DatasetWriterState::Unopened => self.try_get_indexed_writer(0)?,
            DatasetWriterState::Closed => return Err(DiscoParquetError::WriterClosed),
        };

        *state = DatasetWriterState::Open(Box::new(self.write_batch_into(writer, record_batch)?));
        Ok(())
    }

    /// Write `record_batch` through `writer`, rolling over to fresh files whenever
    /// `target_rows_per_file` is reached.
    ///
    /// Takes and returns the writer by value because finalising a file consumes its
    /// `ArrowWriter`. The returned writer is the last (still open) file used.
    fn write_batch_into(
        &self,
        mut writer: IndexedWriter,
        record_batch: &RecordBatch,
    ) -> Result<IndexedWriter, DiscoParquetError> {
        let rows_in_current_file = writer.writer.in_progress_rows()
            + writer
                .writer
                .flushed_row_groups()
                .iter()
                .map(|row_group| row_group.num_rows() as usize)
                .sum::<usize>();
        let target_rows_per_file = self.props.target_rows_per_file.get();
        let capacity_left = target_rows_per_file.saturating_sub(rows_in_current_file);

        if capacity_left >= record_batch.num_rows() {
            // The whole batch fits in the current file.
            writer.writer.write(record_batch)?;
            return Ok(writer);
        }

        // Otherwise split the batch across files, first topping up the current one.
        let total_rows = record_batch.num_rows();
        let mut current_row_index = capacity_left;
        if capacity_left != 0 {
            writer.writer.write(&record_batch.slice(0, capacity_left))?;
        }
        writer = self.roll_over(writer)?;

        while current_row_index < total_rows {
            let rows_to_write = (total_rows - current_row_index).min(target_rows_per_file);
            writer
                .writer
                .write(&record_batch.slice(current_row_index, rows_to_write))?;
            current_row_index += rows_to_write;

            if current_row_index < total_rows {
                writer = self.roll_over(writer)?;
            }
        }
        Ok(writer)
    }

    /// Finalise `writer`'s file and open the next part file.
    fn roll_over(&self, writer: IndexedWriter) -> Result<IndexedWriter, DiscoParquetError> {
        let next_index = writer.index + 1;
        writer.writer.close()?;
        self.try_get_indexed_writer(next_index)
    }

    /// Finalise the dataset, writing the footer of the currently open file.
    ///
    /// Idempotent. Closing twice is not an error because `__exit__` on the Python side calls this
    /// unconditionally, so raising here would mask whatever error caused the block to exit early.
    pub fn close(&mut self) -> Result<(), DiscoParquetError> {
        // Replace in a statement of its own so the borrow of `self.state` ends before
        // `try_get_indexed_writer` needs to borrow `self` again.
        let previous = std::mem::replace(self.state.get_mut()?, DatasetWriterState::Closed);
        match previous {
            DatasetWriterState::Open(writer) => {
                writer.writer.close()?;
            }
            // Not a single row was written, but still emit one empty output file: downstream
            // workflows generally expect a dataset directory to exist and to be readable.
            DatasetWriterState::Unopened => {
                self.try_get_indexed_writer(0)?.writer.close()?;
            }
            DatasetWriterState::Closed => {}
        }
        Ok(())
    }

    pub fn is_closed(&self) -> Result<bool, DiscoParquetError> {
        Ok(matches!(*self.state.lock()?, DatasetWriterState::Closed))
    }
}
