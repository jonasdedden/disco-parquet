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
        if let Some(file) = self.writer.lock()?.as_mut() {
            file.write(batch)?;
            Ok(())
        } else {
            // TODO: USE REAL ERROR HERE
            Err(DiscoParquetError::InvalidParameters(
                "File is already closed.".to_owned(),
            ))
        }
    }

    pub fn close(&mut self) -> Result<(), DiscoParquetError> {
        if let Some(file) = self.writer.get_mut()?.take() {
            file.close()?;
            Ok(())
        } else {
            // TODO: USE REAL ERROR HERE
            Err(DiscoParquetError::InvalidParameters(
                "File has already been closed".to_owned(),
            ))
        }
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
    fn log10_ceil(self) -> Self {
        // Calculate floor(log10(n)) using integer division
        let floor_log10 = self.ilog10();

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

struct DatasetWriterProperties {
    file_writer_properties: WriterProperties,
    target_rows_per_file: NonZeroUsize,
    filename_index_digits: Option<usize>,
    num_expected_files: Option<usize>,
    file_buffer_size: Option<usize>,
}

pub struct ParquetDatasetWriter {
    output_directory: PathBuf,
    pub current_writer: Mutex<Option<IndexedWriter>>,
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
            current_writer: Mutex::new(None),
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
        // Acquire a mutable reference through locks for the entirety of this call, otherwise this
        // would get unstable in a multithreaded environment
        let mut current_writer_lock = self.current_writer.lock()?;

        // Briefly take ownership of the current writer since we potentially have to close
        // and override it soon; Note that `self.current_writer` is None after this call.
        let mut current_writer = if let Some(writer) = current_writer_lock.take() {
            writer
        } else {
            fs_err::create_dir_all(&self.output_directory)?;
            self.try_get_indexed_writer(0)?
        };

        let capacity_left = {
            let total_rows_written = current_writer.writer.in_progress_rows()
                + current_writer
                    .writer
                    .flushed_row_groups()
                    .iter()
                    .map(|row_group| row_group.num_rows() as usize)
                    .sum::<usize>();

            self.props.target_rows_per_file.get() - total_rows_written
        };

        if capacity_left >= record_batch.num_rows() {
            // We're able to write the entire batch in the current file
            current_writer.writer.write(record_batch)?;
        } else {
            // Split and write the batch across multiple files
            let mut index = current_writer.index;
            let mut current_row_index = 0;
            let total_rows = record_batch.num_rows();

            // First, handle the special case that we want to fill up the current file with as many
            // rows from the record batch as possible. Close the file afterward.
            if capacity_left != 0 {
                current_writer
                    .writer
                    .write(&record_batch.slice(current_row_index, capacity_left))?;
                current_row_index += capacity_left;
            }
            current_writer.writer.close()?;

            index += 1;
            current_writer = self.try_get_indexed_writer(index)?;

            while current_row_index < total_rows {
                let rows_to_write =
                    (total_rows - current_row_index).min(self.props.target_rows_per_file.get());
                current_writer
                    .writer
                    .write(&record_batch.slice(current_row_index, rows_to_write))?;
                current_row_index += rows_to_write;

                if current_row_index < total_rows {
                    current_writer.writer.close()?;
                    index += 1;
                    current_writer = self.try_get_indexed_writer(index)?;
                }
            }
        }
        // Regardless of which branch we took, place whatever we currently own through
        // `current_writer` back into the actual object
        *current_writer_lock = Some(current_writer);

        Ok(())
    }

    pub fn close(&mut self) -> Result<(), DiscoParquetError> {
        let writer = match self.current_writer.get_mut()?.take() {
            Some(writer) => writer,
            // If we never ever open a file (this means, we did not write a single row),
            // let's at least write a single empty output file since not doing that could break
            // other workflows.
            None => self.try_get_indexed_writer(0)?,
        };
        writer.writer.close()?;
        Ok(())
    }

    pub fn is_closed(&self) -> Result<bool, DiscoParquetError> {
        Ok(self.current_writer.lock()?.is_none())
    }
}
