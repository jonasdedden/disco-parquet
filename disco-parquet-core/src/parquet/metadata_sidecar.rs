//! Encoding of the `_metadata` sidecar file of a Parquet dataset.
//!
//! The sidecar is the convention established by pyarrow's `write_metadata` together with
//! `metadata_collector`, and also used by Dask and Spark: a Parquet file without any data, whose
//! footer lists the row groups of every file of the dataset. Each column chunk carries the
//! `file_path` of the data file it lives in, relative to the dataset directory, so a reader can plan
//! a whole dataset from one footer instead of opening every file.

use crate::errors::DiscoParquetError;
use parquet::file::metadata::{
    FileMetaData, ParquetMetaData, ParquetMetaDataBuilder, ParquetMetaDataWriter, RowGroupMetaData,
};

/// The four bytes every Parquet file starts and ends with.
const PARQUET_MAGIC: &[u8; 4] = b"PAR1";

/// The footer of one finalised data file of a dataset, as returned by `ArrowWriter::close`.
pub struct PartFileMetadata {
    /// The data file's path relative to the dataset directory, with `/` as separator. Written into
    /// every column chunk's `file_path`.
    pub relative_path: String,
    pub metadata: ParquetMetaData,
}

/// Encode the `_metadata` sidecar of a dataset made of `parts`, in dataset order.
///
/// The result is a complete, footer-only Parquet file: the magic bytes, no data, then one footer
/// holding every part's row groups, with each column chunk's `file_path` set to its part's
/// `relative_path`. Schema, key-value metadata (including the `ARROW:schema` entry), writer
/// version, `created_by` and column orders are taken from the first part; the row count is the sum
/// over all parts. Page indexes are not copied: they stay in the data files, and the column chunks'
/// offsets into those files are kept as they are, just like pyarrow does.
///
/// All parts must share one Parquet schema. A pure function, so that the bytes can be written to
/// whatever storage the dataset lives on.
pub fn encode_metadata_sidecar(parts: &[PartFileMetadata]) -> Result<Vec<u8>, DiscoParquetError> {
    let Some(first) = parts.first() else {
        return Err(DiscoParquetError::InvalidParameters(
            "A metadata sidecar needs the footer of at least one data file".to_owned(),
        ));
    };
    let first_file_metadata = first.metadata.file_metadata();
    let schema_descr = first_file_metadata.schema_descr_ptr();

    let mut num_rows: i64 = 0;
    let mut row_groups: Vec<RowGroupMetaData> = Vec::new();
    for part in parts {
        let file_metadata = part.metadata.file_metadata();
        if file_metadata.schema_descr().root_schema() != schema_descr.root_schema() {
            return Err(DiscoParquetError::InvalidMetadata(format!(
                "'{}' has a different schema than '{}', so they can't share a metadata sidecar",
                part.relative_path, first.relative_path
            )));
        }
        num_rows += file_metadata.num_rows();
        for row_group in part.metadata.row_groups() {
            row_groups.push(with_file_path(row_group.clone(), &part.relative_path)?);
        }
    }

    let file_metadata = FileMetaData::new(
        first_file_metadata.version(),
        num_rows,
        first_file_metadata.created_by().map(ToOwned::to_owned),
        first_file_metadata.key_value_metadata().cloned(),
        schema_descr,
        first_file_metadata.column_orders().cloned(),
    );
    // No page index: `ParquetMetaDataWriter` would otherwise write the indexes themselves into the
    // sidecar, which by convention holds nothing but the footer.
    let metadata = ParquetMetaDataBuilder::new(file_metadata)
        .set_row_groups(row_groups)
        .set_page_index(None)
        .build();

    // `ParquetMetaDataWriter` writes only the footer (metadata, its length and the trailing magic).
    // A Parquet file also has to *start* with the magic, so that goes in first.
    let mut buffer = PARQUET_MAGIC.to_vec();
    ParquetMetaDataWriter::new(&mut buffer, &metadata).finish()?;
    Ok(buffer)
}

/// Point every column chunk of `row_group` at the data file `file_path`.
fn with_file_path(
    row_group: RowGroupMetaData,
    file_path: &str,
) -> Result<RowGroupMetaData, DiscoParquetError> {
    let mut builder = row_group.into_builder();
    let columns = builder
        .take_columns()
        .into_iter()
        .map(|column| {
            column
                .into_builder()
                .set_file_path(file_path.to_owned())
                .build()
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(builder.set_column_metadata(columns).build()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use arrow::datatypes::{DataType, Field, Schema};
    use bytes::Bytes;
    use parquet::arrow::ARROW_SCHEMA_META_KEY;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    fn part(name: &str, rows: &[i64], rows_per_row_group: usize) -> PartFileMetadata {
        let array: ArrayRef = Arc::new(Int64Array::from(rows.to_vec()));
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows_per_row_group))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        PartFileMetadata {
            relative_path: name.to_owned(),
            metadata: writer.close().unwrap(),
        }
    }

    #[test]
    fn merges_row_groups_of_all_parts_into_one_footer() {
        let bytes = encode_metadata_sidecar(&[
            part("part-1.parquet", &[1, 2, 3], 2),
            part("part-2.parquet", &[4, 5], 2),
        ])
        .unwrap();

        assert_eq!(&bytes[..4], PARQUET_MAGIC);
        assert_eq!(&bytes[bytes.len() - 4..], PARQUET_MAGIC);

        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&Bytes::from(bytes))
            .unwrap();
        assert_eq!(metadata.file_metadata().num_rows(), 5);
        let file_paths: Vec<_> = metadata
            .row_groups()
            .iter()
            .map(|row_group| {
                assert!(row_group.columns().iter().all(|c| c.file_path().is_some()));
                (
                    row_group.column(0).file_path().unwrap(),
                    row_group.num_rows(),
                )
            })
            .collect();
        assert_eq!(
            file_paths,
            [
                ("part-1.parquet", 2),
                ("part-1.parquet", 1),
                ("part-2.parquet", 2)
            ]
        );
        assert!(
            metadata
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .any(|kv| kv.key == ARROW_SCHEMA_META_KEY)
        );
    }

    #[test]
    fn needs_at_least_one_part() {
        assert!(matches!(
            encode_metadata_sidecar(&[]),
            Err(DiscoParquetError::InvalidParameters(_))
        ));
    }

    #[test]
    fn rejects_parts_with_different_schemas() {
        let array: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        let other = PartFileMetadata {
            relative_path: "other.parquet".to_owned(),
            metadata: writer.close().unwrap(),
        };
        assert!(matches!(
            encode_metadata_sidecar(&[part("part-1.parquet", &[1], 1), other]),
            Err(DiscoParquetError::InvalidMetadata(_))
        ));
    }
}
