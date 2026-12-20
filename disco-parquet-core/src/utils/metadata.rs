use crate::utils::fileutils::FileReader;
use crate::utils::read_at::SharedReadAt;
use backon::Retryable;
use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path as ObjectStorePath;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::reader::Length;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::errors::DiscoParquetError;
use crate::parquet::push_reader::read_remote_footer;
use crate::utils::retry::{retry_builder, retry_store_error};

pub async fn get_metadata_for_path_async(
    store: Arc<dyn ObjectStore>,
    path: ObjectStorePath,
) -> Result<ParquetMetaData, DiscoParquetError> {
    let options = ArrowReaderOptions::default();
    (|| read_remote_footer(&store, &path, None, &options))
        .retry(retry_builder())
        .when(retry_store_error)
        .await
        .map(|(metadata, _)| metadata)
}

/// Read a local file's footer on a blocking thread, as one dispatch.
pub(crate) async fn read_local_metadata(path: &Path) -> Result<ParquetMetaData, DiscoParquetError> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || get_metadata_for_file(path)).await?
}

/// Synchronously read the Parquet metadata footer for a local file.
///
/// Used by `ParquetDataset` (sidecar path) and tests.
pub fn get_metadata_for_file(path: PathBuf) -> Result<ParquetMetaData, DiscoParquetError> {
    // Positioned reads from one descriptor, where `std::fs::File` duplicates it for every read.
    let file = FileReader::new(path.clone())?;
    let mut reader = ParquetMetaDataReader::new();
    reader.try_parse(&file)?;
    reader
        .finish()
        .map_err(|_| DiscoParquetError::CouldNotReadMetadata(path))
}

/// How much of the end of a file [`read_footer`] reads at first: enough for the footer of all but
/// very wide files, in one read.
pub const FOOTER_PREFETCH: u64 = 64 * 1024;

/// The footer of the file `reader` reads, usually in one read.
///
/// arrow-rs' synchronous parser reads the 8-byte tail first and the metadata it points to after,
/// two reads where one would do; every read of a Python file object is a call into Python, and over
/// a network a round trip. Reading the last [`FOOTER_PREFETCH`] bytes instead gets both at once;
/// a larger footer costs one more read, of exactly the size the parser asks for.
///
/// # Errors
/// When the source cannot be read, or holds no valid footer.
///
/// Also returns the bytes read if they cover the entire file.
pub(crate) fn read_footer(
    reader: &SharedReadAt,
    options: &ArrowReaderOptions,
) -> Result<(ParquetMetaData, Option<Bytes>), DiscoParquetError> {
    let size = reader.len();
    let mut fetch = FOOTER_PREFETCH.min(size);
    loop {
        let length = usize::try_from(fetch).map_err(|_| {
            DiscoParquetError::InvalidParameters(format!("a footer of {fetch} bytes is too large"))
        })?;
        let tail = reader.bytes_at(size - fetch, length)?;
        let mut parser = footer_parser(options);
        match parser.try_parse_sized(&tail, size) {
            Ok(()) => return Ok((parser.finish()?, (size <= FOOTER_PREFETCH).then_some(tail))),
            Err(ParquetError::NeedMoreData(needed))
                if (needed as u64) > fetch && (needed as u64) <= size =>
            {
                fetch = needed as u64;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

/// A footer parser that also reads the page indexes `options` ask for.
pub(crate) fn footer_parser(options: &ArrowReaderOptions) -> ParquetMetaDataReader {
    ParquetMetaDataReader::new()
        .with_column_index_policy(options.column_index_policy())
        .with_offset_index_policy(options.offset_index_policy())
}

pub fn derive_file_path_from_rowgroup_meta(
    row_group_metadata: &RowGroupMetaData,
) -> Result<PathBuf, DiscoParquetError> {
    /*
    File path for each row group is stored at ColumnChunkMetaData.file_path.
    Check that each ColumnChunkMetaData object inside the RowGroupMetaData
    points to the same file for the row group. If one single file path is found,
    return it. Else, fail, because it is not clear how to resolve inconsistencies.
    */
    let file_paths_in_rowgroup: HashSet<&str> = row_group_metadata
        .columns()
        .iter()
        .filter_map(|column| column.file_path())
        .collect();

    let num_paths = file_paths_in_rowgroup.len();
    let mut paths = file_paths_in_rowgroup.into_iter();
    match (paths.next(), paths.next()) {
        (Some(file_path), None) => Ok(PathBuf::from(file_path)),
        _ => Err(DiscoParquetError::InvalidMetadata(format!(
            "Expected each row group to span exactly one file, but metadata named {num_paths}"
        ))),
    }
}
