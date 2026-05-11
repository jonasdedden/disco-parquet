use crate::errors::DiscoParquetError;
use crate::parquet::metadata_reader::ParquetMetadata;
use crate::parquet::record_data_reader::RowGroupReadResult;
use crate::parquet::{
    metadata_reader::{MetadataReader, ParquetFileInfo},
    record_data_reader::FileRecordBatchIterator,
};
use crate::storage::RemoteFile;
use crate::utils::metadata::get_metadata_for_path_async;
use crate::utils::runtime::block_on;
use arrow::datatypes::Schema;
use fs_err;
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelectionPolicy, RowSelector,
};
use parquet::file::metadata::PageIndexPolicy;
use std::path::PathBuf;
use std::sync::Arc;

/// Where a `ParquetFile` reads from.
///
/// - `Local`: standard local filesystem path; reads use `std::fs::File` directly via arrow-rs's
///   synchronous reader — single fd, no async overhead.
/// - `Remote`: any object-store-backed storage (currently S3); reads go through
///   `ParquetObjectReader`.
#[derive(Debug)]
pub enum FileSource {
    Local(PathBuf),
    Remote {
        store: Arc<dyn ObjectStore>,
        /// Path within the store's namespace, e.g. `"part-0.parquet"`.
        path: String,
        /// Known file size; when `Some` avoids an extra HEAD request in `ParquetObjectReader`.
        content_length: Option<u64>,
    },
}

#[derive(Debug)]
pub struct ParquetFile {
    pub source: FileSource,
    pub(crate) cached_metadata: Option<ArrowReaderMetadata>,
    /// Buffer size used when opening local files for reading.
    /// `None` disables buffering. Ignored for remote sources.
    pub file_buffer_size: Option<usize>,
}

impl ParquetFile {
    /// Open a local Parquet file by path.
    pub fn new(
        source: PathBuf,
        file_buffer_size: Option<usize>,
    ) -> Result<Self, DiscoParquetError> {
        let meta = fs_err::metadata(&source)?;
        if !meta.is_file() {
            return Err(DiscoParquetError::InvalidParquetFileSource(source));
        }
        Ok(Self {
            source: FileSource::Local(source),
            cached_metadata: None,
            file_buffer_size,
        })
    }

    /// Open a remote Parquet file via an object store.
    pub fn from_remote(remote: RemoteFile) -> Self {
        Self {
            source: FileSource::Remote {
                store: remote.store,
                path: remote.path,
                content_length: remote.content_length,
            },
            cached_metadata: None,
            file_buffer_size: None,
        }
    }

    /// Return the file location as a string.
    /// For local files this is the filesystem path; for remote files it is the object store key.
    pub fn path(&self) -> String {
        match &self.source {
            FileSource::Local(path) => path.to_string_lossy().into_owned(),
            FileSource::Remote { path, .. } => path.clone(),
        }
    }

    pub fn populate_metadata_cache(
        &mut self,
        column_index_policy: Option<PageIndexPolicy>,
        offset_index_policy: Option<PageIndexPolicy>,
    ) -> Result<(), DiscoParquetError> {
        let mut reader_options = ArrowReaderOptions::default();
        if let Some(policy) = column_index_policy {
            reader_options = reader_options.with_column_index_policy(policy);
        }
        if let Some(policy) = offset_index_policy {
            reader_options = reader_options.with_offset_index_policy(policy);
        }

        let raw_meta = match &self.source {
            FileSource::Local(path) => crate::utils::metadata::get_metadata_for_file(path.clone())?,
            FileSource::Remote { store, path, .. } => {
                block_on(get_metadata_for_path_async(Arc::clone(store), path, None))?
            }
        };

        self.cached_metadata = Some(ArrowReaderMetadata::try_new(
            Arc::new(raw_meta),
            reader_options,
        )?);
        Ok(())
    }

    pub fn clear_metadata_cache(&mut self) {
        self.cached_metadata = None;
    }

    pub fn head(&mut self, n: usize) -> Result<RowSelection, DiscoParquetError> {
        let total_rows = self.metadata()?.num_rows;
        if n >= total_rows {
            Ok(vec![RowSelector::select(total_rows)].into())
        } else {
            Ok(vec![RowSelector::select(n), RowSelector::skip(total_rows - n)].into())
        }
    }

    pub fn tail(&mut self, n: usize) -> Result<RowSelection, DiscoParquetError> {
        let total_rows = self.metadata()?.num_rows;
        if n >= total_rows {
            Ok(vec![RowSelector::select(total_rows)].into())
        } else {
            Ok(vec![RowSelector::skip(total_rows - n), RowSelector::select(n)].into())
        }
    }

    pub fn gather_parquet_file_info(&mut self) -> Result<Vec<ParquetFileInfo>, DiscoParquetError> {
        self.row_groups_by_file(None)
    }

    pub fn file_info(&mut self) -> Result<ParquetFileInfo, DiscoParquetError> {
        let file_infos = self.gather_parquet_file_info()?;
        match file_infos.as_slice() {
            [] => Err(DiscoParquetError::InvalidParameters(
                "No Parquet file info could be found".to_owned(),
            )),
            [file_info] => Ok(file_info.clone()),
            _ => Err(DiscoParquetError::InvalidParameters(format!(
                "Expected exactly 1 Parquet file info, found {}",
                file_infos.len()
            ))),
        }
    }

    pub fn iter_row_batches(
        &self,
        row_group_ids: Option<Vec<usize>>,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<Schema>,
        row_selection: Option<RowSelection>,
        row_selection_policy: Option<RowSelectionPolicy>,
    ) -> Result<FileRecordBatchIterator, DiscoParquetError> {
        self.init_row_batch_iterator(
            row_group_ids,
            batch_size,
            column_names,
            schema,
            row_selection,
            row_selection_policy,
        )
    }

    pub fn read_row_group(
        &self,
        row_group_id: usize,
        column_names: Option<Vec<String>>,
        schema: Option<Schema>,
        table_internal_batch_size: Option<usize>,
        row_selection: Option<RowSelection>,
        row_selection_policy: Option<RowSelectionPolicy>,
    ) -> Result<RowGroupReadResult, DiscoParquetError> {
        self.read_single_row_group(
            row_group_id,
            column_names,
            schema,
            table_internal_batch_size,
            row_selection,
            row_selection_policy,
        )
    }

    pub fn metadata(&mut self) -> Result<ParquetMetadata, DiscoParquetError> {
        self.get_metadata(None)
    }
}
