use arrow::datatypes::Schema;
use futures::{StreamExt, stream::FuturesUnordered};
use object_store::path::Path as ObjectStorePath;
use object_store::{GetOptions, ObjectStore};
use parquet::arrow::arrow_reader::RowSelection;
use parquet::file::metadata::ParquetMetaData as RustParquetMetadata;
use std::collections::HashSet;
use std::path::StripPrefixError;
use std::time::SystemTime;
use std::{ffi::OsStr, path::PathBuf, sync::Arc};
use tokio::sync::Semaphore;
use walkdir::WalkDir;

use crate::errors::DiscoParquetError;
use crate::parquet::{
    constants::{DEFAULT_METADATA_FILE_NAME, DEFAULT_PARQUET_FILE_EXTENSION},
    metadata_reader::{
        MetadataReader, ParquetFileInfo, ParquetMetadata, ParquetMetadataBuilder,
        UseMetadataFileParam,
    },
    record_data_reader::DatasetRecordBatchIterator,
};
use crate::utils::metadata::{
    get_metadata_for_file, get_metadata_for_file_async, get_metadata_for_path_async,
};
use crate::utils::retry::retry_builder;
use crate::utils::runtime::{block_on, init_runtime};
use backon::Retryable;
use fs_err as fs;

pub struct LocalDatasetState {
    pub source: PathBuf,
    pub exclude_files: Option<Vec<PathBuf>>,
    pub file_buffer_size: Option<usize>,
    cached_files: Option<CachedFiles>,
}

pub struct RemoteDatasetState {
    pub store: Arc<dyn ObjectStore>,
    /// S3 key prefix, e.g. `"datasets/my-dataset/"`.  Always ends in `/` if non-empty.
    pub prefix: String,
    /// Full object keys to exclude (exact match).
    pub exclude_keys: Option<Vec<String>>,
    cached_files: Option<CachedFiles>,
    /// Number of additional files to open and start fetching ahead of the current file.
    pub prefetch_files: usize,
    /// Number of decoded batches to buffer per open file ahead of the consumer.
    pub read_ahead_batches: usize,
}

pub enum DatasetSource {
    Local(LocalDatasetState),
    Remote(RemoteDatasetState),
}

struct CachedFiles {
    files: Vec<PathBuf>,
    /// Directory mtime at the time of caching. Used by local datasets to detect changes.
    /// `None` for remote datasets, which cache indefinitely.
    last_modified_timestamp: Option<SystemTime>,
}

pub struct CachedMetadata {
    pub metadata: ParquetMetadata,
    pub last_modified_timestamp: Option<SystemTime>,
    pub computed_with_max_files: Option<usize>,
}

pub struct ParquetDataset {
    pub source: DatasetSource,
    pub max_concurrent_io_ops: usize,
    cached_metadata: Option<CachedMetadata>,
    /// Optional sidecar metadata file/key.
    ///
    /// - Local datasets: filename (relative to the dataset directory), e.g. `"_metadata"`.
    /// - Remote datasets: full object key, e.g. `"datasets/my-dataset/_metadata"`.
    ///
    /// When `Some`, `get_metadata` reads from this location instead of scanning all footers.
    pub metadata_sidecar_file: Option<String>,
}

/// Abstracts file/key enumeration over local and remote dataset sources.
///
/// `list_files` returns the full sorted set of parquet paths for the source,
/// excluding the sidecar metadata file (if any) and any user-specified exclusions.
/// For local sources these are absolute `PathBuf`s; for remote sources they are
/// object keys stored as `PathBuf`s. Implementations are responsible for their
/// own cache management.
pub trait DatasetSourceTraversal {
    fn list_files(
        &mut self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Vec<PathBuf>, DiscoParquetError>;
}

impl DatasetSourceTraversal for LocalDatasetState {
    fn list_files(
        &mut self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Vec<PathBuf>, DiscoParquetError> {
        // MTIME CHECK WILL BE REMOVED AND THE CODE WILL BE MASSIVELY SIMPLIFIED IN THE FUTURE.
        // Caches are to become load-once with no filesystem revalidation, matching what other
        // Parquet libraries do and dropping a stat call from every single call.
        //
        // Note this check is also incomplete as it stands: it only looks at the root directory's
        // mtime while `WalkDir` below recurses, so a file added inside a subdirectory does not
        // invalidate the cache. Deliberately not patched, since the mechanism is going away.
        let current_mtime = fs::metadata(&self.source)?.modified()?;
        let should_update = match &self.cached_files {
            Some(cached) => cached
                .last_modified_timestamp
                .is_none_or(|t| current_mtime > t),
            None => true,
        };
        if should_update {
            let to_exclude: HashSet<PathBuf> =
                self.exclude_files.iter().flatten().cloned().collect();
            let sidecar_filename = metadata_sidecar_file.unwrap_or(DEFAULT_METADATA_FILE_NAME);
            let mut dir_entries: Vec<PathBuf> = WalkDir::new(&self.source)
                .into_iter()
                .filter_map(Result::ok)
                .filter(|e| {
                    e.path().extension() == Some(OsStr::new(DEFAULT_PARQUET_FILE_EXTENSION))
                })
                .filter(move |e| match e.path().to_str() {
                    Some(filename) => !filename.ends_with(sidecar_filename),
                    None => false,
                })
                .filter(|e| {
                    let ft = e.file_type();
                    ft.is_file() || ft.is_symlink()
                })
                .filter(|e| !to_exclude.contains(e.path()))
                .map(|e| e.path().to_path_buf())
                .collect();
            alphanumeric_sort::sort_path_slice(dir_entries.as_mut_slice());
            self.cached_files = Some(CachedFiles {
                files: dir_entries,
                last_modified_timestamp: Some(current_mtime),
            });
        }
        Ok(self.cached_files.as_ref().unwrap().files.clone())
    }
}

impl DatasetSourceTraversal for RemoteDatasetState {
    fn list_files(
        &mut self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Vec<PathBuf>, DiscoParquetError> {
        if self.cached_files.is_none() {
            let keys = block_on(self.fetch_keys(metadata_sidecar_file))?;
            self.cached_files = Some(CachedFiles {
                files: keys.into_iter().map(PathBuf::from).collect(),
                last_modified_timestamp: None,
            });
        }
        Ok(self.cached_files.as_ref().unwrap().files.clone())
    }
}

impl DatasetSourceTraversal for DatasetSource {
    fn list_files(
        &mut self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Vec<PathBuf>, DiscoParquetError> {
        match self {
            Self::Local(state) => state.list_files(metadata_sidecar_file),
            Self::Remote(state) => state.list_files(metadata_sidecar_file),
        }
    }
}

impl RemoteDatasetState {
    async fn fetch_keys(
        &self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Vec<String>, DiscoParquetError> {
        let prefix_path = if self.prefix.is_empty() {
            None
        } else {
            Some(ObjectStorePath::from(self.prefix.as_str()))
        };
        let exclude_set: HashSet<&str> = self
            .exclude_keys
            .iter()
            .flatten()
            .map(String::as_str)
            .collect();

        let parquet_suffix = format!(".{DEFAULT_PARQUET_FILE_EXTENSION}");
        let mut stream = self.store.list(prefix_path.as_ref());
        let mut keys: Vec<String> = Vec::new();
        while let Some(entry) = stream.next().await {
            let meta = entry?;
            let key = meta.location.to_string();
            if !key.ends_with(&parquet_suffix) {
                continue;
            }
            if exclude_set.contains(key.as_str()) {
                continue;
            }
            if metadata_sidecar_file.is_some_and(|s| key == s) {
                continue;
            }
            keys.push(key);
        }
        alphanumeric_sort::sort_str_slice(keys.as_mut_slice());
        Ok(keys)
    }
}

fn generate_valid_exclusion_paths_in_dataset(
    exclude_files: &[PathBuf],
    dataset_base_path: &PathBuf,
) -> Result<Vec<PathBuf>, DiscoParquetError> {
    exclude_files
        .iter()
        .map(|path| {
            let absolute_path_or_err = if path.is_relative() {
                let absolute_path = dataset_base_path.join(path);
                if absolute_path.exists() {
                    Ok(absolute_path)
                } else {
                    Err(())
                }
            } else if path.starts_with(dataset_base_path) && path.exists() {
                Ok(path.clone())
            } else {
                Err(())
            };

            absolute_path_or_err.map_err(|()| {
                DiscoParquetError::InvalidParameters(format!(
                    "Members of 'exclude_files' must exist and be relative to the dataset, or be absolute paths inside the dataset. Received: '{}'",
                    path.display()
                ))
            })
        })
        .collect::<Result<Vec<PathBuf>, DiscoParquetError>>()
}

impl ParquetDataset {
    pub fn new(
        source: PathBuf,
        metadata_sidecar_file: UseMetadataFileParam,
        max_concurrent_io_ops: usize,
        exclude_files: Option<Vec<PathBuf>>,
        file_buffer_size: Option<usize>,
    ) -> Result<Self, DiscoParquetError> {
        if !fs::metadata(&source)
            .map_err(DiscoParquetError::from)?
            .is_dir()
        {
            return Err(DiscoParquetError::InvalidParquetDatasetSource(source));
        }
        let metadata_sidecar_file = match metadata_sidecar_file {
            UseMetadataFileParam::PathLike(path) => Some(path),
            UseMetadataFileParam::Bool(use_default) => {
                if use_default {
                    Some(DEFAULT_METADATA_FILE_NAME.to_owned())
                } else {
                    None
                }
            }
        };
        let exclude_files = exclude_files
            .map(|paths| generate_valid_exclusion_paths_in_dataset(paths.as_ref(), &source))
            .transpose()?;
        Ok(Self {
            source: DatasetSource::Local(LocalDatasetState {
                source,
                exclude_files,
                file_buffer_size,
                cached_files: None,
            }),
            max_concurrent_io_ops,
            cached_metadata: None,
            metadata_sidecar_file,
        })
    }

    pub fn from_remote(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        max_concurrent_io_ops: usize,
        exclude_keys: Option<Vec<String>>,
        metadata_sidecar_key: Option<String>,
        prefetch_files: usize,
        read_ahead_batches: usize,
    ) -> Self {
        // A few extra threads beyond the minimum help when async tasks contend on
        // CPU-bound decoding, but tasks are async so there is no 1:1 mapping to
        // prefetch_files. Has no effect if the runtime is already initialized.
        init_runtime(2 + prefetch_files.min(2));

        let prefix = if !prefix.is_empty() && !prefix.ends_with('/') {
            format!("{prefix}/")
        } else {
            prefix
        };
        Self {
            source: DatasetSource::Remote(RemoteDatasetState {
                store,
                prefix,
                exclude_keys,
                cached_files: None,
                prefetch_files,
                read_ahead_batches,
            }),
            max_concurrent_io_ops,
            cached_metadata: None,
            metadata_sidecar_file: metadata_sidecar_key,
        }
    }

    pub fn traverse(&mut self) -> Result<Vec<PathBuf>, DiscoParquetError> {
        self.source
            .list_files(self.metadata_sidecar_file.as_deref())
    }

    pub async fn gather_metadata_from_file_footers(
        &mut self,
        max_files: Option<usize>,
    ) -> Result<ParquetMetadata, DiscoParquetError> {
        match &self.source {
            DatasetSource::Local(state) => {
                let source = state.source.clone();
                let semaphore = Arc::new(Semaphore::new(self.max_concurrent_io_ops));
                let all_files = self.traverse()?;
                let files_used_for_approximation = match max_files {
                    Some(n) => all_files[..n.min(all_files.len())].to_vec(),
                    None => all_files.clone(),
                };
                let mut tasks: FuturesUnordered<_> = files_used_for_approximation
                    .iter()
                    .map(|file| {
                        tokio::spawn(get_metadata_for_file_async(
                            file.clone(),
                            Arc::clone(&semaphore),
                        ))
                    })
                    .collect();
                let approx_paths: Result<HashSet<PathBuf>, _> = files_used_for_approximation
                    .iter()
                    .map(|p| p.strip_prefix(&source).map(ToOwned::to_owned))
                    .collect();
                let mut builder =
                    ParquetMetadataBuilder::new(source.clone(), all_files.len(), approx_paths?);
                while let Some(result) = tasks.next().await {
                    match result.map_err(DiscoParquetError::from)? {
                        Ok((file_path, file_metadata)) => {
                            let relative = file_path.strip_prefix(&source)?.to_path_buf();
                            builder = builder
                                .append_file_footer_metadata(&file_metadata, Some(&relative))?;
                        }
                        Err(err) => return Err(err),
                    }
                }
                builder.build()
            }
            DatasetSource::Remote(state) => {
                let semaphore = Arc::new(Semaphore::new(self.max_concurrent_io_ops));
                let store = Arc::clone(&state.store);
                let prefix = state.prefix.clone();
                let all_keys = state
                    .fetch_keys(self.metadata_sidecar_file.as_deref())
                    .await?;
                let total_files = all_keys.len();
                let keys_for_approx = match max_files {
                    Some(n) => all_keys[..n.min(total_files)].to_vec(),
                    None => all_keys,
                };
                let approx_paths: HashSet<PathBuf> = keys_for_approx
                    .iter()
                    .map(|k| PathBuf::from(k.strip_prefix(&prefix).unwrap_or(k)))
                    .collect();
                let mut tasks: FuturesUnordered<_> = keys_for_approx
                    .iter()
                    .map(|key| {
                        let s = Arc::clone(&store);
                        let k = key.clone();
                        let sem = Arc::clone(&semaphore);
                        tokio::spawn(async move {
                            let meta = get_metadata_for_path_async(s, &k, Some(sem)).await?;
                            Ok::<_, DiscoParquetError>((k, meta))
                        })
                    })
                    .collect();
                // Use the prefix as a pseudo-source path for the builder
                let source_path = PathBuf::from(&prefix);
                let mut builder =
                    ParquetMetadataBuilder::new(source_path, total_files, approx_paths);
                while let Some(result) = tasks.next().await {
                    match result.map_err(DiscoParquetError::from)? {
                        Ok((key, file_metadata)) => {
                            let relative = PathBuf::from(key.strip_prefix(&prefix).unwrap_or(&key));
                            builder = builder
                                .append_file_footer_metadata(&file_metadata, Some(&relative))?;
                        }
                        Err(err) => return Err(err),
                    }
                }
                builder.build()
            }
        }
    }

    pub fn find_metadata_in_sidecar_file(&self) -> Result<RustParquetMetadata, DiscoParquetError> {
        let sidecar = self
            .metadata_sidecar_file
            .as_deref()
            .unwrap_or(DEFAULT_METADATA_FILE_NAME);
        match &self.source {
            DatasetSource::Local(state) => {
                let sidecar_path = PathBuf::from(sidecar);
                // Walk rather than glob. Both the sidecar name and the dataset path used to be
                // spliced unescaped into a glob pattern, so a `[` in either made `glob` return an
                // error that was then `expect`ed on. `Path::ends_with` compares whole path
                // components, which is what the `**/{sidecar}` pattern meant here.
                let found = WalkDir::new(&state.source)
                    .sort_by_file_name()
                    .into_iter()
                    .filter_map(Result::ok)
                    .find(|entry| entry.path().ends_with(&sidecar_path));
                match found {
                    Some(entry) => get_metadata_for_file(entry.path().to_path_buf())
                        .map_err(|_| DiscoParquetError::CouldNotReadMetadata(sidecar_path)),
                    None => Err(DiscoParquetError::CouldNotReadMetadata(sidecar_path)),
                }
            }
            DatasetSource::Remote(state) => {
                let store = Arc::clone(&state.store);
                block_on(async {
                    let path = ObjectStorePath::from(sidecar);
                    let sidecar_path = PathBuf::from(sidecar);
                    let try_fetch = || async {
                        let data = store
                            .get_opts(&path, GetOptions::default())
                            .await?
                            .bytes()
                            .await?;
                        let len = data.len() as u64;
                        let mut meta_reader = parquet::file::metadata::ParquetMetaDataReader::new();
                        meta_reader.try_parse_sized(&data, len)?;
                        meta_reader.finish().map_err(|_| {
                            DiscoParquetError::CouldNotReadMetadata(sidecar_path.clone())
                        })
                    };
                    try_fetch
                        .retry(retry_builder())
                        .when(|e: &DiscoParquetError| match e {
                            DiscoParquetError::ObjectStoreError(store_err) => !matches!(
                                store_err,
                                object_store::Error::NotFound { .. }
                                    | object_store::Error::PermissionDenied { .. }
                            ),
                            // Parse/metadata errors are not transient; don't retry.
                            _ => false,
                        })
                        .await
                })
            }
        }
    }

    pub fn cache_metadata(
        &mut self,
        metadata: ParquetMetadata,
        last_modified_timestamp: Option<SystemTime>,
        computed_with_max_files: Option<usize>,
    ) {
        self.cached_metadata = Some(CachedMetadata {
            metadata,
            last_modified_timestamp,
            computed_with_max_files,
        });
    }

    pub fn get_cached_metadata(&self) -> Option<&CachedMetadata> {
        self.cached_metadata.as_ref()
    }

    pub fn set_exclude_files(
        &mut self,
        exclude_files: Option<Vec<PathBuf>>,
    ) -> Result<(), DiscoParquetError> {
        match &mut self.source {
            DatasetSource::Local(state) => {
                state.exclude_files = exclude_files
                    .map(|paths| {
                        generate_valid_exclusion_paths_in_dataset(paths.as_ref(), &state.source)
                    })
                    .transpose()?;
            }
            DatasetSource::Remote(state) => {
                state.exclude_keys = exclude_files.map(|paths| {
                    paths
                        .into_iter()
                        .map(|p| {
                            // If the caller passed a relative path, prefix it so it matches
                            // the full object-store key used in `fetch_keys`.
                            if p.is_relative() && !state.prefix.is_empty() {
                                format!("{}{}", state.prefix, p.to_string_lossy())
                            } else {
                                p.to_string_lossy().into_owned()
                            }
                        })
                        .collect()
                });
            }
        }
        self.invalidate_caches();
        Ok(())
    }

    pub fn files_without_prefix(&mut self) -> Result<Vec<PathBuf>, DiscoParquetError> {
        match &self.source {
            DatasetSource::Local(state) => {
                let root = state.source.clone();
                Ok(self
                    .traverse()?
                    .into_iter()
                    .map(|path| path.strip_prefix(&root).map(std::path::Path::to_path_buf))
                    .collect::<Result<Vec<PathBuf>, StripPrefixError>>()?)
            }
            DatasetSource::Remote(state) => {
                let prefix = state.prefix.clone();
                Ok(self
                    .traverse()?
                    .into_iter()
                    .map(|path| {
                        let key = path
                            .into_os_string()
                            .into_string()
                            .expect("object-store keys are always valid UTF-8");
                        PathBuf::from(key.strip_prefix(&prefix).unwrap_or(&key))
                    })
                    .collect())
            }
        }
    }

    pub fn set_metadata_sidecar_file(&mut self, sidecar: Option<String>) {
        self.metadata_sidecar_file = sidecar;
        // The file list is filtered by the sidecar name, so it has to go too. Local datasets would
        // not notice via their mtime check (the directory itself has not changed) and remote
        // datasets cache their key listing indefinitely.
        self.invalidate_caches();
    }

    /// Drop both the cached file listing and the cached metadata.
    ///
    /// Called from the setters that change what those caches were computed from.
    fn invalidate_caches(&mut self) {
        self.cached_metadata = None;
        match &mut self.source {
            DatasetSource::Local(state) => state.cached_files = None,
            DatasetSource::Remote(state) => state.cached_files = None,
        }
    }

    pub fn exclude_files(&self) -> Option<Vec<PathBuf>> {
        match &self.source {
            DatasetSource::Local(s) => s
                .exclude_files
                .as_deref()
                .map(<[std::path::PathBuf]>::to_vec),
            DatasetSource::Remote(s) => s
                .exclude_keys
                .as_deref()
                .map(|keys| keys.iter().map(PathBuf::from).collect()),
        }
    }

    /// Return the dataset location as a string.
    /// For local datasets this is the directory path; for remote datasets it is the key prefix.
    pub fn path(&self) -> String {
        match &self.source {
            DatasetSource::Local(s) => s.source.to_string_lossy().into_owned(),
            DatasetSource::Remote(s) => s.prefix.clone(),
        }
    }

    pub fn approx_num_rows(
        &mut self,
        num_footers: Option<usize>,
    ) -> Result<i64, DiscoParquetError> {
        let row_group_infos = self.row_groups_by_file(num_footers)?;
        let rows_per_file: Vec<i64> = row_group_infos
            .iter()
            .map(|file_info| file_info.num_rows_per_row_group.iter().sum::<i64>())
            .collect();
        let extrapolation_factor = self.num_files()? as f64 / rows_per_file.len() as f64;
        Ok((rows_per_file.iter().sum::<i64>() as f64 * extrapolation_factor).round() as i64)
    }

    pub fn gather_parquet_file_info(&mut self) -> Result<Vec<ParquetFileInfo>, DiscoParquetError> {
        self.row_groups_by_file(None)
    }

    pub fn read_row_batches(
        &mut self,
        batch_size: Option<usize>,
        column_names: Option<Vec<String>>,
        schema: Option<Schema>,
        row_selection: Option<RowSelection>,
    ) -> Result<DatasetRecordBatchIterator, DiscoParquetError> {
        self.try_init_row_batch_iterator(batch_size, column_names, schema, row_selection)
    }

    pub fn num_files(&mut self) -> Result<usize, DiscoParquetError> {
        Ok(self.traverse()?.len())
    }

    pub fn files(&mut self) -> Result<Vec<PathBuf>, DiscoParquetError> {
        self.traverse()
    }
}
