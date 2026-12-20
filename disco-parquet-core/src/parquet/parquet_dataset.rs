use arc_swap::ArcSwapOption;
use futures::StreamExt;
use object_store::path::Path as ObjectStorePath;
use object_store::{GetOptions, ObjectStore};
use parquet::file::metadata::ParquetMetaData as RustParquetMetadata;
use std::collections::HashSet;
use std::path::StripPrefixError;
use std::{
    ffi::OsStr,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use walkdir::WalkDir;

use crate::errors::DiscoParquetError;
use crate::parquet::{
    constants::{DEFAULT_METADATA_FILE_NAME, DEFAULT_PARQUET_FILE_EXTENSION},
    metadata_reader::{ParquetMetadata, ParquetMetadataBuilder, UseMetadataFileParam},
    record_data_reader::{DatasetRecordBatchIterator, ReadOptions},
};
use crate::storage::{relative_key, resolve_key, store_from_url};
use crate::utils::fileutils::key_from_path;
use crate::utils::metadata::{
    get_metadata_for_file, get_metadata_for_file_async, get_metadata_for_path_async,
};
use crate::utils::retry::retry_builder;
use crate::utils::runtime::{block_on, init_runtime};
use backon::Retryable;

pub struct LocalDatasetState {
    pub source: PathBuf,
    pub exclude_files: Option<Vec<PathBuf>>,
    cached_files: ArcSwapOption<Vec<PathBuf>>,
}

pub struct RemoteDatasetState {
    pub store: Arc<dyn ObjectStore>,
    /// The dataset's key prefix, e.g. `"datasets/my-dataset/"`. Always ends in `/` if non-empty.
    pub prefix: String,
    /// Full object keys to exclude (exact match), resolved by [`resolve_key`].
    pub exclude_keys: Option<Vec<String>>,
    cached_files: ArcSwapOption<Vec<PathBuf>>,
    /// Number of additional files to open and start fetching ahead of the current file.
    pub prefetch_files: usize,
    /// Number of decoded batches to buffer per open file ahead of the consumer.
    pub read_ahead_batches: usize,
    /// The URL the dataset was opened from, if it was, to show as its source.
    pub url: Option<String>,
}

pub enum DatasetSource {
    Local(LocalDatasetState),
    Remote(RemoteDatasetState),
}

pub struct ParquetDataset {
    pub source: DatasetSource,
    pub max_concurrent_io_ops: usize,
    pub(crate) cached_metadata: ArcSwapOption<ParquetMetadata>,
    /// Optional sidecar metadata file, as given: relative to the dataset (e.g. `"_metadata"`), or
    /// from the root of the filesystem or store if it starts with `/`.
    ///
    /// When `Some`, `get_metadata` reads from this location instead of scanning all footers.
    pub metadata_sidecar_file: Option<String>,
}

/// Abstracts file/key enumeration over local and remote dataset sources.
///
/// `list_files` returns the full sorted set of parquet paths for the source, excluding the sidecar
/// metadata file (if any) and any user-specified exclusions. For local sources these are absolute
/// `PathBuf`s; for remote sources they are object keys stored as `PathBuf`s.
///
/// The listing is cached on first call and then never revalidated against the underlying storage,
/// which is what other Parquet libraries do and what keeps this off the hot path: the previous
/// design paid a `stat` on every single call. A dataset that gains files after it was first listed
/// therefore needs a new `ParquetDataset`, or an explicit setter call to drop the cache.
pub trait DatasetSourceTraversal {
    fn list_files(
        &self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Arc<Vec<PathBuf>>, DiscoParquetError>;
}

/// Return the cached listing, or compute, store and return it.
///
/// Two threads racing here both compute the same listing and one store wins, which is deliberate:
/// `ArcSwapOption` keeps reads uncontended, and duplicating an occasional scan is cheaper than
/// serialising every reader behind a lock.
fn load_or_populate<T, E>(
    cache: &ArcSwapOption<T>,
    compute: impl FnOnce() -> Result<T, E>,
) -> Result<Arc<T>, E> {
    if let Some(cached) = cache.load_full() {
        return Ok(cached);
    }
    let value = Arc::new(compute()?);
    cache.store(Some(Arc::clone(&value)));
    Ok(value)
}

impl LocalDatasetState {
    fn scan(&self, metadata_sidecar_file: Option<&str>) -> Vec<PathBuf> {
        // Borrowed rather than cloned, and keyed on `&Path` so the membership test below does not
        // have to allocate a `PathBuf` per directory entry.
        let to_exclude: HashSet<&Path> = self
            .exclude_files
            .iter()
            .flatten()
            .map(PathBuf::as_path)
            .collect();
        // Compared component-wise via `Path::ends_with`, the same way the sidecar is located in
        // `find_metadata_in_sidecar_file`. A substring match over the whole path string would also
        // exclude e.g. `data_metadata.parquet` for a sidecar named `_metadata.parquet`.
        let sidecar_path =
            PathBuf::from(metadata_sidecar_file.unwrap_or(DEFAULT_METADATA_FILE_NAME));
        let mut dir_entries: Vec<PathBuf> = WalkDir::new(&self.source)
            .into_iter()
            .filter_map(Result::ok)
            .filter(|e| e.path().extension() == Some(OsStr::new(DEFAULT_PARQUET_FILE_EXTENSION)))
            .filter(|e| !e.path().ends_with(&sidecar_path))
            .filter(|e| {
                let ft = e.file_type();
                ft.is_file() || ft.is_symlink()
            })
            .filter(|e| !to_exclude.contains(e.path()))
            .map(|e| e.path().to_path_buf())
            .collect();
        alphanumeric_sort::sort_path_slice(dir_entries.as_mut_slice());
        dir_entries
    }
}

impl DatasetSourceTraversal for LocalDatasetState {
    fn list_files(
        &self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Arc<Vec<PathBuf>>, DiscoParquetError> {
        load_or_populate::<_, DiscoParquetError>(&self.cached_files, || {
            Ok(self.scan(metadata_sidecar_file))
        })
    }
}

impl DatasetSourceTraversal for RemoteDatasetState {
    fn list_files(
        &self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Arc<Vec<PathBuf>>, DiscoParquetError> {
        load_or_populate(&self.cached_files, || {
            let keys = block_on(self.fetch_keys(metadata_sidecar_file))?;
            Ok(keys.into_iter().map(PathBuf::from).collect())
        })
    }
}

impl DatasetSourceTraversal for DatasetSource {
    fn list_files(
        &self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Arc<Vec<PathBuf>>, DiscoParquetError> {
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
    ) -> Result<Self, DiscoParquetError> {
        if !fs_err::metadata(&source)
            .map_err(DiscoParquetError::from)?
            .is_dir()
        {
            return Err(DiscoParquetError::InvalidParquetDatasetSource(source));
        }
        let metadata_sidecar_file = metadata_sidecar_file.file_name();
        Self::validate_max_concurrent_io_ops(max_concurrent_io_ops)?;
        let exclude_files = exclude_files
            .map(|paths| generate_valid_exclusion_paths_in_dataset(paths.as_ref(), &source))
            .transpose()?;
        Ok(Self {
            source: DatasetSource::Local(LocalDatasetState {
                source,
                exclude_files,
                cached_files: ArcSwapOption::empty(),
            }),
            max_concurrent_io_ops,
            cached_metadata: ArcSwapOption::empty(),
            metadata_sidecar_file,
        })
    }

    /// Reject a concurrency limit of zero.
    ///
    /// The limit becomes a `Semaphore`, and one with zero permits never hands one out, so every
    /// footer read would wait forever. Caught at construction rather than as a hang.
    fn validate_max_concurrent_io_ops(
        max_concurrent_io_ops: usize,
    ) -> Result<(), DiscoParquetError> {
        if max_concurrent_io_ops == 0 {
            return Err(DiscoParquetError::InvalidParameters(String::from(
                "'max_concurrent_io_ops' must be at least 1",
            )));
        }
        Ok(())
    }

    pub fn from_remote(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        max_concurrent_io_ops: usize,
        exclude_files: Option<Vec<String>>,
        metadata_sidecar_file: Option<String>,
        prefetch_files: usize,
        read_ahead_batches: usize,
    ) -> Result<Self, DiscoParquetError> {
        Self::validate_max_concurrent_io_ops(max_concurrent_io_ops)?;
        // A few extra threads beyond the minimum help when async tasks contend on
        // CPU-bound decoding, but tasks are async so there is no 1:1 mapping to
        // prefetch_files. Has no effect if the runtime is already initialized.
        init_runtime(2 + prefetch_files.min(2));

        let prefix = if !prefix.is_empty() && !prefix.ends_with('/') {
            format!("{prefix}/")
        } else {
            prefix
        };
        let exclude_keys = exclude_files.map(|names| {
            names
                .iter()
                .map(|name| resolve_key(&prefix, name))
                .collect()
        });
        Ok(Self {
            source: DatasetSource::Remote(RemoteDatasetState {
                store,
                prefix,
                exclude_keys,
                cached_files: ArcSwapOption::empty(),
                prefetch_files,
                read_ahead_batches,
                url: None,
            }),
            max_concurrent_io_ops,
            cached_metadata: ArcSwapOption::empty(),
            metadata_sidecar_file,
        })
    }

    /// Open a Parquet dataset at a URL: `s3://`, `gs://`, `az://`, `file://` or `memory://`, with
    /// the dataset's prefix as the URL's path. `storage_options` configure the store, as in
    /// [`store_from_url`]; the remaining arguments are those of [`Self::from_remote`].
    /// `exclude_files` and `metadata_sidecar_file` name files relative to the URL, or from the
    /// root of the store if they start with `/`.
    ///
    /// `http(s)://` is rejected: plain HTTP has no way to list the files of a dataset.
    pub fn from_url<I, K, V>(
        url: &str,
        storage_options: I,
        max_concurrent_io_ops: usize,
        exclude_files: Option<Vec<String>>,
        metadata_sidecar_file: Option<String>,
        prefetch_files: usize,
        read_ahead_batches: usize,
    ) -> Result<Self, DiscoParquetError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let (store, prefix) = store_from_url(url, storage_options)?;
        // `store_from_url` has validated the URL, so it parses.
        if url::Url::parse(url).is_ok_and(|parsed| matches!(parsed.scheme(), "http" | "https")) {
            return Err(DiscoParquetError::InvalidParameters(format!(
                "Cannot list a dataset over plain HTTP(S) (`{url}`): open its files one by one \
                 instead"
            )));
        }
        let mut dataset = Self::from_remote(
            store,
            prefix.to_string(),
            max_concurrent_io_ops,
            exclude_files,
            metadata_sidecar_file,
            prefetch_files,
            read_ahead_batches,
        )?;
        if let DatasetSource::Remote(state) = &mut dataset.source {
            state.url = Some(url.to_owned());
        }
        Ok(dataset)
    }

    /// Where the metadata sidecar is: the name as given for a local dataset, the full key for a
    /// remote one.
    fn sidecar_location(&self) -> Option<String> {
        let name = self.metadata_sidecar_file.as_deref()?;
        Some(match &self.source {
            DatasetSource::Local(_) => name.to_owned(),
            DatasetSource::Remote(state) => resolve_key(&state.prefix, name),
        })
    }

    pub fn traverse(&self) -> Result<Arc<Vec<PathBuf>>, DiscoParquetError> {
        self.source.list_files(self.sidecar_location().as_deref())
    }

    pub async fn gather_metadata_from_file_footers(
        &self,
    ) -> Result<ParquetMetadata, DiscoParquetError> {
        match &self.source {
            DatasetSource::Local(state) => {
                let source = state.source.clone();
                let semaphore = Arc::new(Semaphore::new(self.max_concurrent_io_ops));
                let all_files = self.traverse()?;
                // A `JoinSet` rather than `FuturesUnordered<JoinHandle>`: dropping it on an early
                // return aborts the outstanding fetches, whereas dropping join handles merely
                // detaches them, leaving them to finish IO nobody is waiting for.
                let mut tasks = JoinSet::new();
                for file in all_files.iter() {
                    tasks.spawn(get_metadata_for_file_async(
                        file.clone(),
                        Arc::clone(&semaphore),
                    ));
                }
                let mut builder = ParquetMetadataBuilder::new(source.clone());
                while let Some(result) = tasks.join_next().await {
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
                // Go through the cache rather than calling `fetch_keys` directly: this used to
                // re-list the entire bucket prefix on every single `get_metadata` call.
                let all_keys = self.traverse()?;
                let mut tasks = JoinSet::new();
                for path in all_keys.iter() {
                    let store = Arc::clone(&store);
                    let key = key_from_path(path)?.to_owned();
                    let semaphore = Arc::clone(&semaphore);
                    tasks.spawn(async move {
                        let meta =
                            get_metadata_for_path_async(store, &key, Some(semaphore)).await?;
                        Ok::<_, DiscoParquetError>((key, meta))
                    });
                }
                // Use the prefix as a pseudo-source path for the builder
                let source_path = PathBuf::from(&prefix);
                let mut builder = ParquetMetadataBuilder::new(source_path);
                while let Some(result) = tasks.join_next().await {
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
            .sidecar_location()
            .unwrap_or_else(|| DEFAULT_METADATA_FILE_NAME.to_owned());
        let sidecar = sidecar.as_str();
        match &self.source {
            DatasetSource::Local(state) => {
                let sidecar_path = PathBuf::from(sidecar);
                // Relative to the dataset, or absolute: joining an absolute path replaces the
                // directory, as a leading `/` takes a remote name from the root of the store.
                let direct = state.source.join(&sidecar_path);
                // A relative name is otherwise looked for further down. Walk rather than glob:
                // both the sidecar name and the dataset path used to be spliced unescaped into a
                // glob pattern, so a `[` in either made `glob` return an error that was then
                // `expect`ed on. `Path::ends_with` compares whole path components, which is what
                // the `**/{sidecar}` pattern meant here.
                let found = if direct.is_file() {
                    Some(direct)
                } else if sidecar_path.is_relative() {
                    WalkDir::new(&state.source)
                        .sort_by_file_name()
                        .into_iter()
                        .filter_map(Result::ok)
                        .find(|entry| entry.path().ends_with(&sidecar_path))
                        .map(walkdir::DirEntry::into_path)
                } else {
                    None
                };
                match found {
                    Some(path) => get_metadata_for_file(path)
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
                        .map(|p| resolve_key(&state.prefix, &p.to_string_lossy()))
                        .collect()
                });
            }
        }
        self.invalidate_caches();
        Ok(())
    }

    pub fn files_without_prefix(&self) -> Result<Vec<PathBuf>, DiscoParquetError> {
        match &self.source {
            DatasetSource::Local(state) => {
                let root = state.source.clone();
                Ok(self
                    .traverse()?
                    .iter()
                    .map(|path| path.strip_prefix(&root).map(std::path::Path::to_path_buf))
                    .collect::<Result<Vec<PathBuf>, StripPrefixError>>()?)
            }
            DatasetSource::Remote(state) => {
                let prefix = state.prefix.clone();
                self.traverse()?
                    .iter()
                    .map(|path| {
                        let key = key_from_path(path)?;
                        Ok(PathBuf::from(key.strip_prefix(&prefix).unwrap_or(key)))
                    })
                    .collect()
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
    /// Takes `&self` because both caches are interior-mutable; the setters that call it need
    /// `&mut self` only for the configuration fields they actually change.
    fn invalidate_caches(&self) {
        self.cached_metadata.store(None);
        match &self.source {
            DatasetSource::Local(state) => state.cached_files.store(None),
            DatasetSource::Remote(state) => state.cached_files.store(None),
        }
    }

    /// The excluded files, named as `files` names them: relative to the dataset with `/`
    /// separators, or from the root (starting with `/`) if outside of it.
    pub fn exclude_files(&self) -> Option<Vec<String>> {
        match &self.source {
            DatasetSource::Local(s) => s.exclude_files.as_deref().map(|paths| {
                paths
                    .iter()
                    .map(|path| match path.strip_prefix(&s.source) {
                        Ok(relative) => slash_separated(relative),
                        Err(_) => path.to_string_lossy().into_owned(),
                    })
                    .collect()
            }),
            DatasetSource::Remote(s) => s.exclude_keys.as_deref().map(|keys| {
                keys.iter()
                    .map(|key| relative_key(&s.prefix, key))
                    .collect()
            }),
        }
    }

    /// Return the dataset location as a string: the directory path of a local dataset, the URL
    /// of a remote one (or its key prefix, if it was not opened from a URL).
    pub fn path(&self) -> String {
        match &self.source {
            DatasetSource::Local(s) => s.source.to_string_lossy().into_owned(),
            DatasetSource::Remote(s) => s.url.clone().unwrap_or_else(|| s.prefix.clone()),
        }
    }

    pub fn read_row_batches(
        &self,
        options: ReadOptions,
    ) -> Result<DatasetRecordBatchIterator, DiscoParquetError> {
        self.try_init_row_batch_iterator(options)
    }

    pub fn num_files(&self) -> Result<usize, DiscoParquetError> {
        Ok(self.traverse()?.len())
    }

    pub fn files(&self) -> Result<Arc<Vec<PathBuf>>, DiscoParquetError> {
        self.traverse()
    }

    /// The dataset's files relative to its source, with `/` separators on every platform, as
    /// `exclude_files` takes them.
    pub fn relative_files(&self) -> Result<Vec<String>, DiscoParquetError> {
        Ok(self
            .files_without_prefix()?
            .iter()
            .map(|path| slash_separated(path))
            .collect())
    }
}

/// A relative path with `/` separators on every platform, as files are named in object stores.
fn slash_separated(path: &Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}
