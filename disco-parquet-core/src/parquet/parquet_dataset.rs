use crate::errors::DiscoParquetError;
use crate::parquet::constants::{
    DEFAULT_LOCAL_PREFETCH_FILES, DEFAULT_MAX_CONCURRENT_IO_OPS, DEFAULT_METADATA_FILE_NAME,
    DEFAULT_PARQUET_FILE_EXTENSION, DEFAULT_PREFETCH_FILES,
};
use crate::parquet::metadata_reader::{ParquetMetadata, ParquetMetadataBuilder};
use crate::parquet::parquet_file::{FileSource, ParquetFile, ReadLimits};
use crate::storage::{RemoteFile, relative_key, resolve_key, store_from_url};
use crate::utils::fileutils::key_from_path;
use crate::utils::metadata::{
    get_metadata_for_file, get_metadata_for_path_async, read_local_metadata,
};
use crate::utils::retry::retry;
use crate::utils::runtime::{block_on, num_runtime_workers};
use arc_swap::ArcSwapOption;
use futures::{StreamExt, stream};
use object_store::path::Path as ObjectStorePath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::file::metadata::{ParquetMetaData as RustParquetMetadata, ParquetMetaDataReader};
use std::collections::HashSet;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio_util::task::AbortOnDropHandle;
use walkdir::WalkDir;

pub struct LocalDatasetState {
    pub source: PathBuf,
    pub exclude_files: Option<Vec<PathBuf>>,
}

pub struct RemoteDatasetState {
    pub store: Arc<dyn ObjectStore>,
    /// The dataset's key prefix, e.g. `"datasets/my-dataset/"`. Always ends in `/` if non-empty.
    pub prefix: String,
    /// Full object keys to exclude (exact match), resolved by [`resolve_key`].
    pub exclude_keys: Option<Vec<String>>,
    /// The URL the dataset was opened from, if it was, to show as its source.
    pub url: Option<String>,
}

pub enum DatasetSource {
    Local(LocalDatasetState),
    Remote(RemoteDatasetState),
}

impl DatasetSource {
    /// The store of a remote dataset.
    pub(crate) const fn store(&self) -> Option<&Arc<dyn ObjectStore>> {
        match self {
            Self::Local(_) => None,
            Self::Remote(state) => Some(&state.store),
        }
    }
}

pub struct ParquetDataset {
    pub source: DatasetSource,
    pub limits: ReadLimits,
    /// Number of additional files iteration opens and starts reading and decoding ahead of the
    /// current file.
    pub prefetch_files: usize,
    /// The files, listed once and then never revalidated against the storage, which is what other
    /// Parquet libraries do and what keeps this off the hot path. A dataset that gains files after
    /// it was first listed needs a new `ParquetDataset`, or a setter call to drop the cache.
    cached_files: ArcSwapOption<Vec<PathBuf>>,
    pub(crate) cached_metadata: ArcSwapOption<ParquetMetadata>,
    /// Optional sidecar metadata file, as given: relative to the dataset (e.g. `"_metadata"`), or
    /// from the root of the filesystem or store if it starts with `/`.
    ///
    /// When `Some`, `get_metadata` reads from this location instead of scanning all footers.
    pub metadata_sidecar_file: Option<String>,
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

impl RemoteDatasetState {
    async fn fetch_keys(
        &self,
        metadata_sidecar_file: Option<&str>,
    ) -> Result<Vec<String>, DiscoParquetError> {
        // Parsed, not converted, which would percent-encode the characters of the prefix again.
        let prefix_path =
            ObjectStorePath::parse(&self.prefix).map_err(object_store::Error::from)?;
        let exclude_set: HashSet<&str> = self
            .exclude_keys
            .iter()
            .flatten()
            .map(String::as_str)
            .collect();

        let parquet_suffix = format!(".{DEFAULT_PARQUET_FILE_EXTENSION}");
        let mut stream = self.store.list(Some(&prefix_path));
        let mut keys: Vec<String> = Vec::new();
        while let Some(entry) = stream.next().await {
            let key = entry?.location.to_string();
            if key.ends_with(&parquet_suffix)
                && !exclude_set.contains(key.as_str())
                && metadata_sidecar_file != Some(key.as_str())
            {
                keys.push(key);
            }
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

impl ParquetFile {
    /// The file a dataset lists as `path`, a key if it has a `store`.
    pub(crate) fn listed(
        store: Option<&Arc<dyn ObjectStore>>,
        path: &Path,
        limits: ReadLimits,
    ) -> Result<Self, DiscoParquetError> {
        let source = match store {
            None => FileSource::Local(path.to_path_buf()),
            Some(store) => FileSource::Remote(RemoteFile {
                store: Arc::clone(store),
                path: key_from_path(path)?,
            }),
        };
        let mut file = Self::from_source(source);
        file.limits = limits;
        Ok(file)
    }
}

impl ParquetDataset {
    fn from_source(
        source: DatasetSource,
        prefetch_files: usize,
        metadata_sidecar_file: Option<String>,
    ) -> Self {
        Self {
            source,
            limits: ReadLimits::default(),
            prefetch_files,
            cached_files: ArcSwapOption::empty(),
            cached_metadata: ArcSwapOption::empty(),
            metadata_sidecar_file,
        }
    }

    pub fn new(
        source: PathBuf,
        exclude_files: Option<Vec<PathBuf>>,
        metadata_sidecar_file: Option<String>,
    ) -> Result<Self, DiscoParquetError> {
        if !fs_err::metadata(&source)?.is_dir() {
            return Err(DiscoParquetError::InvalidParquetDatasetSource(source));
        }
        let exclude_files = exclude_files
            .map(|paths| generate_valid_exclusion_paths_in_dataset(&paths, &source))
            .transpose()?;
        let source = DatasetSource::Local(LocalDatasetState {
            source,
            exclude_files,
        });
        Ok(Self::from_source(
            source,
            DEFAULT_LOCAL_PREFETCH_FILES,
            metadata_sidecar_file,
        ))
    }

    pub fn from_remote(
        store: Arc<dyn ObjectStore>,
        mut prefix: String,
        exclude_files: Option<Vec<String>>,
        metadata_sidecar_file: Option<String>,
    ) -> Self {
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        let exclude_keys = exclude_files.map(|names| {
            names
                .iter()
                .map(|name| resolve_key(&prefix, name))
                .collect()
        });
        let source = DatasetSource::Remote(RemoteDatasetState {
            store,
            prefix,
            exclude_keys,
            url: None,
        });
        Self::from_source(source, DEFAULT_PREFETCH_FILES, metadata_sidecar_file)
    }

    /// How many files or row groups are read at once, at most.
    pub fn max_concurrent_io_ops(&self) -> usize {
        self.limits
            .max_concurrent_io_ops
            .unwrap_or(DEFAULT_MAX_CONCURRENT_IO_OPS)
            .max(1)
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
        exclude_files: Option<Vec<String>>,
        metadata_sidecar_file: Option<String>,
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
            exclude_files,
            metadata_sidecar_file,
        );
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

    /// Every Parquet file of the dataset, sorted, except the sidecar and the excluded ones:
    /// absolute paths of a local dataset, object keys of a remote one.
    ///
    /// Two threads racing here both list the files and one result wins: duplicating an occasional
    /// scan is cheaper than serialising every reader behind a lock.
    pub fn files(&self) -> Result<Arc<Vec<PathBuf>>, DiscoParquetError> {
        if let Some(cached) = self.cached_files.load_full() {
            return Ok(cached);
        }
        let sidecar = self.sidecar_location();
        let files = Arc::new(match &self.source {
            DatasetSource::Local(state) => state.scan(sidecar.as_deref()),
            DatasetSource::Remote(state) => {
                let keys = block_on(state.fetch_keys(sidecar.as_deref()))?;
                keys.into_iter().map(PathBuf::from).collect()
            }
        });
        self.cached_files.store(Some(Arc::clone(&files)));
        Ok(files)
    }

    pub async fn gather_metadata_from_file_footers(
        &self,
    ) -> Result<ParquetMetadata, DiscoParquetError> {
        let paths = self.files()?;
        let limit = self.max_concurrent_io_ops();
        let limit = match &self.source {
            // Each local read occupies a blocking thread. Avoid building a hundred thread-local
            // allocator caches for the default window, even on a machine with many CPUs.
            DatasetSource::Local(_) => limit.min(num_runtime_workers()).min(8),
            DatasetSource::Remote(_) => limit,
        };
        // The builder is order-independent. Bound the outstanding futures themselves, not
        // just the IO inside them, and drop the window immediately on error.
        let mut reads = stream::iter(paths.iter().enumerate())
            .map(|(index, path)| async move {
                let (relative, metadata) = match &self.source {
                    DatasetSource::Local(state) => (
                        path.strip_prefix(&state.source)?.to_path_buf(),
                        read_local_metadata(path).await?,
                    ),
                    DatasetSource::Remote(state) => {
                        let relative = path.strip_prefix(&state.prefix).unwrap_or(path);
                        // A task each, so that footers are parsed in parallel.
                        let read = get_metadata_for_path_async(
                            Arc::clone(&state.store),
                            key_from_path(path)?,
                        );
                        let metadata = AbortOnDropHandle::new(tokio::spawn(read)).await??;
                        (relative.to_path_buf(), metadata)
                    }
                };
                Ok::<_, DiscoParquetError>((index, relative, metadata))
            })
            .buffer_unordered(limit);
        let mut builder = ParquetMetadataBuilder::default();
        while let Some(read) = reads.next().await {
            let (index, relative, metadata) = read?;
            builder.append(index, relative, metadata)?;
        }
        builder.build()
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
            // The whole file is a footer.
            DatasetSource::Remote(state) => block_on(retry(|| async {
                let path = ObjectStorePath::parse(sidecar).map_err(object_store::Error::from)?;
                let data = state.store.get(&path).await?.bytes().await?;
                Ok(ParquetMetaDataReader::new().parse_and_finish(&data)?)
            })),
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

    pub fn set_metadata_sidecar_file(&mut self, sidecar: Option<String>) {
        self.metadata_sidecar_file = sidecar;
        // The file list is filtered by the sidecar name, so it has to go too.
        self.invalidate_caches();
    }

    /// Drop both the cached file listing and the cached metadata.
    ///
    /// Takes `&self` because both caches are interior-mutable; the setters that call it need
    /// `&mut self` only for the configuration fields they actually change.
    fn invalidate_caches(&self) {
        self.cached_metadata.store(None);
        self.cached_files.store(None);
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

    pub fn num_files(&self) -> Result<usize, DiscoParquetError> {
        Ok(self.files()?.len())
    }

    /// The dataset's files relative to its source, with `/` separators on every platform, as
    /// `exclude_files` takes them.
    pub fn relative_files(&self) -> Result<Vec<String>, DiscoParquetError> {
        let root = match &self.source {
            DatasetSource::Local(state) => state.source.as_path(),
            DatasetSource::Remote(state) => Path::new(&state.prefix),
        };
        let files = self.files()?;
        let relative = files.iter().map(|path| path.strip_prefix(root));
        relative.map(|path| Ok(slash_separated(path?))).collect()
    }
}

/// A relative path with `/` separators on every platform, as files are named in object stores.
fn slash_separated(path: &Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}
