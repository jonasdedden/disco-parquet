use crate::errors::DiscoParquetError;
use crate::parquet::parquet_dataset::ParquetDataset;
use crate::parquet::parquet_file::{FileSource, ParquetFile};
use crate::utils::metadata::derive_file_path_from_rowgroup_meta;
use crate::utils::runtime::block_on;
use arrow::datatypes::SchemaRef;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A view into an immutable footer. `take_row_groups()` would clone all the column chunks,
/// even for an owned footer: arrow-rs stores its row groups in an `Arc<[RowGroupMetaData]>`.
#[derive(Clone)]
pub struct RowGroupMetadata {
    pub file_name: Arc<Path>,
    footer: Arc<ParquetMetaData>,
    index: usize,
}

impl RowGroupMetadata {
    pub fn row_group(&self) -> &RowGroupMetaData {
        self.footer.row_group(self.index)
    }
}

pub struct ParquetMetadata {
    pub version: i32,
    pub created_by: Option<String>,
    pub num_rows: i64,
    pub row_groups: Vec<RowGroupMetadata>,
    pub schema: SchemaRef,
}

impl ParquetMetadata {
    /// Schema, version and creator come from the first file, even when it has no rows.
    fn new(footer: &ParquetMetaData, schema: SchemaRef) -> Self {
        let file = footer.file_metadata();
        Self {
            version: file.version(),
            created_by: file.created_by().map(ToOwned::to_owned),
            num_rows: file.num_rows(),
            row_groups: Vec::new(),
            schema,
        }
    }

    /// Compression is sampled from the first nonempty file's first physical row group.
    /// For a sidecar this is its first group before sorting by path.
    pub fn first_row_group(&self) -> Option<&RowGroupMetaData> {
        self.row_groups.first()?.footer.row_groups().first()
    }

    fn append_groups(&mut self, footer: ParquetMetaData, name: PathBuf) {
        let footer = Arc::new(footer);
        let file_name: Arc<Path> = name.into();
        self.row_groups
            .extend((0..footer.num_row_groups()).map(|index| RowGroupMetadata {
                file_name: Arc::clone(&file_name),
                footer: Arc::clone(&footer),
                index,
            }));
    }

    /// A sidecar names each row group's file in its column chunks.
    fn from_sidecar(footer: ParquetMetaData) -> Result<Self, DiscoParquetError> {
        let footer = Arc::new(footer);
        let mut metadata = Self::new(&footer, footer_schema(&footer)?);
        metadata.row_groups.reserve(footer.num_row_groups());
        for (index, group) in footer.row_groups().iter().enumerate() {
            metadata.row_groups.push(RowGroupMetadata {
                file_name: derive_file_path_from_rowgroup_meta(group)?.into(),
                footer: Arc::clone(&footer),
                index,
            });
        }
        metadata
            .row_groups
            .sort_by(|a, b| alphanumeric_sort::compare_path(&a.file_name, &b.file_name));
        Ok(metadata)
    }
}

fn footer_schema(footer: &ParquetMetaData) -> Result<SchemaRef, DiscoParquetError> {
    let file = footer.file_metadata();
    Ok(Arc::new(parquet_to_arrow_schema(
        file.schema_descr(),
        file.key_value_metadata(),
    )?))
}

/// Footers arrive out of order. Keep the listing position so we can restore file order
/// without comparing paths or sorting every row group.
#[derive(Default)]
pub(crate) struct ParquetMetadataBuilder {
    files: Vec<(usize, PathBuf, ParquetMetaData)>,
    schemas: HashSet<SchemaRef>,
    first_schema: Option<SchemaRef>,
}

impl ParquetMetadataBuilder {
    pub(crate) fn append(
        &mut self,
        index: usize,
        path: PathBuf,
        footer: ParquetMetaData,
    ) -> Result<(), DiscoParquetError> {
        let schema = footer_schema(&footer)?;
        if index == 0 {
            self.first_schema = Some(Arc::clone(&schema));
        }
        self.schemas.insert(schema);
        self.files.push((index, path, footer));
        Ok(())
    }

    pub(crate) fn build(mut self) -> Result<ParquetMetadata, DiscoParquetError> {
        let schema = self.first_schema.ok_or_else(|| {
            DiscoParquetError::InvalidMetadata(
                "No Parquet footer metadata was collected, so schema and version are unknown"
                    .to_owned(),
            )
        })?;
        if self.schemas.len() > 1 {
            log::warn!(
                "Encountered {} additional non-uniform schema(s) in dataset",
                self.schemas.len() - 1
            );
        }
        self.files.sort_unstable_by_key(|(index, ..)| *index);
        let mut metadata = ParquetMetadata::new(&self.files[0].2, schema);
        metadata.num_rows = self
            .files
            .iter()
            .map(|(_, _, f)| f.file_metadata().num_rows())
            .sum();
        metadata
            .row_groups
            .reserve(self.files.iter().map(|(_, _, f)| f.num_row_groups()).sum());
        for (_, path, footer) in self.files {
            metadata.append_groups(footer, path);
        }
        Ok(metadata)
    }
}

pub enum UseMetadataFileParam {
    PathLike(String),
    Bool(bool),
}

impl UseMetadataFileParam {
    /// The sidecar's file name: the one given, the default one for `true`, none for `false`.
    pub fn file_name(self) -> Option<String> {
        match self {
            Self::PathLike(name) => Some(name),
            Self::Bool(true) => {
                Some(crate::parquet::constants::DEFAULT_METADATA_FILE_NAME.to_owned())
            }
            Self::Bool(false) => None,
        }
    }
}

impl ParquetDataset {
    /// Metadata for the dataset: from the sidecar file if one is set, otherwise aggregated from
    /// every file footer.
    pub fn get_metadata(&self) -> Result<Arc<ParquetMetadata>, DiscoParquetError> {
        if let Some(cached) = self.cached_metadata.load_full() {
            return Ok(cached);
        }
        let metadata = Arc::new(if self.metadata_sidecar_file.is_some() {
            ParquetMetadata::from_sidecar(self.find_metadata_in_sidecar_file()?)?
        } else {
            block_on(self.gather_metadata_from_file_footers())?
        });
        self.cached_metadata.store(Some(Arc::clone(&metadata)));
        Ok(metadata)
    }
}

impl ParquetFile {
    /// Use the already parsed schema and row groups, without retaining any cached page indexes.
    pub fn metadata(&self) -> Result<ParquetMetadata, DiscoParquetError> {
        let path = match &self.source {
            FileSource::Local(path) => path.clone(),
            FileSource::Reader { name, .. } => PathBuf::from(name),
            FileSource::Remote { path, .. } => PathBuf::from(path),
        };
        let reader = &self.file_footer()?.metadata;
        let footer = reader
            .metadata()
            .as_ref()
            .clone()
            .into_builder()
            .set_page_index(None)
            .build();
        let mut metadata = ParquetMetadata::new(&footer, Arc::clone(reader.schema()));
        metadata.append_groups(footer, path);
        Ok(metadata)
    }
}
