use arrow::datatypes::Schema;
use log::warn;
use parquet::arrow::parquet_to_arrow_schema;
use parquet::basic::Compression;
use parquet::file::metadata::{
    ParquetMetaData as UpstreamParquetMetadata, RowGroupMetaData as UpstreamRowGroupMetaData,
};
use parquet::schema::types::ColumnPath;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;
use std::{collections::HashMap, path::PathBuf};

use crate::{
    errors::DiscoParquetError,
    parquet::{
        parquet_dataset::{DatasetSource, ParquetDataset},
        parquet_file::FileSource,
        parquet_file::ParquetFile,
    },
    utils::metadata::{
        derive_file_path_from_rowgroup_meta, get_metadata_for_file, get_metadata_for_path_async,
        get_metadata_for_reader,
    },
    utils::runtime::block_on,
};

#[derive(Clone)]
pub struct ColumnCompressionMap(pub HashMap<ColumnPath, Compression>);

/// A value together with the file it was read from, keeping whichever file sorts first.
///
/// Footers are fetched concurrently and complete in arbitrary order, so "whichever we saw first"
/// is not a reproducible choice. Keeping the alphanumerically smallest path instead makes the
/// winner a function of the dataset contents alone. Since file listings are already sorted
/// alphanumerically, the winner is the dataset's first file.
///
/// A `None` path means sidecar metadata, which describes the whole dataset and so outranks any
/// individual file.
struct FirstByPath<T> {
    path: Option<PathBuf>,
    value: T,
}

impl<T> FirstByPath<T> {
    /// Offer a candidate for `slot`, replacing the incumbent only if the candidate's file sorts
    /// first. `value` is only invoked when the candidate wins, so losers cost nothing to build.
    fn offer(slot: &mut Option<Self>, path: Option<&PathBuf>, value: impl FnOnce() -> T) {
        let wins = match slot.as_ref() {
            None => true,
            Some(incumbent) => match (path, &incumbent.path) {
                (None, Some(_)) => true,
                (Some(_), None) | (None, None) => false,
                (Some(candidate), Some(incumbent)) => {
                    alphanumeric_sort::compare_path(candidate, incumbent) == Ordering::Less
                }
            },
        };
        if wins {
            *slot = Some(Self {
                path: path.cloned(),
                value: value(),
            });
        }
    }
}

/// The footer fields that describe one file rather than the dataset, and so cannot be aggregated.
struct FileMetadataFields {
    version: i32,
    created_by: Option<String>,
    schema: Schema,
}

/// Per-column compression, read from the first row group. Every row group in a file is written
/// with the same properties, so the first is representative. `None` when the file has no row
/// groups, in which case the file tells us nothing about compression and is skipped.
fn column_compression_of_first_row_group(
    row_group_metadata: &[UpstreamRowGroupMetaData],
) -> Option<ColumnCompressionMap> {
    let first_row_group = row_group_metadata.first()?;
    Some(ColumnCompressionMap(
        first_row_group
            .columns()
            .iter()
            .map(|col| (col.column_descr().path().clone(), col.compression()))
            .collect(),
    ))
}

#[derive(Clone)]
pub struct RowGroupMetadata {
    pub file_name: PathBuf,
    pub num_rows: i64,
    pub total_byte_size: i64,
    pub file_offset: Option<i64>,
    pub ordinal: Option<i32>,
    /// The row group's footer entry, with one [`ColumnChunkMetaData`] per leaf column. Shared, so
    /// that cloning this struct (as every Python accessor does) never copies per-chunk data.
    ///
    /// [`ColumnChunkMetaData`]: parquet::file::metadata::ColumnChunkMetaData
    pub row_group: Arc<UpstreamRowGroupMetaData>,
}

#[derive(Default)]
pub struct ParquetMetadataBuilder {
    row_groups: Option<Vec<RowGroupMetadata>>,
    num_rows: i64,
    num_row_groups: usize,
    source: PathBuf,
    /// Authoritative version/created_by/schema; see [`FirstByPath`].
    file_metadata: Option<FirstByPath<FileMetadataFields>>,
    /// Authoritative per-column compression; tracked separately from [`Self::file_metadata`]
    /// because files without row groups carry no compression information and must not win.
    column_compression: Option<FirstByPath<ColumnCompressionMap>>,
    /// Every distinct schema seen, the primary one included. [`Self::build`] splits this into
    /// `schema` plus `additional_schemas`.
    seen_schemas: HashSet<Schema>,
}

impl ParquetMetadataBuilder {
    pub fn new(source: PathBuf) -> Self {
        Self {
            source,
            ..Default::default()
        }
    }

    pub fn append_sidecar_metadata(
        mut self,
        sidecar_meta: &UpstreamParquetMetadata,
    ) -> Result<Self, DiscoParquetError> {
        self = self.append_file_footer_metadata(sidecar_meta, None)?;
        Ok(self)
    }

    pub fn append_file_footer_metadata(
        mut self,
        single_file_meta: &UpstreamParquetMetadata,
        file_path: Option<&PathBuf>,
    ) -> Result<Self, DiscoParquetError> {
        let file_metadata = single_file_meta.file_metadata();
        let row_group_metadata = single_file_meta.row_groups();

        // Additive fields, independent of the order footers arrive in.
        self.num_rows += file_metadata.num_rows();
        self.num_row_groups += row_group_metadata.len();

        let schema = parquet_to_arrow_schema(
            file_metadata.schema_descr(),
            file_metadata.key_value_metadata(),
        )?;
        // Clones only on a schema we have not seen before, so at most once per distinct schema.
        if !self.seen_schemas.contains(&schema) {
            self.seen_schemas.insert(schema.clone());
        }

        FirstByPath::offer(&mut self.file_metadata, file_path, || FileMetadataFields {
            version: file_metadata.version(),
            created_by: file_metadata.created_by().map(ToOwned::to_owned),
            schema,
        });
        if let Some(compression) = column_compression_of_first_row_group(row_group_metadata) {
            FirstByPath::offer(&mut self.column_compression, file_path, || compression);
        }

        self.update_row_groups(row_group_metadata, file_path)?;
        Ok(self)
    }

    pub fn build(mut self) -> Result<ParquetMetadata, DiscoParquetError> {
        let file_metadata = self.file_metadata.take().ok_or_else(|| {
            DiscoParquetError::InvalidMetadata(String::from(
                "No Parquet footer metadata was collected, so schema and version are unknown",
            ))
        })?;
        let mut row_groups = self.row_groups.take().ok_or_else(|| {
            DiscoParquetError::InvalidMetadata(String::from(
                "Row groups could not be computed from metadata",
            ))
        })?;
        row_groups
            .sort_by(|rg1, rg2| alphanumeric_sort::compare_path(&rg1.file_name, &rg2.file_name));

        let FileMetadataFields {
            version,
            created_by,
            schema,
        } = file_metadata.value;

        let mut other_schemas = self.seen_schemas;
        other_schemas.remove(&schema);
        if !other_schemas.is_empty() {
            // Deliberately not an error: the parquet crate compares schemas more strictly than
            // PyArrow does, so raising here would produce false alarms.
            warn!(
                "Encountered {} additional non-uniform schema(s) in dataset",
                other_schemas.len()
            );
        }

        Ok(ParquetMetadata {
            version,
            schema,
            row_groups,
            num_row_groups: self.num_row_groups,
            num_rows: self.num_rows,
            created_by,
            column_compression: self.column_compression.map(|winner| winner.value),
            source: self.source,
        })
    }

    fn update_row_groups(
        &mut self,
        row_group_metadata: &[UpstreamRowGroupMetaData],
        file_path: Option<&PathBuf>,
    ) -> Result<(), DiscoParquetError> {
        let new_row_groups: Vec<RowGroupMetadata> = row_group_metadata
            .iter()
            .map(|rg| {
                Ok(RowGroupMetadata {
                    file_name: match file_path {
                        Some(path) => path.clone(),
                        None => derive_file_path_from_rowgroup_meta(rg)?,
                    },
                    num_rows: rg.num_rows(),
                    total_byte_size: rg.total_byte_size(),
                    file_offset: rg.file_offset(),
                    ordinal: rg.ordinal(),
                    row_group: Arc::new(rg.clone()),
                })
            })
            .collect::<Result<_, DiscoParquetError>>()?;

        self.row_groups
            .get_or_insert_default()
            .extend(new_row_groups);
        Ok(())
    }
}

#[derive(Clone)]
pub struct ParquetMetadata {
    pub version: i32,
    pub created_by: Option<String>,
    /// `i64` to match `RowGroupMetadata::num_rows` and the Parquet format itself.
    pub num_rows: i64,
    pub num_row_groups: usize,
    pub row_groups: Vec<RowGroupMetadata>,
    pub column_compression: Option<ColumnCompressionMap>,
    pub schema: Schema,
    pub source: PathBuf,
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
        // Load-once: no filesystem revalidation, so nothing is stat'd here.
        if let Some(cached) = self.cached_metadata.load_full() {
            return Ok(cached);
        }

        let metadata = Arc::new(if self.metadata_sidecar_file.is_some() {
            let source_path = match &self.source {
                DatasetSource::Local(s) => s.source.clone(),
                DatasetSource::Remote(s) => PathBuf::from(&s.prefix),
            };
            let sidecar = self.find_metadata_in_sidecar_file()?;
            ParquetMetadataBuilder::new(source_path)
                .append_sidecar_metadata(&sidecar)?
                .build()?
        } else {
            block_on(self.gather_metadata_from_file_footers())?
        });

        self.cached_metadata.store(Some(Arc::clone(&metadata)));
        Ok(metadata)
    }
}

impl ParquetFile {
    /// Metadata read from this file's footer. Always exact.
    pub fn get_metadata(&self) -> Result<ParquetMetadata, DiscoParquetError> {
        let (raw_meta, path_buf) = match &self.source {
            FileSource::Local(path) => {
                let meta = get_metadata_for_file(path.clone())?;
                (meta, path.clone())
            }
            FileSource::Reader { reader, name } => {
                let meta = get_metadata_for_reader(reader, name)?;
                (meta, PathBuf::from(name))
            }
            FileSource::Remote { store, path, .. } => {
                let meta = block_on(get_metadata_for_path_async(
                    std::sync::Arc::clone(store),
                    path,
                    None,
                ))?;
                (meta, PathBuf::from(path))
            }
        };
        ParquetMetadataBuilder::new(path_buf.clone())
            .append_file_footer_metadata(&raw_meta, Some(&path_buf))?
            .build()
    }
}
