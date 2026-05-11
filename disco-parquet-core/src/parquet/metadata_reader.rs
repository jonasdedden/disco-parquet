use arrow::datatypes::Schema;
use fs_err as fs;
use log::warn;
use num::{Integer, ToPrimitive};
use parquet::arrow::parquet_to_arrow_schema;
use parquet::basic::Compression;
use parquet::file::metadata::{
    FileMetaData, ParquetMetaData as UpstreamParquetMetadata,
    RowGroupMetaData as UpstreamRowGroupMetaData,
};
use parquet::schema::types::ColumnPath;
use std::collections::HashSet;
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
    },
    utils::runtime::block_on,
};

#[derive(Clone)]
pub struct ColumnCompressionMap(pub HashMap<ColumnPath, Compression>);

#[derive(Clone)]
pub struct RowGroupMetadata {
    pub file_name: PathBuf,
    pub num_rows: i64,
    pub total_byte_size: i64,
    pub file_offset: Option<i64>,
    pub ordinal: Option<i16>,
}

#[derive(Default)]
pub struct ParquetMetadataBuilder {
    created_by: Option<String>,
    schema: Option<Schema>,
    version: Option<i32>,
    row_groups: Option<Vec<RowGroupMetadata>>,
    memory_size: usize,
    column_compression: Option<ColumnCompressionMap>,
    approximated_with_files: HashSet<PathBuf>,
    total_all_files: usize,
    num_rows: i64,
    num_row_groups: usize,
    source: PathBuf,
    additional_schemas: HashSet<Schema>,
}

impl ParquetMetadataBuilder {
    pub fn new(
        source: PathBuf,
        num_all_files: usize,
        approximated_with_files: HashSet<PathBuf>,
    ) -> Self {
        Self {
            source,
            total_all_files: num_all_files,
            approximated_with_files,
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
        self.num_rows += file_metadata.num_rows();
        let row_group_metadata = single_file_meta.row_groups();
        self.num_row_groups += row_group_metadata.len();
        self.version = Some(file_metadata.version());
        if let Some(created_by) = file_metadata.created_by() {
            self.created_by = Some(created_by.to_owned())
        }
        self = self.update_schema(file_metadata)?;
        self.memory_size += single_file_meta.memory_size();
        self = self.update_row_groups(row_group_metadata, file_path);
        self = self.update_column_compression(row_group_metadata);
        Ok(self)
    }

    pub fn build(mut self) -> Result<ParquetMetadata, DiscoParquetError> {
        let schema = self
            .schema
            .take()
            .ok_or(DiscoParquetError::InvalidMetadata(String::from(
                "Schema could not be found in metadata",
            )))?;
        let version = self
            .version
            .take()
            .ok_or(DiscoParquetError::InvalidMetadata(String::from(
                "Version could not be found in metadata",
            )))?;
        let mut row_groups = self
            .row_groups
            .take()
            .ok_or(DiscoParquetError::InvalidMetadata(String::from(
                "Row groups could not be computed from metadata",
            )))?;
        row_groups
            .sort_by(|rg1, rg2| alphanumeric_sort::compare_path(&rg1.file_name, &rg2.file_name));
        let memory_size = self.extrapolate_value_to_all_files(&self.memory_size, "memory_size")?;
        let num_row_groups =
            self.extrapolate_value_to_all_files(&self.num_row_groups, "num_row_groups")?;
        let num_rows = self.extrapolate_value_to_all_files(&self.num_rows, "num_rows")?;

        Ok(ParquetMetadata {
            version,
            schema,
            row_groups,
            memory_size,
            num_row_groups,
            num_rows,
            created_by: self.created_by,
            column_compression: self.column_compression.take(),
            total_num_files: self.total_all_files,
            source: self.source,
            approximated_with_files: self.approximated_with_files,
            additional_schemas: self.additional_schemas,
        })
    }

    fn update_schema(mut self, file_metadata: &FileMetaData) -> Result<Self, DiscoParquetError> {
        let schema = parquet_to_arrow_schema(
            file_metadata.schema_descr(),
            file_metadata.key_value_metadata(),
        )?;

        match &self.schema {
            None => self.schema = Some(schema),
            Some(already_set_schema) => {
                if *already_set_schema != schema {
                    // We should raise on this but the equality comparison
                    // seems to be much more sensitive in the parquet crate
                    // than in PyArrow, resulting in unnecessary false alarms.
                    warn!("Encountered non-uniform schemas in dataset");
                    self.additional_schemas.insert(schema);
                }
            }
        }
        Ok(self)
    }

    fn update_row_groups(
        mut self,
        row_group_metadata: &[UpstreamRowGroupMetaData],
        file_path: Option<&PathBuf>,
    ) -> Self {
        let mut new_row_groups: Vec<RowGroupMetadata> = row_group_metadata
            .iter()
            .map(|rg| RowGroupMetadata {
                file_name: file_path.cloned().unwrap_or_else(|| {
                    derive_file_path_from_rowgroup_meta(rg).expect("Metadata is invalid")
                }),
                num_rows: rg.num_rows(),
                total_byte_size: rg.total_byte_size(),
                file_offset: rg.file_offset(),
                ordinal: rg.ordinal(),
            })
            .collect();

        let new_unique_file_names: HashSet<PathBuf> = new_row_groups
            .iter()
            .map(|rg| rg.file_name.clone())
            .collect();

        self.approximated_with_files.extend(new_unique_file_names);
        self.row_groups
            .get_or_insert_default()
            .append(&mut new_row_groups);
        self
    }

    fn update_column_compression(
        mut self,
        row_group_metadata: &[UpstreamRowGroupMetaData],
    ) -> Self {
        if self.column_compression.is_none()
            && let Some(first_rg) = row_group_metadata.iter().next()
        {
            let column_compression = first_rg
                .columns()
                .iter()
                .map(|col| (col.column_descr().path().clone(), col.compression()))
                .collect::<HashMap<ColumnPath, Compression>>();

            self.column_compression = Some(ColumnCompressionMap(column_compression));
        }
        self
    }

    fn extrapolate_value_to_all_files<N>(
        &self,
        value: &N,
        field_name: &str,
    ) -> Result<usize, DiscoParquetError>
    where
        N: ToPrimitive + Integer,
    {
        let approx_len = self.approximated_with_files.len();
        let value_usize = value
            .to_usize()
            .ok_or(DiscoParquetError::InvalidMetadata(format!(
                "Invalid value {:?} for field: {}. Value lies out of range: [0, {}].",
                value.to_isize().or(None),
                field_name,
                usize::MAX
            )))?;

        if approx_len == 0 {
            return Ok(value_usize);
        }

        let ratio: f64 = self.total_all_files as f64 / approx_len as f64;
        Ok((value_usize as f64 * ratio).round() as usize)
    }
}

#[derive(Clone)]
pub struct ParquetMetadata {
    pub version: i32,
    pub created_by: Option<String>,
    pub memory_size: usize,
    pub total_num_files: usize,
    pub num_rows: usize,
    pub num_row_groups: usize,
    pub row_groups: Vec<RowGroupMetadata>,
    pub column_compression: Option<ColumnCompressionMap>,
    pub schema: Schema,
    pub source: PathBuf,
    pub approximated_with_files: HashSet<PathBuf>,
    pub additional_schemas: HashSet<Schema>,
}

impl ParquetMetadata {
    pub fn approximated_with_num_files(&self) -> usize {
        self.approximated_with_files.len()
    }
}

pub enum UseMetadataFileParam {
    PathLike(String),
    Bool(bool),
}

#[derive(Clone, PartialEq, Hash)]
pub struct ParquetFileInfo {
    pub path: PathBuf,
    pub num_row_groups: usize,
    pub num_rows_per_row_group: Vec<i64>,
}

impl TryInto<Vec<ParquetFileInfo>> for ParquetMetadata {
    type Error = DiscoParquetError;

    fn try_into(self) -> Result<Vec<ParquetFileInfo>, Self::Error> {
        let mut file_path_to_file_info: HashMap<PathBuf, ParquetFileInfo> = self
            .approximated_with_files
            .iter()
            .map(|file| {
                (
                    self.source.join(file),
                    ParquetFileInfo {
                        path: self.source.join(file),
                        num_row_groups: 0,
                        num_rows_per_row_group: Vec::new(),
                    },
                )
            })
            .collect();

        let row_groups = self.row_groups;
        for rg in row_groups {
            let file_path = self.source.join(rg.file_name);
            let fileinfo = file_path_to_file_info
                .get_mut(&file_path)
                .ok_or_else(|| DiscoParquetError::InvalidParameters(format!("Row group found with path {file_path:?} that wasn't expected to part of the dataset.")))?;
            fileinfo.num_row_groups += 1;
            fileinfo.num_rows_per_row_group.push(rg.num_rows);
        }
        Ok(file_path_to_file_info.into_values().collect())
    }
}

pub trait MetadataReader {
    fn row_groups_by_file(
        &mut self,
        max_files: Option<usize>,
    ) -> Result<Vec<ParquetFileInfo>, DiscoParquetError>;

    fn get_metadata(
        &mut self,
        max_files: Option<usize>,
    ) -> Result<ParquetMetadata, DiscoParquetError>;
}

impl MetadataReader for ParquetDataset {
    fn row_groups_by_file(
        &mut self,
        max_files: Option<usize>,
    ) -> Result<Vec<ParquetFileInfo>, DiscoParquetError> {
        let mut file_info_result: Vec<ParquetFileInfo> =
            self.get_metadata(max_files)?.try_into()?;
        file_info_result.sort_by(|f1, f2| alphanumeric_sort::compare_path(&f1.path, &f2.path));
        Ok(file_info_result)
    }

    fn get_metadata(
        &mut self,
        max_files: Option<usize>,
    ) -> Result<ParquetMetadata, DiscoParquetError> {
        let local_last_modified: Option<std::time::SystemTime> =
            if let DatasetSource::Local(state) = &self.source {
                Some(fs::metadata(&state.source)?.modified()?)
            } else {
                None
            };

        if let Some(cached) = self.get_cached_metadata() {
            let cache_valid = match &self.source {
                DatasetSource::Local(_) => {
                    matches!(local_last_modified, Some(current_mtime) if matches!(cached.last_modified_timestamp, Some(cached_mtime) if current_mtime <= cached_mtime))
                        && max_files.eq(&cached.computed_with_max_files)
                }
                DatasetSource::Remote(_) => max_files.eq(&cached.computed_with_max_files),
            };
            if cache_valid {
                return Ok(cached.metadata.clone());
            }
        }

        let metadata = if self.metadata_sidecar_file.is_some() {
            let source_path = match &self.source {
                DatasetSource::Local(s) => s.source.clone(),
                DatasetSource::Remote(s) => PathBuf::from(&s.prefix),
            };
            let num_files = self.num_files()?;
            let sidecar = self.find_metadata_in_sidecar_file()?;
            ParquetMetadataBuilder::new(source_path, num_files, HashSet::new())
                .append_sidecar_metadata(&sidecar)?
                .build()?
        } else {
            block_on(self.gather_metadata_from_file_footers(max_files))?
        };

        self.cache_metadata(metadata.clone(), local_last_modified, max_files);
        Ok(metadata)
    }
}

impl MetadataReader for ParquetFile {
    fn row_groups_by_file(
        &mut self,
        _: Option<usize>,
    ) -> Result<Vec<ParquetFileInfo>, DiscoParquetError> {
        let metadata = self.get_metadata(None)?;
        let path = match &self.source {
            FileSource::Local(p) => p.clone(),
            FileSource::Remote { path, .. } => PathBuf::from(path),
        };
        let parquet_info = ParquetFileInfo {
            path,
            num_row_groups: metadata.row_groups.len(),
            num_rows_per_row_group: metadata.row_groups.iter().map(|rg| rg.num_rows).collect(),
        };
        Ok(vec![parquet_info])
    }

    fn get_metadata(&mut self, _: Option<usize>) -> Result<ParquetMetadata, DiscoParquetError> {
        let (raw_meta, path_buf) = match &self.source {
            FileSource::Local(path) => {
                let meta = get_metadata_for_file(path.clone())?;
                (meta, path.clone())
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
        ParquetMetadataBuilder::new(path_buf.clone(), 1, HashSet::from([path_buf.clone()]))
            .append_file_footer_metadata(&raw_meta, Some(&path_buf))?
            .build()
    }
}
