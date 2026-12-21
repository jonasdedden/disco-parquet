//! Reading a whole table at once: [`ParquetFile::read_all`] and [`ParquetDataset::read_all`].
//!
//! A read is cut into parts of a run of row groups each. The parts of all files run through one ordered
//! window of bounded size, so a single large file is decoded on several threads just like a
//! dataset of many files, and the result is put back together in order. The table is returned as
//! a whole anyway, so this costs no memory beyond the parts in flight.

use crate::errors::DiscoParquetError;
use crate::parquet::constants::DEFAULT_BATCH_SIZE;
use crate::parquet::parquet_dataset::{DatasetSource, ParquetDataset};
use crate::parquet::parquet_file::{FileFooter, FileSource, ParquetFile};
use crate::parquet::push_reader::READ_AHEAD_ROW_GROUPS;
use crate::parquet::record_data_reader::{
    LocalFileRecordBatchReader, ReadBatches, ReadOptions, RemoteDecoder, open_local,
    read_ahead_budget, table_batch_size,
};
use crate::utils::fileutils::{FileReader, key_from_path};
use crate::utils::read_at::SharedReadAt;
use crate::utils::runtime::{block_on, num_runtime_workers, runtime_handle, spawn_blocking};
use arrow::array::RecordBatch;
use arrow::datatypes::{Schema, SchemaRef};
use futures::{Stream, StreamExt, stream};
use object_store::ObjectStore;
use object_store::path::Path as ObjectStorePath;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::task::AbortOnDropHandle;

/// The most parts a read of local data decodes at once. Decoding local data is bounded by memory
/// bandwidth: further workers cost CPU and memory for little gain.
pub(crate) const MAX_LOCAL_DECODES: usize = 4;

/// How many parts of local data to decode at once, given the caller's limit (at least 1).
pub(crate) fn local_decodes(limit: usize) -> usize {
    limit.min(num_runtime_workers()).min(MAX_LOCAL_DECODES)
}

/// Cut a whole-table read into up to `max_parts` reads of consecutive row groups, so that they can
/// be decoded in parallel.
///
/// Every part gets the batch size of the whole read and its share of the row selection, so the
/// parts together return what reading the file in one go returns. A read with an explicit batch
/// size stays in one piece, as its batches may span row groups. So does a read naming a row group
/// the file lacks, for the reader to report.
fn split_row_groups(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
    max_parts: usize,
) -> Vec<ReadOptions> {
    let row_groups = metadata.metadata().row_groups();
    let mut whole = options.clone();
    whole
        .batch_size
        .get_or_insert_with(|| table_batch_size(metadata, options.row_group_ids.as_deref()));
    if max_parts < 2 || options.batch_size.is_some() {
        return vec![whole];
    }
    let ids = whole.row_group_ids.as_deref();
    if ids.map_or(row_groups.len(), <[usize]>::len) < 2
        || ids.is_some_and(|ids| ids.iter().any(|&id| id >= row_groups.len()))
    {
        return vec![whole];
    }
    let ids = whole
        .row_group_ids
        .take()
        .unwrap_or_else(|| (0..row_groups.len()).collect());
    let mut selection = whole.row_selection.take();
    let runs = ids.chunks(ids.len().div_ceil(max_parts));
    let last = runs.len() - 1;
    let mut parts = Vec::with_capacity(runs.len());
    for (index, run) in runs.enumerate() {
        let mut part = whole.clone();
        part.row_group_ids = Some(run.to_vec());
        part.row_selection = match selection.as_mut() {
            // The last part takes whatever is left, as the whole read would have.
            Some(rest) if index < last => {
                let rows = run
                    .iter()
                    .map(|&id| usize::try_from(row_groups[id].num_rows()).unwrap_or(0))
                    .sum();
                Some(rest.split_off(rows))
            }
            _ => selection.take(),
        };
        // Selecting nothing from a run is reading nothing: skip it, keeping one part so that the
        // file still says what schema it would have returned.
        if part
            .row_selection
            .as_ref()
            .is_some_and(|selected| !selected.selects_any())
            && !(index == last && parts.is_empty())
        {
            continue;
        }
        parts.push(part);
    }
    parts
}

/// Where the parts of one file are read from.
enum PartSource {
    Local(FileReader),
    Reader(SharedReadAt),
    Remote {
        store: Arc<dyn ObjectStore>,
        path: ObjectStorePath,
        footer: FileFooter,
    },
}

/// One file of a table read, cut into parts.
struct FilePlan {
    /// To name the file in errors.
    name: PathBuf,
    source: PartSource,
    metadata: ArrowReaderMetadata,
    /// The whole request, for the schema of a read that returns no batches.
    options: Arc<ReadOptions>,
    /// Never empty.
    parts: Vec<Arc<ReadOptions>>,
}

impl FilePlan {
    /// Cut the file into up to `max_parts` parts, see [`split_row_groups`].
    fn new(
        name: PathBuf,
        source: PartSource,
        metadata: ArrowReaderMetadata,
        options: Arc<ReadOptions>,
        max_parts: usize,
    ) -> Self {
        let parts = split_row_groups(&metadata, &options, max_parts)
            .into_iter()
            .map(Arc::new)
            .collect();
        Self {
            name,
            source,
            metadata,
            options,
            parts,
        }
    }

    /// Read part `index` of a local file or a reader on the current thread.
    fn read_part_blocking(&self, index: usize) -> Result<Vec<RecordBatch>, DiscoParquetError> {
        let part = Arc::clone(&self.parts[index]);
        let metadata = self.metadata.clone();
        match &self.source {
            PartSource::Local(file) => {
                LocalFileRecordBatchReader::new(file.clone(), metadata, part)?.collect()
            }
            PartSource::Reader(reader) => {
                LocalFileRecordBatchReader::try_from_reader(Arc::clone(reader), metadata, part)?
                    .collect()
            }
            PartSource::Remote { .. } => unreachable!("remote parts are read asynchronously"),
        }
    }

    /// Read part `index` on a thread of the runtime, so that parts decode in parallel.
    async fn read_part(
        self: Arc<Self>,
        index: usize,
        budget: u64,
    ) -> Result<Vec<RecordBatch>, DiscoParquetError> {
        let task = match &self.source {
            PartSource::Remote {
                store,
                path,
                footer,
            } => {
                let (store, path, footer) = (Arc::clone(store), path.clone(), footer.clone());
                let part = Arc::clone(&self.parts[index]);
                runtime_handle().spawn(async move {
                    let mut decoder = RemoteDecoder::new(
                        store,
                        path,
                        &footer,
                        &part,
                        DEFAULT_BATCH_SIZE,
                        budget,
                    )?;
                    let mut batches = Vec::new();
                    while let Some(batch) = decoder.next_batch().await? {
                        batches.push(batch);
                    }
                    Ok(batches)
                })
            }
            _ => spawn_blocking(move || self.read_part_blocking(index)),
        };
        AbortOnDropHandle::new(task).await?
    }

    /// The file's result, from the batches of all its parts.
    fn finish(&self, batches: Vec<RecordBatch>) -> Result<ReadBatches, DiscoParquetError> {
        ReadBatches::from_batches(batches, &self.metadata, &self.options)
    }
}

/// Read the parts of `plans` with up to `limit` in flight, handing each file's result to `each`
/// in order, once its last part is in.
///
/// Results come back in order, so the first error in that order is the one returned, and stops
/// further parts from being started. Dropping the window aborts the remote parts in flight.
fn read_plans(
    plans: impl Stream<Item = Result<Arc<FilePlan>, DiscoParquetError>>,
    limit: usize,
    read_ahead_bytes: u64,
    mut each: impl FnMut(&FilePlan, ReadBatches) -> Result<(), DiscoParquetError>,
) -> Result<(), DiscoParquetError> {
    let budget = read_ahead_budget(read_ahead_bytes, limit);
    block_on(async {
        let parts = plans
            .flat_map(|plan| match plan {
                Ok(plan) => stream::iter(
                    (0..plan.parts.len()).map(move |index| Ok((Arc::clone(&plan), index))),
                )
                .left_stream(),
                Err(err) => stream::iter([Err(err)]).right_stream(),
            })
            .map(|part| async move {
                let (plan, index) = part?;
                let batches = Arc::clone(&plan).read_part(index, budget).await?;
                Ok::<_, DiscoParquetError>((plan, index, batches))
            })
            .buffered(limit.max(1));
        let mut parts = std::pin::pin!(parts);
        let mut batches = Vec::new();
        while let Some(part) = parts.next().await {
            let (plan, index, part) = part?;
            batches.extend(part);
            if index + 1 == plan.parts.len() {
                each(&plan, plan.finish(std::mem::take(&mut batches))?)?;
            }
        }
        Ok(())
    })
}

impl ParquetFile {
    /// Read everything `options` asks for at once, along with the schema of the result.
    ///
    /// The row groups are decoded in parallel: up to [`MAX_LOCAL_DECODES`] for local data and up
    /// to [`READ_AHEAD_ROW_GROUPS`] fetched and decoded at once for a remote file. If
    /// `options.batch_size` is `None`, batches are as large as the largest row group read, see
    /// [`table_batch_size`].
    pub fn read_all(&self, options: ReadOptions) -> Result<ReadBatches, DiscoParquetError> {
        let options = Arc::new(options);
        let requested = self.limits.max_concurrent_io_ops;
        let (source, metadata, limit) = match &self.source {
            FileSource::Local(path) => {
                let (file, metadata) = open_local(path, Some(&self.footer))?;
                (
                    PartSource::Local(file),
                    metadata,
                    local_decodes(requested.unwrap_or(MAX_LOCAL_DECODES)),
                )
            }
            FileSource::Reader { reader, .. } => {
                let footer = self.file_footer()?;
                let source = PartSource::Reader(footer.source(reader));
                (
                    source,
                    footer.metadata.clone(),
                    local_decodes(requested.unwrap_or(MAX_LOCAL_DECODES)),
                )
            }
            FileSource::Remote { store, path, .. } => {
                let footer = self.file_footer()?.clone();
                let metadata = footer.metadata.clone();
                let source = PartSource::Remote {
                    store: Arc::clone(store),
                    path: ObjectStorePath::from(path.as_str()),
                    footer,
                };
                (
                    source,
                    metadata,
                    requested.unwrap_or(READ_AHEAD_ROW_GROUPS).max(1),
                )
            }
        };
        // Twice as many parts as decoders evens out row groups of different sizes.
        let plan = FilePlan::new(
            PathBuf::from(self.path()),
            source,
            metadata,
            options,
            2 * limit,
        );
        if plan.parts.len() == 1 && !matches!(plan.source, PartSource::Remote { .. }) {
            // Nothing to parallelise: skip the runtime.
            return plan.finish(plan.read_part_blocking(0)?);
        }
        let mut result = None;
        let bytes = self.limits.read_ahead_bytes;
        read_plans(
            stream::iter([Ok(Arc::new(plan))]),
            limit,
            bytes,
            |_, read| {
                result = Some(read);
                Ok(())
            },
        )?;
        Ok(result.expect("the plan of the file was read"))
    }
}

impl ParquetDataset {
    /// Read every file of the dataset (in the order `files()` lists them) at once.
    ///
    /// Each file is read as [`ParquetFile::read_all`] does, and their row groups share one window
    /// of `max_concurrent_io_ops` parts, at most [`MAX_LOCAL_DECODES`] for a local dataset. All
    /// files must produce the same schema, which they do whenever `options.schema` is given;
    /// otherwise a file that differs is an error that suggests passing one. A dataset without
    /// files yields no batches and `options.schema`, or an empty schema without one.
    pub fn read_all(&self, options: &ReadOptions) -> Result<ReadBatches, DiscoParquetError> {
        let paths = self.traverse()?;
        let options = Arc::new(options.clone());
        let limit = match &self.source {
            DatasetSource::Local(_) => local_decodes(self.max_concurrent_io_ops),
            DatasetSource::Remote(_) => self.max_concurrent_io_ops,
        };
        // With enough files to keep every decoder busy, a part per file saves setting up a reader
        // per run of row groups.
        let max_parts = if paths.len() < limit.min(num_runtime_workers()) {
            2 * limit
        } else {
            1
        };
        // Footers are read ahead in a window of their own, as the parts ask for them.
        let plans = stream::iter(paths.iter().cloned())
            .map(|path| {
                let options = Arc::clone(&options);
                let task = match &self.source {
                    DatasetSource::Local(_) => spawn_blocking(move || {
                        let (file, metadata) = open_local(&path, None)?;
                        let source = PartSource::Local(file);
                        Ok::<_, DiscoParquetError>(FilePlan::new(
                            path, source, metadata, options, max_parts,
                        ))
                    }),
                    DatasetSource::Remote(state) => {
                        let store = Arc::clone(&state.store);
                        runtime_handle().spawn(async move {
                            let key = ObjectStorePath::from(key_from_path(&path)?);
                            let footer = FileFooter::remote(
                                &store,
                                &key,
                                None,
                                ArrowReaderOptions::default(),
                            )
                            .await?;
                            let metadata = footer.metadata.clone();
                            let source = PartSource::Remote {
                                store,
                                path: key,
                                footer,
                            };
                            Ok(FilePlan::new(path, source, metadata, options, max_parts))
                        })
                    }
                };
                async move { Ok(Arc::new(AbortOnDropHandle::new(task).await??)) }
            })
            .buffered(limit);

        let mut schema: Option<SchemaRef> = None;
        let mut batches = Vec::new();
        read_plans(plans, limit, self.read_ahead_bytes, |plan, read| {
            match &schema {
                None => schema = Some(read.schema),
                Some(expected) if *expected != read.schema => {
                    return Err(DiscoParquetError::SchemaCoercionError {
                        message: format!(
                            "File {} has a different schema than the files before it; pass \
                             `schema` to read them all as one. Expected {expected:?}, found {:?}",
                            plan.name.display(),
                            read.schema,
                        ),
                    });
                }
                Some(_) => {}
            }
            batches.extend(read.batches);
            Ok(())
        })?;
        let schema = schema
            .or_else(|| options.schema.clone())
            .unwrap_or_else(|| Arc::new(Schema::empty()));
        Ok(ReadBatches { schema, batches })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
    use parquet::file::properties::WriterProperties;

    /// A file of `rows` rows of 0, 1, …, in row groups of `group` rows, of which the last is short.
    fn numbers(rows: i64, group: usize) -> ParquetFile {
        let schema = Arc::new(Schema::new(vec![arrow::datatypes::Field::new(
            "n",
            arrow::datatypes::DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from_iter_values(0..rows))],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(group))
            .build();
        let mut data = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut data, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        ParquetFile::from_bytes(data, "numbers")
    }

    fn values(read: &ReadBatches) -> Vec<i64> {
        read.batches
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                column.values().to_vec()
            })
            .collect()
    }

    /// What a single decoder over the whole request returns.
    fn sequential(file: &ParquetFile, options: ReadOptions) -> Vec<i64> {
        let batches = file
            .init_row_batch_iterator(Arc::new(options))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        values(&ReadBatches {
            schema: batches[0].schema(),
            batches,
        })
    }

    #[test]
    fn row_groups_are_read_in_parallel_and_in_order() {
        let file = numbers(10_000, 1000);
        let read = file.read_all(ReadOptions::default()).unwrap();
        assert_eq!(values(&read), (0..10_000).collect::<Vec<_>>());
        // One chunk per row group, as a sequential read of whole row groups gives.
        assert!(read.batches.iter().all(|batch| batch.num_rows() == 1000));
    }

    #[test]
    fn a_row_selection_is_split_across_row_groups() {
        let file = numbers(10_000, 1000);
        let selection = RowSelection::from(vec![
            RowSelector::skip(950),
            RowSelector::select(100),
            RowSelector::skip(3000),
            RowSelector::select(2500),
        ]);
        for row_group_ids in [None, Some(vec![7, 1, 2, 3, 5, 6])] {
            let options = ReadOptions {
                row_group_ids,
                row_selection: Some(selection.clone()),
                ..ReadOptions::default()
            };
            let parallel = file.read_all(options.clone()).unwrap();
            assert_eq!(values(&parallel), sequential(&file, options));
        }
    }

    #[test]
    fn a_selection_of_nothing_still_has_the_schema() {
        let file = numbers(3000, 1000);
        let options = ReadOptions {
            row_selection: Some(RowSelection::from(vec![RowSelector::skip(3000)])),
            ..ReadOptions::default()
        };
        let read = file.read_all(options).unwrap();
        assert!(read.batches.iter().all(|batch| batch.num_rows() == 0));
        assert_eq!(read.schema.field(0).name(), "n");
        assert!(values(&read).is_empty());
    }
}
