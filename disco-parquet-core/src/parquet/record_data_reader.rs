use crate::errors::DiscoParquetError;
use crate::parquet::constants::{DEFAULT_BATCH_SIZE, DEFAULT_READ_AHEAD_BATCHES};
use crate::parquet::parquet_dataset::ParquetDataset;
use crate::parquet::parquet_file::{FileFooter, FileSource, ParquetFile, ReadLimits};
use crate::parquet::push_reader::{Blocks, FIRST_READ, ReadAhead, ReadSizes};
use crate::parquet::schemas::coerce_record_batch_to_explicit_schema;
use crate::storage::RemoteFile;
use crate::utils::fileutils::FileReader;
use crate::utils::read_at::{ReadAt, SharedReadAt};
use crate::utils::runtime::{block_on, runtime_handle, spawn_blocking};
use arrow::array::RecordBatch;
use arrow::datatypes::{Schema, SchemaRef};
use bytes::Bytes;
use object_store::ObjectStore;
use parquet::DecodeResult;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderBuilder, ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
    RowSelection, RowSelectionPolicy,
};
use parquet::arrow::push_decoder::{ParquetPushDecoder, ParquetPushDecoderBuilder};
use parquet::file::metadata::RowGroupMetaData;
use std::collections::VecDeque;
use std::io;
use std::iter;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio_util::task::AbortOnDropHandle;

/// What the caller asked for when reading record batches.
///
/// Kept separate from the properties of the thing being read (buffer sizes, cached footers,
/// read-ahead depth), which belong to the file or dataset rather than to the request.
///
/// Readers hold this behind an `Arc`: a dataset applies one request across every file it opens, so
/// sharing it means opening a file no longer re-clones the projection and target schema.
#[derive(Default, Clone)]
pub struct ReadOptions {
    /// Restrict reading to these row groups. Indices are relative to the file.
    pub row_group_ids: Option<Vec<usize>>,
    /// Rows per emitted `RecordBatch`.
    pub batch_size: Option<usize>,
    /// Read only these columns. `None` reads all of them.
    pub column_names: Option<Vec<String>>,
    /// Coerce each batch to this schema.
    pub schema: Option<SchemaRef>,
    /// Skip rows before fetching column data. For datasets this applies per file.
    pub row_selection: Option<RowSelection>,
    pub row_selection_policy: Option<RowSelectionPolicy>,
}

/// Coerce `batch` to `target_schema` if set and if schemas differ; otherwise return as-is.
pub(crate) fn coerce_batch(
    batch: RecordBatch,
    target_schema: Option<&SchemaRef>,
) -> Result<RecordBatch, DiscoParquetError> {
    match target_schema {
        Some(schema) if schema != batch.schema_ref() => {
            coerce_record_batch_to_explicit_schema(&batch, schema)
        }
        _ => Ok(batch),
    }
}

/// Resolve `col_names` to root indices for both the decoder and the stream schema.
///
/// Errors on a name the file does not have, rather than quietly returning a projection without it:
/// a typo would otherwise produce batches silently missing a column. This matches what the
/// statistics path already does for the same mistake.
fn column_indices(
    arrow_schema: &Schema,
    col_names: &[String],
) -> Result<Vec<usize>, DiscoParquetError> {
    col_names
        .iter()
        .map(|name| {
            arrow_schema
                .index_of(name)
                .map_err(|_| DiscoParquetError::ColumnNotFound(name.clone()))
        })
        .collect()
}

/// Apply a read request to a reader builder, for some of its columns.
///
/// The synchronous reader and the push decoder share this builder.
pub(crate) fn apply_read_options<T>(
    mut builder: ArrowReaderBuilder<T>,
    options: &ReadOptions,
    columns: ProjectionMask,
) -> Result<ArrowReaderBuilder<T>, DiscoParquetError> {
    builder = builder.with_projection(columns);
    builder = builder.with_batch_size(options.batch_size.unwrap_or(DEFAULT_BATCH_SIZE));

    // arrow-rs indexes the footer with these unchecked, so an out-of-range id would panic.
    let num_row_groups = builder.metadata().num_row_groups();
    if let Some(bad) = options
        .row_group_ids
        .iter()
        .flatten()
        .find(|&&id| id >= num_row_groups)
    {
        return Err(DiscoParquetError::InvalidParameters(format!(
            "row group {bad} does not exist, the file has {num_row_groups} row group(s)"
        )));
    }

    if let Some(ids) = &options.row_group_ids {
        builder = builder.with_row_groups(ids.clone());
    }
    if let Some(selection) = &options.row_selection {
        builder = builder.with_row_selection(selection.clone());
    }
    if let Some(policy) = options.row_selection_policy {
        builder = builder.with_row_selection_policy(policy);
    }
    Ok(builder)
}

/// How many more batches to decode ahead for a consumer that takes several at once.
const FURTHER_BATCHES: usize = 3;

/// Iterates over the batches of a file, or of a dataset's files in the order they are listed.
pub struct RecordBatchIterator {
    paths: Arc<Vec<PathBuf>>,
    /// Index of the next path to open.
    next_path: usize,
    /// Where `paths` are keys; `None` for local files.
    store: Option<Arc<dyn ObjectStore>>,
    options: Arc<ReadOptions>,
    /// The limits of each open file.
    limits: ReadLimits,
    /// The file being consumed and up to `prefetch_files` after it, which fetch and decode in the
    /// meantime. A file that failed to open is the last one, until its error was raised.
    open: VecDeque<Result<FileBatches, DiscoParquetError>>,
    prefetch_files: usize,
    /// The schema of the emitted batches, once [`Self::schema`] has worked it out.
    schema: Option<SchemaRef>,
    /// How many more batches [`Self::read_further_ahead`] is to decode ahead.
    further: usize,
}

impl RecordBatchIterator {
    /// One of nothing, yet.
    fn new(options: Arc<ReadOptions>, limits: ReadLimits) -> Self {
        Self {
            paths: Arc::default(),
            next_path: 0,
            store: None,
            options,
            limits,
            open: VecDeque::new(),
            prefetch_files: 0,
            schema: None,
            further: match limits.read_ahead_batches {
                None => FURTHER_BATCHES,
                Some(_) => 0,
            },
        }
    }

    /// Open files until `count` are open.
    fn open_files(&mut self, count: usize) {
        while self.open.len() < count && !matches!(self.open.back(), Some(Err(_))) {
            let Some(path) = self.paths.get(self.next_path) else {
                break;
            };
            self.next_path += 1;
            let file = ParquetFile::listed(self.store.as_ref(), path, self.limits);
            let options = Arc::clone(&self.options);
            self.open
                .push_back(file.and_then(|file| file.open_batches(options, false)));
        }
    }

    /// The next batch, or `None` after the last one. Unless told to `wait`, it is `Pending` if that
    /// takes longer than reading from a caller's source, which is done on this thread.
    pub fn poll(&mut self, wait: bool) -> Poll<Option<Result<RecordBatch, DiscoParquetError>>> {
        // Files are opened from the first batch asked for on, not when the iterator is created.
        while wait || !self.open.is_empty() {
            self.open_files(self.prefetch_files.saturating_add(1));
            // The last file stays, for its schema.
            let last = self.open.len() == 1 && self.next_path == self.paths.len();
            match self.open.front_mut() {
                Some(Ok(file)) => match file.poll(wait) {
                    Poll::Ready(None) if !last => self.open.pop_front(),
                    batch => return batch,
                },
                _ => return Poll::Ready(self.open.pop_front().and_then(Result::err).map(Err)),
            };
        }
        Poll::Pending
    }

    /// Decode more batches ahead from now on, for a consumer that takes several at once, unless the
    /// limits say how many.
    pub fn read_further_ahead(&mut self) {
        let further = std::mem::take(&mut self.further);
        for file in self.open.iter().flatten() {
            if let FileBatches::Background(_, _, batches) = file {
                batches.room.add_permits(further);
            }
        }
        if let Some(ahead) = &mut self.limits.read_ahead_batches {
            *ahead += further;
        }
    }

    /// The schema of the batches this iterator yields, known before the first batch is pulled.
    ///
    /// The target schema of the read request if there is one, otherwise the (projected) schema of
    /// the first file still to be read: batches are not unified across files, so that is the
    /// schema they all have in a dataset whose files agree. A dataset without files yields an empty
    /// schema.
    ///
    /// Opens the first file if no file is open yet, but consumes nothing: an error opening it is
    /// returned here and raised again by the iteration, rather than the file being skipped.
    pub fn schema(&mut self) -> Result<SchemaRef, DiscoParquetError> {
        if let Some(schema) = self.options.schema.as_ref().or(self.schema.as_ref()) {
            return Ok(Arc::clone(schema));
        }
        self.open_files(1);
        let schema = match self.open.front() {
            Some(Ok(file)) => file.schema()?,
            None => Arc::new(Schema::empty()),
            Some(Err(_)) => {
                // Iteration opens the file, the last one taken, again.
                self.next_path -= 1;
                return self
                    .open
                    .pop_front()
                    .expect("just seen")
                    .and_then(|file| file.schema());
            }
        };
        Ok(Arc::clone(self.schema.insert(schema)))
    }
}

impl Iterator for RecordBatchIterator {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.poll(true) {
            Poll::Ready(batch) => batch,
            Poll::Pending => unreachable!("it was told to wait"),
        }
    }
}

/// Decodes a local file, a buffer or a caller's file object on the caller's thread.
pub struct LocalFileRecordBatchReader {
    batches: Box<dyn Iterator<Item = Result<RecordBatch, DiscoParquetError>> + Send>,
    /// See [`first_run`].
    first_run: usize,
    schema: SchemaRef,
    options: Arc<ReadOptions>,
}

impl LocalFileRecordBatchReader {
    /// Read a local file whose footer was read already, see [`open_local`], page by page: small
    /// reads are cheap there.
    pub(crate) fn new(
        file: &FileReader,
        metadata: &ArrowReaderMetadata,
        options: Arc<ReadOptions>,
        threads: usize,
    ) -> Result<Self, DiscoParquetError> {
        let readers = column_groups(metadata, &options, |total, _| lanes(threads, total))?
            .into_iter()
            .map(|columns| {
                let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
                    file.clone(),
                    metadata.clone(),
                );
                Ok(apply_read_options(builder, &options, columns)?.build()?)
            })
            .collect::<Result<_, DiscoParquetError>>()?;
        let schema = output_schema(metadata, &options)?;
        let mut lanes = Lanes::new(readers, metadata, &options, threads)?;
        let batches = move || {
            if !lanes.ready() {
                let decode = lanes.run(
                    |reader, batches, rows| {
                        while num_rows(batches) < rows
                            && let Some(batch) = reader.next()
                        {
                            batches.push_back(batch?);
                        }
                        Ok(())
                    },
                    || Ok(()),
                );
                if let Err(err) = block_on(decode) {
                    return Some(Err(err));
                }
            }
            lanes.next_batch().transpose()
        };
        Ok(Self {
            batches: Box::new(iter::from_fn(batches)),
            first_run: first_run(metadata, &options),
            schema,
            options,
        })
    }

    /// Read a Parquet file from a random-access source, such as a buffer or a caller's stream, with
    /// few large reads, see [`Blocks`]. The calling thread makes them all: `now`, or while others
    /// decode, a row group ahead.
    pub(crate) fn try_from_reader(
        reader: SharedReadAt,
        metadata: &ArrowReaderMetadata,
        options: Arc<ReadOptions>,
        threads: usize,
        read_sizes: ReadSizes,
        now: bool,
    ) -> Result<Self, DiscoParquetError> {
        let schema = output_schema(metadata, &options)?;
        let all = push_decoder(metadata, &options, all_columns(metadata, &options)?)?;
        let blocks = Arc::new(Blocks::new(reader, &all, read_sizes));
        if now {
            blocks.read_all()?;
        }
        let decoders = column_groups(metadata, &options, |total, _| lanes(threads, total))?
            .into_iter()
            .map(|columns| {
                let decoder = push_decoder(metadata, &options, columns)?;
                Ok((decoder, Arc::clone(&blocks)))
            })
            .collect::<Result<_, DiscoParquetError>>()?;
        let mut lanes = Lanes::new(decoders, metadata, &options, threads)?;
        // The first batches do not wait for data read ahead.
        let mut started = false;
        let mut next_batch = move || {
            while !lanes.ready() {
                let decode = lanes.run(
                    |(decoder, blocks), batches, rows| {
                        decode(decoder, batches, rows, |ranges| blocks.take(ranges))
                    },
                    || {
                        if started {
                            blocks.read_ahead()?;
                        }
                        Ok(())
                    },
                );
                let needed = block_on(decode)?.concat();
                if needed.is_empty() {
                    break;
                }
                blocks.read(&needed)?;
            }
            started = true;
            lanes.next_batch()
        };
        Ok(Self {
            batches: Box::new(iter::from_fn(move || next_batch().transpose())),
            first_run: first_run(metadata, &options),
            schema,
            options,
        })
    }
}

impl Iterator for LocalFileRecordBatchReader {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = self.batches.next();
        if !matches!(batch, Some(Ok(_))) {
            // A decoder that failed or finished is not asked again.
            self.batches = Box::new(iter::empty());
        }
        Some(batch?.and_then(|batch| coerce_batch(batch, self.options.schema.as_ref())))
    }
}

/// What a background task has for the consumer of its batches.
enum Message {
    /// None at the end.
    Batches(Vec<Result<RecordBatch, DiscoParquetError>>),
    /// Something to do on the consumer's thread.
    Call(Box<dyn FnOnce() + Send>),
}

/// A caller's source, for a background task to read on the consumer's thread: callers may use it
/// for something else, or close it, while they do not ask for a batch.
struct CallersSource {
    /// Weak, so that it is the consumer that lets go of it: a Python object is not released before
    /// a thread with the GIL gets to it.
    source: Weak<dyn ReadAt>,
    size: u64,
    messages: UnboundedSender<Message>,
}

impl ReadAt for CallersSource {
    fn size(&self) -> u64 {
        self.size
    }

    fn bytes_at(&self, offset: u64, length: usize) -> io::Result<Bytes> {
        let gone = || io::Error::other("nobody asks for batches any more");
        let (sender, data) = std::sync::mpsc::sync_channel(1);
        let source = Weak::clone(&self.source);
        let read = move || {
            if let Some(source) = source.upgrade() {
                let _ = sender.send(source.bytes_at(offset, length));
            }
        };
        let message = Message::Call(Box::new(read));
        self.messages.send(message).map_err(|_| gone())?;
        data.recv().map_err(|_| gone())?
    }
}

/// Batches decoded by a task of the runtime ahead of the consumer, so that fetching and decoding
/// overlap with whatever the consumer does with a batch. The task starts right away, and stops
/// when this is dropped.
struct BackgroundBatches {
    messages: UnboundedReceiver<Message>,
    /// Batches received.
    batches: std::vec::IntoIter<Result<RecordBatch, DiscoParquetError>>,
    /// How many more messages with batches the task may decode ahead.
    room: Arc<Semaphore>,
    /// Whether the next message made room already, as the consumer waits for it.
    waiting: bool,
    /// `None` once there are no more batches.
    task: Option<AbortOnDropHandle<()>>,
}

/// Decode the file that `open` opens, on a blocking thread. Without `room`, the consumer is gone.
fn decode_local(
    open: impl FnOnce() -> Result<LocalFileRecordBatchReader, DiscoParquetError>,
    sender: &UnboundedSender<Message>,
    room: &Semaphore,
) -> Result<(), DiscoParquetError> {
    let mut batches = open()?;
    let mut wanted = batches.first_run;
    while let Ok(permit) = block_on(room.acquire()) {
        permit.forget();
        // Small batches are sent together, as each message may wake a thread.
        let (mut run, mut rows) = (Vec::new(), 0);
        while rows < wanted
            && let Some(batch) = batches.next()
        {
            rows += batch.as_ref().map_or(0, RecordBatch::num_rows);
            run.push(batch);
        }
        if run.is_empty() {
            break;
        }
        let _ = sender.send(Message::Batches(run));
        wanted = ROWS_PER_RUN;
    }
    Ok(())
}

/// Fetch and decode the remote `file`.
async fn decode_remote(
    file: ParquetFile,
    remote: RemoteFile,
    options: Arc<ReadOptions>,
    threads: usize,
    sender: &UnboundedSender<Message>,
    room: &Semaphore,
) -> Result<(), DiscoParquetError> {
    let footer = file.fetch_footer().await?;
    let budget = file.limits.read_ahead_bytes;
    let mut decoder = ColumnDecoder::remote(remote, footer, &options, threads, budget)?;
    while let Ok(permit) = room.acquire().await
        && let Some(batch) = decoder.next_batch().await?
    {
        permit.forget();
        let _ = sender.send(Message::Batches(vec![Ok(batch)]));
    }
    Ok(())
}

/// Send the error decoding ended with, if any, and that it ended.
fn finish(sender: &UnboundedSender<Message>, result: Result<(), DiscoParquetError>) {
    if let Err(err) = result {
        let _ = sender.send(Message::Batches(vec![Err(err)]));
    }
    let _ = sender.send(Message::Batches(Vec::new()));
}

impl BackgroundBatches {
    /// See [`RecordBatchIterator::poll`].
    fn poll(&mut self, wait: bool) -> Poll<Option<Result<RecordBatch, DiscoParquetError>>> {
        loop {
            if let batch @ Some(_) = self.batches.next() {
                return Poll::Ready(batch);
            }
            let Some(task) = &mut self.task else {
                return Poll::Ready(None);
            };
            let message = match self.messages.try_recv() {
                Err(TryRecvError::Empty) if wait => {
                    // So that the task goes on once it sent that, before this thread wakes up.
                    if !std::mem::replace(&mut self.waiting, true) {
                        self.room.add_permits(1);
                    }
                    block_on(self.messages.recv())
                }
                Err(TryRecvError::Empty) => return Poll::Pending,
                message => message.ok(),
            };
            match message {
                Some(Message::Batches(batches)) if batches.is_empty() => self.task = None,
                Some(Message::Batches(batches)) => {
                    if !std::mem::take(&mut self.waiting) {
                        self.room.add_permits(1);
                    }
                    self.batches = batches.into_iter();
                }
                Some(Message::Call(call)) => call(),
                // A panic, which must not be mistaken for the end of the file.
                None => {
                    let result = block_on(task);
                    self.task = None;
                    return Poll::Ready(result.err().map(|err| Err(err.into())));
                }
            }
        }
    }
}

impl Drop for BackgroundBatches {
    fn drop(&mut self) {
        // Blocking tasks cannot be aborted.
        self.room.close();
    }
}

/// Rows to decode before the columns decoded on different threads are joined, so that small batches
/// are worth handing to another thread.
const ROWS_PER_RUN: usize = 32 * 1024;

/// The same for the first batches, which do not wait for more than the first row group. If that is
/// the only one, it is decoded to its end, as decoders hold its data until they get there.
fn first_run(metadata: &ArrowReaderMetadata, options: &ReadOptions) -> usize {
    let row_groups = metadata.metadata().row_groups();
    let (first, count) = match options.row_group_ids.as_deref() {
        Some(ids) => (ids.first().copied().unwrap_or(0), ids.len()),
        None => (0, row_groups.len()),
    };
    match row_groups.get(first).map(RowGroupMetaData::num_rows) {
        Some(rows) if count > 1 => usize::try_from(rows).unwrap_or(0).clamp(1, ROWS_PER_RUN),
        _ => ROWS_PER_RUN,
    }
}

/// The least data, uncompressed, worth handing to another thread.
const MIN_BYTES_PER_LANE: i64 = 256 * 1024;

/// How many column groups to decode `bytes`, uncompressed, with: up to four per thread, or one if
/// there is only one thread or too little to read.
fn lanes(threads: usize, bytes: i64) -> i64 {
    match threads {
        0 | 1 => 1,
        _ => (4 * threads as i64).min(bytes / MIN_BYTES_PER_LANE),
    }
}

/// All columns to read.
fn all_columns(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
) -> Result<ProjectionMask, DiscoParquetError> {
    Ok(column_groups(metadata, options, |_, _| 1)?.remove(0))
}

/// Split the columns to read into groups of about the same size, in order. `lanes` tells how many,
/// from the uncompressed size of the data and the number of row groups, at least 1.
fn column_groups(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
    lanes: impl FnOnce(i64, i64) -> i64,
) -> Result<Vec<ProjectionMask>, DiscoParquetError> {
    let file = metadata.metadata();
    let schema = file.file_metadata().schema_descr();
    let columns = projected_columns(metadata, options)?;
    let mut sizes = vec![0; metadata.schema().fields().len()];
    let mut count = 0;
    let mut add = |row_group: &RowGroupMetaData| {
        for (leaf, chunk) in row_group.columns().iter().enumerate() {
            sizes[schema.get_column_root_idx(leaf)] += chunk.uncompressed_size();
        }
        count += 1;
    };
    let row_groups = file.row_groups();
    match &options.row_group_ids {
        Some(ids) => (ids.iter().filter_map(|&id| row_groups.get(id))).for_each(&mut add),
        None => row_groups.iter().for_each(&mut add),
    }
    let total: i64 = columns.iter().map(|&column| sizes[column]).sum();
    let lanes = lanes(total, count.max(1));
    let (mut groups, mut size) = (vec![Vec::new()], 0);
    for column in columns {
        if lanes > 1 && size > 0 && size * lanes >= total {
            groups.push(Vec::new());
            size = 0;
        }
        size += sizes[column];
        groups.last_mut().expect("never empty").push(column);
    }
    let masks = groups.into_iter().map(|g| ProjectionMask::roots(schema, g));
    Ok(masks.collect())
}

/// Decoders of the same rows of different columns, each with the batches it is ahead of the others.
struct Lanes<D> {
    lanes: Vec<(D, VecDeque<RecordBatch>)>,
    /// Of the columns of all lanes.
    schema: SchemaRef,
    /// How many rows to decode in the next run, at least.
    run: usize,
    /// How many lanes run at once. There are more, as some columns take much longer than others.
    threads: usize,
}

impl<D: Send + 'static> Lanes<D> {
    fn new(
        decoders: Vec<D>,
        metadata: &ArrowReaderMetadata,
        options: &ReadOptions,
        threads: usize,
    ) -> Result<Self, DiscoParquetError> {
        Ok(Self {
            schema: projected_schema(metadata, options)?,
            // Without threads there is nothing to gain from decoding ahead.
            run: match decoders.len().min(threads) {
                0 | 1 => 1,
                _ => first_run(metadata, options),
            },
            threads,
            lanes: decoders.into_iter().map(|d| (d, VecDeque::new())).collect(),
        })
    }

    /// Whether every lane has a batch.
    fn ready(&self) -> bool {
        self.lanes.iter().all(|(_, batches)| !batches.is_empty())
    }

    /// The columns of all lanes, or `None` if no lane has a batch left.
    fn next_batch(&mut self) -> Result<Option<RecordBatch>, DiscoParquetError> {
        if let [(_, batches)] = &mut self.lanes[..] {
            return Ok(batches.pop_front());
        }
        self.run = ROWS_PER_RUN;
        let parts = self.lanes.iter_mut().filter_map(|(_, b)| b.pop_front());
        let columns: Vec<_> = parts.flat_map(|batch| batch.columns().to_vec()).collect();
        if columns.is_empty() {
            return Ok(None);
        }
        // An error if a corrupt file has more rows in some columns than in others.
        Ok(Some(RecordBatch::try_new(
            Arc::clone(&self.schema),
            columns,
        )?))
    }

    /// Run `decode` on every lane, telling it how many rows to have at least. Several threads are the
    /// runtime's, as any other thread would keep freed memory of its own, and this one does what
    /// there is to do `meanwhile`.
    async fn run<T: Send + 'static>(
        &mut self,
        decode: fn(&mut D, &mut VecDeque<RecordBatch>, usize) -> Result<T, DiscoParquetError>,
        meanwhile: impl FnOnce() -> Result<(), DiscoParquetError>,
    ) -> Result<Vec<T>, DiscoParquetError> {
        let run = self.run;
        if self.lanes.len().min(self.threads) < 2 {
            let lanes = self.lanes.iter_mut();
            return lanes.map(|(d, batches)| decode(d, batches, run)).collect();
        }
        let threads = self.threads.min(self.lanes.len());
        let lanes: Vec<_> = self.lanes.drain(..).enumerate().collect();
        let queue = Arc::new(Mutex::new(lanes.into_iter()));
        let start = |_| {
            let queue = Arc::clone(&queue);
            let next = move || queue.lock().expect("nothing panics with the lock").next();
            runtime_handle().spawn(async move {
                let mut done = Vec::new();
                while let Some((index, (mut decoder, mut batches))) = next() {
                    let result = decode(&mut decoder, &mut batches, run);
                    done.push((index, (decoder, batches), result));
                }
                done
            })
        };
        let tasks: Vec<_> = (0..threads).map(start).collect();
        meanwhile()?;
        let mut done = Vec::new();
        for task in tasks {
            done.extend(task.await?);
        }
        done.sort_unstable_by_key(|(index, ..)| *index);
        let mut results = Vec::with_capacity(done.len());
        for (_, lane, result) in done {
            self.lanes.push(lane);
            results.push(result?);
        }
        Ok(results)
    }
}

fn num_rows(batches: &VecDeque<RecordBatch>) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

fn push_decoder(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
    columns: ProjectionMask,
) -> Result<ParquetPushDecoder, DiscoParquetError> {
    let builder = ParquetPushDecoderBuilder::new_with_metadata(metadata.clone());
    Ok(apply_read_options(builder, options, columns)?.build()?)
}

/// Decode until `batches` hold `rows` rows, with the data that `take` has. Returns the ranges of
/// what it does not have, if any.
fn decode(
    decoder: &mut ParquetPushDecoder,
    batches: &mut VecDeque<RecordBatch>,
    rows: usize,
    take: impl Fn(&[Range<u64>]) -> Option<Vec<Bytes>>,
) -> Result<Vec<Range<u64>>, DiscoParquetError> {
    while num_rows(batches) < rows {
        match decoder.try_decode()? {
            DecodeResult::Data(batch) => batches.push_back(batch),
            DecodeResult::NeedsData(ranges) => match take(&ranges) {
                Some(data) => decoder.push_ranges(ranges, data)?,
                None => return Ok(ranges),
            },
            DecodeResult::Finished => break,
        }
    }
    Ok(Vec::new())
}

/// Decodes a remote file with push decoders, which ask for all column chunks of a row group at once.
pub(crate) struct ColumnDecoder {
    lanes: Lanes<ParquetPushDecoder>,
    source: ReadAhead,
    options: Arc<ReadOptions>,
}

impl ColumnDecoder {
    /// Set up decoders for up to `threads` threads, starting to fetch the file.
    pub(crate) fn remote(
        file: RemoteFile,
        footer: &FileFooter,
        options: &Arc<ReadOptions>,
        threads: usize,
        budget: u64,
    ) -> Result<Self, DiscoParquetError> {
        let metadata = &footer.metadata;
        let all = push_decoder(metadata, options, all_columns(metadata, options)?)?;
        let source = ReadAhead::new(file, &all, footer.tail.clone(), budget);
        // The lanes meet at the end of each row group, to ask for the next one.
        let lanes = |total, row_groups| lanes(threads, total / row_groups);
        let decoders = column_groups(metadata, options, lanes)?
            .into_iter()
            .map(|columns| push_decoder(metadata, options, columns))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            lanes: Lanes::new(decoders, metadata, options, threads)?,
            source,
            options: Arc::clone(options),
        })
    }

    /// The next batch, coerced to the requested schema, or `None` at the end.
    pub(crate) async fn next_batch(&mut self) -> Result<Option<RecordBatch>, DiscoParquetError> {
        loop {
            if self.lanes.ready() {
                break;
            }
            // What each lane needs to go on: nothing if it decoded enough, or everything.
            let needed = self.lanes.run(
                |decoder, batches, rows| decode(decoder, batches, rows, |_| None),
                || Ok(()),
            );
            let needed = needed.await?;
            let ranges = needed.concat();
            if ranges.is_empty() {
                break;
            }
            let mut data = self.source.get(&ranges).await?.into_iter();
            for ((decoder, _), ranges) in self.lanes.lanes.iter_mut().zip(needed) {
                let data = data.by_ref().take(ranges.len()).collect();
                decoder.push_ranges(ranges, data)?;
            }
        }
        let batch = self.lanes.next_batch()?;
        batch
            .map(|batch| coerce_batch(batch, self.options.schema.as_ref()))
            .transpose()
    }
}

/// Divide speculative reads among open files instead of multiplying `bytes` by up to 100.
/// Every active decoder can still fetch the row group it needs to make progress.
pub(crate) fn read_ahead_budget(bytes: u64, files: usize) -> u64 {
    bytes / files.max(1) as u64
}

/// The batches of one file.
enum FileBatches {
    /// Decoded on the consumer's thread.
    Direct(LocalFileRecordBatchReader),
    /// Decoded in the background, with what the schema follows from once the footer is read.
    Background(ParquetFile, Arc<ReadOptions>, BackgroundBatches),
}

impl FileBatches {
    /// See [`RecordBatchIterator::poll`].
    fn poll(&mut self, wait: bool) -> Poll<Option<Result<RecordBatch, DiscoParquetError>>> {
        match self {
            Self::Direct(reader) if wait => Poll::Ready(reader.next()),
            Self::Direct(_) => Poll::Pending,
            Self::Background(_, _, batches) => batches.poll(wait),
        }
    }

    /// The schema before coercion. This waits for the footer, unless it was read before.
    fn schema(&self) -> Result<SchemaRef, DiscoParquetError> {
        match self {
            Self::Direct(reader) => Ok(Arc::clone(&reader.schema)),
            Self::Background(file, options, _) => {
                projected_schema(&file.file_footer()?.metadata, options)
            }
        }
    }
}

impl ParquetFile {
    /// Iterate over the file's batches. A file decoded in the background starts right away.
    pub fn iter_row_batches(
        &self,
        options: impl Into<Arc<ReadOptions>>,
    ) -> Result<RecordBatchIterator, DiscoParquetError> {
        let options = options.into();
        let file = self.open_batches(Arc::clone(&options), true)?;
        Ok(RecordBatchIterator {
            open: VecDeque::from([Ok(file)]),
            ..RecordBatchIterator::new(options, self.limits)
        })
    }

    /// Start to decode the file. It is opened `now`, for errors to be raised now, or in the
    /// background, as one of a dataset. A remote one always is.
    fn open_batches(
        &self,
        options: Arc<ReadOptions>,
        now: bool,
    ) -> Result<FileBatches, DiscoParquetError> {
        let ahead = self.limits.read_ahead_batches;
        // 0 decodes on the caller's thread alone.
        let threads = match ahead {
            Some(0) => 1,
            _ => self.limits.decoders(),
        };
        let remote = match &self.source {
            FileSource::Remote(remote) => Some(remote.clone()),
            _ => None,
        };
        let ahead = match remote {
            // A standalone stream can double-buffer without multiplying the cost across files.
            // With one slot the producer must yield after every batch.
            Some(_) => ahead.unwrap_or(2).max(1),
            None => ahead.unwrap_or(DEFAULT_READ_AHEAD_BATCHES),
        };
        if ahead == 0 {
            let reader = self.open_reader(options, threads, None)?;
            return Ok(FileBatches::Direct(reader));
        }
        let (sender, messages) = unbounded_channel();
        let room = Arc::new(Semaphore::new(ahead));
        let (file, request, task_room) = (self.clone(), Arc::clone(&options), Arc::clone(&room));
        let task = if let Some(remote) = remote {
            runtime_handle().spawn(async move {
                let decode = decode_remote(file, remote, request, threads, &sender, &task_room);
                finish(&sender, decode.await);
            })
        } else {
            let calls = sender.clone();
            let open = move || file.open_reader(request, threads, Some(calls));
            let open: Box<dyn FnOnce() -> _ + Send> = if now {
                let reader = open()?;
                Box::new(|| Ok(reader))
            } else {
                Box::new(open)
            };
            spawn_blocking(move || finish(&sender, decode_local(open, &sender, &task_room)))
        };
        let batches = BackgroundBatches {
            messages,
            batches: Vec::new().into_iter(),
            room,
            waiting: false,
            task: Some(AbortOnDropHandle::new(task)),
        };
        Ok(FileBatches::Background(self.clone(), options, batches))
    }

    /// Open a file that is not remote. With `messages`, a caller's source is read by whoever receives
    /// them.
    fn open_reader(
        &self,
        options: Arc<ReadOptions>,
        threads: usize,
        messages: Option<UnboundedSender<Message>>,
    ) -> Result<LocalFileRecordBatchReader, DiscoParquetError> {
        match &self.source {
            FileSource::Local(path) => {
                let (file, metadata) = open_local(self, path)?;
                LocalFileRecordBatchReader::new(&file, &metadata, options, threads)
            }
            FileSource::Reader { reader, .. } => {
                let footer = self.file_footer()?;
                let mut source = footer.source(reader);
                if let Some(messages) = messages.filter(|_| !source.in_memory()) {
                    source = Arc::new(CallersSource {
                        size: source.size(),
                        source: Arc::downgrade(&source),
                        messages,
                    });
                }
                let sizes = ReadSizes {
                    first: FIRST_READ,
                    ..footer.read_sizes(self.limits.read_ahead_bytes)
                };
                let metadata = &footer.metadata;
                LocalFileRecordBatchReader::try_from_reader(
                    source, metadata, options, threads, sizes, false,
                )
            }
            FileSource::Remote(_) => unreachable!("remote files are read asynchronously"),
        }
    }
}

/// Everything a read collected at once: the batches, and the schema they all share.
///
/// The schema is carried separately because a read can yield no batches at all (an empty file, a
/// row selection that selects nothing, zero row groups) and still has to say what it would have
/// returned.
pub struct ReadBatches {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

/// The schema before coercion, in file order and without schema-level metadata.
fn projected_schema(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
) -> Result<SchemaRef, DiscoParquetError> {
    let schema = Schema::new(metadata.schema().fields().clone());
    Ok(Arc::new(
        schema.project(&projected_columns(metadata, options)?)?,
    ))
}

/// The columns to read, in file order and without duplicates, as `ProjectionMask::roots` selects
/// them.
fn projected_columns(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
) -> Result<Vec<usize>, DiscoParquetError> {
    let Some(names) = &options.column_names else {
        return Ok((0..metadata.schema().fields().len()).collect());
    };
    let mut indices = column_indices(metadata.schema(), names)?;
    indices.sort_unstable();
    indices.dedup();
    Ok(indices)
}

/// The schema of the batches a read returns.
fn output_schema(
    metadata: &ArrowReaderMetadata,
    options: &ReadOptions,
) -> Result<SchemaRef, DiscoParquetError> {
    let projected = projected_schema(metadata, options)?;
    Ok(options.schema.clone().unwrap_or(projected))
}

impl ReadBatches {
    /// Only an empty table needs a fallback schema. In particular don't construct empty
    /// arrays and coerce them on every non-empty read.
    pub(crate) fn from_batches(
        batches: Vec<RecordBatch>,
        metadata: &ArrowReaderMetadata,
        options: &ReadOptions,
    ) -> Result<Self, DiscoParquetError> {
        let schema = if let Some(first) = batches.first() {
            first.schema()
        } else {
            let projected = projected_schema(metadata, options)?;
            match &options.schema {
                None => projected,
                Some(target) => {
                    coerce_batch(RecordBatch::new_empty(projected), Some(target))?.schema()
                }
            }
        };
        Ok(Self { schema, batches })
    }
}

/// Rows per batch when reading a whole file into one table: the row count of the largest row group
/// read, so the table ends up with about one chunk per row group, as `pyarrow.parquet` produces.
///
/// One batch for the whole file would be fewer chunks, but a single array that large can overflow
/// the 32-bit offsets of string and list columns, which a row group (the writer's own unit of
/// size) does not.
pub(crate) fn table_batch_size(
    metadata: &ArrowReaderMetadata,
    row_group_ids: Option<&[usize]>,
) -> usize {
    let row_groups = metadata.metadata().row_groups();
    let num_rows = |idx: &usize| {
        row_groups
            .get(*idx)
            .map_or(0, |rg| usize::try_from(rg.num_rows()).unwrap_or(0))
    };
    let largest = match row_group_ids {
        Some(ids) => ids.iter().map(num_rows).max(),
        None => (0..row_groups.len()).map(|idx| num_rows(&idx)).max(),
    };
    largest.unwrap_or(0).max(1)
}

/// Open the local `file` at `path`, reading footer and pages from the same descriptor.
pub(crate) fn open_local(
    file: &ParquetFile,
    path: &Path,
) -> Result<(FileReader, ArrowReaderMetadata), DiscoParquetError> {
    let reader = FileReader::new(path.to_path_buf())?;
    let footer = match file.footer.get() {
        Some(footer) => footer,
        None => file.keep_footer(FileFooter {
            metadata: ArrowReaderMetadata::load(&reader, ArrowReaderOptions::default())?,
            tail: None,
            call: Duration::ZERO,
        }),
    };
    Ok((reader, footer.metadata.clone()))
}

impl ParquetDataset {
    /// Iterate over the batches of every file, in the order the files are listed.
    pub fn iter_row_batches(
        &self,
        options: ReadOptions,
    ) -> Result<RecordBatchIterator, DiscoParquetError> {
        let paths = self.files()?;
        let open_files = self.prefetch_files.saturating_add(1).min(paths.len());
        let limits = ReadLimits {
            read_ahead_batches: self
                .limits
                .read_ahead_batches
                .or(Some(DEFAULT_READ_AHEAD_BATCHES)),
            read_ahead_bytes: read_ahead_budget(self.limits.read_ahead_bytes, open_files),
            // The files open at once share the threads.
            max_concurrent_io_ops: Some((self.limits.decoders() / open_files.max(1)).max(1)),
        };
        Ok(RecordBatchIterator {
            paths,
            store: self.source.store().cloned(),
            limits,
            prefetch_files: self.prefetch_files,
            ..RecordBatchIterator::new(Arc::new(options), self.limits)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Instant;

    #[test]
    fn only_row_group_is_decoded_to_its_end_in_one_run() {
        use arrow::array::Int64Array;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let ids = Int64Array::from_iter_values(0..2000);
        let batch = RecordBatch::try_from_iter([("id", Arc::new(ids) as _)]).unwrap();
        let first_run = |rows_per_row_group, row_group_ids: Option<Vec<usize>>| {
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(rows_per_row_group))
                .build();
            let mut buffer = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut buffer, batch.schema(), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let data = Bytes::from(buffer);
            let metadata = ArrowReaderMetadata::load(&data, ArrowReaderOptions::default()).unwrap();
            let options = ReadOptions {
                row_group_ids,
                ..Default::default()
            };
            super::first_run(&metadata, &options)
        };
        assert_eq!(first_run(2000, None), ROWS_PER_RUN);
        assert_eq!(first_run(1000, Some(vec![1])), ROWS_PER_RUN);
        // Otherwise the first batch would wait for the second row group.
        assert_eq!(first_run(1000, None), 1000);
        assert_eq!(first_run(1500, Some(vec![1, 0])), 500);
    }

    #[test]
    fn waiting_consumer_makes_room_for_the_next_batch() {
        let (sender, messages) = unbounded_channel();
        let room = Arc::new(Semaphore::new(0));
        let mut batches = BackgroundBatches {
            messages,
            batches: Vec::new().into_iter(),
            room: Arc::clone(&room),
            waiting: false,
            task: Some(AbortOnDropHandle::new(spawn_blocking(|| ()))),
        };
        assert!(batches.poll(false).is_pending());
        assert_eq!(room.available_permits(), 0);

        let task_room = Arc::clone(&room);
        let task = thread::spawn(move || {
            let start = Instant::now();
            while task_room.available_permits() == 0 && start.elapsed() < Duration::from_secs(10) {
                thread::sleep(Duration::from_millis(1));
            }
            let permits = task_room.available_permits();
            for _ in 0..2 {
                let message =
                    Message::Batches(vec![Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))]);
                assert!(sender.send(message).is_ok());
            }
            permits
        });
        assert!(matches!(batches.poll(true), Poll::Ready(Some(Ok(_)))));
        assert_eq!(task.join().unwrap(), 1);
        // The message that was waited for makes no more room, but the one after it does.
        assert_eq!(room.available_permits(), 1);
        assert!(matches!(batches.poll(true), Poll::Ready(Some(Ok(_)))));
        assert_eq!(room.available_permits(), 2);
    }
}
