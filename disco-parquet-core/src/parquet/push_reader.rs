//! Reading a Parquet file from a [`SharedReadAt`] with arrow-rs' push decoder, in a few large reads.
//!
//! arrow-rs' synchronous reader pulls every page through [`parquet::file::reader::ChunkReader`]: a
//! buffered read for each page header and another for each page body. That is cheap for a local
//! file, but for a Python file object every read is a call into Python, and for one backed by a
//! network every call pays the latency again: thousands of calls for one file.
//!
//! The push decoder instead says which byte ranges it needs next, all column chunks of a row group
//! at once. [`Blocks`] reads those with one call, and with them those of small row groups that follow.
use crate::errors::DiscoParquetError;
use crate::storage::RemoteFile;
use crate::utils::metadata::{FOOTER_PREFETCH, footer_parser};
use crate::utils::read_at::SharedReadAt;
use bytes::Bytes;
use bytes::BytesMut;
use futures::stream::{self, StreamExt, TryStreamExt};
use object_store::path::Path as ObjectStorePath;
use object_store::{GetOptions, GetRange, ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::push_decoder::{ParquetPushDecoder, PlannedRange, ScanPlan};
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;
use std::collections::VecDeque;
use std::io;
use std::iter::Peekable;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio_util::task::AbortOnDropHandle;

/// Ranges at most this far apart are read in one go, the gap included.
///
/// The same as object_store's default for coalescing ranged requests: reading a little more is
/// cheaper than another call, whose cost (a round trip into Python, possibly over a network) is
/// fixed.
pub const MAX_COALESCE_GAP: u64 = object_store::OBJECT_STORE_COALESCE_DEFAULT;

/// Ranges are not merged beyond this, so that a large row group arrives over several connections:
/// each has a limited throughput.
const MAX_REQUEST: u64 = 8 * 1024 * 1024;

/// The same for a caller's source with fast calls, which are made one after another. glibc maps
/// anything above 32 MiB anew, and the page faults of that take as long as copying the data.
const MAX_READ: u64 = 24 * 1024 * 1024;

/// Small row groups of a caller's source are read together up to this size, or more if its calls are
/// slow, see [`COPIED_PER_NANOSECOND`].
pub(crate) const MIN_READ: u64 = 4 * 1024 * 1024;

/// What is copied about as fast as a fast call to a caller's source takes: row groups further apart
/// are not read together then, as the data between them is of columns nobody asked for.
pub(crate) const FAST_CALL_GAP: u64 = 256 * 1024;

/// The first read of a stream, for the first batches not to wait for much more data than they need.
/// Later ones grow by what was read before.
pub(crate) const FIRST_READ: u64 = 16 * 1024 * 1024;

/// About how fast memory is copied. Reads of a caller's source are as large as what could be copied
/// while a call to it takes, for the calls not to take most of the time.
pub(crate) const COPIED_PER_NANOSECOND: u64 = 8;

/// How many requests of a row group are made at once.
const MAX_REQUESTS: usize = 8;

/// Merge ranges at most `max_gap` apart, up to a size that depends on how far into them all it is.
fn merge_ranges(
    mut sorted: Vec<Range<u64>>,
    max_gap: u64,
    max_size: impl Fn(u64) -> u64,
) -> Vec<Range<u64>> {
    sorted.retain(|r| !r.is_empty());
    sorted.sort_unstable_by_key(|r| r.start);
    let start = sorted.first().map_or(0, |first| first.start);
    sorted.dedup_by(|range, last| {
        let near = range.start <= last.end.saturating_add(max_gap);
        if range.start < last.end || near && range.end - last.start <= max_size(last.start - start)
        {
            last.end = last.end.max(range.end);
            return true;
        }
        false
    });
    sorted
}

/// How much to read from a caller's source at once, see [`FileFooter::read_sizes`].
///
/// [`FileFooter::read_sizes`]: crate::parquet::parquet_file::FileFooter::read_sizes
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReadSizes {
    /// Of the first read. Later ones grow by what was read before.
    pub first: u64,
    pub largest: u64,
    /// Row groups at most this far apart are read together.
    pub gap: u64,
}

/// The data a read needs from a caller's source, in blocks: a row group or a part of it, or several
/// small ones.
///
/// Decoders of different columns take their parts of a block, which is dropped after the last one.
pub(crate) struct Blocks {
    source: SharedReadAt,
    /// Sorted by range, without overlaps.
    blocks: Mutex<Vec<Block>>,
}

struct Block {
    range: Range<u64>,
    data: Option<Bytes>,
    /// How many bytes are still to be taken.
    left: u64,
}

impl Block {
    /// The index of the block with all of `range`, or where to insert one.
    fn find(blocks: &[Self], range: &Range<u64>) -> Result<usize, usize> {
        let index = blocks.partition_point(|block| block.range.end <= range.start);
        match blocks.get(index) {
            Some(Self { range: whole, .. })
                if whole.start <= range.start && range.end <= whole.end =>
            {
                Ok(index)
            }
            _ => Err(index),
        }
    }
}

impl Blocks {
    /// `decoder` is one of all columns to read.
    pub(crate) fn new(
        source: SharedReadAt,
        decoder: &ParquetPushDecoder,
        sizes: ReadSizes,
    ) -> Self {
        let planned: Vec<_> = decoder.scan_plan().collect();
        let row_groups = planned
            .chunk_by(|a, b| a.row_group == b.row_group)
            .flat_map(|group| {
                let ranges: Vec<_> = group.iter().map(|planned| planned.range.clone()).collect();
                // Parts of about the same size, not a large one and a small rest.
                let bytes: u64 = ranges.iter().map(|range| range.end - range.start).sum();
                let parts = bytes.div_ceil(MAX_READ.max(sizes.largest)).max(1);
                let part = bytes / parts + MAX_COALESCE_GAP;
                merge_ranges(ranges, MAX_COALESCE_GAP, |_| part)
            });
        let ranges = merge_ranges(row_groups.collect(), sizes.gap, |before| {
            (sizes.first + before).min(sizes.largest)
        });
        let mut left = vec![0; ranges.len()];
        for PlannedRange { range, .. } in &planned {
            if let Some(index) = containing(&ranges, range) {
                left[index] += range.end - range.start;
            }
        }
        let blocks = ranges.into_iter().zip(left).map(|(range, left)| Block {
            range,
            data: None,
            left,
        });
        Self {
            source,
            blocks: Mutex::new(blocks.collect()),
        }
    }

    fn blocks(&self) -> MutexGuard<'_, Vec<Block>> {
        self.blocks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The bytes of all `ranges`, or `None` if some were not read yet.
    pub(crate) fn take(&self, ranges: &[Range<u64>]) -> Option<Vec<Bytes>> {
        let mut blocks = self.blocks();
        let data = ranges.iter().map(|range| {
            if range.is_empty() {
                return Some(Bytes::new());
            }
            let block = &blocks[Block::find(&blocks, range).ok()?];
            Some(slice(block.data.as_ref()?, block.range.start, range))
        });
        let data = data.collect::<Option<_>>()?;
        for range in ranges.iter().filter(|range| !range.is_empty()) {
            if let Ok(index) = Block::find(&blocks, range) {
                let block = &mut blocks[index];
                block.left = block.left.saturating_sub(range.end - range.start);
                if block.left == 0 {
                    block.data = None;
                }
            }
        }
        Some(data)
    }

    /// Read the blocks of `ranges`, unless they were read ahead.
    pub(crate) fn read(&self, ranges: &[Range<u64>]) -> io::Result<()> {
        for range in ranges.iter().filter(|range| !range.is_empty()) {
            let mut blocks = self.blocks();
            // The plan covers everything a decoder asks for. If not, read just that.
            let index = Block::find(&blocks, range).unwrap_or_else(|index| {
                let block = Block {
                    range: range.clone(),
                    data: None,
                    left: range.end - range.start,
                };
                blocks.insert(index, block);
                index
            });
            drop(blocks);
            self.read_block(index)?;
        }
        Ok(())
    }

    /// Read everything now.
    pub(crate) fn read_all(&self) -> io::Result<()> {
        let count = self.blocks().len();
        (0..count).try_for_each(|index| self.read_block(index))
    }

    /// Read the block after the one being decoded.
    pub(crate) fn read_ahead(&self) -> io::Result<()> {
        let blocks = self.blocks();
        let mut read = (0..blocks.len()).filter(|&index| blocks[index].data.is_some());
        if let (Some(index), None) = (read.next(), read.next())
            && blocks.get(index + 1).is_some_and(|next| next.left > 0)
        {
            drop(blocks);
            self.read_block(index + 1)?;
        }
        Ok(())
    }

    fn read_block(&self, index: usize) -> io::Result<()> {
        let range = match self.blocks().get(index) {
            Some(Block {
                range, data: None, ..
            }) => range.clone(),
            _ => return Ok(()),
        };
        let length = usize::try_from(range.end - range.start).expect("fits in memory");
        // Not under the lock, for decoders to go on.
        let data = self.source.bytes_at(range.start, length)?;
        self.blocks()[index].data = Some(data);
        Ok(())
    }
}

/// How many bytes of upcoming row groups [`ReadAhead`] fetches before the decoder asks for them, at
/// most. The group being decoded and the next one are fetched however large, so that fetching
/// always overlaps with decoding.
pub const READ_AHEAD_BYTES: u64 = 64 * 1024 * 1024;

/// How many row groups [`ReadAhead`] fetches at once, at most, the one being decoded included.
/// Small ones that follow each other count as one, which leaves half of [`READ_AHEAD_BYTES`] unused:
/// larger requests held more memory and were no faster.
pub const READ_AHEAD_ROW_GROUPS: usize = 8;

/// The data of one row group, or of several small ones, fetched from the store in the background.
struct Fetch {
    /// Sorted and non-overlapping, including the gaps the store would fetch anyway.
    ranges: Vec<Range<u64>>,
    bytes: u64,
    data: FetchState,
}

enum FetchState {
    Pending(AbortOnDropHandle<object_store::Result<Vec<Bytes>>>),
    Ready(Vec<Bytes>),
}

/// Find the containing run in a sorted, disjoint list.
fn containing(ranges: &[Range<u64>], range: &Range<u64>) -> Option<usize> {
    let index = ranges.partition_point(|r| r.end <= range.start);
    let run = ranges.get(index)?;
    (run.start <= range.start && range.end <= run.end).then_some(index)
}

/// The bytes of `range`, which lies within `data`, which starts at `start` in the file.
fn slice(data: &Bytes, start: u64, range: &Range<u64>) -> Bytes {
    let offset = |position| usize::try_from(position - start).expect("within the data");
    data.slice(offset(range.start)..offset(range.end))
}

impl Fetch {
    /// The bytes of `range`, if it lies within one of the fetched ranges, once fetched.
    async fn slice(&mut self, range: &Range<u64>) -> Result<Option<Bytes>, DiscoParquetError> {
        let Some(index) = containing(&self.ranges, range) else {
            return Ok(None);
        };
        if let FetchState::Pending(handle) = &mut self.data {
            self.data = FetchState::Ready(handle.await??);
        }
        let FetchState::Ready(data) = &self.data else {
            unreachable!("just made ready")
        };
        Ok(Some(slice(&data[index], self.ranges[index].start, range)))
    }
}

/// Fetches what a push decoder of a remote file will ask for before it asks, so that the next row
/// groups arrive while the current one is decoded.
///
/// Without it, every row group costs a round trip to the store on top of its transfer: a file of
/// 16 row groups at 20 ms of latency waits a third of a second for nothing. `ReadAhead` follows the
/// decoder's [`ScanPlan`] and keeps up to [`READ_AHEAD_ROW_GROUPS`] row groups, or runs of small
/// ones, and [`READ_AHEAD_BYTES`] beyond the current one, each with one `get_ranges` call.
pub struct ReadAhead {
    store: Arc<dyn ObjectStore>,
    path: ObjectStorePath,
    plan: Peekable<ScanPlan>,
    /// In the order the decoder reads them; the first is the one being decoded.
    fetches: VecDeque<Fetch>,
    /// The next group that didn't fit in a request or the budget. Keep its plan, not its data.
    deferred: Vec<Range<u64>>,
    budget: u64,
    /// The end of the file, fetched with the footer: what lies within is not fetched again.
    tail: Option<Tail>,
}

/// The end of a remote file, as [`read_remote_footer`] fetched it.
#[derive(Clone, Debug)]
pub struct Tail {
    /// Where in the file `data` starts.
    pub start: u64,
    pub data: Bytes,
}

impl Tail {
    /// The bytes of `range`, if it lies within the tail.
    fn slice(&self, range: &Range<u64>) -> Option<Bytes> {
        let end = self.start + self.data.len() as u64;
        (self.start <= range.start && range.end <= end)
            .then(|| slice(&self.data, self.start, range))
    }
}

/// Read the footer of a remote file with one request for its last [`FOOTER_PREFETCH`] bytes, or a
/// second if the footer is larger. Returns the bytes fetched too: for a file smaller than that,
/// they are the whole file, and [`ReadAhead`] then fetches nothing more.
///
/// # Errors
/// When the store fails, or the object holds no valid footer.
pub async fn read_remote_footer(
    store: &Arc<dyn ObjectStore>,
    path: &ObjectStorePath,
    options: &ArrowReaderOptions,
) -> Result<(ParquetMetaData, Tail), DiscoParquetError> {
    let request = |range| store.get_opts(path, GetOptions::new().with_range(Some(range)));
    let response = match request(GetRange::Suffix(FOOTER_PREFETCH)).await {
        // Azure cannot count from the end: ask for the size first.
        Err(object_store::Error::NotSupported { .. }) => {
            let size = store.head(path).await?.size;
            let range = size.saturating_sub(FOOTER_PREFETCH)..size;
            request(GetRange::Bounded(range)).await?
        }
        response => response?,
    };
    let size = response.meta.size;
    let mut start = response.range.start;
    let mut data = response.bytes().await?;
    loop {
        let mut parser = footer_parser(options);
        match parser.try_parse_sized(&data, size) {
            Ok(()) => return Ok((parser.finish()?, Tail { start, data })),
            Err(ParquetError::NeedMoreData(needed))
                if (needed as u64) > data.len() as u64 && (needed as u64) <= size =>
            {
                let new_start = size - needed as u64;
                let head = store.get_range(path, new_start..start).await?;
                let mut joined = BytesMut::with_capacity(needed);
                joined.extend_from_slice(&head);
                joined.extend_from_slice(&data);
                data = joined.freeze();
                start = new_start;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

impl ReadAhead {
    /// Start fetching the first row groups `decoder` will read, keeping at most `budget` bytes
    /// ahead of the row group being decoded.
    pub(crate) fn new(
        RemoteFile { store, path }: RemoteFile,
        decoder: &ParquetPushDecoder,
        tail: Option<Tail>,
        budget: u64,
    ) -> Self {
        let mut read_ahead = Self {
            store,
            path,
            plan: decoder.scan_plan().peekable(),
            fetches: VecDeque::new(),
            deferred: Vec::new(),
            budget,
            tail,
        };
        read_ahead.top_up();
        read_ahead
    }

    fn next_ranges(&mut self) -> Option<Vec<Range<u64>>> {
        if !self.deferred.is_empty() {
            return Some(std::mem::take(&mut self.deferred));
        }
        if self.tail.as_ref().is_some_and(|tail| tail.start == 0) {
            return None;
        }
        loop {
            let first = self.plan.next()?;
            let row_group = first.row_group;
            let mut planned = vec![first.range];
            while let Some(next) = self.plan.next_if(|next| next.row_group == row_group) {
                planned.push(next.range);
            }
            if let Some(tail) = &self.tail {
                planned.retain(|range| range.start < tail.start);
            }
            if !planned.is_empty() {
                return Some(merge_ranges(planned, MAX_COALESCE_GAP, |_| MAX_REQUEST));
            }
        }
    }

    /// Charge the entire next request before starting it, including coalesced gaps.
    fn top_up(&mut self) {
        let size = |ranges: &[Range<u64>]| ranges.iter().map(|r| r.end - r.start).sum::<u64>();
        let mut ahead: u64 = self.fetches.iter().skip(1).map(|fetch| fetch.bytes).sum();
        while self.fetches.len() < READ_AHEAD_ROW_GROUPS {
            let Some(mut ranges) = self.next_ranges() else {
                break;
            };
            let left = self.budget.saturating_sub(ahead);
            if self.fetches.len() > 1 && size(&ranges) > left {
                self.deferred = ranges;
                break;
            }
            // Small row groups share a request, or each would cost a round trip. Not the first,
            // which is waited for, nor if that fetched more of other columns than of these.
            let share = left.min(self.budget / (2 * READ_AHEAD_ROW_GROUPS) as u64);
            while !self.fetches.is_empty()
                && let Some(next) = self.next_ranges()
            {
                let gap = next[0].start.checked_sub(ranges[ranges.len() - 1].end);
                if gap.is_none_or(|gap| {
                    gap > size(&next) || size(&ranges) + gap + size(&next) > share
                }) {
                    self.deferred = next;
                    break;
                }
                ranges.extend(next);
                ranges = merge_ranges(ranges, MAX_COALESCE_GAP, |_| MAX_REQUEST);
            }
            let bytes = size(&ranges);
            if !self.fetches.is_empty() {
                ahead += bytes;
            }
            let store = Arc::clone(&self.store);
            let path = self.path.clone();
            let request = ranges.clone();
            let handle = tokio::spawn(async move {
                let requests = request
                    .into_iter()
                    .map(|range| store.get_range(&path, range));
                stream::iter(requests)
                    .buffered(MAX_REQUESTS)
                    .try_collect()
                    .await
            });
            self.fetches.push_back(Fetch {
                bytes,
                ranges,
                data: FetchState::Pending(AbortOnDropHandle::new(handle)),
            });
        }
    }

    /// The data of `requested`, the ranges of one `NeedsData` of the decoder.
    ///
    /// # Errors
    /// When the store fails.
    pub async fn get(&mut self, requested: &[Range<u64>]) -> Result<Vec<Bytes>, DiscoParquetError> {
        // The fetch the request falls into; those before it are of row groups decoded already.
        if let Some(first) = requested.iter().find(|range| !range.is_empty()) {
            if let Some(index) = self
                .fetches
                .iter()
                .position(|fetch| containing(&fetch.ranges, first).is_some())
            {
                self.fetches.drain(..index);
            } else if containing(&self.deferred, first).is_some() {
                self.fetches.clear();
            }
            self.top_up();
        }
        let mut data = Vec::with_capacity(requested.len());
        let mut missing = Vec::new();
        for (position, range) in requested.iter().enumerate() {
            let mut found = None;
            if range.is_empty() {
                found = Some(Bytes::new());
            } else if let Some(tail) = &self.tail {
                found = tail.slice(range);
            }
            for fetch in &mut self.fetches {
                if found.is_some() {
                    break;
                }
                found = fetch.slice(range).await?;
            }
            if found.is_none() {
                missing.push(position);
            }
            data.push(found.unwrap_or_default());
        }
        // Not in the plan: fetch now. The plan covers everything the decoder reads, so this only
        // happens if it does not.
        if !missing.is_empty() {
            let ranges: Vec<Range<u64>> = missing.iter().map(|&i| requested[i].clone()).collect();
            let fetched = self.store.get_ranges(&self.path, &ranges).await?;
            for (position, bytes) in missing.into_iter().zip(fetched) {
                data[position] = bytes;
            }
        }
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::record_data_reader::ReadOptions;
    use crate::utils::read_at::ReadAt;
    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use parquet::DecodeResult;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn coalescing_merges_close_and_overlapping_ranges() {
        assert_eq!(
            merge_ranges(
                vec![20..30, 0..10, 12..15, 100..110, 5..8, 40..40],
                2,
                |_| 1000
            ),
            vec![0..15, 20..30, 100..110]
        );
        assert_eq!(
            merge_ranges(vec![0..10, 11..20], 0, |_| 1000),
            vec![0..10, 11..20]
        );
        assert_eq!(merge_ranges(vec![0..10, 10..20], 0, |_| 1000), vec![0..20]);
        assert!(merge_ranges(vec![], 5, |_| 1000).is_empty());
        // Close ranges are not merged beyond the maximum size, but overlapping ones always are.
        assert_eq!(
            merge_ranges(vec![0..10, 10..20, 20..30, 25..50], 0, |_| 20),
            vec![0..20, 20..50]
        );
        // The size may grow: here to 10, 20 and 40.
        assert_eq!(
            merge_ranges((0..14).map(|i| i * 5..i * 5 + 5).collect(), 0, |before| 10
                + before),
            vec![0..10, 10..30, 30..70]
        );
    }

    /// A source over a buffer that counts its reads.
    struct Counting {
        data: Bytes,
        reads: AtomicUsize,
    }

    impl ReadAt for Counting {
        fn size(&self) -> u64 {
            self.data.len() as u64
        }

        fn bytes_at(&self, offset: u64, length: usize) -> io::Result<Bytes> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.data.bytes_at(offset, length)
        }
    }

    /// A Parquet file of `row_groups` row groups of 1000 rows, with a number and a string column.
    fn parquet_file(row_groups: usize) -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1000))
            .set_data_page_row_count_limit(100)
            .set_write_batch_size(100)
            .build();
        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, Arc::clone(&schema), Some(properties)).unwrap();
        let rows = i64::try_from(row_groups * 1000).unwrap();
        let ids = Int64Array::from_iter_values(0..rows);
        let names = StringArray::from_iter_values((0..rows).map(|id| format!("name-{id}")));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(names)]).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buffer)
    }

    #[test]
    fn small_row_groups_of_a_source_are_read_together() {
        let source = Arc::new(Counting {
            data: parquet_file(5),
            reads: AtomicUsize::new(0),
        });
        let file = crate::parquet::parquet_file::ParquetFile::from_reader(
            Arc::<Counting>::clone(&source),
            "<counting>",
        );
        let reader = file.iter_row_batches(ReadOptions::default()).unwrap();
        let rows: usize = reader.map(|batch| batch.unwrap().num_rows()).sum();
        assert_eq!(rows, 5000);
        // Pages of 100 rows: the synchronous reader made two reads per page, 100 per column.
        assert_eq!(source.reads.load(Ordering::Relaxed), 1 + 1);
    }

    #[test]
    fn data_between_row_groups_is_only_read_if_calls_are_slow() {
        use crate::parquet::parquet_file::FileFooter;
        use arrow::array::{ArrayRef, FixedSizeBinaryArray};
        use parquet::arrow::ProjectionMask;
        use parquet::arrow::arrow_reader::ArrowReaderMetadata;
        use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;
        use std::time::Duration;

        // Four row groups, with 400 KB of the other column between those of the first.
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..4000));
        let rows = (0..4000_u32).map(|i| [i.to_le_bytes(); 100].concat());
        let other: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(rows).unwrap());
        let batch = RecordBatch::try_from_iter([("id", ids), ("other", other)]).unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1000))
            .set_dictionary_enabled(false)
            .build();
        let mut buffer = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buffer, batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let data = Bytes::from(buffer);
        let metadata = ArrowReaderMetadata::load(&data, ArrowReaderOptions::default()).unwrap();

        let blocks = |columns: &[usize], call, budget| {
            let schema = metadata.metadata().file_metadata().schema_descr();
            let decoder = ParquetPushDecoderBuilder::new_with_metadata(metadata.clone())
                .with_projection(ProjectionMask::roots(schema, columns.iter().copied()))
                .build()
                .unwrap();
            let footer = FileFooter {
                metadata: metadata.clone(),
                tail: None,
                call,
            };
            let source = Arc::new(data.clone());
            let blocks = Blocks::new(source, &decoder, footer.read_sizes(budget));
            blocks.blocks().len()
        };
        let (fast, slow) = (Duration::from_micros(10), Duration::from_millis(20));
        assert_eq!(blocks(&[0], fast, READ_AHEAD_BYTES), 4);
        assert_eq!(blocks(&[0, 1], fast, READ_AHEAD_BYTES), 1);
        // Whether calls are slow does not depend on how much may be read ahead.
        assert_eq!(blocks(&[0], slow, READ_AHEAD_BYTES), 1);
        assert_eq!(blocks(&[0], slow, 0), 1);
    }

    #[test]
    fn blocks_are_read_once_and_dropped_after_their_last_part() {
        let block = |range: Range<u64>| Block {
            left: range.end - range.start,
            range,
            data: None,
        };
        let source = Arc::new(Counting {
            data: Bytes::from((0..=255).cycle().take(1000).collect::<Vec<u8>>()),
            reads: AtomicUsize::new(0),
        });
        let reads = || source.reads.load(Ordering::Relaxed);
        let blocks = Blocks {
            source: Arc::<Counting>::clone(&source) as SharedReadAt,
            blocks: Mutex::new(vec![block(0..100), block(100..200), block(300..400)]),
        };
        let one = |range: Range<u64>| [range];
        assert!(blocks.take(&one(0..10)).is_none());
        blocks.read(&[0..10, 20..30, 7..7]).unwrap();
        assert_eq!(reads(), 1);
        // The next block, but not the one after it.
        blocks.read_ahead().unwrap();
        blocks.read_ahead().unwrap();
        assert_eq!(reads(), 2);
        // All or nothing.
        assert!(blocks.take(&[0..60, 300..310]).is_none());
        assert_eq!(blocks.take(&[0..60, 100..101]).unwrap()[1], [100][..]);
        assert_eq!(blocks.take(&[60..100, 5..5]).unwrap()[0].len(), 40);
        assert!(blocks.take(&one(0..10)).is_none());
        // What was not planned is read on its own.
        blocks.read(&one(190..210)).unwrap();
        assert_eq!(blocks.take(&one(190..210)).unwrap()[0].len(), 20);
        blocks.read(&one(250..260)).unwrap();
        assert_eq!(blocks.take(&one(250..260)).unwrap()[0][0], 250);
    }

    #[test]
    fn a_footer_larger_than_the_first_read_costs_one_more_read() {
        let source = Arc::new(Counting {
            data: parquet_file(1),
            reads: AtomicUsize::new(0),
        });
        let shared = Arc::<Counting>::clone(&source) as SharedReadAt;
        let small = crate::utils::metadata::read_footer(&shared, &Default::default())
            .unwrap()
            .0;
        assert_eq!(small.file_metadata().num_rows(), 1000);
        assert_eq!(source.reads.load(Ordering::Relaxed), 1);

        // 2000 row groups make a footer of several hundred KiB, beyond the first read.
        let wide = Arc::new(Counting {
            data: parquet_file(2000),
            reads: AtomicUsize::new(0),
        });
        let shared = Arc::<Counting>::clone(&wide) as SharedReadAt;
        let metadata = crate::utils::metadata::read_footer(&shared, &Default::default())
            .unwrap()
            .0;
        assert_eq!(metadata.num_row_groups(), 2000);
        assert_eq!(wide.reads.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn remote_row_groups_are_fetched_ahead() {
        use crate::parquet::parquet_file::ParquetFile;
        use crate::storage::RemoteFile;
        use crate::utils::runtime::block_on;
        use object_store::memory::InMemory;
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        use object_store::{ObjectStoreExt, PutPayload};
        use std::time::{Duration, Instant};

        let data = parquet_file(8);
        let memory = InMemory::new();
        block_on(memory.put(&ObjectStorePath::from("f.parquet"), PutPayload::from(data))).unwrap();
        let store = ThrottledStore::new(
            memory,
            ThrottleConfig {
                wait_get_per_call: Duration::from_millis(100),
                ..ThrottleConfig::default()
            },
        );
        let file = ParquetFile::from_remote(RemoteFile {
            store: Arc::new(store),
            path: "f.parquet".into(),
        });

        let start = Instant::now();
        let read = file.read_all(ReadOptions::default()).unwrap();
        let elapsed = start.elapsed();
        let rows: usize = read.batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 8000);
        // One after the other, the footer and the 8 row groups would take 900 ms at least; with
        // the row groups fetched together, about 200 ms.
        assert!(
            elapsed < Duration::from_millis(600),
            "the read took {elapsed:?}"
        );
    }

    /// A store that counts the GET requests made of it.
    #[derive(Debug)]
    struct CountingStore {
        inner: object_store::memory::InMemory,
        gets: std::sync::atomic::AtomicUsize,
        /// Refuse suffix requests, as Azure does.
        no_suffix: bool,
        panics: bool,
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &ObjectStorePath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjectStorePath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjectStorePath,
            options: GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            assert!(!self.panics, "a bug");
            if self.no_suffix && matches!(options.range, Some(GetRange::Suffix(_))) {
                let source = "no suffix requests".into();
                return Err(object_store::Error::NotSupported { source });
            }
            self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectStorePath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&ObjectStorePath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectStorePath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjectStorePath,
            to: &ObjectStorePath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Store `data` remotely, counting the requests made.
    fn counting_file(
        data: Bytes,
    ) -> (
        crate::parquet::parquet_file::ParquetFile,
        Arc<CountingStore>,
    ) {
        file_in_store(data, false, false)
    }

    fn file_in_store(
        data: Bytes,
        no_suffix: bool,
        panics: bool,
    ) -> (
        crate::parquet::parquet_file::ParquetFile,
        Arc<CountingStore>,
    ) {
        use crate::parquet::parquet_file::ParquetFile;
        use crate::storage::RemoteFile;
        use crate::utils::runtime::block_on;

        let store = Arc::new(CountingStore {
            inner: object_store::memory::InMemory::new(),
            gets: std::sync::atomic::AtomicUsize::new(0),
            no_suffix,
            panics,
        });
        let path = ObjectStorePath::from("f.parquet");
        block_on(store.put(&path, object_store::PutPayload::from(data))).unwrap();
        let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
        let file = ParquetFile::from_remote(RemoteFile {
            store: store_dyn,
            path,
        });
        (file, store)
    }

    #[test]
    fn a_store_without_suffix_requests_is_read() {
        for row_groups in [1, 2000] {
            let (file, _) = file_in_store(parquet_file(row_groups), true, false);
            let read = file.read_all(ReadOptions::default()).unwrap();
            let rows: usize = read.batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(rows, row_groups * 1000);
        }
    }

    #[test]
    fn a_panic_in_the_background_is_not_the_end_of_the_file() {
        let (file, _) = file_in_store(parquet_file(1), false, true);
        let mut batches = file.iter_row_batches(ReadOptions::default()).unwrap();
        assert!(batches.next().unwrap().is_err());
        assert!(batches.next().is_none());
    }

    #[test]
    fn small_remote_file_is_read_with_one_request() {
        let data = parquet_file(2);
        assert!((data.len() as u64) < FOOTER_PREFETCH);
        let (mut file, store) = counting_file(data);
        let table = file.read_all(ReadOptions::default()).unwrap();
        assert_eq!(
            table
                .batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            2000
        );
        assert_eq!(store.gets.load(Ordering::SeqCst), 1);
        file.clear_metadata_cache();
        let rows: usize = file
            .iter_row_batches(ReadOptions::default())
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .sum();
        assert_eq!(rows, 2000);
        assert_eq!(file.metadata().unwrap().num_rows, 2000);
        file.read_all(ReadOptions::default()).unwrap();
        assert_eq!(store.gets.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_deferred_group_is_fetched_once_when_needed() {
        use crate::utils::runtime::block_on;
        use parquet::arrow::push_decoder::ParquetPushDecoderBuilder;

        let (file, store) = counting_file(parquet_file(6));
        let mut decoder =
            ParquetPushDecoderBuilder::new_with_metadata(file.reader_metadata().unwrap())
                .build()
                .unwrap();
        block_on(async {
            // Deliberately omit the tail and allow no speculative bytes: each group must be
            // fetched exactly once, and the next one still while the current one is decoded.
            let mut reader = ReadAhead::new(
                RemoteFile {
                    store: Arc::<CountingStore>::clone(&store),
                    path: "f.parquet".into(),
                },
                &decoder,
                None,
                0,
            );
            let mut rows = 0;
            loop {
                match decoder.try_decode().unwrap() {
                    DecodeResult::Finished => break,
                    DecodeResult::Data(batch) => rows += batch.num_rows(),
                    DecodeResult::NeedsData(ranges) => {
                        assert!(reader.fetches.len() <= 2);
                        let data = reader.get(&ranges).await.unwrap();
                        decoder.push_ranges(ranges, data).unwrap();
                    }
                }
            }
            assert_eq!(rows, 6000);
        });
        assert_eq!(store.gets.load(Ordering::SeqCst), 1 + 6);
    }

    #[test]
    fn a_failed_file_stops_scheduling_the_rest_of_the_dataset() {
        use crate::parquet::parquet_dataset::ParquetDataset;
        use crate::utils::runtime::block_on;
        let (_, store) = counting_file(parquet_file(1));
        for i in 0..10 {
            let key = ObjectStorePath::from(format!("broken/{i}.parquet"));
            block_on(store.put(&key, "not parquet".into())).unwrap();
        }
        let mut dataset = ParquetDataset::from_remote(
            Arc::<CountingStore>::clone(&store),
            "broken/".into(),
            None,
            None,
        );
        dataset.limits.max_concurrent_io_ops = Some(2);
        assert!(dataset.read_all(&ReadOptions::default()).is_err());
        // At most what the footer window and the part window hold, not all ten files.
        let gets = store.gets.load(Ordering::SeqCst);
        assert!((1..=4).contains(&gets), "{gets}");
    }

    #[test]
    fn page_indexes_are_read_from_every_source() {
        use crate::parquet::parquet_file::ParquetFile;
        use parquet::file::metadata::PageIndexPolicy;

        let data = parquet_file(2);
        let (mut remote, _) = counting_file(data.clone());
        let mut buffer = ParquetFile::from_bytes(data.to_vec(), "<bytes>");
        for file in [&mut remote, &mut buffer] {
            let required = Some(PageIndexPolicy::Required);
            file.populate_metadata_cache(required, required).unwrap();
            let metadata = file.reader_metadata().unwrap();
            assert!(metadata.metadata().page_index().is_some());
        }
    }

    #[test]
    fn remote_footer_beyond_the_first_request_is_read() {
        // A footer of several hundred KiB: the footer takes a second request.
        let (file, store) = counting_file(parquet_file(2000));
        let rows: usize = file
            .iter_row_batches(ReadOptions::default())
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .sum();
        assert_eq!(rows, 2_000_000);
        // The first row group on its own, the others together, 4 MiB at a time.
        let gets = store.gets.load(Ordering::SeqCst);
        assert!((4..=20).contains(&gets), "{gets} requests");
    }

    #[test]
    fn row_groups_are_not_fetched_together_for_what_lies_between() {
        let (file, store) = counting_file(parquet_file(2000));
        let options = ReadOptions {
            // Numbers of 8 bytes between strings of several times that.
            column_names: Some(vec!["id".to_owned()]),
            // Not in file order.
            row_group_ids: Some(vec![7, 3, 5]),
            ..ReadOptions::default()
        };
        let ids: Vec<i64> = file
            .iter_row_batches(options)
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
                ids.unwrap().values().to_vec()
            })
            .collect();
        let expected: Vec<i64> = [7, 3, 5]
            .iter()
            .flat_map(|group| group * 1000..(group + 1) * 1000)
            .collect();
        assert_eq!(ids, expected);
        assert_eq!(store.gets.load(Ordering::SeqCst), 2 + 3);
    }
}
