//! Reading a Parquet file from a [`SharedReadAt`] with arrow-rs' push decoder, in a few large reads.
//!
//! arrow-rs' synchronous reader pulls every page through [`parquet::file::reader::ChunkReader`]: a
//! buffered read for each page header and another for each page body. That is cheap for a local
//! file, but for a Python file object every read is a call into Python, and for one backed by a
//! network every call pays the latency again: thousands of calls for one file.
//!
//! The push decoder instead says which byte ranges it needs next, all column chunks of a row group
//! at once. [`RangeSource`] reads them with one call per run of adjacent or nearby ranges, so a
//! whole file costs about one read per row group, as with pyarrow.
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
use parquet::arrow::push_decoder::{ParquetPushDecoder, ScanPlan};
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;
use std::collections::VecDeque;
use std::iter::Peekable;
use std::ops::Range;
use std::sync::Arc;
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

/// How many requests of a row group are made at once.
const MAX_REQUESTS: usize = 8;

fn merge_ranges(mut sorted: Vec<Range<u64>>, max_gap: u64, max_size: u64) -> Vec<Range<u64>> {
    sorted.retain(|r| !r.is_empty());
    sorted.sort_unstable_by_key(|r| r.start);
    sorted.dedup_by(|range, last| {
        let near = range.start <= last.end.saturating_add(max_gap);
        if range.start < last.end || near && range.end - last.start <= max_size {
            last.end = last.end.max(range.end);
            return true;
        }
        false
    });
    sorted
}

/// Read `ranges` from `source`, one read per run of nearby ranges, and return each range's bytes
/// (slices of the runs read, not copies).
fn read_ranges(source: &SharedReadAt, ranges: &[Range<u64>]) -> std::io::Result<Vec<Bytes>> {
    let read = |run: Range<u64>| {
        std::future::ready(source.bytes_at(run.start, (run.end - run.start) as usize))
    };
    futures::executor::block_on(object_store::coalesce_ranges(
        ranges,
        read,
        MAX_COALESCE_GAP,
    ))
}

/// Where a push decoder's data comes from.
pub(crate) enum RangeSource {
    /// A buffer or a caller's file object, read on the current thread with [`read_ranges`].
    Reader(SharedReadAt),
    Remote(ReadAhead),
}

impl RangeSource {
    pub(crate) async fn get(
        &mut self,
        ranges: &[Range<u64>],
    ) -> Result<Vec<Bytes>, DiscoParquetError> {
        match self {
            Self::Reader(reader) => Ok(read_ranges(reader, ranges)?),
            Self::Remote(read_ahead) => read_ahead.get(ranges).await,
        }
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
        let offset = usize::try_from(range.start - self.ranges[index].start).expect("in range");
        let length = usize::try_from(range.end - range.start).expect("in range");
        Ok(Some(data[index].slice(offset..offset + length)))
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
        (self.start <= range.start && range.end <= end).then(|| {
            let offset = usize::try_from(range.start - self.start).expect("within the tail");
            let length = usize::try_from(range.end - range.start).expect("within the tail");
            self.data.slice(offset..offset + length)
        })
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
                return Some(merge_ranges(planned, MAX_COALESCE_GAP, MAX_REQUEST));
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
                ranges = merge_ranges(ranges, MAX_COALESCE_GAP, MAX_REQUEST);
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
            merge_ranges(vec![20..30, 0..10, 12..15, 100..110, 5..8, 40..40], 2, 1000),
            vec![0..15, 20..30, 100..110]
        );
        assert_eq!(
            merge_ranges(vec![0..10, 11..20], 0, 1000),
            vec![0..10, 11..20]
        );
        assert_eq!(merge_ranges(vec![0..10, 10..20], 0, 1000), vec![0..20]);
        assert!(merge_ranges(vec![], 5, 1000).is_empty());
        // Close ranges are not merged beyond the maximum size, but overlapping ones always are.
        assert_eq!(
            merge_ranges(vec![0..10, 10..20, 20..30, 25..50], 0, 20),
            vec![0..20, 20..50]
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

    #[test]
    fn nearby_ranges_are_read_at_once_and_sliced() {
        let data = Bytes::from((0..=255u8).cycle().take(10_000).collect::<Vec<_>>());
        let source = Arc::new(Counting {
            data: data.clone(),
            reads: AtomicUsize::new(0),
        });
        let shared = Arc::<Counting>::clone(&source) as SharedReadAt;
        let ranges = [100..200, 0..50, 210..300, 9_000..9_100, 150..160, 7..7];
        let got = read_ranges(&shared, &ranges).unwrap();
        for (range, bytes) in ranges.iter().zip(&got) {
            assert_eq!(bytes, &data.slice(range.start as usize..range.end as usize));
        }
        // 0..300 and 9_000..9_100 are within the gap of each other: one read.
        assert_eq!(source.reads.load(Ordering::Relaxed), 1);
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
    fn a_file_is_read_with_one_read_for_the_footer_and_one_per_row_group() {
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
        assert_eq!(source.reads.load(Ordering::Relaxed), 1 + 5);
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
