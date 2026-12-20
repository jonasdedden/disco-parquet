//! Reading a Parquet file from a [`SharedReadAt`] with arrow-rs' push decoder, in a few large reads.
//!
//! arrow-rs' synchronous reader pulls every page through [`parquet::file::reader::ChunkReader`]: a
//! buffered read for each page header and another for each page body. That is cheap for a local
//! file, but for a Python file object every read is a call into Python, and for one backed by a
//! network every call pays the latency again: thousands of calls for one file.
//!
//! The push decoder instead says which byte ranges it needs next, all column chunks of a row group
//! at once. [`PushReader`] reads them with one call per run of adjacent or nearby ranges, so a
//! whole file costs about one read per row group, as with pyarrow.
use crate::errors::DiscoParquetError;
use crate::utils::read_at::SharedReadAt;
use arrow::array::RecordBatch;
use bytes::Bytes;
use object_store::ObjectStore;
use object_store::path::Path as ObjectStorePath;
use parquet::DecodeResult;
use parquet::arrow::push_decoder::{ParquetPushDecoder, ScanPlan};
use std::collections::VecDeque;
use std::iter::Peekable;
use std::ops::Range;
use std::sync::Arc;
use tokio::task::JoinHandle;

/// Ranges at most this far apart are read in one go, the gap included.
///
/// The same as object_store's default for coalescing ranged requests: reading a little more is
/// cheaper than another call, whose cost (a round trip into Python, possibly over a network) is
/// fixed.
pub const MAX_COALESCE_GAP: u64 = 1024 * 1024;

/// `ranges`, sorted and merged where they overlap or are at most `max_gap` apart.
pub fn coalesce_ranges(ranges: &[Range<u64>], max_gap: u64) -> Vec<Range<u64>> {
    let mut sorted: Vec<Range<u64>> = ranges.iter().filter(|r| !r.is_empty()).cloned().collect();
    sorted.sort_unstable_by_key(|r| r.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(sorted.len());
    for range in sorted {
        match merged.last_mut() {
            Some(last) if range.start <= last.end.saturating_add(max_gap) => {
                last.end = last.end.max(range.end);
            }
            _ => merged.push(range),
        }
    }
    merged
}

/// Read `ranges` from `source`, one read per run of nearby ranges, and return each range's bytes
/// (slices of the runs read, not copies).
pub fn read_ranges(
    source: &SharedReadAt,
    ranges: &[Range<u64>],
) -> Result<Vec<Bytes>, DiscoParquetError> {
    let runs = coalesce_ranges(ranges, MAX_COALESCE_GAP);
    let fetched = runs
        .iter()
        .map(|run| {
            let length = usize::try_from(run.end - run.start).map_err(|_| {
                DiscoParquetError::InvalidParameters(format!("range {run:?} is too large"))
            })?;
            Ok((run.start, source.bytes_at(run.start, length)?))
        })
        .collect::<Result<Vec<(u64, Bytes)>, DiscoParquetError>>()?;
    Ok(ranges
        .iter()
        .map(|range| {
            if range.is_empty() {
                return Bytes::new();
            }
            // Every non-empty range lies within exactly one run: the runs cover all ranges and are
            // separated by gaps.
            let (start, data) = fetched
                .iter()
                .rfind(|(start, _)| *start <= range.start)
                .expect("the runs cover every range");
            let offset = usize::try_from(range.start - start).expect("within a run");
            let length = usize::try_from(range.end - range.start).expect("within a run");
            data.slice(offset..offset + length)
        })
        .collect())
}

/// Decodes record batches with a [`ParquetPushDecoder`], reading the data it asks for from a
/// [`SharedReadAt`] with [`read_ranges`].
pub struct PushReader {
    decoder: ParquetPushDecoder,
    source: SharedReadAt,
    /// Set once the decoder failed or finished; it is not asked again.
    done: bool,
}

impl PushReader {
    pub const fn new(decoder: ParquetPushDecoder, source: SharedReadAt) -> Self {
        Self {
            decoder,
            source,
            done: false,
        }
    }

    fn next_batch(&mut self) -> Result<Option<RecordBatch>, DiscoParquetError> {
        loop {
            match self.decoder.try_decode()? {
                DecodeResult::Data(batch) => return Ok(Some(batch)),
                DecodeResult::Finished => return Ok(None),
                DecodeResult::NeedsData(ranges) => {
                    let data = read_ranges(&self.source, &ranges)?;
                    self.decoder.push_ranges(ranges, data)?;
                }
            }
        }
    }
}

impl Iterator for PushReader {
    type Item = Result<RecordBatch, DiscoParquetError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let result = self.next_batch().transpose();
        if !matches!(result, Some(Ok(_))) {
            self.done = true;
        }
        result
    }
}

/// How many bytes of upcoming row groups [`ReadAhead`] fetches before the decoder asks for them, at
/// most. It always fetches the next row group, however large.
pub const READ_AHEAD_BYTES: u64 = 64 * 1024 * 1024;

/// How many row groups [`ReadAhead`] fetches at once, at most, the one being decoded included.
pub const READ_AHEAD_ROW_GROUPS: usize = 8;

/// The data of one row group, fetched from the store in the background.
struct Fetch {
    /// Sorted and non-overlapping: the planned ranges of the row group, merged where adjacent.
    ranges: Vec<Range<u64>>,
    bytes: u64,
    data: FetchState,
}

enum FetchState {
    Pending(JoinHandle<object_store::Result<Vec<Bytes>>>),
    Ready(Vec<Bytes>),
}

impl Fetch {
    /// The bytes of `range`, if it lies within one of the fetched ranges, once fetched.
    async fn slice(&mut self, range: &Range<u64>) -> Result<Option<Bytes>, DiscoParquetError> {
        let Some(index) = self
            .ranges
            .iter()
            .position(|fetched| fetched.start <= range.start && range.end <= fetched.end)
        else {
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

impl Drop for Fetch {
    fn drop(&mut self) {
        if let FetchState::Pending(handle) = &self.data {
            handle.abort();
        }
    }
}

/// Fetches what a push decoder of a remote file will ask for before it asks, so that the next row
/// groups arrive while the current one is decoded.
///
/// Without it, every row group costs a round trip to the store on top of its transfer: a file of
/// 16 row groups at 20 ms of latency waits a third of a second for nothing. `ReadAhead` follows the
/// decoder's [`ScanPlan`] and keeps up to [`READ_AHEAD_ROW_GROUPS`] row groups and
/// [`READ_AHEAD_BYTES`] in flight, each row group with one `get_ranges` call, which coalesces
/// nearby ranges and fetches the rest concurrently.
pub struct ReadAhead {
    store: Arc<dyn ObjectStore>,
    path: ObjectStorePath,
    plan: Peekable<ScanPlan>,
    /// In the order the decoder reads them; the first is the one being decoded.
    fetches: VecDeque<Fetch>,
}

impl ReadAhead {
    /// Start fetching the first row groups `decoder` will read.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        path: ObjectStorePath,
        decoder: &ParquetPushDecoder,
    ) -> Self {
        let mut read_ahead = Self {
            store,
            path,
            plan: decoder.scan_plan().peekable(),
            fetches: VecDeque::new(),
        };
        read_ahead.top_up();
        read_ahead
    }

    /// Start fetching more row groups, as far as the limits allow.
    fn top_up(&mut self) {
        loop {
            let in_flight: u64 = self.fetches.iter().map(|fetch| fetch.bytes).sum();
            let room = self.fetches.len() < 2
                || (self.fetches.len() < READ_AHEAD_ROW_GROUPS && in_flight < READ_AHEAD_BYTES);
            if !room {
                return;
            }
            let Some(first) = self.plan.next() else {
                return;
            };
            let row_group = first.row_group;
            let mut planned = vec![first.range];
            while let Some(next) = self.plan.next_if(|next| next.row_group == row_group) {
                planned.push(next.range);
            }
            let ranges = coalesce_ranges(&planned, 0);
            let store = Arc::clone(&self.store);
            let path = self.path.clone();
            let request = ranges.clone();
            let handle = tokio::spawn(async move { store.get_ranges(&path, &request).await });
            self.fetches.push_back(Fetch {
                bytes: ranges.iter().map(|range| range.end - range.start).sum(),
                ranges,
                data: FetchState::Pending(handle),
            });
        }
    }

    /// The data of `requested`, the ranges of one `NeedsData` of the decoder.
    ///
    /// # Errors
    /// When the store fails.
    pub async fn get(&mut self, requested: &[Range<u64>]) -> Result<Vec<Bytes>, DiscoParquetError> {
        // The fetch the request falls into; those before it are of row groups decoded already.
        if let Some(first) = requested.iter().find(|range| !range.is_empty())
            && let Some(index) = self.fetches.iter().position(|fetch| {
                fetch
                    .ranges
                    .iter()
                    .any(|fetched| fetched.start <= first.start && first.end <= fetched.end)
            })
        {
            self.fetches.drain(..index);
        }
        let mut data = Vec::with_capacity(requested.len());
        let mut missing = Vec::new();
        for (position, range) in requested.iter().enumerate() {
            let mut found = None;
            if range.is_empty() {
                found = Some(Bytes::new());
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
        self.top_up();
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::record_data_reader::{LocalFileRecordBatchReader, ReadOptions};
    use crate::utils::read_at::ReadAt;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::io;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn coalescing_merges_close_and_overlapping_ranges() {
        assert_eq!(
            coalesce_ranges(&[20..30, 0..10, 12..15, 100..110, 5..8, 40..40], 2),
            vec![0..15, 20..30, 100..110]
        );
        assert_eq!(coalesce_ranges(&[0..10, 11..20], 0), vec![0..10, 11..20]);
        assert_eq!(coalesce_ranges(&[0..10, 10..20], 0), vec![0..20]);
        assert!(coalesce_ranges(&[], 5).is_empty());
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

        fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.data.read_at(offset, buf)
        }
    }

    #[test]
    fn nearby_ranges_are_read_at_once_and_sliced() {
        let data = Bytes::from((0..=255u8).cycle().take(10_000).collect::<Vec<_>>());
        let source = Arc::new(Counting {
            data: data.clone(),
            reads: AtomicUsize::new(0),
        });
        let shared = SharedReadAt::from_arc(Arc::<Counting>::clone(&source));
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
        let reader = LocalFileRecordBatchReader::try_from_reader(
            SharedReadAt::from_arc(Arc::<Counting>::clone(&source)),
            None,
            Arc::new(ReadOptions::default()),
        )
        .unwrap();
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
        let shared = SharedReadAt::from_arc(Arc::<Counting>::clone(&source));
        let small = crate::utils::metadata::read_footer(&shared).unwrap();
        assert_eq!(small.file_metadata().num_rows(), 1000);
        assert_eq!(source.reads.load(Ordering::Relaxed), 1);

        // 2000 row groups make a footer of several hundred KiB, beyond the first read.
        let wide = Arc::new(Counting {
            data: parquet_file(2000),
            reads: AtomicUsize::new(0),
        });
        let shared = SharedReadAt::from_arc(Arc::<Counting>::clone(&wide));
        let metadata = crate::utils::metadata::read_footer(&shared).unwrap();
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
        let length = data.len() as u64;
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
            path: String::from("f.parquet"),
            content_length: Some(length),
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
}
