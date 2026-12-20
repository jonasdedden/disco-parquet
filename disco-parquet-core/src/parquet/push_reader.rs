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
use parquet::DecodeResult;
use parquet::arrow::push_decoder::ParquetPushDecoder;
use std::ops::Range;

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
}
