use parquet::basic::Compression;
use parquet::file::properties::WriterVersion;
use std::num::NonZeroUsize;

pub const DEFAULT_METADATA_FILE_NAME: &str = "_metadata";
pub const DEFAULT_PARQUET_FILE_EXTENSION: &str = "parquet";
pub const DEFAULT_MAX_CONCURRENT_IO_OPS: usize = 100;
pub const DEFAULT_BATCH_SIZE: usize = 1024;
pub const DEFAULT_READ_AHEAD_BATCHES: usize = 1;
/// How many files of a remote dataset iteration opens ahead of the one being read. Each costs at
/// most one decoded batch and [`crate::parquet::push_reader::READ_AHEAD_BYTES`] of fetched data;
/// for many small files on storage with latency, it is what keeps the reads from going one round
/// trip after another.
pub const DEFAULT_PREFETCH_FILES: usize = 4;
pub const MAX_BATCH_SIZE: usize = usize::MAX;

pub const DEFAULT_NUM_ROWS_PER_ROW_GROUP: NonZeroUsize = NonZeroUsize::new(5120).unwrap();
pub const DEFAULT_NUM_ROWS_PER_FILE: NonZeroUsize =
    NonZeroUsize::new(DEFAULT_NUM_ROWS_PER_ROW_GROUP.get() * 256).unwrap();

pub const DEFAULT_COMPRESSION: Compression = Compression::SNAPPY;
pub const DEFAULT_STATISTICS_TRUNCATE_LENGTH: NonZeroUsize = NonZeroUsize::new(1024).unwrap();
pub const DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH: NonZeroUsize = NonZeroUsize::new(1024).unwrap();
pub const DEFAULT_WRITER_VERSION: WriterVersion = WriterVersion::PARQUET_2_0;
