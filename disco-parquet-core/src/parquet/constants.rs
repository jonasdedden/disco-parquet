use parquet::basic::Compression;
use parquet::file::properties::WriterVersion;
use std::num::NonZeroUsize;

pub const DEFAULT_METADATA_FILE_NAME: &str = "_metadata";
pub const DEFAULT_PARQUET_FILE_EXTENSION: &str = "parquet";
pub const DEFAULT_MAX_CONCURRENT_IO_OPS: usize = 100;
pub const DEFAULT_BATCH_SIZE: usize = 1024;
pub const DEFAULT_READ_AHEAD_BATCHES: usize = 1;
/// How many additional files a remote dataset iterator opens. Each needs its current row group;
/// the files share the budget for speculative row groups.
pub const DEFAULT_PREFETCH_FILES: usize = 4;
/// How many additional files a local dataset iterator decodes ahead. Opening a local file is
/// cheap, and every file decoded ahead keeps a thread busy, with its share of the allocator's
/// memory: about 25 MiB each when reading 8 files of 1 M rows.
pub const DEFAULT_LOCAL_PREFETCH_FILES: usize = 1;
pub const MAX_BATCH_SIZE: usize = usize::MAX;

pub const DEFAULT_NUM_ROWS_PER_ROW_GROUP: NonZeroUsize = NonZeroUsize::new(5120).unwrap();
pub const DEFAULT_NUM_ROWS_PER_FILE: NonZeroUsize =
    NonZeroUsize::new(DEFAULT_NUM_ROWS_PER_ROW_GROUP.get() * 256).unwrap();

pub const DEFAULT_COMPRESSION: Compression = Compression::SNAPPY;
pub const DEFAULT_STATISTICS_TRUNCATE_LENGTH: NonZeroUsize = NonZeroUsize::new(1024).unwrap();
pub const DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH: NonZeroUsize = NonZeroUsize::new(1024).unwrap();
pub const DEFAULT_WRITER_VERSION: WriterVersion = WriterVersion::PARQUET_2_0;
