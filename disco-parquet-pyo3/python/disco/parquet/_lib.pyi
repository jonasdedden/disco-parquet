"""
`disco.parquet` is a package offering both readers and writers for individual Parquet files
as well as Parquet datasets (directories of parquet files).

This package is written in pure Rust, and its main intention is to be as small as possible in
terms of resource footprint, specifically RAM consumption. Performance is only of
second-highest importance as we're mostly single-threaded right now.

While we right now are hardcoded to `pyarrow.RecordBatch` as our main means for input
and output interactions with Python, in the long term we aim to support the general PyCapsule
(https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html) interface, which
would allow us to interact with a broad array of other tools and frameworks (notable mentions
are `numpy`, `pandas`, `polars` and others) without having to do a roundtrip through `pyarrow`.
"""

from collections.abc import Sequence
from os import PathLike
from pathlib import Path
from typing import IO, Any, Final, final

from pyarrow import Array, Field, RecordBatch, Schema, Table

from disco.parquet.protocols import ArrowArrayExportable, ArrowSchemaExportable

__all__ = [
    "DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH",
    "DEFAULT_COMPRESSION",
    "DEFAULT_FILE_BUFFER_SIZE",
    "DEFAULT_NUM_ROWS_PER_FILE",
    "DEFAULT_NUM_ROWS_PER_ROW_GROUP",
    "DEFAULT_STATISTICS_TRUNCATE_LENGTH",
    "DEFAULT_WRITER_VERSION",
    "ColumnPath",
    "Compression",
    "EnabledStatistics",
    "PageIndexPolicy",
    "ParquetDataset",
    "ParquetDatasetWriter",
    "ParquetFile",
    "ParquetFileInfo",
    "ParquetFileWriter",
    "ParquetMetadata",
    "RowGroupMetadata",
    "RowSelection",
    "RowSelectionPolicy",
    "RowSelector",
    "S3Config",
    "Statistics",
    "WriterVersion",
    "cast_array",
    "cast_record_batch",
    "repartition_dataset",
]

DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH: Final[int]
"""
Maximum length that column index values are truncated to by default.
"""

DEFAULT_COMPRESSION: Final[str]
"""
Name of the compression codec used by default.
"""

DEFAULT_FILE_BUFFER_SIZE: Final[int]
"""
Size in bytes of the buffer used for the structural IO of a file.
"""

DEFAULT_NUM_ROWS_PER_FILE: Final[int]
"""
Number of rows a single file of a dataset is targeted to hold by default.
"""

DEFAULT_NUM_ROWS_PER_ROW_GROUP: Final[int]
"""
Number of rows a row group is targeted to hold by default.
"""

DEFAULT_STATISTICS_TRUNCATE_LENGTH: Final[int]
"""
Maximum length that statistics values are truncated to by default.
"""

DEFAULT_WRITER_VERSION: Final[WriterVersion]
"""
Parquet format version written by default.
"""

@final
class ColumnPath:
    def __new__(cls, /, path: str | Sequence[str]) -> ColumnPath: ...
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...

@final
class Compression:
    """
    Allowed compression schemes for Parquet.

    Possible compression schemes are:
    - uncompressed
    - snappy
    - gzip*
    - lzo
    - brotli*
    - lz4
    - zstd*

    Note that there are compression schemes with need an additional "compression level". Those are
    denoted with an asterix (gzip, brotli and zstd).

    Possible compression level values are (including the interval end; default value in
    parentheses):
    - gzip: 0..10 (6)
    - brotli: 0..11 (1)
    - zstd: 1..22 (1)
    """
    def __new__(cls, /, compression: str | None = None, compression_level: int | None = None) -> Compression: ...
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...
    @property
    def compression(self, /) -> str: ...
    @property
    def compression_level(self, /) -> int | None: ...
    @classmethod
    def from_string(cls, /, compression_str: str) -> Compression:
        """
        Instantiate a Compression object from a string with or without compression level included.
        If the compression level is omitted for an algorithm that requires a compression level, the
        default level for that codec will be used.

        Args:
            compression_str: String representing a compression codec and optional compression level

        Examples:
            ```python
            >>> Compression.from_string("gzip(2)")
            Compression(gzip(2))
            >>> Compression.from_string("gzip")
            WARNING:No compression level supplied for 'gzip': choosing default level GzipLevel(6)
            Compression(gzip(6))
            >>> Compression.from_string("snappy")
            Compression(snappy)
            ```
        """

@final
class EnabledStatistics:
    """
    Enum for setting which statistics (max/min/...) shall be computed for predicate pushdown

    Variants:
    - NONE: Compute no statistics.
    - CHUNK: Compute column chunk-level statistics but not page-level.
            Setting this option will store one set of statistics for each relevant
            column for each row group. The more row groups written, the more
            statistics will be stored.
    - PAGE: Compute page-level and column chunk-level statistics.
            Setting this option will store one set of statistics for each relevant
            column for each page and row group. The more row groups and the more
            pages written, the more statistics will be stored.
    """

    CHUNK: Final[EnabledStatistics]
    NONE: Final[EnabledStatistics]
    PAGE: Final[EnabledStatistics]
    def __int__(self, /) -> int: ...
    def __repr__(self, /) -> str: ...

@final
class PageIndexPolicy:
    """
    Describes the policy for reading page indexes
    """

    OPTIONAL: Final[PageIndexPolicy]
    """
    Read the page index if it exists, otherwise do not error.
    """
    REQUIRED: Final[PageIndexPolicy]
    """
    Require the page index to exist, and error if it does not.
    """
    SKIP: Final[PageIndexPolicy]
    """
    Do not read the page index.
    """
    def __int__(self, /) -> int: ...
    def __repr__(self, /) -> str: ...

class ParquetDataset:
    """
    Reader for a directory of parquet files (a parquet dataset).

    This reader can consume larger than memory parquet datasets.

    Examples:
        ```python
        dataset = ParquetDataset("dataset/")

        record_batch: pyarrow.RecordBatch
        for record_batch in dataset.read_row_batches():
            ...
        ```

    ---

    `__init__`: Initialize a `ParquetDataset` reader.

    Args:
        source: A `Path` or `str` pointing to a Parquet dataset.
        metadata_sidecar_file: `bool` or `string`/`Path` value. Provide a filename or `True` to use
            a single metadata sidecar file when computing metadata for a multi-file dataset. Using
            this setting makes sense if the parquet directory contains many files and the filesystem
            has slow file access (for example, MooseFS). In that case, using this setting may result
            in faster computation of multi-file metadata (like number of row groups per file), at
            the cost of greater memory consumption (the full `_metadata` file will be loaded into
            memory). Provide `True` as a value to use the metadata sidecar file at the default
            location `_metadata`, and provide an explicit string or `Path` to specify a non-default
            name of the metadata file.
        max_concurrent_io_ops: How many concurrent IO operations to do at maximum. Can be used to
            stabilize concurrent async operations on filesystems which easily overload (network
            filesystems for example).
        exclude_files: Files to exclude from the dataset, either relative to the dataset `source`
            or absolute.
        file_buffer_size: Read-ahead for the small structural reads (footer, page headers) of a
            local file. Column data is fetched exactly, in one positioned read per range, so it is
            unaffected by this. Values above 64 KiB are clamped, because read-ahead beyond that
            buys no syscalls and only transfers bytes that are then discarded. `None` disables
            read-ahead entirely.
    """
    def __new__(
        cls,
        /,
        source: str | PathLike[str],
        metadata_sidecar_file: str | bool = ...,
        max_concurrent_io_ops: int = ...,
        exclude_files: Sequence[str | PathLike[str]] | None = None,
        file_buffer_size: int | None = ...,
    ) -> ParquetDataset: ...
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...
    def approx_num_rows(self, /, num_footers: int | None = 10) -> int:
        """
        Calculate approximate number of rows in the dataset by reading `num_footers` file
        footers and extrapolating from the number of parquet files found in the filesystem.

        Args:
            num_footers: If `int`, read at most `num_footers` file footers. If `None`, it will
                read all file footers in the dataset and the result of this will no longer be an
                approximation.
        """
    def column_statistics(
        self,
        /,
        column_names: Sequence[str],
        num_rows: int | None = 5120,
        count_lines: bool = True,
        count_bytes: bool = True,
        count_chars: bool = True,
        extrapolate: bool = True,
        num_footers: int = 10,
    ) -> dict[str, Statistics]:
        """
        Calculate statistics (line, byte and/or UTF8 character count) of given columns.

        The columns have to be of `ListArray[Utf8Array]` or `ListArray[BinaryArray]` type
        (or `LargeListArray`, `LargeUtf8Array` / `LargeBinaryArray` respectively) for most features
        to work. This call per default will calculate the inquired statistics on the given amount
        of rows (`num_rows`) and then extrapolate that result to an approximate number of rows that
        the entire dataset has (which is determined by querying `num_footers` file footers).

        Args:
            column_names: A list of column names to load and calculate statistics for.
            num_rows: If `int`, read at least `num_rows` rows to extrapolate statistics. If
                `None`, it will read all rows in the dataset. Defaults to 5120.
            count_lines: Whether to count number of lines (elements in the lists). Works on all
                `ListArray` or `LargeListArray` types.
            count_bytes: Whether to count number of bytes across the lines in the dataset. Works on
                `ListArray[Utf8Array]` or `ListArray[BinaryArray]` (or `LargeListArray`,
                `LargeUtf8Array` / `LargeBinaryArray` respectively).
            count_chars: Whether to count number of Unicode characters across the lines in the
                dataset. Works on `ListArray[Utf8Array]` (or `LargeListArray`, `LargeUtf8Array`
                respectively).
            extrapolate: Whether to extrapolate the statistics to the entire dataset by comparing
                how many rows have been read in this function with how many rows there probably in
                the entire dataset (determined with `.approx_num_rows`). Defaults to True.
            num_footers: Only used when `extrapolate==True`: If `int`, read at most `num_footers`
                file footers. If `None`, it will read all file footers in the dataset and the result
                of this will no longer be an approximation.
        """
    @property
    def exclude_files(self, /) -> list[Path] | None:
        """
        Files to exclude from the dataset, either relative to the dataset `source` or absolute
        """
    @exclude_files.setter
    def exclude_files(self, /, exclude_files: Sequence[str | PathLike[str]] | None) -> None:
        """
        Setter for 'exclude_files', which converts all paths to absolute and validates that the
        excluded files actually exist in the dataset
        """
    @property
    def files(self, /) -> list[Path]:
        """
        Return all parquet data files that the dataset consists of. Its underlying implementation is
        cached.
        """
    @staticmethod
    def from_s3(
        config: S3Config,
        prefix: str,
        max_concurrent_io_ops: int = ...,
        exclude_keys: Sequence[str] | None = None,
        metadata_sidecar_key: str | None = None,
        prefetch_files: int = ...,
        read_ahead_batches: int = ...,
    ) -> ParquetDataset:
        """
        Open a Parquet dataset stored in S3 (or an S3-compatible store).

        Args:
            config: An `S3Config` describing the bucket and credentials.
            prefix: The key prefix shared by all objects in the dataset, e.g.
                `"datasets/my-dataset/"`.  Must end in `"/"` if non-empty.
            max_concurrent_io_ops: Maximum number of concurrent S3 requests.
            exclude_keys: Optional list of full object keys to exclude from the
                dataset (exact match).
            metadata_sidecar_key: Full object key of a `_metadata` sidecar file, e.g.
                `"datasets/my-dataset/_metadata"`.  When set, metadata is read from this
                single object instead of scanning all file footers.
            prefetch_files: Number of additional files to open and start fetching concurrently
                ahead of the file currently being consumed. Setting this to 1 or more causes
                the next file's tokio download task to start while the current file is still
                being decoded, hiding per-file startup latency. Defaults to 0 (no prefetch).
            read_ahead_batches: Number of decoded batches to buffer between the async fetch
                task and the Python consumer for each open file. A value of 1 (the default)
                gives one batch of overlap between decoding and consumption. Increase this to
                smooth out decoding stalls at the cost of higher peak RSS.
        """
    def gather_parquet_file_info(self, /) -> list[ParquetFileInfo]:
        """
        Given a dataset, return a list of ParquetFileInfo objects,
        containing the file name and the number of row groups for each file in the dataset.
        """
    @property
    def max_concurrent_io_ops(self, /) -> int:
        """
        How many concurrent IO operations to do at maximum.
        """
    def metadata(self, /, max_files: int | None = None) -> ParquetMetadata:
        """
        Get precise or approximated metadata for the dataset.

        Args:
            max_files: Optional maximum number of file footers to use to compute the metadata. If an
                integer is supplied, the returned metadata will contain values extrapolated from a
                subset of the files in the dataset. In order to get a precise metadata object, omit
                the parameter or explicitly provide `None`.
        """
    @property
    def metadata_sidecar_file(self, /) -> str | None:
        """
        Optional sidecar metadata file/key.
        For local datasets: filename relative to the dataset directory.
        For remote datasets: full object key.
        """
    @metadata_sidecar_file.setter
    def metadata_sidecar_file(self, /, metadata_sidecar_file: str | bool) -> None: ...
    @property
    def num_files(self, /) -> int:
        """
        Determine how many files the dataset consists of. Its underlying implementation is cached.
        """
    def read_row_batches(
        self,
        /,
        batch_size: int | None = 1024,
        column_names: Sequence[str] | None = None,
        schema: Schema | ArrowSchemaExportable | None = None,
        row_selection: RowSelection | None = None,
    ) -> Any:
        """
        Given a parquet directory, return a batched iterator over batches of rows

        The RecordBatches don't necessarily have to be as large as row groups, but almost arbitrary
        sizes can be requested. This can be very helpful in RAM constrained environments.
        Note that the lower limit for the yielded batch size is the used data page size of the file
        (https://parquet.apache.org/docs/file-format/configurations/), but loading so small chunks
        of data comes with considerable overhead.

        Args:
            batch_size: Numer of rows each record batch shall have. Defaults to 1024.
            column_names: An optional list of column names to load. Defaults to None, which means
                every column is loaded.
            schema: An optional schema to which to coerce RecordBatch data, if possible. In the
                case that the explicit schema differs in unresolvable ways from the contents of
                the actual dataset's data, this will result in a SchemaCoercionError.
            row_selection: An optional RowSelection to specify which rows to read. This allows
                efficient skipping of rows during reading (applied before fetching column data).
                Use `RowSelection.range([start], [end])`,
                `RowSelection.from_indices([list of indices])` or
                `RowSelection.from_selectors([list of RowSelectors])` to create selections.

                IMPORTANT: the selection is applied **per file**, not across the dataset as a
                whole. `RowSelection.range(0, 5)` therefore yields the first 5 rows of *every*
                file in the dataset, not the first 5 rows overall. Row indices are relative to
                the start of each file.
        """
    @property
    def source(self, /) -> str:
        """
        The source location of the ParquetDataset.
        For local datasets this is the directory path; for remote datasets it is the key prefix.
        """

@final
class ParquetDatasetWriter:
    """
    Writer interface for a Parquet dataset.

    This allows you to write Parquet datasets that are larger than memory.

    This writer will buffer rows internally and/or split given RecordBatches to always ensure that
    the given `target_rows_per_row_group` and `target_rows_per_file` can be ensured, even across
    multiple `.write_batch` calls.

    Finalizing the writer can lead to the last row group and/or file having less than expected rows,
    if you didn't write enough rows to allow for this.

    Always make sure to use this writer as a context manager, since omitting a final call to
    `.close()` (which the context manager will do automatically) will have a high probability of
    broken output.

    Examples:
        ```python
        directory: pathlib.Path
        schema: pyarrow.Schema
        record_batch: pyarrow.RecordBatch
        with ParquetDatasetWriter(directory, schema) as writer:
            writer.write_batch(record_batch)
        ```

    ---

    `__init__`: Initialize a new ParquetDatasetWriter.

    Args:
        directory: Path to directory to write to.
        schema: The schema in which the RecordBatches are encoded in.
        writer_version: Which parquet version will be written. Currently available are V1_0
            and V2_0, while libraries such as `pyarrow` & others seem to default to version 2, as
            this can have significant benefits on both compression and performance metrics.
        target_rows_per_row_group: How many rows each row group ideally shall have.
        target_rows_per_file: How many rows each file ideally shall have.
        column_compression: Which compression to use for which column. Has precedence over
            `compression` if that's also used. If `None` (and `compression` is also `None`), no
            compression will be used.
        compression: Which compression to use for all columns. Can be overridden for specific
            columns with `column_compression`. If `None` (and `column_compression` is also `None`),
            no compression will be used.
        statistics_enabled: Sets default statistics level for all columns (defaults to `PAGE`).
        statistics_truncate_length: Sets the max length of min/max value fields for page or row
            group level statistics, if enabled (when `statistics_enabled` is set to `CHUNK` or
            `PAGE`).
            `None` means that there will be no limit.
        column_index_truncate_length: Sets the max length of min/max value fields for column index,
            if enabled (when `statistics_enabled` is set to `PAGE`).
            `None` means that there will be no limit.
        data_page_size_limit: Size at which a data page is flushed, defaulting to arrow-rs's 1 MiB.
            Raise this above your largest expected value if a column holds values bigger than the
            limit: each such value then occupies its own page, which stops `DELTA_BYTE_ARRAY` from
            sharing prefixes between them and can inflate output substantially.
        dictionary_page_size_limit: Size at which dictionary encoding is abandoned for a column,
            defaulting to arrow-rs's 1 MiB. Raise this above the expected dictionary size to keep
            deduplicating large repeated values, at the cost of a larger in-memory dictionary.
        coerce_types: Should the writer coerce types to parquet native types.
            - Leaving this option the default `false` will ensure the exact same data
              written to parquet using this library will be read.
            - Setting this option to `true` will result in parquet files that can be
              read by more readers, but potentially lose information in the process, for example by
              renaming the internal field names of `List` and `Map` types if necessary to match what
              is required by the newest Parquet specification.
        filename_index_digits: How many digits every index of the resulting parquet file names
            shall have, which is achieved by padding the index with 0s, if required. For example, a
            value of "3" will result in these file names: `part-001.parquet`, `parquet-002.parquet`,
            ..., `part-010.parquet`, ..., `part-100.parquet` and so on. Can be left on `None` to
            either not use any padding at all or left it be automatically inferred by
            `num_expected_files`.
        num_expected_files: If set, this will result in a suffix in the parquet file names such as
            `part-[idx]-of-[num_expected_files].parquet`.
            Note that leaving `filename_index_digits` on `None` will result in the index part of
            the filenames being padded with as many 0s as required to have the same number of digits
            as `num_expected_files`.
            For example, `num_expected_files` of 10 & `filename_index_digits` of `None` will result
            in the filenames `part-01-of-10.parquet`, `part-02-of-10.parquet`,
            `part-03-of-10.parquet`, ..., `part-09-of-10.parquet` and `part-10-of-10.parquet`.
        file_buffer_size: Write buffer size. Output is written strictly sequentially, so buffering
            here coalesces many small writes into few large ones without ever transferring a byte
            twice — a 1 MiB buffer turns tens of write syscalls per file into one. Setting this to
            `None` will disable buffering.
    """
    def __enter__(self, /) -> ParquetDatasetWriter: ...
    def __exit__(self, /, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None: ...
    def __new__(
        cls,
        /,
        directory: str | PathLike[str],
        schema: Schema | ArrowSchemaExportable,
        *,
        writer_version: WriterVersion = ...,
        target_rows_per_row_group: int = ...,
        target_rows_per_file: int = ...,
        column_compression: dict[str | Sequence[str], Compression | str] | None = None,
        compression: Compression | str | None = ...,
        statistics_enabled: EnabledStatistics | None = None,
        statistics_truncate_length: int | None = ...,
        column_index_truncate_length: int | None = ...,
        data_page_size_limit: int | None = None,
        dictionary_page_size_limit: int | None = None,
        coerce_types: bool | None = None,
        filename_index_digits: int | None = None,
        num_expected_files: int | None = None,
        file_buffer_size: int | None = ...,
    ) -> ParquetDatasetWriter: ...
    def close(self, /) -> None:
        """
        Close this dataset writer. Will finalize the last (i.e. currently open) file of the dataset
        (all others should already be finalized).

        The recommended use of this class is as a context manager, which will close the file
        automatically.
        """
    def is_closed(self, /) -> bool:
        """
        Returns True if the dataset writer has already been closed.
        """
    def write_batch(self, /, batch: RecordBatch | ArrowArrayExportable) -> None:
        """
        Write a single RecordBatch to the Parquet dataset.

        Args:
            batch: The RecordBatch to write.
        """

class ParquetFile:
    """
    Reader for a single parquet file.

    This reader can consume larger than memory parquet files.

    Examples:
        ```python
        file = ParquetFile("input.parquet")

        row_group_batch: pyarrow.RecordBatch = file.read_row_group(0)

        record_batch: pyarrow.RecordBatch
        for record_batch in file.read_row_batches():
            ...
        ```

    ---

    `__init__`: Initialize a `ParquetFile` reader.

    Args:
        source: A `Path` or `str` pointing to a local Parquet file.
        file_buffer_size: Read-ahead for the small structural reads (footer, page headers) of a
            local file. Column data is fetched exactly, in one positioned read per range, so it is
            unaffected by this. Values above 64 KiB are clamped, because read-ahead beyond that
            buys no syscalls and only transfers bytes that are then discarded. `None` disables
            read-ahead entirely.
    """
    def __new__(cls, /, source: str | PathLike[str], file_buffer_size: int | None = ...) -> ParquetFile: ...
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...
    def clear_metadata_cache(self, /) -> None:
        """
        Experimental: Clear the metadata cache populated with `.populate_metadata_cache()`.
        """
    def column_statistics(
        self,
        /,
        column_names: Sequence[str],
        num_rows: int | None = 5120,
        count_lines: bool = True,
        count_bytes: bool = True,
        count_chars: bool = True,
        extrapolate: bool = True,
    ) -> dict[str, Statistics]:
        """
        Calculate statistics (line, byte and/or UTF8 character count) of given columns.

        The columns have to be of `ListArray[Utf8Array]` or `ListArray[BinaryArray]` type
        (or `LargeListArray`, `LargeUtf8Array` / `LargeBinaryArray` respectively) for most features
        to work. This call per default will calculate the inquired statistics on the given amount
        of rows (`num_rows`) and then extrapolate that measurement to the number of rows that
        the entire file has (which is determined by the file footer).

        Args:
            column_names: A list of column names to load and calculate statistics for.
            num_rows: If `int`, read at least `num_rows` rows to extrapolate statistics. If
                None, it will read all rows in the dataset. Defaults to 5120.
            count_lines: Whether to count number of lines (elements in the lists). Works on all
                `ListArray` or `LargeListArray` types.
            count_bytes: Whether to count number of bytes across the lines in the dataset. Works on
                `ListArray[Utf8Array]` or `ListArray[BinaryArray]` (or `LargeListArray`,
                `LargeUtf8Array` / `LargeBinaryArray` respectively).
            count_chars: Whether to count number of Unicode characters across the lines in the
                dataset. Works on `ListArray[Utf8Array]` (or `LargeListArray`, `LargeUtf8Array`
                respectively).
            extrapolate: Whether to extrapolate the statistics to the entire file by comparing
                how many rows have been read in this function with how many rows there are in
                the file. Defaults to True.
        """
    def file_info(self, /) -> ParquetFileInfo:
        """
        Given a parquet file, return a ParquetFileInfo object,
        containing the file name and the number of row groups in that file.
        """
    @staticmethod
    def from_s3(config: S3Config, path: str) -> ParquetFile:
        """
        Open a Parquet file stored in S3 (or an S3-compatible store).

        Args:
            config: An `S3Config` describing the bucket and credentials.
            path: The object key within the bucket, e.g. `"prefix/part-0.parquet"`.
        """
    def gather_parquet_file_info(self, /) -> list[ParquetFileInfo]:
        """
        Given a parquet file, return a list of ParquetFileInfo objects,
        containing the file name and the number of row groups in that file.

        This call mainly exists for providing an exact match to the API of `ParquetDataset`, but
        `.file_info` can be more canonical to use for a single file and is returning the same data.
        """
    def head(self, /, n: int) -> RowSelection:
        """
        Create a RowSelection that selects the first N rows.

        Args:
            n: Number of rows to select from the beginning
        """
    def metadata(self, /) -> ParquetMetadata:
        """
        Will read & parse the parquet file footer and store it in a queryable Python object.
        """
    def populate_metadata_cache(
        self, /, column_index_policy: PageIndexPolicy | None = None, offset_index_policy: PageIndexPolicy | None = None
    ) -> None:
        """
        Experimental: Populate the metadata cache for faster repeated access to rows or row groups
        of the same parquet file.

        Regarding `[column/offset]_index_policy`:
          Enable reading the `PageIndex` from the metadata, if present (defaults to false)
          The `PageIndex` can be used to push down predicates to the parquet scan, potentially
          eliminating unnecessary IO, by some query engines.

        Args:
            column_index_policy: Sets the `PageIndexPolicy` for the Parquet `ColumnIndex` structure.
                The `ColumnIndex` contains min/max statistics for each page, which can be used for
                predicate pushdown and page-level pruning.
            offset_index_policy: Sets the `PageIndexPolicy` for the Parquet `OffsetIndex` structure.
                The `OffsetIndex` contains the locations and sizes of each page, which enables
                efficient page-level skipping and random access within column chunks.
        """
    def read_row_batches(
        self,
        /,
        row_group_ids: Sequence[int] | None = None,
        batch_size: int | None = 1024,
        column_names: Sequence[str] | None = None,
        schema: Schema | ArrowSchemaExportable | None = None,
        row_selection: RowSelection | None = None,
        row_selection_policy: RowSelectionPolicy | None = None,
    ) -> Any:
        """
        Given a parquet file, return an iterator over RecordBatches.

        The RecordBatches don't necessarily have to be as large as row groups, but almost arbitrary
        sizes can be requested. This can be very helpful in RAM constrained environments.
        Note that the lower limit for the yielded batch size is the used data page size of the file
        (https://parquet.apache.org/docs/file-format/configurations/), but loading so small chunks
        of data comes with considerable overhead.

        Args:
            row_group_ids: If given, only load the row groups with the specified ids.
            batch_size: Numer of rows each record batch shall have. Defaults to 1024.
            column_names: An optional list of column names to load. Defaults to None, which means
                every column is loaded.
            schema: An optional schema to which to coerce RecordBatch data, if possible. In the
                case that the explicit schema differs in unresolvable ways from the contents of
                the actual file's data, this will result in a SchemaCoercionError.
            row_selection: An optional RowSelection to specify which rows to read. This allows
                efficient skipping of rows during reading (applied before fetching column data).
                Use `ParquetFile.head([N])`, `ParquetFile.tail([N])`,
                `RowSelection.range([start], [end])`,
                `RowSelection.from_indices([list of indices])` or
                `RowSelection.from_selectors([list of RowSelectors])` to create selections.
                Note that when applying `row_selection` together with `row_group_ids`, the
                `row_selection` *after* the `row_group_ids` filtering was applied. In a practical
                example this means that when filtering for row groups 3 and 6,
                a `RowSelector.select(25)` will select the first 25 rows of the concatenation
                of row groups 3 and 6.
            row_selection_policy: [Experimental] Configure how row selections should be materialised
                during execution.
        """
    def read_row_group(
        self,
        /,
        row_group_id: int,
        column_names: Sequence[str] | None = None,
        schema: Schema | ArrowSchemaExportable | None = None,
        *,
        table_batch_size: int | None = None,
        row_selection: RowSelection | None = None,
        row_selection_policy: RowSelectionPolicy | None = None,
    ) -> RecordBatch | Table:
        """
        Read all rows of a single row group as a single `pyarrow.RecordBatch`.

        Note that when `table_batch_size` is set, the return type will be `pyarrow.Table` instead.

        Args:
            row_group_id: Index of the row group to load.
            column_names: An optional list of column names to load. Defaults to None, which means
                every column is loaded.
            schema: An optional schema to which to coerce RecordBatch data, if possible. In the
                case that the explicit schema differs in unresolvable ways from the contents of
                the actual file's data, this will result in a SchemaCoercionError.
            table_batch_size: If this value is set to some `int`, it will lead to the return
                value of this function being a `pyarrow.Table` instead of `pyarrow.RecordBatch`.
                This can help in circumstances where a file has very large row groups that are not
                expressible as a single `RecordBatch` anymore because of index overflows of internal
                column `Array`. `pyarrow.Table` solves this by representing the row group columns as
                `ChunkedArray`, which are split up representations of each column, such that
                index overflows don't happen anymore.
            row_selection: An optional RowSelection to specify which rows to read. This allows
                efficient skipping of rows during reading (applied before fetching column data).
                Note that the `row_selection` will be applied relative to the start of
                the row group, which means that a `RowSelector.select(5)` would select the first 5
                rows of your specified row group.
            row_selection_policy: [Experimental] Configure how row selections should be materialised
                during execution.
        """
    @property
    def source(self, /) -> str:
        """
        The source location of the ParquetFile.
        For local files this is the filesystem path; for remote files it is the object store key.
        """
    def tail(self, /, n: int) -> RowSelection:
        """
        Create a RowSelection that selects the last N rows.

        Args:
            n: Number of rows to select from the end
        """

@final
class ParquetFileInfo:
    """
    A class containing information about how many row groups and how many rows per row group a
    Parquet files contains.
    """
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...
    def __new__(
        cls, /, path: str | PathLike[str], num_row_groups: int, num_rows_per_row_group: Sequence[int]
    ) -> ParquetFileInfo: ...
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...
    @property
    def num_row_groups(self, /) -> int:
        """
        How many row groups the Parquet file has.
        """
    @property
    def num_rows_per_row_group(self, /) -> list[int]:
        """
        Ordered vector of `num_rows` for each row group of the Parquet file.
        """
    @property
    def path(self, /) -> Path:
        """
        The `Path` of the Parquet file.
        """

@final
class ParquetFileWriter:
    """
    Writer interface for a single Parquet file.

    This allows you to write Parquet files that are larger than memory.

    This writer will buffer rows internally and/or split given RecordBatches to always ensure that
    the given `target_rows_per_row_group` can be ensured, even across multiple `.write_batch` calls.

    Finalizing the writer can lead to the last row group having less than expected rows,
    if you didn't write enough rows to allow for this.

    Always make sure to use this writer as a context manager, since omitting a final call to
    `.close()` (which the context manager will do automatically) will have a high probability of
    broken output.

    Examples:
        ```python
        path: pathlib.Path
        schema: pyarrow.Schema
        record_batch: pyarrow.RecordBatch
        with ParquetFileWriter(path, schema) as writer:
            writer.write_batch(record_batch)
        ```
        or
        ```python
        buffer: io.BytesIO
        schema: pyarrow.Schema
        record_batch: pyarrow.RecordBatch
        with ParquetFileWriter(buffer, schema) as writer:
            writer.write_batch(record_batch)
        ```

    ---

    `__init__`: Initialize a new ParquetFileWriter.

    Args:
        file: Path or Binary Buffer to write to.
        schema: The schema in which the RecordBatches are encoded in.
        writer_version: Which parquet version will be written. Currently available are V1_0
            and V2_0, while libraries such as `pyarrow` & others seem to default to version 2, as
            this can have significant benefits on both compression and performance metrics.
        target_rows_per_row_group: How many rows each row group ideally shall have.
        column_compression: Which compression to use for which column. Has precedence over
            `compression` if that's also used. If `None` (and `compression` is also `None`), no
            compression will be used.
        compression: Which compression to use for all columns. Can be overridden for specific
            columns with `column_compression`. If `None`, no compression will be used.
        statistics_enabled: Sets default statistics level for all columns (defaults to `PAGE`).
        statistics_truncate_length: Sets the max length of min/max value fields for page or row
            group level statistics, if enabled (when `statistics_enabled` is set to `CHUNK` or
            `PAGE`).
            `None` means that there will be no limit.
        column_index_truncate_length: Sets the max length of min/max value fields for column index,
            if enabled (when `statistics_enabled` is set to `PAGE`).
            `None` means that there will be no limit.
        data_page_size_limit: Size at which a data page is flushed, defaulting to arrow-rs's 1 MiB.
            Raise this above your largest expected value if a column holds values bigger than the
            limit: each such value then occupies its own page, which stops `DELTA_BYTE_ARRAY` from
            sharing prefixes between them and can inflate output substantially.
        dictionary_page_size_limit: Size at which dictionary encoding is abandoned for a column,
            defaulting to arrow-rs's 1 MiB. Raise this above the expected dictionary size to keep
            deduplicating large repeated values, at the cost of a larger in-memory dictionary.
        coerce_types: Should the writer coerce types to parquet native types.
            - Leaving this option the default `false` will ensure the exact same data
              written to parquet using this library will be read.
            - Setting this option to `true` will result in parquet files that can be
              read by more readers, but potentially lose information in the process, for example by
              renaming the internal field names of `List` and `Map` types if necessary to match what
              is required by the newest Parquet specification.
        file_buffer_size: Write buffer size. Output is written strictly sequentially, so buffering
            here coalesces many small writes into few large ones without ever transferring a byte
            twice — a 1 MiB buffer turns tens of write syscalls per file into one. Setting this to
            `None` will disable buffering. If `file` is a Python file descriptor, buffering is
            skipped because it's assumed the underlying Python object already uses buffering.
    """
    def __enter__(self, /) -> ParquetFileWriter: ...
    def __exit__(self, /, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None: ...
    def __new__(
        cls,
        /,
        file: str | PathLike[str] | IO[Any],
        schema: Schema | ArrowSchemaExportable,
        *,
        writer_version: WriterVersion = ...,
        target_rows_per_row_group: int = ...,
        column_compression: dict[str | Sequence[str], Compression | str] | None = None,
        compression: Compression | str | None = ...,
        statistics_enabled: EnabledStatistics | None = None,
        statistics_truncate_length: int | None = ...,
        column_index_truncate_length: int | None = ...,
        data_page_size_limit: int | None = None,
        dictionary_page_size_limit: int | None = None,
        coerce_types: bool | None = None,
        file_buffer_size: int | None = ...,
    ) -> ParquetFileWriter: ...
    def close(self, /) -> None:
        """
        Close this file.

        The recommended use of this class is as a context manager, which will close the file
        automatically.
        """
    def is_closed(self, /) -> bool:
        """
        Returns True if the file has already been closed.
        """
    def write_batch(self, /, batch: RecordBatch | ArrowArrayExportable) -> None:
        """
        Write a single RecordBatch to the Parquet file.

        Args:
            batch: The RecordBatch to write.
        """

@final
class ParquetMetadata:
    """
    ParquetMetadata class for metadata contained in either a single parquet file footer
    or the aggregation of the data in many parquet file footers.

    Tries to be similar to `pyarrow.parquet.FileMetaData`.
    """
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...
    @property
    def additional_schemas(self, /) -> list[Schema]:
        """
        Additional schemas in dataset, if any exist which are not exactly equivalent
        to the primary schema stored in `schema`. This field is only relevant for datasets.
        """
    @property
    def approximated_with_num_files(self, /) -> int:
        """
        How many files were used to approximate the values `num_rows`, `num_row_groups`, and
        `memory_size`. If the value for `approximated_with_num_files` is equal to the value for
        `total_num_files`, the metadata can be considered precise.
        """
    @property
    def column_compression(self, /) -> dict[str, str] | None:
        """
        Details about which column used which compression.
        """
    @property
    def created_by(self, /) -> str | None:
        """
        Information about the library which wrote the parquet file or dataset.
        """
    @property
    def memory_size(self, /) -> int:
        """
        Estimate of the bytes allocated to store the file or dataset metadata.
        """
    @property
    def num_row_groups(self, /) -> int:
        """
        Number of rows groups in the file (if computed for a file) or dataset. If
        dataset, the value may be approximated. Check whether `approximated_with_num_files`
        is equal to `total_num_files` to determine if it is precise or not.
        """
    @property
    def num_rows(self, /) -> int:
        """
        Number of rows in the file (if computed for a file) or dataset. If dataset, the value may be
        approximated. Check whether `approximated_with_num_files` is equal to `total_num_files` to
        determine if it is precise or not.
        """
    @property
    def row_groups(self, /) -> list[RowGroupMetadata]:
        """
        Information about each row group of the file or dataset.
        """
    @property
    def schema(self, /) -> Schema:
        """
        Schema for the file or dataset.
        """
    @property
    def total_num_files(self, /) -> int:
        """
        Exact value for how many files are in the dataset. If metadata is only computed for a single
        file, the value will be 1.
        """
    @property
    def version(self, /) -> int:
        """
        Parquet version of the file (currently expected is '1' or '2').
        """

@final
class RowGroupMetadata:
    """
    RowGroupMetadata class for metadata about a row group.

    Tries to be similar to `pyarrow.parquet.RowGroupMetaData`.
    """
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...
    @property
    def file_name(self, /) -> str:
        """
        Location of the file holding this row group, relative to the dataset.

        A `str` rather than a `Path` for the same reason `ParquetDataset.source` is: for a remote
        dataset this is an object-store key, which has no filesystem-path semantics.
        """
    @property
    def file_offset(self, /) -> int | None:
        """
        Offset in bytes where the row group begins in the file.
        """
    @property
    def num_rows(self, /) -> int:
        """
        Number of rows in the row group.
        """
    @property
    def ordinal(self, /) -> int | None:
        """
        One-indexed ordinal location of the row group in the file.
        """
    @property
    def total_byte_size(self, /) -> int:
        """
        Size of the row group's data in bytes.
        """

@final
class RowSelection:
    """
    A row selection that specifies which rows to read from a Parquet file.

    RowSelection allows you to efficiently skip rows during reading, which is applied
    before fetching column data, minimizing IO.

    This class wraps `parquet::arrow::arrow_reader::RowSelection` but also adds a few helper functions.
    (https://arrow.apache.org/rust/parquet/arrow/arrow_reader/struct.RowSelection.html)
    Examples:
        ```python
        from disco.parquet import RowSelection

        # Select specific range
        selection = RowSelection.range(2, 6, 2)

        # Select specific row indices
        selection = RowSelection.from_indices([0, 5, 10, 15])

        # Build from row selectors
        selection = RowSelection.from_selectors([
            RowSelector.skip(10),
            RowSelector.select(5),
            RowSelector.skip(5),
            RowSelector.select(10),
        ])
        ```
    """
    def __repr__(self, /) -> str: ...
    @classmethod
    def from_indices(cls, /, indices: Sequence[int]) -> RowSelection:
        """
        Create a RowSelection from specific row indices.

        Args:
            indices: Sorted list of row indices to select (must be sorted and unique)
        """
    @classmethod
    def from_selectors(cls, /, selectors: Sequence[RowSelector]) -> RowSelection:
        """
        Create a RowSelection from a list of RowSelectors.

        Args:
            selectors: List of RowSelector objects
        """
    def intersection(self, /, other: RowSelection) -> RowSelection:
        """
        Compute the intersection of two [`RowSelection`]

        For example:
        ```
        self:      NNYYYYNNYYNYN
        other:     NYNNYNNNY

        returned:  NNNNYNNNYYNYN
        ```

        Args:
            other: Other RowSelection to intersect with.
        """
    @classmethod
    def range(cls, /, start: int, end: int, step: int | None = None) -> RowSelection:
        """
        Create a RowSelection from a range.

        Args:
            start: Start of the range
            end: End of the range (exclusive)
            step: Step size between two indices (optional, will be 1 if not set)
        """
    def row_count(self, /) -> int:
        """
        Get the total number of rows that will be selected.
        """
    def selectors(self, /) -> list[RowSelector]:
        """
        Retrieve the RowSelectors this RowSelection consists of.
        """
    def skipped_row_count(self, /) -> int:
        """
        Get the total number of rows that will be skipped.
        """
    def union(self, /, other: RowSelection) -> RowSelection:
        """
        Compute the union of two [`RowSelection`]

        For example:
        ```
        self:      NNYYYYNNYYNYN
        other:     NYNNYNNNN

        returned:  NYYYYYNNYYNYN
        ```

        Args:
            other: Other RowSelection to union with.
        """

@final
class RowSelectionPolicy:
    """
    Policy for picking a strategy to materialise [`RowSelection`] during execution.

    Note that this is a user-provided preference, and the actual strategy used
    may differ based on safety considerations (e.g. page skipping).
    """

    MASK: Final[RowSelectionPolicy]
    """
    Use a boolean mask to materialise the selection
    """
    SELECTORS: Final[RowSelectionPolicy]
    """
    Use a queue of [`RowSelector`] values
    """
    def __int__(self, /) -> int: ...
    def __repr__(self, /) -> str: ...

@final
class RowSelector:
    """
    A row selector that specifies whether to select or skip a number of rows.

    This is a building block for creating row selections.

    This class wraps `parquet::arrow::arrow_reader::RowSelector`
    (https://arrow.apache.org/rust/parquet/arrow/arrow_reader/struct.RowSelector.html).

    Examples:
        ```python
        from disco.parquet import RowSelector

        # Select 10 rows
        select = RowSelector.select(10)

        # Skip 5 rows
        skip = RowSelector.skip(5)
        ```
    """
    def __repr__(self, /) -> str: ...
    @property
    def is_skip(self, /) -> bool:
        """
        Check if this selector skips rows (True) or selects rows (False).
        """
    @property
    def row_count(self, /) -> int:
        """
        Get the number of rows this selector applies to.
        """
    @classmethod
    def select(cls, /, row_count: int) -> RowSelector:
        """
        Create a RowSelector that selects the specified number of rows.

        Args:
            row_count: Number of rows to select
        """
    @classmethod
    def skip(cls, /, row_count: int) -> RowSelector:
        """
        Create a RowSelector that skips the specified number of rows.

        Args:
            row_count: Number of rows to skip
        """

@final
class S3Config:
    """
    S3-compatible storage configuration.

    Credentials can be provided explicitly or picked up from the environment
    (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN).

    Args:
        bucket: The S3 bucket name.
        region: AWS region, e.g. `"eu-west-1"`. Falls back to `AWS_REGION` env var.
        endpoint: Optional custom endpoint URL (for MinIO or other S3-compatible stores).
        access_key_id: Optional AWS access key.  Falls back to `AWS_ACCESS_KEY_ID`.
        secret_access_key: Optional AWS secret key.  Falls back to `AWS_SECRET_ACCESS_KEY`.
    """
    def __new__(
        cls,
        /,
        bucket: str,
        region: str | None = None,
        endpoint: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
    ) -> S3Config: ...

@final
class Statistics:
    """
    Statistics of how many lines, bytes and/or UTF-8 chars a certain column of a file or dataset is
    estimated to have.

    Examples:
        A column consisting of
        ```python
        [
            ["Hi!", None, "👮"],
            [],
            None,
            ["foo", None, "bar"],
            ["😁", "ä"],  # NFKD normalized 'ä' - U+0061 & U+0308
        ]
        ```
        has
        - `num_rows`: `5`
        - `num_lines`: `3+0+0+3+2 = 8`
        - `num_bytes`: `(3+0+4)+(0)+(0)+(3+0+3)+(4+3) = 20`
        - `num_chars`: `(3+0+1)+(0)+(0)+(3+0+3)+(1+2) = 13`
    """
    def __eq__(self, value: object, /) -> bool: ...
    def __hash__(self, /) -> int: ...
    def __ne__(self, value: object, /) -> bool: ...
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...
    @property
    def num_bytes(self, /) -> int | None:
        """
        How many bytes there were across `num_rows` rows, summed.
        """
    @property
    def num_chars(self, /) -> int | None:
        """
        How many UTF-8 characters there were across `num_rows` rows, summed. No Unicode
        normalization is applied, but characters are counted as-is.
        """
    @property
    def num_lines(self, /) -> int | None:
        """
        How many lines / list items there were across `num_rows` rows, summed.
        """
    @property
    def num_rows(self, /) -> int:
        """
        How many rows this `Statistics` object correspond to.
        """

@final
class WriterVersion:
    V1_0: Final[WriterVersion]
    """
    Parquet format version 1.0
    """
    V2_0: Final[WriterVersion]
    """
    Parquet format version 2.0
    """
    def __int__(self, /) -> int: ...
    def __repr__(self, /) -> str: ...
    @staticmethod
    def default() -> WriterVersion: ...

def cast_array(array: Array[Any] | ArrowArrayExportable, field: Field[Any] | ArrowSchemaExportable) -> Array[Any]:
    """
    Cast a single Array to conform to the given target field.

    This requires the data in the Array to contain only data which can be upcast to the target
    field. Structs and list or map types will also recursively be coerced.

    This function should support a bit more casts than `pyarrow.RecordBatch.cast`.
    """

def cast_record_batch(
    record_batch: RecordBatch | ArrowArrayExportable, schema: Schema | ArrowSchemaExportable
) -> RecordBatch:
    """
    Cast a single RecordBatch to conform to the given target schema.

    This requires the data in the RecordBatch to contain only columns which exist as, or can be
    upcast to, columns in the target schema. Structs and list or map types will also recursively be
    coerced.

    This function should support a bit more casts than `pyarrow.RecordBatch.cast`.
    """

def repartition_dataset(
    dataset: ParquetDataset,
    output_dir: str | PathLike[str],
    *,
    target_rows_per_row_group: int,
    target_rows_per_file: int,
    writer_version: WriterVersion = ...,
    preserve_compression: bool = True,
    column_compression: dict[str | Sequence[str], Compression | str] | None = None,
    compression: Compression | str | None = None,
    statistics_enabled: EnabledStatistics | None = None,
    statistics_truncate_length: int | None = ...,
    column_index_truncate_length: int | None = ...,
    coerce_types: bool | None = None,
    schema: Schema | ArrowSchemaExportable | None = None,
    batch_size: int | None = None,
    logging_frequency: int | None = 10,
) -> None:
    """
    Repartition a given `ParquetDataset` into a new `output_dir`.

    This will try to ensure that every row group has `target_rows_per_row_group` rows and that every
    file has `target_rows_per_file` rows. Note that the last row group of each file can have less
    than expected rows if `target_rows_per_row_group` does not divide nicely into
    `target_rows_per_file`. Also, depending on the total size of the dataset, the last file in the
    output dataset can have less than expected rows if the total number of input rows does not
    divide nicely into `target_rows_per_file`.

    This function will traverse the input dataset first to find out how many rows it has. Given this
    information and `target_rows_per_file`, it will infer the expected number of part files in the
    output dataset to determine how their filenames shall be formatted.

    Example: A 10_000 row input dataset repartitioned with `target_rows_per_file` == 1_000 will lead
    to 10 output files, named `part-01-of-10.parquet`, `part-02-of-10.parquet`, ...,
    `part-10-of-10.parquet`.

    Args:
        dataset: A `ParquetDataset` object referring to the input dataset which shall be
            repartitioned
        output_dir: A `Path` pointing to where this function shall write the repartitioned dataset
            output to
        target_rows_per_row_group: How many rows each row group ideally shall have.
        target_rows_per_file: How many rows each file ideally shall have.
        preserve_compression: Whether to use the same compression on the output dataset as the input
            dataset uses, on a column-by-column level (infers the used compression from the first
            row group of the input dataset). Can't be `True` at the same time as `column_compression`
            or `compression` is explicitly set.
        column_compression: Which compression to use for which column. Has precedence over
            `compression` if that's also used. If `None` and `preserve_compression` == `False` (and
            `compression` is also `None`), no compression will be used.
        compression: Which compression to use for all columns. Can be overridden for specific
            columns with `column_compression`. If `None` and `preserve_compression` == `False` (and
            `column_compression` is also `None`), no compression will be used.
        statistics_enabled: Sets default statistics level for all columns (defaults to `PAGE`).
        statistics_truncate_length: Sets the max length of min/max value fields for page or row
            group level statistics, if enabled (when `statistics_enabled` is set to `CHUNK` or
            `PAGE`).
            `None` means that there will be no limit.
        column_index_truncate_length: Sets the max length of min/max value fields for column index,
            if enabled (when `statistics_enabled` is set to `PAGE`).
            `None` means that there will be no limit.
        coerce_types: Should the writer coerce types to parquet native types.
            - Leaving this option the default `false` will ensure the exact same data
              written to parquet using this library will be read.
            - Setting this option to `true` will result in parquet files that can be
              read by more readers, but potentially lose information in the process, for example by
              renaming the internal field names of `List` and `Map` types if necessary to match what
              is required by the newest Parquet specification.
        schema: Optional schema to use for target dataset. Data types should be compatible with
            source data. Missing columns from source data will be injected as nulls, assuming
            column type is nullable.
        batch_size: Optional integer describing with which batch size data shall be read from the
            input dataset. If not set, it will be set on the same value as `target_rows_per_file`
        logging_frequency: How often the status of the repartitioning shall be logged. The default
            is 10, which will mean that on every 10th record batch written, a status message will be
            logged. Setting this to `None` will disable logging *during* repartitioning, although a
            status message on start and end of the repartitioning will be logged regardless.
    """
