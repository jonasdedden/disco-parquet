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

from _typeshed import SupportsGetItem, SupportsRead, SupportsWrite
from collections.abc import Buffer, Sequence
from disco.parquet.protocols import ArrowArrayExportable, ArrowSchemaExportable, ArrowStreamExportable
from os import PathLike
from pyarrow import RecordBatch, Schema, Table
from typing import Any, Final, SupportsIndex, final
from typing_extensions import CapsuleType, disjoint_base

__all__ = ["ColumnChunkMetadata", "Compression", "DatasetRecordBatchIterator", "EnabledStatistics", "FileRecordBatchIterator", "PageIndexPolicy", "ParquetDataset", "ParquetDatasetWriter", "ParquetFile", "ParquetFileWriter", "ParquetMetadata", "RowGroupMetadata", "RowSelection", "RowSelectionPolicy", "RowSelector", "Statistics", "WriterVersion"]

@final
class ColumnChunkMetadata:
    """
    Metadata about one column chunk: one leaf column within one row group.

    Tries to be similar to `pyarrow.parquet.ColumnChunkMetaData`.
    """
    def __repr__(self, /) -> str: ...
    @property
    def bloom_filter_length(self, /) -> int | None:
        """
        Length in bytes of the column chunk's bloom filter, `None` if unknown or there is none.
        """
    @property
    def bloom_filter_offset(self, /) -> int | None:
        """
        Offset in bytes of the column chunk's bloom filter in the file, `None` if there is none.
        """
    @property
    def compression(self, /) -> str:
        """
        Compression codec of the column chunk, spelled as pyarrow spells it: `"UNCOMPRESSED"`,
        `"SNAPPY"`, `"GZIP"`, `"LZO"`, `"BROTLI"`, `"LZ4"` (the `LZ4_RAW` codec), `"ZSTD"`, or
        `"LZ4_LEGACY"` for the deprecated Hadoop-framed `LZ4` codec, which pyarrow calls
        `"UNKNOWN"`.

        Unlike `ParquetMetadata.column_compression`, which names codecs as `Compression` does
        (lowercase, `"uncompressed"`, `"lz4"`, `"lz4_legacy"`, ...).
        """
    @property
    def data_page_offset(self, /) -> int:
        """
        Offset in bytes of the first data page in the file.
        """
    @property
    def dictionary_page_offset(self, /) -> int | None:
        """
        Offset in bytes of the dictionary page in the file, `None` if there is none.
        """
    @property
    def encodings(self, /) -> tuple[str, ...]:
        """
        Encodings used in the column chunk, e.g. `("PLAIN", "RLE", "RLE_DICTIONARY")`.

        The footer stores them as a set, so they come in the order of the Parquet specification's
        encoding ids, which may differ from the order pyarrow reports.
        """
    @property
    def file_path(self, /) -> str | None:
        """
        File holding the column chunk's data, relative to the file holding the footer. Only set in
        a `_metadata` sidecar file, otherwise `None` (where pyarrow gives `""`).
        """
    @property
    def has_column_index(self, /) -> bool:
        """
        Whether the file holds a column index (page-level min/max) for the column chunk.
        """
    @property
    def has_dictionary_page(self, /) -> bool:
        """
        Whether the column chunk has a dictionary page.
        """
    @property
    def has_offset_index(self, /) -> bool:
        """
        Whether the file holds an offset index (page locations) for the column chunk.
        """
    @property
    def num_values(self, /) -> int:
        """
        Number of values in the column chunk, nulls included.
        """
    @property
    def path_in_schema(self, /) -> str:
        """
        Path of the column in the schema, its nested field names joined by periods, e.g.
        `"a.list.element"`.
        """
    @property
    def physical_type(self, /) -> str:
        """
        Physical type of the column, e.g. `"INT64"` or `"BYTE_ARRAY"`.
        """
    @property
    def statistics(self, /) -> Statistics | None:
        """
        Statistics stored in the footer for the column chunk.

        `None` if none were written, or, as in pyarrow, if the column's sort order is undefined
        (e.g. `INT96`), which makes its min and max meaningless.
        """
    @property
    def total_compressed_size(self, /) -> int:
        """
        Size of the column chunk in bytes, compressed, as stored in the file.
        """
    @property
    def total_uncompressed_size(self, /) -> int:
        """
        Size of the column chunk in bytes, uncompressed.
        """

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
    def __new__(cls, /, compression: str | None = None, compression_level: SupportsIndex | None = None) -> Compression: ...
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
class DatasetRecordBatchIterator:
    """
    Batched iterator over pyarrow RecordBatch objects for Parquet Datasets.

    Besides being a Python iterator, it implements the Arrow PyCapsule stream interface
    (`__arrow_c_stream__`), so it can be handed directly to anything that consumes Arrow streams,
    e.g. `pyarrow.RecordBatchReader.from_stream(...)`, `pyarrow.table(...)` or
    `polars.from_arrow(...)`, without a Python-level loop. Exporting the stream consumes the
    iterator: the stream yields the batches not yet pulled with `next()`, and the iterator itself
    cannot be used anymore afterwards.
    """
    def __arrow_c_stream__(self, /, requested_schema: CapsuleType | None = None) -> CapsuleType:
        """
        Export the remaining batches as an Arrow C stream (Arrow PyCapsule interface).

        This consumes the iterator: afterwards, `next()` and a second export raise `ValueError`.
        The stream may be read from any thread. Errors while reading are raised by the consumer of
        the stream, as is a batch whose layout differs from the stream schema (possible in a dataset
        whose files disagree and no `schema=` was given).

        Args:
            requested_schema: An `arrow_schema` PyCapsule with the schema the consumer would like.
                If it differs from `schema`, every batch is coerced to it the same way `schema=`
                coerces them, and a batch that cannot be coerced is an error of the stream.

        Returns:
            An `arrow_array_stream` PyCapsule.
        """
    def __iter__(self, /) -> DatasetRecordBatchIterator: ...
    def __next__(self, /) -> RecordBatch: ...
    @property
    def schema(self, /) -> Schema:
        """
        The schema of the batches this iterator yields, after column projection and `schema=`
        coercion.

        Available before the first batch is pulled. Without `schema=`, this is the schema of the
        first file still to be read, which is the schema of every batch as long as the files of the
        dataset agree; a dataset without files has an empty schema.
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
class FileRecordBatchIterator:
    """
    Batched iterator over pyarrow RecordBatch objects for Parquet Files.

    Besides being a Python iterator, it implements the Arrow PyCapsule stream interface
    (`__arrow_c_stream__`), so it can be handed directly to anything that consumes Arrow streams,
    e.g. `pyarrow.RecordBatchReader.from_stream(...)`, `pyarrow.table(...)` or
    `polars.from_arrow(...)`, without a Python-level loop. Exporting the stream consumes the
    iterator: the stream yields the batches not yet pulled with `next()`, and the iterator itself
    cannot be used anymore afterwards.
    """
    def __arrow_c_stream__(self, /, requested_schema: CapsuleType | None = None) -> CapsuleType:
        """
        Export the remaining batches as an Arrow C stream (Arrow PyCapsule interface).

        This consumes the iterator: afterwards, `next()` and a second export raise `ValueError`.
        The stream may be read from any thread. Errors while reading are raised by the consumer of
        the stream.

        Args:
            requested_schema: An `arrow_schema` PyCapsule with the schema the consumer would like.
                If it differs from `schema`, every batch is coerced to it the same way `schema=`
                coerces them, and a batch that cannot be coerced is an error of the stream.

        Returns:
            An `arrow_array_stream` PyCapsule.
        """
    def __iter__(self, /) -> FileRecordBatchIterator: ...
    def __next__(self, /) -> RecordBatch: ...
    @property
    def schema(self, /) -> Schema:
        """
        The schema of the batches this iterator yields, after column projection and `schema=`
        coercion.

        Available before the first batch is pulled; for a remote file without `schema=` this reads
        the footer if it is not cached yet.
        """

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

@disjoint_base
class ParquetDataset:
    """
    Reader for a directory of parquet files (a parquet dataset).

    This reader can consume larger than memory parquet datasets.

    Examples:
        ```python
        dataset = ParquetDataset("dataset/")

        table: pyarrow.Table = dataset.read()

        record_batch: pyarrow.RecordBatch
        for record_batch in dataset.read_row_batches():
            ...
        ```

    ---

    `__init__`: Initialize a `ParquetDataset` reader.

    Files are named relative to `source` (`"part-1.parquet"`, `"year=2024/part-1.parquet"`), in
    `exclude_files`, `metadata_sidecar_file` and `files` alike. A name starting with `/` is taken
    from the root of the filesystem, or of the object store, instead.

    Args:
        source: The dataset: a local directory as a `Path` or `str`, or a URL whose path is the
            prefix shared by its files: `s3://bucket/prefix/`, `gs://bucket/prefix/`,
            `az://container/prefix/` (also `abfs[s]://`), `file:///absolute/directory/` or
            `memory:///prefix/`. All `memory://` URLs share one in-memory store for the lifetime of
            the process. `http[s]://` is not supported, as plain HTTP cannot list a dataset's files.
        storage_options: Options for the object store of a URL `source`, passed to
            `object_store`'s builder for its scheme, e.g. `{"aws_region": "eu-west-1",
            "aws_endpoint": "http://localhost:9000", "aws_allow_http": "true"}`,
            `{"aws_session_token": ...}` or `{"google_service_account": ...}`. Credentials not
            given here are read from the environment. Not allowed for a local `source`.
        metadata_sidecar_file: Read the dataset's metadata from a single `_metadata` sidecar file
            instead of every file's footer: `True` for `_metadata`, or the sidecar's name. This
            pays off for datasets of many files on storage with slow access, at the cost of
            holding the whole sidecar in memory.
        exclude_files: Files to leave out of the dataset.
        max_concurrent_io_ops: How many IO operations to run concurrently at most, e.g. footer
            reads. Lower it for storage that is easily overloaded, such as network filesystems.
        prefetch_files: For a URL `source`: how many files to open and start fetching ahead of the
            one being read, hiding the latency of opening each. Defaults to 0.
        read_ahead_batches: For a URL `source`: how many decoded batches to buffer per open file
            ahead of the consumer. More smooth out decoding stalls, at the cost of memory.
            Defaults to 1.
    """
    def __new__(cls, /, source: str | PathLike[str], *, storage_options: dict[str, str] | None = None, metadata_sidecar_file: str | bool = ..., exclude_files: SupportsGetItem[int, str | PathLike[str]] | None = None, max_concurrent_io_ops: SupportsIndex = ..., prefetch_files: SupportsIndex = ..., read_ahead_batches: SupportsIndex = ...) -> ParquetDataset: ...
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...
    @property
    def exclude_files(self, /) -> list[str] | None:
        """
        Files left out of the dataset, relative to `source` as `files` names them (or from the
        root, starting with `/`, if outside of it).
        """
    @exclude_files.setter
    def exclude_files(self, /, exclude_files: SupportsGetItem[int, str | PathLike[str]] | None) -> None:
        """
        Setter for 'exclude_files', which converts all paths to absolute and validates that the
        excluded files actually exist in the dataset
        """
    @property
    def files(self, /) -> list[str]:
        """
        The dataset's Parquet files, relative to `source` and with `/` separators, as
        `exclude_files` takes them. Listed once, then cached.
        """
    @property
    def max_concurrent_io_ops(self, /) -> int:
        """
        How many concurrent IO operations to do at maximum.
        """
    def metadata(self, /) -> ParquetMetadata:
        """
        Metadata for the dataset: read from the sidecar file if one is configured, otherwise
        aggregated from every file footer. Computed once and then cached.
        """
    @property
    def metadata_sidecar_file(self, /) -> str | None:
        """
        The metadata sidecar file, relative to `source` (or from the root if it starts with `/`).
        """
    @metadata_sidecar_file.setter
    def metadata_sidecar_file(self, /, metadata_sidecar_file: str | bool) -> None: ...
    @property
    def num_files(self, /) -> int:
        """
        Determine how many files the dataset consists of. Its underlying implementation is cached.
        """
    def read(self, /, *, column_names: SupportsGetItem[int, str] | None = None, schema: Schema | ArrowSchemaExportable | None = None, row_selection: RowSelection | None = None, filters: Sequence[tuple[str, str, Any]] | Sequence[Sequence[tuple[str, str, Any]]] | None = None) -> Table:
        """
        Read the whole dataset as one `pyarrow.Table`, like `pyarrow.parquet.ParquetDataset.read`.

        Files are read in the order `files` lists them, skipping `exclude_files`. The table has
        the schema of the selected columns (or `schema`) even if no row is read; a dataset without
        any file yields `schema`, or a table without columns if none is given. Without `schema`,
        all files have to have the same schema; pass one to read files whose schemas differ.
        Each file's columns are split into chunks of at most as many rows as its largest row group
        has.

        Args:
            column_names: An optional list of column names to load. Defaults to None, which means
                every column is loaded.
            schema: An optional schema to which to coerce the data, if possible. In the
                case that the explicit schema differs in unresolvable ways from the contents of
                the actual dataset's data, this will result in a SchemaCoercionError.
            row_selection: An optional RowSelection to specify which rows to read. As with
                `read_row_batches`, the selection is applied **per file**, with row indices
                relative to the start of each file.
            filters: Only return rows matching these predicates, in the same list-of-tuples form
                `read_row_batches` takes, applied per file (that of `pyarrow.parquet.read_table(filters=...)`).

        Returns:
            All selected rows of the dataset as a `pyarrow.Table`.
        """
    def read_row_batches(self, /, batch_size: SupportsIndex | None = 1024, column_names: SupportsGetItem[int, str] | None = None, schema: Schema | ArrowSchemaExportable | None = None, row_selection: RowSelection | None = None, *, filters: Sequence[tuple[str, str, Any]] | Sequence[Sequence[tuple[str, str, Any]]] | None = None) -> DatasetRecordBatchIterator:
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
            filters: Only return rows matching these predicates, in the list-of-tuples (DNF) form
                of `pyarrow.parquet.read_table(filters=...)`: `[("col", op, value), ...]` is an
                AND of predicates, `[[...], [...]]` an OR of such ANDs. `op` is one of `==` (or
                `=`), `!=`, `<`, `<=`, `>`, `>=`, `in` and `not in`; values are `None`, `bool`,
                `int`, `float`, `str`, `bytes`, `datetime.date` or `datetime.datetime`, and a
                collection of those for `in`/`not in`. Null handling follows pyarrow: comparisons
                never match a null, `in` matches one only if the values contain `None`, and
                `not in` keeps nulls unless they do. Columns are top-level column names (no dotted
                paths into nested columns), and need not be among `column_names`. Values are
                compared with the column's type in the file, before any `schema` coercion. Row
                groups whose footer statistics rule out a match are not read at all; the remaining
                filter columns are decoded first, the other columns only for matching rows.
                `pyarrow.compute.Expression` filters are not supported.
                The filter applies per file, after that file's `row_selection`. Every file has to
                have the filter columns.
        """
    @property
    def source(self, /) -> str:
        """
        The source the dataset was opened from: its directory, or its URL.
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
            Defaults to `V2_0`.
        target_rows_per_row_group: How many rows each row group ideally shall have.
            Defaults to 5120.
        target_rows_per_file: How many rows each file ideally shall have.
            Defaults to 1310720 (256 row groups of the default size).
        column_compression: Which compression to use for which column. Has precedence over
            `compression` if that's also used. If `None` (and `compression` is also `None`), no
            compression will be used.
        compression: Which compression to use for all columns. Can be overridden for specific
            columns with `column_compression`. If `None` (and `column_compression` is also `None`),
            no compression will be used. Defaults to `SNAPPY`.
        statistics_enabled: Sets default statistics level for all columns (defaults to `PAGE`).
        statistics_truncate_length: Sets the max length of min/max value fields for page or row
            group level statistics, if enabled (when `statistics_enabled` is set to `CHUNK` or
            `PAGE`).
            `None` means that there will be no limit. Defaults to 1024.
        column_index_truncate_length: Sets the max length of min/max value fields for column index,
            if enabled (when `statistics_enabled` is set to `PAGE`).
            `None` means that there will be no limit. Defaults to 1024.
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
        metadata_sidecar_file: Also write a metadata sidecar file into `directory` on `close()`: a
            Parquet file without data whose footer lists the row groups of every part file, with
            each column chunk's `file_path` pointing at its part file. This is the `_metadata`
            convention of `pyarrow.parquet.write_metadata`, also understood by Dask, Spark and
            `pyarrow.dataset.parquet_dataset`. `True` writes it as `_metadata`, a string writes it
            under that file name, which must not end in `.parquet` (readers not given the name would
            take it for a data file), `False` (the default) writes none. Use the same value for
            `ParquetDataset`'s `metadata_sidecar_file` to read the dataset back through it. The
            sidecar is only written once every part file has been finalised successfully, so a
            failed write leaves none behind.
    """
    def __enter__(self, /) -> ParquetDatasetWriter: ...
    def __exit__(self, /, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None: ...
    def __new__(cls, /, directory: str | PathLike[str], schema: Schema | ArrowSchemaExportable, *, writer_version: WriterVersion = ..., target_rows_per_row_group: SupportsIndex = ..., target_rows_per_file: SupportsIndex = ..., column_compression: dict[str | Sequence[str], Compression | str] | None = None, compression: Compression | str | None = ..., statistics_enabled: EnabledStatistics | None = None, statistics_truncate_length: SupportsIndex | None = ..., column_index_truncate_length: SupportsIndex | None = ..., data_page_size_limit: SupportsIndex | None = None, dictionary_page_size_limit: SupportsIndex | None = None, coerce_types: bool | None = None, filename_index_digits: SupportsIndex | None = None, num_expected_files: SupportsIndex | None = None, metadata_sidecar_file: str | bool = ...) -> ParquetDatasetWriter: ...
    def close(self, /) -> None:
        """
        Close this dataset writer. Will finalize the last (i.e. currently open) file of the dataset
        (all others should already be finalized), then write the metadata sidecar file if
        `metadata_sidecar_file` was set.

        The recommended use of this class is as a context manager, which will close the file
        automatically.
        """
    def is_closed(self, /) -> bool:
        """
        Returns True if the dataset writer has already been closed.
        """
    def write(self, /, data: RecordBatch | Table | ArrowArrayExportable | ArrowStreamExportable) -> None:
        """
        Write a RecordBatch, a Table or any other Arrow data to the Parquet dataset.

        An object implementing `__arrow_c_stream__` is written as `write_table` does, otherwise one
        implementing `__arrow_c_array__` is written as `write_batch` does.

        Args:
            data: The data to write.
        """
    def write_batch(self, /, batch: RecordBatch | ArrowArrayExportable) -> None:
        """
        Write a single RecordBatch to the Parquet dataset.

        Args:
            batch: The RecordBatch to write.
        """
    def write_table(self, /, table: Table | ArrowStreamExportable) -> None:
        """
        Write every RecordBatch of a Table, or of any other Arrow stream, to the Parquet dataset.

        The stream is consumed batch by batch, each written as `write_batch` would write it, so
        it never has to fit into memory as a whole. An empty stream writes nothing.

        The stream's columns have to be the writer's, by name and position, even when it is empty;
        otherwise a `ValueError` is raised before anything is written.

        If the stream itself raises part-way, a `ValueError` carrying its message is raised here
        (the original exception type does not survive the Arrow C stream interface), and the writer
        is left as after a failed `write_batch`: it refuses further writes, and the rows written so
        far are not finalised.

        Args:
            table: The Table, or any object implementing `__arrow_c_stream__` (e.g. a
                `pyarrow.RecordBatchReader` or a polars DataFrame), to write.
        """

@disjoint_base
class ParquetFile:
    """
    Reader for a single parquet file.

    This reader can consume larger than memory parquet files.

    Examples:
        ```python
        file = ParquetFile("input.parquet")

        table: pyarrow.Table = file.read()

        row_group: pyarrow.Table = file.read_row_group(0)

        record_batch: pyarrow.RecordBatch
        for record_batch in file.read_row_batches():
            ...
        ```

    ---

    `__init__`: Initialize a `ParquetFile` reader.

    Args:
        source: A `Path` or `str` pointing to a local Parquet file; a URL (`s3://bucket/key`,
            `gs://bucket/key`, `az://container/key`, also `abfs[s]://`, `http[s]://host/path`,
            `file:///absolute/path` or `memory:///key`, all `memory://` URLs sharing one in-memory
            store for the lifetime of the process); the file's contents as `bytes`,
            `bytearray`, `memoryview` or any other object supporting the buffer protocol; or a
            binary file-like object such as `io.BytesIO` or a file opened in `"rb"` mode. `bytes`
            are used in place; other buffers, which could change later, are copied once, here. A
            seekable file-like object is read on demand, as `pyarrow` reads one: only the footer
            and the column chunks a read needs, so it must stay open while the `ParquetFile` is
            used, and its position is moved by every read. A file-like object that cannot seek
            is read completely, here, from its start. A text-mode stream or one that cannot be
            read raises `TypeError`, a closed file `ValueError`.
        storage_options: Options for the object store of a URL `source`, passed to
            `object_store`'s builder for its scheme, e.g. `{"aws_region": "eu-west-1",
            "aws_endpoint": "http://localhost:9000", "aws_allow_http": "true"}`,
            `{"aws_session_token": ...}` or `{"google_service_account": ...}`. Credentials not
            given here are read from the environment. Not allowed for any other `source`.
    """
    def __new__(cls, /, source: str | PathLike[str] | Buffer | SupportsRead[bytes], *, storage_options: dict[str, str] | None = None) -> ParquetFile: ...
    def __repr__(self, /) -> str: ...
    def __str__(self, /) -> str: ...
    def clear_metadata_cache(self, /) -> None:
        """
        Experimental: Clear the metadata cache populated with `.populate_metadata_cache()`.
        """
    def metadata(self, /) -> ParquetMetadata:
        """
        Will read & parse the parquet file footer and store it in a queryable Python object.
        """
    def populate_metadata_cache(self, /, column_index_policy: PageIndexPolicy | None = None, offset_index_policy: PageIndexPolicy | None = None) -> None:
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
    def read(self, /, *, row_group_ids: SupportsGetItem[int, SupportsIndex] | None = None, column_names: SupportsGetItem[int, str] | None = None, schema: Schema | ArrowSchemaExportable | None = None, row_selection: RowSelection | None = None, row_selection_policy: RowSelectionPolicy | None = None, filters: Sequence[tuple[str, str, Any]] | Sequence[Sequence[tuple[str, str, Any]]] | None = None) -> Table:
        """
        Read the whole file, or the parts of it that the arguments select, as one
        `pyarrow.Table`, like `pyarrow.parquet.ParquetFile.read`.

        The table has the schema of the selected columns (or `schema`) even if no row is read,
        e.g. for a file without rows, an empty `row_group_ids` list or a `row_selection` that
        selects nothing. Its columns are split into chunks of at most as many rows as the largest
        row group read has, so there is about one chunk per row group.

        Args:
            row_group_ids: If given, only read the row groups with the specified ids.
            column_names: An optional list of column names to load. Defaults to None, which means
                every column is loaded.
            schema: An optional schema to which to coerce the data, if possible. In the
                case that the explicit schema differs in unresolvable ways from the contents of
                the actual file's data, this will result in a SchemaCoercionError.
            row_selection: An optional RowSelection to specify which rows to read. This allows
                efficient skipping of rows during reading (applied before fetching column data).
                As with `read_row_batches`, it applies to the concatenation of the row groups
                selected by `row_group_ids`.
            row_selection_policy: [Experimental] Configure how row selections should be materialised
                during execution.
            filters: Only return rows matching these predicates, in the same list-of-tuples form
                `read_row_batches` takes (that of `pyarrow.parquet.read_table(filters=...)`).

        Returns:
            All selected rows as a `pyarrow.Table`.
        """
    def read_row_batches(self, /, row_group_ids: SupportsGetItem[int, SupportsIndex] | None = None, batch_size: SupportsIndex | None = 1024, column_names: SupportsGetItem[int, str] | None = None, schema: Schema | ArrowSchemaExportable | None = None, row_selection: RowSelection | None = None, row_selection_policy: RowSelectionPolicy | None = None, *, filters: Sequence[tuple[str, str, Any]] | Sequence[Sequence[tuple[str, str, Any]]] | None = None) -> FileRecordBatchIterator:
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
                Use `RowSelection.range([start], [end])`,
                `RowSelection.from_indices([list of indices])` or
                `RowSelection.from_selectors([list of RowSelectors])` to create selections.
                Note that when applying `row_selection` together with `row_group_ids`, the
                `row_selection` *after* the `row_group_ids` filtering was applied. In a practical
                example this means that when filtering for row groups 3 and 6,
                a `RowSelector.select(25)` will select the first 25 rows of the concatenation
                of row groups 3 and 6.
            row_selection_policy: [Experimental] Configure how row selections should be materialised
                during execution.
            filters: Only return rows matching these predicates, in the list-of-tuples (DNF) form
                of `pyarrow.parquet.read_table(filters=...)`: `[("col", op, value), ...]` is an
                AND of predicates, `[[...], [...]]` an OR of such ANDs. `op` is one of `==` (or
                `=`), `!=`, `<`, `<=`, `>`, `>=`, `in` and `not in`; values are `None`, `bool`,
                `int`, `float`, `str`, `bytes`, `datetime.date` or `datetime.datetime`, and a
                collection of those for `in`/`not in`. Null handling follows pyarrow: comparisons
                never match a null, `in` matches one only if the values contain `None`, and
                `not in` keeps nulls unless they do. Columns are top-level column names (no dotted
                paths into nested columns), and need not be among `column_names`. Values are
                compared with the column's type in the file, before any `schema` coercion. Row
                groups whose footer statistics rule out a match are not read at all; the remaining
                filter columns are decoded first, the other columns only for matching rows.
                `pyarrow.compute.Expression` filters are not supported.
                With `row_selection`, the selection picks row positions first and the filter
                then applies to the selected rows only.
        """
    def read_row_group(self, /, row_group_id: SupportsIndex, column_names: SupportsGetItem[int, str] | None = None, schema: Schema | ArrowSchemaExportable | None = None, *, table_batch_size: SupportsIndex | None = None, row_selection: RowSelection | None = None, row_selection_policy: RowSelectionPolicy | None = None, filters: Sequence[tuple[str, str, Any]] | Sequence[Sequence[tuple[str, str, Any]]] | None = None) -> Table:
        """
        Read all rows of a single row group as a `pyarrow.Table`, like
        `pyarrow.parquet.ParquetFile.read_row_group`.

        Args:
            row_group_id: Index of the row group to load.
            column_names: An optional list of column names to load. Defaults to None, which means
                every column is loaded.
            schema: An optional schema to which to coerce RecordBatch data, if possible. In the
                case that the explicit schema differs in unresolvable ways from the contents of
                the actual file's data, this will result in a SchemaCoercionError.
            table_batch_size: Maximum number of rows per chunk of the returned table's columns.
                Defaults to None, which reads the row group in as few chunks as possible (usually
                one).
            row_selection: An optional RowSelection to specify which rows to read. This allows
                efficient skipping of rows during reading (applied before fetching column data).
                Note that the `row_selection` will be applied relative to the start of
                the row group, which means that a `RowSelector.select(5)` would select the first 5
                rows of your specified row group.
            row_selection_policy: [Experimental] Configure how row selections should be materialised
                during execution.
            filters: Only return rows matching these predicates, in the list-of-tuples (DNF) form
                of `pyarrow.parquet.read_table(filters=...)`: `[("col", op, value), ...]` is an
                AND of predicates, `[[...], [...]]` an OR of such ANDs. `op` is one of `==` (or
                `=`), `!=`, `<`, `<=`, `>`, `>=`, `in` and `not in`; values are `None`, `bool`,
                `int`, `float`, `str`, `bytes`, `datetime.date` or `datetime.datetime`, and a
                collection of those for `in`/`not in`. Null handling follows pyarrow: comparisons
                never match a null, `in` matches one only if the values contain `None`, and
                `not in` keeps nulls unless they do. Columns are top-level column names (no dotted
                paths into nested columns), and need not be among `column_names`. Values are
                compared with the column's type in the file, before any `schema` coercion. Row
                groups whose footer statistics rule out a match are not read at all; the remaining
                filter columns are decoded first, the other columns only for matching rows.
                `pyarrow.compute.Expression` filters are not supported.
                With `row_selection`, the selection picks row positions first and the filter
                then applies to the selected rows only. If no row matches, the returned table is
                empty (but has the schema).
        """
    def read_row_groups(self, /, row_group_ids: SupportsGetItem[int, SupportsIndex], *, column_names: SupportsGetItem[int, str] | None = None, schema: Schema | ArrowSchemaExportable | None = None, row_selection: RowSelection | None = None, row_selection_policy: RowSelectionPolicy | None = None, filters: Sequence[tuple[str, str, Any]] | Sequence[Sequence[tuple[str, str, Any]]] | None = None) -> Table:
        """
        Read the given row groups as one `pyarrow.Table`, like
        `pyarrow.parquet.ParquetFile.read_row_groups`. The same as `read(row_group_ids=...)`.

        Args:
            row_group_ids: The ids of the row groups to read, in the order to read them in.
            column_names: An optional list of column names to load. Defaults to None, which means
                every column is loaded.
            schema: An optional schema to which to coerce the data, if possible. In the
                case that the explicit schema differs in unresolvable ways from the contents of
                the actual file's data, this will result in a SchemaCoercionError.
            row_selection: An optional RowSelection to specify which rows to read, relative to the
                concatenation of the row groups in `row_group_ids`.
            row_selection_policy: [Experimental] Configure how row selections should be materialised
                during execution.
            filters: Only return rows matching these predicates, in the same list-of-tuples form
                `read_row_batches` takes (that of `pyarrow.parquet.read_table(filters=...)`).

        Returns:
            The rows of the given row groups as a `pyarrow.Table`.
        """
    @property
    def source(self, /) -> str:
        """
        The source the file was opened from: its path, its URL, or `"<bytes>"` or
        `"<file-like>"`.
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
        file: Path or binary file-like object to write to. A file-like object needs a `write()`
            taking `bytes` (`flush()` is called if it has one); a text-mode stream or one that
            cannot be written raises `TypeError`, a closed file `ValueError`, before anything is
            written.
        schema: The schema in which the RecordBatches are encoded in.
        writer_version: Which parquet version will be written. Currently available are V1_0
            and V2_0, while libraries such as `pyarrow` & others seem to default to version 2, as
            this can have significant benefits on both compression and performance metrics.
            Defaults to `V2_0`.
        target_rows_per_row_group: How many rows each row group ideally shall have.
            Defaults to 5120.
        column_compression: Which compression to use for which column. Has precedence over
            `compression` if that's also used. If `None` (and `compression` is also `None`), no
            compression will be used.
        compression: Which compression to use for all columns. Can be overridden for specific
            columns with `column_compression`. If `None`, no compression will be used.
            Defaults to `SNAPPY`.
        statistics_enabled: Sets default statistics level for all columns (defaults to `PAGE`).
        statistics_truncate_length: Sets the max length of min/max value fields for page or row
            group level statistics, if enabled (when `statistics_enabled` is set to `CHUNK` or
            `PAGE`).
            `None` means that there will be no limit. Defaults to 1024.
        column_index_truncate_length: Sets the max length of min/max value fields for column index,
            if enabled (when `statistics_enabled` is set to `PAGE`).
            `None` means that there will be no limit. Defaults to 1024.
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
    """
    def __enter__(self, /) -> ParquetFileWriter: ...
    def __exit__(self, /, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None: ...
    def __new__(cls, /, file: str | PathLike[str] | SupportsWrite[bytes], schema: Schema | ArrowSchemaExportable, *, writer_version: WriterVersion = ..., target_rows_per_row_group: SupportsIndex = ..., column_compression: dict[str | Sequence[str], Compression | str] | None = None, compression: Compression | str | None = ..., statistics_enabled: EnabledStatistics | None = None, statistics_truncate_length: SupportsIndex | None = ..., column_index_truncate_length: SupportsIndex | None = ..., data_page_size_limit: SupportsIndex | None = None, dictionary_page_size_limit: SupportsIndex | None = None, coerce_types: bool | None = None) -> ParquetFileWriter: ...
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
    def write(self, /, data: RecordBatch | Table | ArrowArrayExportable | ArrowStreamExportable) -> None:
        """
        Write a RecordBatch, a Table or any other Arrow data to the Parquet file.

        An object implementing `__arrow_c_stream__` is written as `write_table` does, otherwise one
        implementing `__arrow_c_array__` is written as `write_batch` does.

        Args:
            data: The data to write.
        """
    def write_batch(self, /, batch: RecordBatch | ArrowArrayExportable) -> None:
        """
        Write a single RecordBatch to the Parquet file.

        Args:
            batch: The RecordBatch to write.
        """
    def write_table(self, /, table: Table | ArrowStreamExportable) -> None:
        """
        Write every RecordBatch of a Table, or of any other Arrow stream, to the Parquet file.

        The stream is consumed batch by batch, each written as `write_batch` would write it, so
        it never has to fit into memory as a whole. An empty stream writes nothing.

        The stream's columns have to be the writer's, by name and position, even when it is empty;
        otherwise a `ValueError` is raised before anything is written.

        If the stream itself raises part-way, a `ValueError` carrying its message is raised here
        (the original exception type does not survive the Arrow C stream interface), and the writer
        is left as after a failed `write_batch`: it refuses further writes, and the rows written so
        far are not finalised.

        Args:
            table: The Table, or any object implementing `__arrow_c_stream__` (e.g. a
                `pyarrow.RecordBatchReader` or a polars DataFrame), to write.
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
    def num_row_groups(self, /) -> int:
        """
        Number of row groups in the file or dataset.
        """
    @property
    def num_rows(self, /) -> int:
        """
        Number of rows in the file or dataset.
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
    def column(self, /, i: SupportsIndex) -> ColumnChunkMetadata:
        """
        Metadata of one column chunk in the row group.

        Args:
            i: Index of the column chunk, i.e. of the leaf column in the schema.

        Returns:
            The column chunk's metadata.

        Raises:
            IndexError: If `i` is not in `range(num_columns)`.
        """
    @property
    def columns(self, /) -> list[ColumnChunkMetadata]:
        """
        Metadata of every column chunk in the row group, in schema order.
        """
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
    def num_columns(self, /) -> int:
        """
        Number of column chunks in the row group, one per leaf column of the schema.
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
    @property
    def total_compressed_size(self, /) -> int:
        """
        Size of the row group's data in bytes, compressed, as stored in the file: the sum of its
        column chunks' `total_compressed_size`.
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
    def from_indices(cls, /, indices: SupportsGetItem[int, SupportsIndex]) -> RowSelection:
        """
        Create a RowSelection from specific row indices.

        Args:
            indices: Sorted list of row indices to select (must be sorted and unique)
        """
    @classmethod
    def from_selectors(cls, /, selectors: SupportsGetItem[int, RowSelector]) -> RowSelection:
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
    def range(cls, /, start: SupportsIndex, end: SupportsIndex, step: SupportsIndex | None = None) -> RowSelection:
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
    def select(cls, /, row_count: SupportsIndex) -> RowSelector:
        """
        Create a RowSelector that selects the specified number of rows.

        Args:
            row_count: Number of rows to select
        """
    @classmethod
    def skip(cls, /, row_count: SupportsIndex) -> RowSelector:
        """
        Create a RowSelector that skips the specified number of rows.

        Args:
            row_count: Number of rows to skip
        """

@final
class Statistics:
    """
    Statistics about one column chunk, as stored in the Parquet footer.

    Tries to be similar to `pyarrow.parquet.Statistics`. These are the statistics the writer stored
    in the footer, so reading them costs no IO beyond the footer; the data is never scanned. Any
    statistic the writer did not store is `None`, never a made-up `0`.
    """
    def __repr__(self, /) -> str: ...
    @property
    def distinct_count(self, /) -> int | None:
        """
        Number of distinct values in the column chunk, if stored. Few writers store it.
        """
    @property
    def has_min_max(self, /) -> bool:
        """
        Whether both a min and a max are stored.
        """
    @property
    def logical_type(self, /) -> str | None:
        """
        Name of the column's logical type, e.g. `"STRING"`, `"TIMESTAMP"` or `"DECIMAL"`, spelled as
        `pyarrow.parquet.ParquetLogicalType.type` spells it, or `None` if the column has none.
        """
    @property
    def max(self, /) -> object | None:
        """
        Largest value of the column chunk, decoded like `min`.
        """
    @property
    def max_raw(self, /) -> bytes | None:
        """
        `max` as the bytes stored in the footer, see `min_raw`.
        """
    @property
    def min(self, /) -> object | None:
        """
        Smallest value of the column chunk, as the Python equivalent of the column's logical type.

        For example `int`, `float`, `bool`, `str` for strings, `bytes` for other binary data,
        `datetime.date`, `datetime.time`, `datetime.datetime` and `decimal.Decimal`; the same value
        `pyarrow.parquet.Statistics.min` returns. A writer may store a truncated min for long string
        or binary values, which is returned as stored. `None` unless both min and max are stored.
        """
    @property
    def min_raw(self, /) -> bytes | None:
        """
        `min` as the bytes stored in the footer, the value's plain encoding.

        Unlike `pyarrow.parquet.Statistics.min_raw`, which decodes to the physical type, this is
        always the undecoded `bytes`. `None` unless both min and max are stored.
        """
    @property
    def null_count(self, /) -> int | None:
        """
        Number of null values in the column chunk, if stored.
        """
    @property
    def physical_type(self, /) -> str:
        """
        Physical type of the column, e.g. `"INT64"` or `"BYTE_ARRAY"`.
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
