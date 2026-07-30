from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from os import PathLike
from pathlib import Path
from typing import Any, BinaryIO, ClassVar, Literal, Self, overload

from pyarrow import Array, Field, RecordBatch, Schema, Table

from .protocols import ArrowArrayExportable as ArrowArrayExportable
from .protocols import ArrowSchemaExportable as ArrowSchemaExportable
from .protocols import ArrowStreamExportable as ArrowStreamExportable

__version__: str

DEFAULT_NUM_ROWS_PER_ROW_GROUP: int = 5120
DEFAULT_NUM_ROWS_PER_FILE: int = 5120 * 256
DEFAULT_COMPRESSION: str = "snappy"
DEFAULT_STATISTICS_TRUNCATE_LENGTH: int = 1024
DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH: int = 1024
DEFAULT_FILE_BUFFER_SIZE: int = 1024 * 1024  # 1MiB

class WriterVersion:
    V1_0: ClassVar[Self]
    V2_0: ClassVar[Self]

    @staticmethod
    def default() -> WriterVersion:
        """
        Default is `WriterVersion.V2_0`, this is a workaround for a 'pdoc' bug
        """

DEFAULT_WRITER_VERSION: WriterVersion = WriterVersion.default()

ParquetCompression = Literal["brotli", "gzip", "lzo", "lz4", "lz4_raw", "snappy", "uncompressed", "zstd"]

class RowGroupMetadata:
    file_name: str
    num_rows: int
    total_byte_size: int
    file_offset: int | None
    ordinal: int | None

class ParquetMetadata:
    version: int
    created_by: str | None
    num_rows: int
    num_row_groups: int
    schema: Schema
    row_groups: list[RowGroupMetadata]
    memory_size: int
    column_compression: dict[str, ParquetCompression] | None
    approximated_with_num_files: int
    total_num_files: int
    additional_schemas: list[Schema]

class ParquetFileInfo:
    def __init__(
        self,
        path: str | PathLike[str],
        num_row_groups: int,
        num_rows_per_row_group: list[int],
    ) -> None: ...

    path: Path
    num_row_groups: int
    num_rows_per_row_group: list[int]

class Statistics:
    num_rows: int
    num_lines: int | None
    num_bytes: int | None
    num_chars: int | None

class RowSelector:
    @classmethod
    def select(cls, row_count: int) -> Self: ...
    @classmethod
    def skip(cls, row_count: int) -> Self: ...
    @property
    def row_count(self) -> int: ...
    @property
    def is_skip(self) -> bool: ...

class RowSelection:
    @classmethod
    def range(cls, start: int, end: int, step: int | None = None) -> Self: ...
    @classmethod
    def from_indices(cls, indices: Sequence[int]) -> Self: ...
    @classmethod
    def from_selectors(cls, selectors: Sequence[RowSelector]) -> Self: ...
    def intersection(self, other: Self) -> Self: ...
    def union(self, other: Self) -> Self: ...
    def selectors(self) -> list[RowSelector]: ...
    def row_count(self) -> int: ...
    def skipped_row_count(self) -> int: ...

class S3Config:
    def __init__(
        self,
        bucket: str,
        region: str | None = None,
        endpoint: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
    ) -> None: ...

class ParquetFile:
    # str for both local paths and remote (S3) object keys
    source: str

    def __init__(
        self,
        source: str | PathLike[str],
        file_buffer_size: int | None = DEFAULT_FILE_BUFFER_SIZE,
    ) -> None: ...
    @staticmethod
    def from_s3(config: S3Config, path: str) -> ParquetFile: ...
    def populate_metadata_cache(
        self, column_index_policy: PageIndexPolicy | None = None, offset_index_policy: PageIndexPolicy | None = None
    ) -> None: ...
    def clear_metadata_cache(self) -> None: ...
    def gather_parquet_file_info(self) -> list[ParquetFileInfo]: ...
    def file_info(self) -> ParquetFileInfo: ...
    def read_row_batches(
        self,
        row_group_ids: list[int] | None = None,
        batch_size: int | None = 1024,
        column_names: list[str] | None = None,
        schema: Schema | ArrowSchemaExportable | None = None,
        row_selection: RowSelection | None = None,
        row_selection_policy: RowSelectionPolicy | None = None,
    ) -> Iterator[RecordBatch]: ...
    def head(self, n: int) -> RowSelection: ...
    def tail(self, n: int) -> RowSelection: ...
    # `table_batch_size` discriminates the return type, hence the two overloads.
    @overload
    def read_row_group(
        self,
        row_group_id: int,
        column_names: list[str] | None = None,
        schema: Schema | ArrowSchemaExportable | None = None,
        *,
        table_batch_size: int,
        row_selection: RowSelection | None = None,
        row_selection_policy: RowSelectionPolicy | None = None,
    ) -> Table: ...
    @overload
    def read_row_group(
        self,
        row_group_id: int,
        column_names: list[str] | None = None,
        schema: Schema | ArrowSchemaExportable | None = None,
        *,
        table_batch_size: None = None,
        row_selection: RowSelection | None = None,
        row_selection_policy: RowSelectionPolicy | None = None,
    ) -> RecordBatch: ...
    def metadata(self) -> ParquetMetadata: ...
    def column_statistics(
        self,
        column_names: list[str],
        num_rows: int | None = 5120,
        count_lines: bool = True,
        count_bytes: bool = True,
        count_chars: bool = True,
        extrapolate: bool = True,
    ) -> dict[str, Statistics]: ...

class ParquetDataset:
    # str for both local paths and remote (S3) key prefixes
    source: str
    metadata_sidecar_file: str | None
    max_concurrent_io_ops: int
    exclude_files: list[Path] | None

    def __init__(
        self,
        source: str | PathLike[str],
        metadata_sidecar_file: bool | str | PathLike[str] = False,
        max_concurrent_io_ops: int = 100,
        exclude_files: Sequence[Path] | None = None,
        file_buffer_size: int | None = DEFAULT_FILE_BUFFER_SIZE,
    ) -> None: ...
    @staticmethod
    def from_s3(
        config: S3Config,
        prefix: str,
        max_concurrent_io_ops: int = 100,
        exclude_keys: list[str] | None = None,
        metadata_sidecar_key: str | None = None,
        prefetch_files: int = 0,
        read_ahead_batches: int = 1,
    ) -> ParquetDataset: ...
    def read_row_batches(
        self,
        batch_size: int | None = 1024,
        column_names: list[str] | None = None,
        schema: Schema | ArrowSchemaExportable | None = None,
        row_selection: RowSelection | None = None,
    ) -> Iterator[RecordBatch]: ...
    def gather_parquet_file_info(self) -> list[ParquetFileInfo]: ...
    def approx_num_rows(self, num_footers: int | None = 10) -> int: ...
    def metadata(self, max_files: int | None = None) -> ParquetMetadata: ...
    def column_statistics(
        self,
        column_names: list[str],
        num_rows: int | None = 5120,
        count_lines: bool = True,
        count_bytes: bool = True,
        count_chars: bool = True,
        extrapolate: bool = True,
        num_footers: int = 10,
    ) -> dict[str, Statistics]: ...
    @property
    def num_files(self) -> int: ...
    @property
    def files(self) -> list[Path]: ...

class EnabledStatistics:
    NONE: ClassVar[Self]
    CHUNK: ClassVar[Self]
    PAGE: ClassVar[Self]

def repartition_dataset(
    dataset: ParquetDataset,
    output_dir: str | PathLike[str],
    *,
    writer_version: WriterVersion = DEFAULT_WRITER_VERSION,
    target_rows_per_row_group: int,
    target_rows_per_file: int,
    preserve_compression: bool = True,
    column_compression: Mapping[str, str] | None = None,
    compression: str | None = None,
    statistics_enabled: EnabledStatistics | None = None,
    statistics_truncate_length: int | None = DEFAULT_STATISTICS_TRUNCATE_LENGTH,
    column_index_truncate_length: int | None = DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
    coerce_types: bool | None = None,
    schema: Schema | ArrowSchemaExportable | None = None,
    batch_size: int | None = None,
    logging_frequency: int | None = 10,
) -> None: ...

class ColumnPath:
    def __init__(self, path: str | Sequence[str]) -> None: ...

class Compression:
    compression: ParquetCompression
    compression_level: int | None = None

    def __init__(
        self,
        compression: ParquetCompression | str,
        compression_level: int | None = None,
    ) -> None: ...
    @classmethod
    def from_string(cls, compression_str: str) -> Self: ...

class PageIndexPolicy:
    SKIP: ClassVar[Self]
    OPTIONAL: ClassVar[Self]
    REQUIRED: ClassVar[Self]

class RowSelectionPolicy:
    SELECTORS: ClassVar[Self]
    MASK: ClassVar[Self]

class ParquetFileWriter:
    def __init__(
        self,
        file: str | PathLike[str] | BinaryIO,
        schema: Schema | ArrowSchemaExportable,
        *,
        writer_version: WriterVersion = DEFAULT_WRITER_VERSION,
        target_rows_per_row_group: int = DEFAULT_NUM_ROWS_PER_ROW_GROUP,
        column_compression: Mapping[ColumnPath | str, Compression | str] | None = None,
        compression: Compression | str | None = DEFAULT_COMPRESSION,
        statistics_enabled: EnabledStatistics | None = None,
        statistics_truncate_length: int | None = DEFAULT_STATISTICS_TRUNCATE_LENGTH,
        column_index_truncate_length: int | None = DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
        data_page_size_limit: int | None = None,
        dictionary_page_size_limit: int | None = None,
        coerce_types: bool | None = None,
        file_buffer_size: int | None = DEFAULT_FILE_BUFFER_SIZE,
    ) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, type: Any, value: Any, traceback: Any) -> None: ...
    def close(self) -> None: ...
    def is_closed(self) -> bool: ...
    def write_batch(self, batch: RecordBatch | ArrowArrayExportable) -> None: ...

class ParquetDatasetWriter:
    def __init__(
        self,
        directory: str | PathLike[str],
        schema: Schema | ArrowSchemaExportable,
        *,
        writer_version: WriterVersion = DEFAULT_WRITER_VERSION,
        target_rows_per_row_group: int = DEFAULT_NUM_ROWS_PER_ROW_GROUP,
        target_rows_per_file: int = DEFAULT_NUM_ROWS_PER_FILE,
        column_compression: Mapping[ColumnPath | str, Compression | str] | None = None,
        compression: Compression | str | None = DEFAULT_COMPRESSION,
        statistics_enabled: EnabledStatistics | None = None,
        statistics_truncate_length: int | None = DEFAULT_STATISTICS_TRUNCATE_LENGTH,
        column_index_truncate_length: int | None = DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
        data_page_size_limit: int | None = None,
        dictionary_page_size_limit: int | None = None,
        coerce_types: bool | None = None,
        filename_index_digits: int | None = None,
        num_expected_files: int | None = None,
        file_buffer_size: int | None = DEFAULT_FILE_BUFFER_SIZE,
    ) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, type: Any, value: Any, traceback: Any) -> None: ...
    def close(self) -> None: ...
    def is_closed(self) -> bool: ...
    def write_batch(self, batch: RecordBatch | ArrowArrayExportable) -> None: ...

def cast_record_batch(
    record_batch: RecordBatch | ArrowArrayExportable, schema: Schema | ArrowSchemaExportable
) -> RecordBatch: ...
def cast_array(array: Array | ArrowArrayExportable, field: Field | ArrowSchemaExportable) -> Array: ...  # type: ignore[type-arg]
