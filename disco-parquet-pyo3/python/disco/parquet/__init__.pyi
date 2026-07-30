from __future__ import annotations

from collections.abc import Iterator, Sequence
from os import PathLike
from pathlib import Path
from typing import Any, BinaryIO, ClassVar, Self, final, overload

from pyarrow import Array, Field, RecordBatch, Schema, Table
from typing_extensions import disjoint_base

from ._types import ParquetCompression as ParquetCompression
from .protocols import ArrowArrayExportable as ArrowArrayExportable
from .protocols import ArrowSchemaExportable as ArrowSchemaExportable
from .protocols import ArrowStreamExportable as ArrowStreamExportable

__all__ = [
    "DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH",
    "DEFAULT_COMPRESSION",
    "DEFAULT_NUM_ROWS_PER_ROW_GROUP",
    "DEFAULT_NUM_ROWS_PER_FILE",
    "DEFAULT_STATISTICS_TRUNCATE_LENGTH",
    "DEFAULT_WRITER_VERSION",
    "DEFAULT_FILE_BUFFER_SIZE",
    "Compression",
    "ColumnPath",
    "EnabledStatistics",
    "ParquetCompression",
    "ParquetDataset",
    "ParquetFile",
    "ParquetFileInfo",
    "ParquetFileWriter",
    "ParquetMetadata",
    "ParquetDatasetWriter",
    "RowGroupMetadata",
    "repartition_dataset",
    "Statistics",
    "ArrowSchemaExportable",
    "ArrowArrayExportable",
    "ArrowStreamExportable",
    "cast_array",
    "cast_record_batch",
    "RowSelector",
    "RowSelection",
    "WriterVersion",
    "PageIndexPolicy",
    "RowSelectionPolicy",
    "S3Config",
]

__version__: str

DEFAULT_NUM_ROWS_PER_ROW_GROUP: int = 5120
DEFAULT_NUM_ROWS_PER_FILE: int = 5120 * 256
# Uppercase because this is `parquet::basic::Compression::to_string()`, not one of the lowercase
# names `ParquetCompression` accepts. `Compression.from_string` takes either.
DEFAULT_COMPRESSION: str = "SNAPPY"
DEFAULT_STATISTICS_TRUNCATE_LENGTH: int = 1024
DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH: int = 1024
DEFAULT_FILE_BUFFER_SIZE: int = 1024 * 1024  # 1MiB

# Every class below is a `#[pyclass]`, which is a C extension type: it is a disjoint base (it cannot
# take part in multiple inheritance with another such type), and it is `@final` unless the Rust side
# opts in with `#[pyclass(subclass)]` — only `ParquetFile` and `ParquetDataset` do.
#
# Constructors are `__new__`, not `__init__`: PyO3's `#[new]` populates `tp_new` and leaves
# `tp_init` inherited from `object`.

@final
class WriterVersion:
    V1_0: ClassVar[Self]
    V2_0: ClassVar[Self]

    @staticmethod
    def default() -> WriterVersion:
        """
        Default is `WriterVersion.V2_0`, this is a workaround for a 'pdoc' bug
        """

DEFAULT_WRITER_VERSION: WriterVersion = WriterVersion.default()

@final
class RowGroupMetadata:
    @property
    def file_name(self) -> str: ...
    @property
    def num_rows(self) -> int: ...
    @property
    def total_byte_size(self) -> int: ...
    @property
    def file_offset(self) -> int | None: ...
    @property
    def ordinal(self) -> int | None: ...

@final
class ParquetMetadata:
    @property
    def version(self) -> int: ...
    @property
    def created_by(self) -> str | None: ...
    @property
    def num_rows(self) -> int: ...
    @property
    def num_row_groups(self) -> int: ...
    @property
    def schema(self) -> Schema: ...
    @property
    def row_groups(self) -> list[RowGroupMetadata]: ...
    @property
    def memory_size(self) -> int: ...
    @property
    def column_compression(self) -> dict[str, ParquetCompression] | None: ...
    @property
    def approximated_with_num_files(self) -> int: ...
    @property
    def total_num_files(self) -> int: ...
    @property
    def additional_schemas(self) -> list[Schema]: ...

@final
class ParquetFileInfo:
    def __new__(
        cls,
        path: str | PathLike[str],
        num_row_groups: int,
        num_rows_per_row_group: Sequence[int],
    ) -> Self: ...
    @property
    def path(self) -> Path: ...
    @property
    def num_row_groups(self) -> int: ...
    @property
    def num_rows_per_row_group(self) -> list[int]: ...

@final
class Statistics:
    @property
    def num_rows(self) -> int: ...
    @property
    def num_lines(self) -> int | None: ...
    @property
    def num_bytes(self) -> int | None: ...
    @property
    def num_chars(self) -> int | None: ...

@final
class RowSelector:
    @classmethod
    def select(cls, row_count: int) -> Self: ...
    @classmethod
    def skip(cls, row_count: int) -> Self: ...
    @property
    def row_count(self) -> int: ...
    @property
    def is_skip(self) -> bool: ...

@final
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

@final
class S3Config:
    def __new__(
        cls,
        bucket: str,
        region: str | None = None,
        endpoint: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
    ) -> Self: ...

@disjoint_base
class ParquetFile:
    def __new__(
        cls,
        source: str | PathLike[str],
        file_buffer_size: int | None = ...,
    ) -> Self: ...
    # str for both local paths and remote (S3) object keys
    @property
    def source(self) -> str: ...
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
        row_group_ids: Sequence[int] | None = None,
        batch_size: int | None = 1024,
        column_names: Sequence[str] | None = None,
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
        column_names: Sequence[str] | None = None,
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
        column_names: Sequence[str] | None = None,
        schema: Schema | ArrowSchemaExportable | None = None,
        *,
        table_batch_size: None = None,
        row_selection: RowSelection | None = None,
        row_selection_policy: RowSelectionPolicy | None = None,
    ) -> RecordBatch: ...
    def metadata(self) -> ParquetMetadata: ...
    def column_statistics(
        self,
        column_names: Sequence[str],
        num_rows: int | None = 5120,
        count_lines: bool = True,
        count_bytes: bool = True,
        count_chars: bool = True,
        extrapolate: bool = True,
    ) -> dict[str, Statistics]: ...

@disjoint_base
class ParquetDataset:
    def __new__(
        cls,
        source: str | PathLike[str],
        metadata_sidecar_file: bool | str | PathLike[str] = ...,
        max_concurrent_io_ops: int = ...,
        exclude_files: Sequence[str | PathLike[str]] | None = None,
        file_buffer_size: int | None = ...,
    ) -> Self: ...
    # str for both local paths and remote (S3) key prefixes
    @property
    def source(self) -> str: ...
    @property
    def metadata_sidecar_file(self) -> str | None: ...
    # The setter is wider than the getter: `True` selects the default `_metadata` name, `False`
    # clears it, and a path sets an explicit one — but reading back always gives the resolved name.
    @metadata_sidecar_file.setter
    def metadata_sidecar_file(self, metadata_sidecar_file: bool | str | PathLike[str]) -> None: ...
    @property
    def max_concurrent_io_ops(self) -> int: ...
    @property
    def exclude_files(self) -> list[Path] | None: ...
    # Also wider than the getter: paths are resolved to absolute ones on the way in.
    @exclude_files.setter
    def exclude_files(self, exclude_files: Sequence[str | PathLike[str]] | None) -> None: ...
    @staticmethod
    def from_s3(
        config: S3Config,
        prefix: str,
        max_concurrent_io_ops: int = ...,
        exclude_keys: Sequence[str] | None = None,
        metadata_sidecar_key: str | None = None,
        prefetch_files: int = ...,
        read_ahead_batches: int = ...,
    ) -> ParquetDataset: ...
    def read_row_batches(
        self,
        batch_size: int | None = 1024,
        column_names: Sequence[str] | None = None,
        schema: Schema | ArrowSchemaExportable | None = None,
        row_selection: RowSelection | None = None,
    ) -> Iterator[RecordBatch]: ...
    def gather_parquet_file_info(self) -> list[ParquetFileInfo]: ...
    def approx_num_rows(self, num_footers: int | None = 10) -> int: ...
    def metadata(self, max_files: int | None = None) -> ParquetMetadata: ...
    def column_statistics(
        self,
        column_names: Sequence[str],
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

@final
class EnabledStatistics:
    NONE: ClassVar[Self]
    CHUNK: ClassVar[Self]
    PAGE: ClassVar[Self]

def repartition_dataset(
    dataset: ParquetDataset,
    output_dir: str | PathLike[str],
    *,
    writer_version: WriterVersion = ...,
    target_rows_per_row_group: int,
    target_rows_per_file: int,
    preserve_compression: bool = True,
    column_compression: dict[ColumnPath | str, Compression | str] | None = None,
    compression: Compression | str | None = None,
    statistics_enabled: EnabledStatistics | None = None,
    statistics_truncate_length: int | None = ...,
    column_index_truncate_length: int | None = ...,
    coerce_types: bool | None = None,
    schema: Schema | ArrowSchemaExportable | None = None,
    batch_size: int | None = None,
    logging_frequency: int | None = 10,
) -> None: ...

@final
class ColumnPath:
    def __new__(cls, path: str | Sequence[str]) -> Self: ...

@final
class Compression:
    @property
    def compression(self) -> ParquetCompression: ...
    @property
    def compression_level(self) -> int | None: ...
    # Both arguments are optional; `Compression()` is `Compression(uncompressed)`.
    def __new__(
        cls,
        compression: ParquetCompression | str | None = None,
        compression_level: int | None = None,
    ) -> Self: ...
    @classmethod
    def from_string(cls, compression_str: str) -> Self: ...

@final
class PageIndexPolicy:
    SKIP: ClassVar[Self]
    OPTIONAL: ClassVar[Self]
    REQUIRED: ClassVar[Self]

@final
class RowSelectionPolicy:
    SELECTORS: ClassVar[Self]
    MASK: ClassVar[Self]

@final
class ParquetFileWriter:
    def __new__(
        cls,
        file: str | PathLike[str] | BinaryIO,
        schema: Schema | ArrowSchemaExportable,
        *,
        writer_version: WriterVersion = ...,
        target_rows_per_row_group: int = ...,
        column_compression: dict[ColumnPath | str, Compression | str] | None = None,
        compression: Compression | str | None = ...,
        statistics_enabled: EnabledStatistics | None = None,
        statistics_truncate_length: int | None = ...,
        column_index_truncate_length: int | None = ...,
        data_page_size_limit: int | None = None,
        dictionary_page_size_limit: int | None = None,
        coerce_types: bool | None = None,
        file_buffer_size: int | None = ...,
    ) -> Self: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None: ...
    def close(self) -> None: ...
    def is_closed(self) -> bool: ...
    def write_batch(self, batch: RecordBatch | ArrowArrayExportable) -> None: ...

@final
class ParquetDatasetWriter:
    def __new__(
        cls,
        directory: str | PathLike[str],
        schema: Schema | ArrowSchemaExportable,
        *,
        writer_version: WriterVersion = ...,
        target_rows_per_row_group: int = ...,
        target_rows_per_file: int = ...,
        column_compression: dict[ColumnPath | str, Compression | str] | None = None,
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
    ) -> Self: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None: ...
    def close(self) -> None: ...
    def is_closed(self) -> bool: ...
    def write_batch(self, batch: RecordBatch | ArrowArrayExportable) -> None: ...

def cast_record_batch(
    record_batch: RecordBatch | ArrowArrayExportable, schema: Schema | ArrowSchemaExportable
) -> RecordBatch: ...
def cast_array(array: Array | ArrowArrayExportable, field: Field | ArrowSchemaExportable) -> Array: ...  # type: ignore[type-arg]
