"""Readers and writers for Parquet files and datasets (directories of Parquet files), written in Rust.

The whole API is this one flat namespace, like `pyarrow.parquet`: `ParquetFile` and
`ParquetDataset` to read, `ParquetFileWriter` and `ParquetDatasetWriter` to write, and the options,
metadata and helper functions that go with them. Data comes and goes as `pyarrow` objects, or as
anything implementing the Arrow PyCapsule interface (see `disco.parquet.protocols`).
"""

from ._concat import concat
from ._lib import (
    DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
    DEFAULT_COMPRESSION,
    DEFAULT_FILE_BUFFER_SIZE,
    DEFAULT_NUM_ROWS_PER_FILE,
    DEFAULT_NUM_ROWS_PER_ROW_GROUP,
    DEFAULT_STATISTICS_TRUNCATE_LENGTH,
    DEFAULT_WRITER_VERSION,
    ColumnPath,
    Compression,
    DatasetRecordBatchIterator,
    EnabledStatistics,
    FileRecordBatchIterator,
    PageIndexPolicy,
    ParquetDataset,
    ParquetDatasetWriter,
    ParquetFile,
    ParquetFileInfo,
    ParquetFileWriter,
    ParquetMetadata,
    RowGroupMetadata,
    RowSelection,
    RowSelectionPolicy,
    RowSelector,
    S3Config,
    WriterVersion,
    cast_array,
    cast_record_batch,
    repartition_dataset,
)
from ._types import ParquetCompression
from ._version import VERSION
from .protocols import ArrowArrayExportable, ArrowSchemaExportable, ArrowStreamExportable

__version__ = VERSION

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
    "concat",
    "FileRecordBatchIterator",
    "DatasetRecordBatchIterator",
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
