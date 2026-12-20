"""Readers and writers for Parquet files and datasets (directories of Parquet files), written in Rust.

The whole API is this one flat namespace, like `pyarrow.parquet`: `ParquetFile` and
`ParquetDataset` to read, `ParquetFileWriter` and `ParquetDatasetWriter` to write, and the options
and metadata that go with them. Data comes and goes as `pyarrow` objects, or as anything
implementing the Arrow PyCapsule interface (see `disco.parquet.protocols`).
"""

from ._lib import (
    ColumnChunkMetadata,
    Compression,
    DatasetRecordBatchIterator,
    EnabledStatistics,
    FileRecordBatchIterator,
    PageIndexPolicy,
    ParquetDataset,
    ParquetDatasetWriter,
    ParquetFile,
    ParquetFileWriter,
    ParquetMetadata,
    RowGroupMetadata,
    RowSelection,
    RowSelectionPolicy,
    RowSelector,
    Statistics,
    WriterVersion,
)
from ._types import ParquetCompression
from ._version import VERSION
from .protocols import ArrowArrayExportable, ArrowSchemaExportable, ArrowStreamExportable

__version__ = VERSION

__all__ = [
    "ParquetFile",
    "ParquetDataset",
    "FileRecordBatchIterator",
    "DatasetRecordBatchIterator",
    "RowSelection",
    "RowSelector",
    "RowSelectionPolicy",
    "PageIndexPolicy",
    "ParquetFileWriter",
    "ParquetDatasetWriter",
    "Compression",
    "ParquetCompression",
    "EnabledStatistics",
    "WriterVersion",
    "ParquetMetadata",
    "RowGroupMetadata",
    "ColumnChunkMetadata",
    "Statistics",
    "ArrowArrayExportable",
    "ArrowSchemaExportable",
    "ArrowStreamExportable",
]
