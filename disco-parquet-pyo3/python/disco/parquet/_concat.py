from __future__ import annotations

import logging
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from ._lib import (
    DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
    DEFAULT_COMPRESSION,
    DEFAULT_NUM_ROWS_PER_FILE,
    DEFAULT_NUM_ROWS_PER_ROW_GROUP,
    DEFAULT_STATISTICS_TRUNCATE_LENGTH,
    DEFAULT_WRITER_VERSION,
    Compression,
    EnabledStatistics,
    ParquetDataset,
    ParquetDatasetWriter,
    ParquetFile,
    ParquetFileWriter,
    WriterVersion,
)
from .protocols import ArrowSchemaExportable

if TYPE_CHECKING:
    from pyarrow import Schema

# The package's public name rather than this private module's, which is what users configure.
LOGGER = logging.getLogger("disco.parquet")


def _div_ceil(a: int, b: int) -> int:
    """Integer division a/b, but round up the result if a%b != 0"""
    return a // b + bool(a % b)


def concat(
    inputs: Sequence[Path | ParquetFile | ParquetDataset],
    output_path: Path,
    output_as_dataset: bool = False,
    *,
    writer_version: WriterVersion = DEFAULT_WRITER_VERSION,
    target_rows_per_row_group: int = DEFAULT_NUM_ROWS_PER_ROW_GROUP,
    target_rows_per_file: int = DEFAULT_NUM_ROWS_PER_FILE,
    # Not `ColumnPath` — the writers extract their keys through `PyColumnPath::extract`, which
    # accepts a `str` or a sequence of `str` and rejects a `ColumnPath` instance outright. Kept in
    # step with the generated `_lib.pyi`, which is what actually reaches the extension.
    column_compression: dict[str | Sequence[str], Compression | str] | None = None,
    compression: str | None = DEFAULT_COMPRESSION,
    statistics_enabled: EnabledStatistics | None = None,
    statistics_truncate_length: int | None = DEFAULT_STATISTICS_TRUNCATE_LENGTH,
    column_index_truncate_length: int | None = DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH,
    coerce_types: bool | None = None,
    schema: Schema | ArrowSchemaExportable | None = None,
    batch_size: int = DEFAULT_NUM_ROWS_PER_ROW_GROUP,
    column_names: list[str] | None = None,
    logging_frequency: int | None = 10,
) -> None:
    cleaned_inputs: list[ParquetFile | ParquetDataset] = []
    for inp in inputs:
        cleaned_inp: ParquetFile | ParquetDataset
        if isinstance(inp, Path):
            if inp.is_dir():
                cleaned_inp = ParquetDataset(source=inp)
            else:
                cleaned_inp = ParquetFile(source=inp)
        else:
            cleaned_inp = inp
        cleaned_inputs.append(cleaned_inp)

    if not schema:
        if not cleaned_inputs:
            raise ValueError("No inputs and schema provided. Can't write output.")
        schema = cleaned_inputs[0].metadata().schema

    writer: ParquetFileWriter | ParquetDatasetWriter
    if output_as_dataset:
        LOGGER.info(
            "Collecting how many rows will be written for determining 'num_expected_files' "
            f"(based on 'target_rows_per_file'={target_rows_per_file:_})..."
        )
        total_num_rows = sum(
            inp.metadata().num_rows if isinstance(inp, ParquetFile) else inp.approx_num_rows(None)
            for inp in cleaned_inputs
        )
        num_expected_files = _div_ceil(total_num_rows, target_rows_per_file)
        LOGGER.info(
            f"Done. Since {total_num_rows:_} rows will be written and {target_rows_per_file:_} rows per file are targetted, "
            f"there will be {num_expected_files:_} expected files."
        )

        writer = ParquetDatasetWriter(
            output_path,
            schema,
            writer_version=writer_version,
            target_rows_per_row_group=target_rows_per_row_group,
            target_rows_per_file=target_rows_per_file,
            column_compression=column_compression,
            compression=compression,
            statistics_enabled=statistics_enabled,
            statistics_truncate_length=statistics_truncate_length,
            column_index_truncate_length=column_index_truncate_length,
            coerce_types=coerce_types,
            num_expected_files=num_expected_files,
        )
    else:
        writer = ParquetFileWriter(
            output_path,
            schema,
            writer_version=writer_version,
            target_rows_per_row_group=target_rows_per_row_group,
            column_compression=column_compression,
            compression=compression,
            statistics_enabled=statistics_enabled,
            statistics_truncate_length=statistics_truncate_length,
            column_index_truncate_length=column_index_truncate_length,
            coerce_types=coerce_types,
        )

    def determine_parquet_type(
        inp_type: ParquetFile | ParquetDataset | ParquetFileWriter | ParquetDatasetWriter,
    ) -> str:
        if isinstance(inp_type, ParquetFile | ParquetFileWriter):
            return "file"
        elif isinstance(inp_type, ParquetDataset | ParquetDatasetWriter):
            return "dataset"
        else:
            raise TypeError

    LOGGER.info(
        f"Writing output {determine_parquet_type(writer)} from {len(cleaned_inputs):_} inputs to '{output_path}'."
    )
    LOGGER.info(f"Schema used will be '{schema}'.")

    total_num_rows_written = 0
    for inp_index, inp in enumerate(cleaned_inputs):
        num_rows = inp.metadata().num_rows
        LOGGER.info(
            f"Start writing {num_rows:_} rows from input {determine_parquet_type(inp)} '{inp.source}' ({inp_index + 1:_} of {len(cleaned_inputs):_})."
        )
        num_rows_written = 0
        for batch_index, batch in enumerate(
            inp.read_row_batches(column_names=column_names, schema=schema, batch_size=batch_size)
        ):
            writer.write_batch(batch)
            num_rows_written += batch.num_rows
            if logging_frequency and batch_index % logging_frequency == 0:
                # Guard against an empty input, where the percentage would divide by zero.
                progress = f" ({num_rows_written / num_rows * 100:.2f}%)" if num_rows else ""
                LOGGER.info(
                    f"Wrote {batch.num_rows} rows from batch number {batch_index + 1}. "
                    f"{num_rows_written} rows of {num_rows}{progress} written so far."
                )
        LOGGER.info(
            f"Done writing {num_rows_written:_} rows from input {determine_parquet_type(inp)} '{inp.source}' ({inp_index + 1:_} of {len(cleaned_inputs):_})."
        )
        total_num_rows_written += num_rows_written
    LOGGER.info(
        f"Done writing {total_num_rows_written:_} rows to output {determine_parquet_type(writer)} at '{output_path}'."
    )

    writer.close()
