from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from os import PathLike
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ray.data.datasource import SaveMode

from . import DEFAULT_NUM_ROWS_PER_FILE, DEFAULT_NUM_ROWS_PER_ROW_GROUP, ParquetDataset

if TYPE_CHECKING:
    from collections.abc import Iterator

LOGGER = logging.getLogger(__name__)


def rename_sharded_files(dataset_path: str | PathLike[str]) -> None:
    """Rename files in a Parquet dataset to `part-{i}-of-{n}.parquet` format."""
    dataset_path = Path(dataset_path)
    pds = ParquetDataset(dataset_path)
    LOGGER.info(f"Renaming {pds.num_files} files in {dataset_path}")
    total_s = str(pds.num_files)
    pad_width = len(total_s)
    for index, file_path in enumerate(pds.files):
        part_number = index + 1
        dest = dataset_path / f"part-{part_number:0{pad_width}d}-of-{total_s}.parquet"
        if dest.exists():
            raise FileExistsError(f"Renaming to: {dest}")
        file_path.rename(dest)
    LOGGER.info("Renaming done")


@contextmanager
def ray_data_execution_context(*, preserve_order: bool) -> Iterator[None]:
    """Temporarily override Ray Data execution options, restoring originals on exit."""
    import ray.data

    ctx = ray.data.DataContext.get_current()
    original_preserve_order = ctx.execution_options.preserve_order
    ctx.execution_options.preserve_order = preserve_order
    try:
        yield
    finally:
        ctx.execution_options.preserve_order = original_preserve_order


def _same_location(path1: Any, path2: Any) -> bool:
    """Check if two paths refer to the same location."""
    if isinstance(path1, PathLike) and isinstance(path2, PathLike):
        return Path(path1).resolve() == Path(path2).resolve()
    return bool(path1 == path2)


def repartition_dataset(
    input_path: str | PathLike[str] | ParquetDataset,
    output_path: str | PathLike[str],
    *,
    target_rows_per_file: int = DEFAULT_NUM_ROWS_PER_FILE,
    target_rows_per_row_group: int = DEFAULT_NUM_ROWS_PER_ROW_GROUP,
    preserve_row_order: bool = False,
    read_parquet_options: dict[str, Any] | None = None,
    write_parquet_options: dict[str, Any] | None = None,
) -> None:
    """Repartition a Parquet dataset using Ray Data.

    Reads the input dataset via `ray.data.read_parquet`, repartitions it
    into blocks of approximately `target_rows_per_file` rows each, and writes
    the result back as Parquet files with the specified row-group size.

    Args:
        input_path: Input Parquet data. Can be a path to a directory of `.parquet` files
            (as `str` or `PathLike`), or a `ParquetDataset` instance. When a `str` is
            passed it is forwarded directly to `ray.data.read_parquet` (which accepts
            any URI scheme Ray supports). A `PathLike` or `ParquetDataset` is expanded
            to its constituent file list before reading.
        output_path: Output directory for repartitioned files. Accepts a local path
            (as `str` or `PathLike`) or a remote URI (e.g. ``s3://bucket/prefix``)
            supported by Ray's I/O layer.
        target_rows_per_file: Target number of rows per output file.
        target_rows_per_row_group: Target number of rows per row group in output files.
        preserve_row_order: If `True`, preserve the row order of the input dataset.
        read_parquet_options: Extra keyword arguments forwarded to `ray.data.read_parquet`.
        write_parquet_options: Extra keyword arguments forwarded to `ray.data.Dataset.write_parquet`.
    """
    import ray.data

    if isinstance(input_path, PathLike) or (isinstance(input_path, str) and os.path.exists(input_path)):
        input_path = Path(input_path)
    if isinstance(output_path, PathLike) or (isinstance(output_path, str) and "://" not in output_path):
        output_path = Path(output_path)
    if _same_location(input_path, output_path):
        raise ValueError(f"Output path cannot be the same as input path: {input_path}")
    if os.path.exists(output_path):
        mode = (write_parquet_options or {}).get("mode")
        if mode != SaveMode.OVERWRITE:
            raise FileExistsError(
                f"Output path already exists: {output_path}; "
                + "Consider overwriting with write_parquet_options={'mode': SaveMode.OVERWRITE}"
            )

    input_files: str | list[str]
    if isinstance(input_path, str):
        input_files = input_path
    else:
        pds = input_path if isinstance(input_path, ParquetDataset) else ParquetDataset(input_path)
        input_files = [str(p) for p in pds.files]
        if not input_files:
            raise FileNotFoundError(f"No files found in {input_path}")

    LOGGER.info(
        f"Repartitioning {input_path} -> {output_path}"
        f" (target_rows_per_file={target_rows_per_file}, target_rows_per_row_group={target_rows_per_row_group})"
    )

    with ray_data_execution_context(preserve_order=preserve_row_order):
        ds: ray.data.Dataset = ray.data.read_parquet(input_files, **(read_parquet_options or {}))
        ds = ds.repartition(target_num_rows_per_block=target_rows_per_file)
        ds.write_parquet(str(output_path), row_group_size=target_rows_per_row_group, **(write_parquet_options or {}))
    LOGGER.info("Repartitioning done")

    if os.path.exists(output_path):
        rename_sharded_files(output_path)
