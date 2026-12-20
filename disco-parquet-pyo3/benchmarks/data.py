"""The table every benchmark reads or writes, and the Parquet files written from it."""

from dataclasses import dataclass
from pathlib import Path

import pyarrow
import pyarrow.compute as pc
import pyarrow.parquet

# The columns `read_columns` reads: two out of eight, one fixed-width and one string column.
PROJECTED_COLUMNS = ["value", "category"]


CATEGORIES = pyarrow.array([f"category-{index}" for index in range(64)])


def make_table(num_rows: int, seed: int = 42) -> pyarrow.Table:
    """A table of mixed column types: integers, floats, booleans, timestamps, a low-cardinality and
    a unique string column, and a float column with nulls."""
    ids = pyarrow.array(range(num_rows), pyarrow.int64())
    value = pc.random(num_rows, initializer=seed)
    other = pc.random(num_rows, initializer=seed + 1)
    as_text = pc.cast(ids, pyarrow.string())
    return pyarrow.table(
        {
            "id": ids,
            "category": pyarrow.DictionaryArray.from_arrays(
                pc.cast(pc.bit_wise_and(ids, 63), pyarrow.int32()), CATEGORIES
            ).dictionary_decode(),
            "name": pc.replace_substring_regex(as_text, pattern=r"^(.*)$", replacement=r"item-\1-\1"),
            "value": value,
            "amount": pc.cast(pc.floor(pc.multiply(other, 1_000_000)), pyarrow.int32()),
            "flag": pc.greater(value, pyarrow.scalar(0.5)),
            "ts": pc.cast(pc.add(pc.multiply(ids, 1_000), 1_700_000_000_000_000), pyarrow.timestamp("us")),
            "maybe": pc.if_else(pc.less(other, pyarrow.scalar(0.1)), None, other),
        }
    )


@dataclass(frozen=True)
class Layout:
    """Where the fixture files are, relative to the data directory (or bucket)."""

    file: str = "file.parquet"
    dataset: str = "dataset"
    small_files: str = "small"


def write_fixtures(
    directory: Path,
    table: pyarrow.Table,
    *,
    dataset_files: int,
    small_files: int,
    small_file_rows: int,
    row_group_size: int,
) -> Layout:
    """Write the fixtures with pyarrow (the most common writer), snappy-compressed:

    - one file holding the whole table,
    - a dataset of `dataset_files` files splitting the table between them,
    - a dataset of `small_files` files of `small_file_rows` rows each, where per-file overhead dominates.
    """
    layout = Layout()
    options = {"compression": "snappy", "row_group_size": row_group_size}
    pyarrow.parquet.write_table(table, directory / layout.file, **options)  # type: ignore[arg-type]
    (directory / layout.dataset).mkdir(exist_ok=True)
    per_file = -(-table.num_rows // dataset_files)
    for index in range(dataset_files):
        part = table.slice(index * per_file, per_file)
        pyarrow.parquet.write_table(part, directory / layout.dataset / f"part-{index:04d}.parquet", **options)  # type: ignore[arg-type]
    (directory / layout.small_files).mkdir(exist_ok=True)
    for index in range(small_files):
        part = table.slice((index * small_file_rows) % max(table.num_rows - small_file_rows, 1), small_file_rows)
        pyarrow.parquet.write_table(part, directory / layout.small_files / f"part-{index:04d}.parquet", **options)  # type: ignore[arg-type]
    return layout
