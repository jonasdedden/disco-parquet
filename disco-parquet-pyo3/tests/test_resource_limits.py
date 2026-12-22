"""The arguments that trade speed for memory change how much is done at once, never the result."""

from pathlib import Path
from typing import Any

import pyarrow
import pyarrow.parquet
import pytest

from disco.parquet import ParquetDataset, ParquetDatasetWriter, ParquetFile, ParquetFileWriter, RowSelection

TABLE = pyarrow.table({"id": pyarrow.array(range(10_000)), "name": [f"row-{i}" for i in range(10_000)]})
ROWS_PER_GROUP = 1_000

LIMITS: list[dict[str, Any]] = [
    {},
    {"max_concurrent_io_ops": 1, "read_ahead_batches": 0, "read_ahead_bytes": 0},
    {"max_concurrent_io_ops": 2, "read_ahead_batches": 3, "read_ahead_bytes": 4096},
]


@pytest.fixture(scope="module")
def sources(tmp_path_factory: pytest.TempPathFactory) -> list[str]:
    """The same file on local disk and in the in-memory object store."""
    path = tmp_path_factory.mktemp("limits") / "file.parquet"
    pyarrow.parquet.write_table(TABLE, path, row_group_size=ROWS_PER_GROUP)
    url = f"memory:///limits/{id(path)}.parquet"
    with ParquetFileWriter(url, TABLE.schema, target_rows_per_row_group=ROWS_PER_GROUP) as writer:
        writer.write_table(TABLE)
    return [str(path), url]


@pytest.mark.parametrize("limits", LIMITS)
def test_file_reads_are_unchanged(sources: list[str], limits: dict[str, Any]) -> None:
    for source in sources:
        file = ParquetFile(source, **limits)
        assert file.read() == TABLE
        assert pyarrow.Table.from_batches(list(file.read_row_batches(batch_size=700))) == TABLE


@pytest.mark.parametrize("limits", LIMITS)
def test_dataset_reads_are_unchanged(tmp_path: Path, limits: dict[str, Any]) -> None:
    for index in range(3):
        pyarrow.parquet.write_table(TABLE, tmp_path / f"part-{index}.parquet", row_group_size=ROWS_PER_GROUP)
    expected = pyarrow.concat_tables([TABLE] * 3)
    dataset = ParquetDataset(tmp_path, prefetch_files=0, **limits)
    assert dataset.read() == expected
    assert pyarrow.Table.from_batches(list(dataset.read_row_batches(batch_size=700))) == expected


@pytest.mark.parametrize(("files", "uploads"), [(1, 1), (2, 8), (4, 3)])
def test_dataset_writes_are_unchanged(files: int, uploads: int) -> None:
    url = f"memory:///limits/dataset-{files}-{uploads}/"
    with ParquetDatasetWriter(
        url,
        TABLE.schema,
        target_rows_per_row_group=ROWS_PER_GROUP,
        target_rows_per_file=2 * ROWS_PER_GROUP,
        max_concurrent_files=files,
        max_concurrent_io_ops=uploads,
    ) as writer:
        writer.write_table(TABLE)
    assert ParquetDataset(url).read() == TABLE


def test_file_write_with_one_upload_at_a_time() -> None:
    url = "memory:///limits/one-upload.parquet"
    with ParquetFileWriter(url, TABLE.schema, max_concurrent_io_ops=1) as writer:
        writer.write_table(TABLE)
    assert ParquetFile(url).read() == TABLE


@pytest.mark.parametrize(
    "construct",
    [
        lambda path: ParquetFile(path, max_concurrent_io_ops=0),
        lambda path: ParquetFileWriter(path.parent / "other.parquet", TABLE.schema, max_concurrent_io_ops=0),
        lambda path: ParquetDatasetWriter(path.parent / "out", TABLE.schema, max_concurrent_files=0),
    ],
)
def test_zero_concurrency_is_rejected(sources: list[str], construct: Any) -> None:
    with pytest.raises((ValueError, OverflowError)):
        construct(Path(sources[0]))


@pytest.fixture(scope="module")
def wide_sources(tmp_path_factory: pytest.TempPathFactory) -> list[Any]:
    """A file large enough for its columns to be decoded on several threads: local, remote, in memory."""
    rows = range(60_000)
    columns: dict[str, Any] = {f"int_{i}": pyarrow.array([row * 7919 + i for row in rows]) for i in range(5)}
    columns["text"] = [None if row % 11 == 0 else f"text-{row}" for row in rows]
    columns["nested"] = [[{"x": row, "y": [str(row)] * (row % 3)}] * (row % 4) for row in rows]
    table = pyarrow.table(columns)
    path = tmp_path_factory.mktemp("wide") / "file.parquet"
    pyarrow.parquet.write_table(table, path, row_group_size=25_000)
    url = f"memory:///limits/wide-{id(path)}.parquet"
    with ParquetFileWriter(url, table.schema, target_rows_per_row_group=25_000) as writer:
        writer.write_table(table)
    return [path, url, path.read_bytes()]


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"batch_size": 7_001},
        {"batch_size": 100_000},
        {"batch_size": 30_000, "row_group_ids": [2, 0]},
        {"batch_size": 5_000, "column_names": ["nested", "int_3", "text"]},
        {"batch_size": 1_000, "column_names": ["text"]},
        {"batch_size": 3_000, "row_selection": RowSelection.range(20_000, 41_234)},
        {"batch_size": 3_000, "row_selection": RowSelection.from_indices(list(range(0, 60_000, 13)))},
    ],
)
def test_columns_decoded_in_parallel_are_the_same(wide_sources: list[Any], options: dict[str, Any]) -> None:
    for source in wide_sources:
        serial = ParquetFile(source, max_concurrent_io_ops=1)
        expected = list(serial.read_row_batches(**options))
        batches = list(ParquetFile(source).read_row_batches(**options))
        assert [batch.num_rows for batch in batches] == [batch.num_rows for batch in expected]
        assert all(batch.equals(other) for batch, other in zip(batches, expected, strict=True))
        options = {key: value for key, value in options.items() if key != "batch_size"}
        assert ParquetFile(source).read(**options) == serial.read(**options)
        assert ParquetFile(source).read(row_group_ids=[1]) == serial.read(row_group_ids=[1])


def test_errors_of_parallel_columns(wide_sources: list[Any]) -> None:
    for source in wide_sources:
        with pytest.raises(ValueError, match="row group 3 does not exist"):
            list(ParquetFile(source).read_row_batches(row_group_ids=[0, 3]))
        with pytest.raises(KeyError, match="nope"):
            list(ParquetFile(source).read_row_batches(column_names=["nope"]))
    data = bytearray(wide_sources[-1])
    data[len(data) // 2 : len(data) // 2 + 20_000] = bytes(20_000)
    batches = ParquetFile(bytes(data)).read_row_batches()
    with pytest.raises(ValueError):
        list(batches)
    assert list(batches) == []
