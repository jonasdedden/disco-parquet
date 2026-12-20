"""The Arrow PyCapsule stream interface (`__arrow_c_stream__`) and `schema` of the batch iterators."""

import threading
from pathlib import Path

import pyarrow
import pyarrow.parquet
import pytest

from disco.parquet import (
    ArrowStreamExportable,
    DatasetRecordBatchIterator,
    FileRecordBatchIterator,
    ParquetDataset,
    ParquetFile,
)
from tests.conftest import S3DatasetFixture, s3_options, s3_url

SCHEMA = pyarrow.schema([pyarrow.field("idx", pyarrow.int64()), pyarrow.field("value", pyarrow.string())])


def _table(start: int, num_rows: int) -> pyarrow.Table:
    return pyarrow.table(
        {"idx": list(range(start, start + num_rows)), "value": [f"val-{i}" for i in range(start, start + num_rows)]},
        schema=SCHEMA,
    )


@pytest.fixture
def parquet_file(tmp_path: Path) -> Path:
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(_table(0, 100), path, row_group_size=30)
    return path


@pytest.fixture
def parquet_dataset(tmp_path: Path) -> Path:
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    for file_idx in range(3):
        pyarrow.parquet.write_table(_table(file_idx * 40, 40), dataset / f"part-{file_idx}.parquet", row_group_size=15)
    return dataset


def _iterators(file: Path, dataset: Path) -> list[FileRecordBatchIterator | DatasetRecordBatchIterator]:
    return [ParquetFile(file).read_row_batches(batch_size=10), ParquetDataset(dataset).read_row_batches(batch_size=10)]


def test_iterators_satisfy_stream_protocol(parquet_file: Path, parquet_dataset: Path) -> None:
    # Statically: both iterator types are assignable to the protocol.
    file_stream: ArrowStreamExportable = ParquetFile(parquet_file).read_row_batches()
    dataset_stream: ArrowStreamExportable = ParquetDataset(parquet_dataset).read_row_batches()
    # And at runtime.
    assert isinstance(file_stream, ArrowStreamExportable)
    assert isinstance(dataset_stream, ArrowStreamExportable)


def test_file_round_trip(parquet_file: Path) -> None:
    reader = pyarrow.RecordBatchReader.from_stream(ParquetFile(parquet_file).read_row_batches(batch_size=7))
    assert reader.schema == SCHEMA
    assert reader.read_all() == _table(0, 100)


def test_dataset_round_trip(parquet_dataset: Path) -> None:
    reader = pyarrow.RecordBatchReader.from_stream(ParquetDataset(parquet_dataset).read_row_batches(batch_size=7))
    assert reader.schema == SCHEMA
    assert reader.read_all() == _table(0, 120)


def test_pyarrow_table(parquet_file: Path, parquet_dataset: Path) -> None:
    assert pyarrow.table(ParquetFile(parquet_file).read_row_batches()) == _table(0, 100)
    assert pyarrow.table(ParquetDataset(parquet_dataset).read_row_batches()) == _table(0, 120)


def test_schema_matches_batches(parquet_file: Path, parquet_dataset: Path) -> None:
    for iterator in _iterators(parquet_file, parquet_dataset):
        schema = iterator.schema
        assert schema == SCHEMA
        assert all(batch.schema == schema for batch in iterator)


def test_schema_with_column_names(parquet_file: Path, parquet_dataset: Path) -> None:
    expected = pyarrow.schema([pyarrow.field("value", pyarrow.string())])
    iterators: list[FileRecordBatchIterator | DatasetRecordBatchIterator] = [
        ParquetFile(parquet_file).read_row_batches(column_names=["value"]),
        ParquetDataset(parquet_dataset).read_row_batches(column_names=["value"]),
    ]
    for iterator in iterators:
        assert iterator.schema == expected
        reader = pyarrow.RecordBatchReader.from_stream(iterator)
        assert reader.schema == expected
        assert reader.read_all().schema == expected


def test_schema_with_coercion(parquet_file: Path, parquet_dataset: Path) -> None:
    target = pyarrow.schema(
        [
            pyarrow.field("idx", pyarrow.int64()),
            pyarrow.field("value", pyarrow.large_string()),
            pyarrow.field("extra", pyarrow.float64(), nullable=True),
        ]
    )
    iterators: list[FileRecordBatchIterator | DatasetRecordBatchIterator] = [
        ParquetFile(parquet_file).read_row_batches(schema=target),
        ParquetDataset(parquet_dataset).read_row_batches(schema=target),
    ]
    for iterator in iterators:
        assert iterator.schema == target
        table = pyarrow.table(iterator)
        assert table.schema == target
        assert table.column("extra").null_count == table.num_rows


def test_requested_schema_coerces(parquet_file: Path) -> None:
    requested = pyarrow.schema([pyarrow.field("idx", pyarrow.int64()), pyarrow.field("value", pyarrow.large_string())])
    # `from_stream` passes `schema` on as `requested_schema`.
    reader = pyarrow.RecordBatchReader.from_stream(ParquetFile(parquet_file).read_row_batches(), schema=requested)
    table = reader.read_all()
    assert table.schema == requested
    assert table.column("value").to_pylist() == [f"val-{i}" for i in range(100)]


def test_requested_schema_equal_to_own(parquet_file: Path) -> None:
    reader = pyarrow.RecordBatchReader.from_stream(ParquetFile(parquet_file).read_row_batches(), schema=SCHEMA)
    assert reader.read_all() == _table(0, 100)


def test_empty_file(tmp_path: Path) -> None:
    path = tmp_path / "empty.parquet"
    pyarrow.parquet.write_table(_table(0, 0), path)
    iterator = ParquetFile(path).read_row_batches()
    assert iterator.schema == SCHEMA
    table = pyarrow.table(iterator)
    assert table.schema == SCHEMA
    assert table.num_rows == 0


def test_empty_dataset(tmp_path: Path) -> None:
    iterator = ParquetDataset(tmp_path).read_row_batches()
    assert iterator.schema == pyarrow.schema([])
    assert pyarrow.table(iterator).num_rows == 0


def test_double_export_raises(parquet_file: Path, parquet_dataset: Path) -> None:
    for iterator in _iterators(parquet_file, parquet_dataset):
        reader = pyarrow.RecordBatchReader.from_stream(iterator)
        with pytest.raises(ValueError, match="consumed"):
            iterator.__arrow_c_stream__()
        with pytest.raises(ValueError, match="consumed"):
            next(iterator)
        # The schema stays known, and the first export is unaffected.
        assert iterator.schema == SCHEMA
        assert reader.read_all().num_rows > 0


def test_export_after_partial_iteration(parquet_file: Path, parquet_dataset: Path) -> None:
    file_iterator, dataset_iterator = _iterators(parquet_file, parquet_dataset)
    for iterator, expected in [(file_iterator, _table(0, 100)), (dataset_iterator, _table(0, 120))]:
        first = next(iterator)
        second = next(iterator)
        rest = pyarrow.table(iterator)
        assert pyarrow.concat_tables([pyarrow.Table.from_batches([first, second]), rest]) == expected


def test_unconsumed_capsule_is_released(parquet_file: Path) -> None:
    # Dropping a capsule nobody imported must release the stream, and not crash.
    capsule = ParquetFile(parquet_file).read_row_batches().__arrow_c_stream__()
    del capsule


def test_consume_on_other_thread(parquet_dataset: Path) -> None:
    reader = pyarrow.RecordBatchReader.from_stream(ParquetDataset(parquet_dataset).read_row_batches(batch_size=5))
    result: list[pyarrow.Table] = []
    thread = threading.Thread(target=lambda: result.append(reader.read_all()))
    thread.start()
    thread.join()
    assert result == [_table(0, 120)]


def test_error_mid_stream(parquet_dataset: Path) -> None:
    (parquet_dataset / "part-9.parquet").write_bytes(b"this is not a parquet file")
    iterator = ParquetDataset(parquet_dataset).read_row_batches(batch_size=10)
    assert iterator.schema == SCHEMA
    reader = pyarrow.RecordBatchReader.from_stream(iterator)
    num_rows = 0
    with pytest.raises(pyarrow.ArrowInvalid, match="Parquet error"):
        while True:
            num_rows += reader.read_next_batch().num_rows
    # Everything before the broken file came through.
    assert num_rows == 120


def test_mismatching_files_error_in_stream(tmp_path: Path) -> None:
    pyarrow.parquet.write_table(_table(0, 10), tmp_path / "part-0.parquet")
    pyarrow.parquet.write_table(pyarrow.table({"idx": [1.5], "value": ["x"]}), tmp_path / "part-1.parquet")
    reader = pyarrow.RecordBatchReader.from_stream(ParquetDataset(tmp_path).read_row_batches())
    assert reader.read_next_batch().num_rows == 10
    with pytest.raises(pyarrow.ArrowInvalid, match="does not match the stream schema"):
        reader.read_next_batch()


def test_files_with_reordered_columns_error_in_stream(tmp_path: Path) -> None:
    """Same types in another column order must not be relabelled into the first file's columns."""
    pyarrow.parquet.write_table(pyarrow.table({"a": [1, 2], "b": [10, 20]}), tmp_path / "part-1.parquet")
    pyarrow.parquet.write_table(pyarrow.table({"b": [30, 40], "a": [3, 4]}), tmp_path / "part-2.parquet")
    with pytest.raises(pyarrow.ArrowInvalid, match="does not match the stream schema"):
        pyarrow.table(ParquetDataset(tmp_path).read_row_batches())
    # With `schema=`, every batch is coerced by name, so the columns line up.
    schema = pyarrow.schema([("a", pyarrow.int64()), ("b", pyarrow.int64())])
    table = pyarrow.table(ParquetDataset(tmp_path).read_row_batches(schema=schema))
    assert table.to_pydict() == {"a": [1, 2, 3, 4], "b": [10, 20, 30, 40]}


def test_nulls_in_column_announced_non_nullable_error_in_stream(tmp_path: Path) -> None:
    non_null = pyarrow.schema([pyarrow.field("a", pyarrow.int64(), nullable=False)])
    pyarrow.parquet.write_table(pyarrow.table({"a": [1]}, schema=non_null), tmp_path / "part-1.parquet")
    pyarrow.parquet.write_table(
        pyarrow.table({"a": [None]}, schema=pyarrow.schema([("a", pyarrow.int64())])), tmp_path / "part-2.parquet"
    )
    with pytest.raises(pyarrow.ArrowInvalid, match="does not match the stream schema"):
        pyarrow.table(ParquetDataset(tmp_path).read_row_batches())


def test_schema_error_is_raised_again_by_iteration(tmp_path: Path) -> None:
    (tmp_path / "part-0.parquet").write_bytes(b"this is not a parquet file")
    iterator = ParquetDataset(tmp_path).read_row_batches()
    with pytest.raises(ValueError, match="Parquet error"):
        _ = iterator.schema
    # The broken file was not skipped silently.
    with pytest.raises(ValueError, match="Parquet error"):
        next(iterator)


def test_s3_file_round_trip(s3_single_file: tuple[str, list[dict[str, object]]], s3_dataset: S3DatasetFixture) -> None:
    key, expected = s3_single_file
    iterator = ParquetFile(s3_url(s3_dataset, key), storage_options=s3_options(s3_dataset)).read_row_batches(
        batch_size=7
    )
    schema = iterator.schema
    assert schema.names == ["idx", "value"]
    reader = pyarrow.RecordBatchReader.from_stream(iterator)
    assert reader.schema == schema
    assert reader.read_all().to_pylist() == expected


def test_s3_file_schema_with_column_names(
    s3_single_file: tuple[str, list[dict[str, object]]], s3_dataset: S3DatasetFixture
) -> None:
    key, expected = s3_single_file
    iterator = ParquetFile(s3_url(s3_dataset, key), storage_options=s3_options(s3_dataset)).read_row_batches(
        column_names=["value"]
    )
    assert iterator.schema == pyarrow.schema([pyarrow.field("value", pyarrow.string())])
    assert pyarrow.table(iterator).column("value").to_pylist() == [row["value"] for row in expected]


def test_s3_dataset_round_trip(s3_dataset: S3DatasetFixture) -> None:
    iterator = ParquetDataset(
        s3_url(s3_dataset, s3_dataset.prefix), storage_options=s3_options(s3_dataset)
    ).read_row_batches(batch_size=7)
    schema = iterator.schema
    assert schema.names == ["idx", "value"]
    reader = pyarrow.RecordBatchReader.from_stream(iterator)
    assert reader.schema == schema
    assert reader.read_all().to_pylist() == s3_dataset.data


def test_s3_dataset_consume_on_other_thread(s3_dataset: S3DatasetFixture) -> None:
    reader = pyarrow.RecordBatchReader.from_stream(
        ParquetDataset(s3_url(s3_dataset, s3_dataset.prefix), storage_options=s3_options(s3_dataset)).read_row_batches(
            batch_size=3
        )
    )
    result: list[pyarrow.Table] = []
    thread = threading.Thread(target=lambda: result.append(reader.read_all()))
    thread.start()
    thread.join()
    assert result[0].to_pylist() == s3_dataset.data
