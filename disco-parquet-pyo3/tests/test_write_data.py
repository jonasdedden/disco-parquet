"""`write_table` and `write`, which write more than one batch per call, on both writer classes."""

import io
from collections.abc import Iterator
from pathlib import Path

import pyarrow
import pyarrow.parquet
import pytest

from disco.parquet import ArrowStreamExportable, ParquetDataset, ParquetDatasetWriter, ParquetFileWriter
from tests.conftest import PyCapsuleArrowArrayAdapter, PyCapsuleArrowStreamAdapter
from tests.testutils import row_group_sizes

SCHEMA = pyarrow.schema([pyarrow.field("A", pyarrow.int64()), pyarrow.field("B", pyarrow.string())])

type WriterType = type[ParquetFileWriter] | type[ParquetDatasetWriter]
WRITER_TYPES = pytest.mark.parametrize("writer_type", [ParquetFileWriter, ParquetDatasetWriter])


def make_table(start: int, stop: int) -> pyarrow.Table:
    values = list(range(start, stop))
    return pyarrow.table({"A": values, "B": [str(v) for v in values]}, schema=SCHEMA)


def make_batch(start: int, stop: int) -> pyarrow.RecordBatch:
    return make_table(start, stop).to_batches()[0]


def open_writer(writer_type: WriterType, tmp_path: Path) -> ParquetFileWriter | ParquetDatasetWriter:
    tmp_path.mkdir(parents=True, exist_ok=True)
    if writer_type is ParquetFileWriter:
        return ParquetFileWriter(tmp_path / "out.parquet", SCHEMA, target_rows_per_row_group=10)
    return ParquetDatasetWriter(tmp_path / "out", SCHEMA, target_rows_per_row_group=10, target_rows_per_file=25)


def read_back(writer_type: WriterType, tmp_path: Path) -> pyarrow.Table:
    path = tmp_path / ("out.parquet" if writer_type is ParquetFileWriter else "out")
    return pyarrow.parquet.read_table(path, schema=SCHEMA)


@WRITER_TYPES
def test_write_table(writer_type: WriterType, tmp_path: Path) -> None:
    table = make_table(0, 100)
    with open_writer(writer_type, tmp_path) as writer:
        writer.write_table(table)
    assert read_back(writer_type, tmp_path).equals(table)


@WRITER_TYPES
@pytest.mark.parametrize("method", ["write", "write_table"])
def test_write_chunked_table(writer_type: WriterType, method: str, tmp_path: Path) -> None:
    table = pyarrow.concat_tables([make_table(0, 7), make_table(7, 30), make_table(30, 31), make_table(31, 60)])
    assert table.column("A").num_chunks == 4
    with open_writer(writer_type, tmp_path) as writer:
        getattr(writer, method)(table)
    assert read_back(writer_type, tmp_path).equals(table.combine_chunks())


@WRITER_TYPES
def test_write_dispatches_single_batches(writer_type: WriterType, tmp_path: Path) -> None:
    """A `pyarrow.RecordBatch` and an object with only `__arrow_c_array__` both write one batch."""
    with open_writer(writer_type, tmp_path) as writer:
        writer.write(make_batch(0, 10))
        writer.write(PyCapsuleArrowArrayAdapter(make_batch(10, 20)))
        writer.write_batch(make_batch(20, 30))
    assert read_back(writer_type, tmp_path).equals(make_table(0, 30))


@WRITER_TYPES
def test_write_pycapsule_stream(writer_type: WriterType, tmp_path: Path) -> None:
    """An object with only `__arrow_c_stream__`, accepted statically (mypy) as well as at runtime."""
    first: ArrowStreamExportable = PyCapsuleArrowStreamAdapter(make_table(0, 50))
    second: ArrowStreamExportable = PyCapsuleArrowStreamAdapter(make_table(50, 80))
    with open_writer(writer_type, tmp_path) as writer:
        writer.write(first)
        writer.write_table(second)
    assert read_back(writer_type, tmp_path).equals(make_table(0, 80))


@WRITER_TYPES
def test_write_record_batch_reader_from_python_generator(writer_type: WriterType, tmp_path: Path) -> None:
    """The producer needs the GIL for every batch, while the writer pulls from it detached."""

    def batches() -> Iterator[pyarrow.RecordBatch]:
        for start in range(0, 100, 15):
            yield make_batch(start, min(start + 15, 100))

    with open_writer(writer_type, tmp_path) as writer:
        writer.write(pyarrow.RecordBatchReader.from_batches(SCHEMA, batches()))
    assert read_back(writer_type, tmp_path).equals(make_table(0, 100))


@WRITER_TYPES
def test_write_generator_raising_midway(writer_type: WriterType, tmp_path: Path) -> None:
    """The producer's error surfaces, and the writer is left as after a failed `write_batch`."""

    def batches() -> Iterator[pyarrow.RecordBatch]:
        yield make_batch(0, 15)
        raise RuntimeError("producer exploded")

    writer = open_writer(writer_type, tmp_path)
    with pytest.raises(ValueError, match="producer exploded"):
        writer.write_table(pyarrow.RecordBatchReader.from_batches(SCHEMA, batches()))

    assert writer.is_closed()
    with pytest.raises(ValueError, match="I/O operation on closed writer"):
        writer.write_batch(make_batch(15, 20))
    writer.close()  # still a no-op, so `__exit__` would not mask the original error
    # The open, unfinished file is removed rather than left behind without a footer, where it would
    # make the dataset directory unreadable. Dataset parts completed before (rows 0..25 do not
    # fill one) would stay.
    if writer_type is ParquetFileWriter:
        assert not (tmp_path / "out.parquet").exists()
    else:
        assert list((tmp_path / "out").iterdir()) == []


@WRITER_TYPES
@pytest.mark.parametrize("method", ["write", "write_table"])
def test_write_empty(writer_type: WriterType, method: str, tmp_path: Path) -> None:
    with open_writer(writer_type, tmp_path) as writer:
        getattr(writer, method)(SCHEMA.empty_table())
        getattr(writer, method)(pyarrow.RecordBatchReader.from_batches(SCHEMA, []))
        assert not writer.is_closed()
    assert read_back(writer_type, tmp_path).num_rows == 0


@WRITER_TYPES
@pytest.mark.parametrize("method", ["write", "write_table"])
def test_write_schema_mismatch_matches_write_batch(writer_type: WriterType, method: str, tmp_path: Path) -> None:
    mismatching = pyarrow.table({"A": ["not", "an", "int"], "B": ["x", "y", "z"]})

    with open_writer(writer_type, tmp_path / "batch") as writer, pytest.raises(ValueError) as expected:
        writer.write_batch(mismatching.to_batches()[0])
    assert writer.is_closed()

    with open_writer(writer_type, tmp_path / "data") as writer, pytest.raises(ValueError) as actual:
        getattr(writer, method)(mismatching)
    assert writer.is_closed()

    assert str(actual.value) == str(expected.value)


def test_dataset_writer_splits_one_big_table(tmp_path: Path) -> None:
    table = make_table(0, 1000)
    with ParquetDatasetWriter(
        tmp_path / "out", SCHEMA, target_rows_per_row_group=40, target_rows_per_file=300
    ) as writer:
        writer.write_table(table)

    files = [tmp_path / "out" / file for file in ParquetDataset(tmp_path / "out").files]
    assert [sum(row_group_sizes(file)) for file in files] == [300, 300, 300, 100]
    assert row_group_sizes(files[0]) == [40] * 7 + [20]
    assert pyarrow.parquet.read_table(tmp_path / "out", schema=SCHEMA).equals(table)


@pytest.mark.parametrize("method", ["write_batch", "write_table", "write"])
@pytest.mark.parametrize("dataset", [False, True])
def test_columns_must_match_by_name(tmp_path: Path, method: str, dataset: bool) -> None:
    """Same types, swapped names: arrow-rs alone would write them into the wrong columns."""
    schema = pyarrow.schema([("a", pyarrow.int64()), ("b", pyarrow.int64())])
    swapped = pyarrow.table({"b": [1], "a": [2]})
    data = swapped.to_batches()[0] if method == "write_batch" else swapped
    writer = (
        ParquetDatasetWriter(tmp_path / "ds", schema) if dataset else ParquetFileWriter(tmp_path / "f.parquet", schema)
    )
    with writer:
        with pytest.raises(ValueError, match="do not match the writer's schema"):
            getattr(writer, method)(data)
        # Refused before anything was written, so the writer is still usable.
        writer.write_batch(pyarrow.record_batch({"a": [1], "b": [2]}, schema=schema))


def test_empty_stream_with_other_columns_is_refused(tmp_path: Path) -> None:
    schema = pyarrow.schema([("a", pyarrow.int64())])
    empty = pyarrow.RecordBatchReader.from_batches(pyarrow.schema([("z", pyarrow.int64())]), [])
    with ParquetFileWriter(tmp_path / "f.parquet", schema) as writer, pytest.raises(ValueError, match="do not match"):
        writer.write_table(empty)


def test_unclosed_writer_on_file_like_keeps_the_pending_exception() -> None:
    """A writer collected while an exception propagates must not clobber it with a `SystemError`
    when abandoning writes out to the file-like object."""
    with pytest.raises(TypeError):
        ParquetFileWriter(io.BytesIO(), SCHEMA).write_batch(5)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        ParquetFileWriter(io.BytesIO(), SCHEMA).write(5)  # type: ignore[arg-type]


def test_unclosed_local_writer_leaves_no_file(tmp_path: Path) -> None:
    writer = ParquetFileWriter(tmp_path / "out.parquet", SCHEMA)
    writer.write_batch(make_batch(0, 5))
    del writer
    assert list(tmp_path.iterdir()) == []


@WRITER_TYPES
@pytest.mark.parametrize("batch_size", [1, 1_000, 7_001, 40_000])
def test_batches_of_any_size_fill_the_same_row_groups(writer_type: WriterType, batch_size: int, tmp_path: Path) -> None:
    """Small batches are encoded together, and the columns of a row group in parallel."""
    num_rows = 100 if batch_size == 1 else 40_000
    nested = [None if i % 7 == 0 else [{"x": i, "y": str(i)}] * (i % 3) for i in range(num_rows)]
    columns = {f"int_{i}": pyarrow.array(range(i, i + num_rows)) for i in range(20)}
    view = pyarrow.array([str(i) * 5 for i in range(num_rows)], pyarrow.string_view())
    table = pyarrow.table({**columns, "nested": nested, "view": view})
    with writer_type(tmp_path / "out.parquet", table.schema, target_rows_per_row_group=15_000) as writer:
        for batch in table.to_batches(batch_size):
            writer.write_batch(batch)
    path = tmp_path / "out.parquet"
    path = path if writer_type is ParquetFileWriter else next(path.iterdir())
    assert pyarrow.parquet.read_table(path).equals(table)
    metadata = pyarrow.parquet.read_metadata(path)
    sizes = [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)]
    assert sizes == ([100] if batch_size == 1 else [15_000, 15_000, 10_000])
