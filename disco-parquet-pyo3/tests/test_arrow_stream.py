"""The Arrow PyCapsule stream interface (`__arrow_c_stream__`) and `schema` of the batch iterators."""

import itertools
import pickle
import statistics
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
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


def test_round_trip(parquet_file: Path, parquet_dataset: Path) -> None:
    expected = [_table(0, 100), _table(0, 120)]
    for iterator, table in zip(_iterators(parquet_file, parquet_dataset), expected, strict=True):
        reader = pyarrow.RecordBatchReader.from_stream(iterator)
        assert reader.schema == SCHEMA
        assert reader.read_all() == table
    tables = [pyarrow.table(iterator) for iterator in _iterators(parquet_file, parquet_dataset)]
    assert tables == expected


def test_batches_keep_schema_and_rows(tmp_path: Path) -> None:
    """Metadata, nullability, types and the number of rows all reach pyarrow, even without columns."""
    fields = [
        pyarrow.field("id", pyarrow.int64(), nullable=False, metadata={"unit": "s"}),
        pyarrow.field("category", pyarrow.dictionary(pyarrow.int32(), pyarrow.string())),
        pyarrow.field("nested", pyarrow.list_(pyarrow.struct([("x", pyarrow.int32())]))),
    ]
    schema = pyarrow.schema(fields, metadata={"origin": "test"})
    data = {"id": [1, 2, 3], "category": ["a", None, "a"], "nested": [[{"x": 1}], None, []]}
    table = pyarrow.table(data, schema=schema)
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(table, path)

    file = ParquetFile(path)
    batches = list(file.read_row_batches(batch_size=2))
    assert [batch.num_rows for batch in batches] == [2, 1]
    # As a table: the batches share one dictionary, which `combine_chunks` keeps.
    for got in (pyarrow.Table.from_batches(batches), file.read()):
        got.validate(full=True)
        assert got.equals(table)
        assert got.schema.field("id").equals(schema.field("id"), check_metadata=True)
        assert got.schema.metadata == file.read_row_batches().schema.metadata
    assert [batch.num_rows for batch in file.read_row_batches(batch_size=2, column_names=[])] == [2, 1]


@contextmanager
def _busy_thread(interval: float) -> Iterator[None]:
    """Another thread that keeps the GIL for the whole switch `interval` every time it gets it."""
    done = threading.Event()

    def spin() -> None:
        while not done.is_set():
            pass

    default = sys.getswitchinterval()
    thread = threading.Thread(target=spin)
    thread.start()
    sys.setswitchinterval(interval)
    try:
        yield
    finally:
        done.set()
        sys.setswitchinterval(default)
        thread.join()


@pytest.mark.parametrize("source", ["path", "buffer", "file"])
def test_busy_python_thread(tmp_path: Path, source: str) -> None:
    """Reading does not wait for the GIL for every batch, neither of a table nor of a stream."""
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(_table(0, 100_000), path, row_group_size=2000)
    interval = 0.02

    def waits(read: Callable[[ParquetFile], object]) -> float:
        with open(path, "rb") as opened:
            file = ParquetFile(path if source == "path" else path.read_bytes() if source == "buffer" else opened)
            start = time.perf_counter()
            read(file)
            return (time.perf_counter() - start) / interval

    with _busy_thread(interval):
        # 50 row groups, or 50 batches: some 5 to 20 waits, but 50 with one for each.
        assert waits(lambda file: file.read()) < 40
        assert waits(lambda file: list(file.read_row_batches(batch_size=2000))) < 40


def test_batches_next_to_busy_thread(tmp_path: Path) -> None:
    """Batches handed to pyarrow together are as independent of each other as any others."""
    fields = [
        pyarrow.field("id", pyarrow.int64(), nullable=False, metadata={"unit": "s"}),
        pyarrow.field("category", pyarrow.dictionary(pyarrow.int32(), pyarrow.string())),
        pyarrow.field("nested", pyarrow.list_(pyarrow.struct([("x", pyarrow.int32())]))),
    ]
    schema = pyarrow.schema(fields, metadata={"origin": "test"})
    ids = range(20_050)
    data = {
        "id": ids,
        "category": [None if i % 7 == 0 else str(i % 5) for i in ids],
        "nested": [[{"x": i}] for i in ids],
    }
    table = pyarrow.table({name: list(values) for name, values in data.items()}, schema=schema)
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(table, path)
    file = ParquetFile(path)
    expected = list(file.read_row_batches(batch_size=100))

    with _busy_thread(0.005):
        batches = list(file.read_row_batches(batch_size=100))
        no_columns = list(file.read_row_batches(batch_size=100, column_names=[]))
        partly = file.read_row_batches(batch_size=100)
        # The rest includes what pyarrow already has.
        first, rest = [next(partly) for _ in range(5)], pyarrow.table(partly)

    assert [batch.num_rows for batch in no_columns] == [100] * 200 + [50]
    assert len(batches) == len(expected)
    for batch, other in zip(batches, expected, strict=True):
        batch.validate(full=True)
        assert batch.equals(other, check_metadata=True)
        assert len(pickle.dumps(batch.column(0))) == len(pickle.dumps(other.column(0)))
    assert pyarrow.concat_tables([pyarrow.Table.from_batches(first), rest]).equals(table)


def test_wide_batches_are_not_mistaken_for_a_busy_thread(tmp_path: Path) -> None:
    """Batches that take long to hand to pyarrow are still handed over one by one."""
    path = tmp_path / "file.parquet"
    pyarrow.parquet.write_table(pyarrow.table({f"c{i}": range(3200) for i in range(3000)}), path)

    def longest_share() -> float:
        batches = ParquetFile(path).read_row_batches(batch_size=100)
        next(batches)
        times = [time.perf_counter()]
        times += [time.perf_counter() for _ in batches]
        return max(b - a for a, b in itertools.pairwise(times)) / (times[-1] - times[0])

    # One call for all 31 other batches would take most of the time. Other processes can cause that too.
    assert statistics.median(longest_share() for _ in range(5)) < 0.4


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


@pytest.mark.parametrize("export", [False, True])
def test_iterate_on_other_thread(parquet_file: Path, parquet_dataset: Path, export: bool) -> None:
    iterators: list[FileRecordBatchIterator | DatasetRecordBatchIterator] = [
        ParquetFile(parquet_file).read_row_batches(batch_size=5),
        ParquetDataset(parquet_dataset).read_row_batches(batch_size=5),
    ]
    results: list[pyarrow.Table] = []

    def consume() -> None:
        for iterator in iterators:
            if export:
                results.append(pyarrow.table(iterator))
            else:
                results.append(pyarrow.Table.from_batches(list(iterator)))

    thread = threading.Thread(target=consume)
    thread.start()
    thread.join()
    assert [table.num_rows for table in results] == [100, 120]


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


# Reads a Parquet file over HTTP from a server running on a thread of the same process. The read is
# done by a tokio task, and the server needs the GIL to answer it: a pull that waited for the task
# while holding the GIL would deadlock, so the script finishing proves the pull released it.
_GIL_SCRIPT = textwrap.dedent(
    """
    import ctypes, http.server, io, sys, threading
    import pyarrow, pyarrow.parquet
    from disco.parquet import ParquetFile

    sink = io.BytesIO()
    table = pyarrow.table({"idx": list(range(10_000))})
    pyarrow.parquet.write_table(table, sink, row_group_size=1_000)
    data = sink.getvalue()

    class Handler(http.server.BaseHTTPRequestHandler):
        def _headers(self, status, body_length, content_range=None):
            self.send_response(status)
            self.send_header("Content-Length", str(body_length))
            self.send_header("Last-Modified", "Mon, 21 Dec 2026 00:00:00 GMT")
            self.send_header("ETag", '"v1"')
            if content_range:
                self.send_header("Content-Range", content_range)
            self.end_headers()

        def do_HEAD(self):
            self._headers(200, len(data))

        def do_GET(self):
            start, end = 0, len(data) - 1
            if (spec := self.headers.get("Range")) is not None:
                first, last = spec.removeprefix("bytes=").split("-")
                start, end = (int(first), int(last)) if first else (max(len(data) - int(last), 0), len(data) - 1)
                end = min(end, len(data) - 1)
                self._headers(206, end - start + 1, f"bytes {start}-{end}/{len(data)}")
            else:
                self._headers(200, len(data))
            self.wfile.write(data[start : end + 1])

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}/file.parquet"

    def iterator():
        return ParquetFile(url, storage_options={"allow_http": "true"}).read_row_batches(batch_size=100)

    def pull_with_gil_held(stream_capsule):
        # pyarrow drops the GIL before pulling; a ctypes PYFUNCTYPE call keeps it held, as a
        # consumer written in C might.
        class ArrowArrayStream(ctypes.Structure):
            _fields_ = [(name, ctypes.c_void_p) for name in ("get_schema", "get_next", "get_last_error", "release", "private_data")]

        class ArrowArray(ctypes.Structure):
            _fields_ = [(name, ctypes.c_int64) for name in ("length", "null_count", "offset", "n_buffers", "n_children")] + [
                (name, ctypes.c_void_p) for name in ("buffers", "children", "dictionary", "release", "private_data")
            ]

        get_pointer = ctypes.pythonapi.PyCapsule_GetPointer
        get_pointer.restype, get_pointer.argtypes = ctypes.c_void_p, [ctypes.py_object, ctypes.c_char_p]
        address = get_pointer(stream_capsule, b"arrow_array_stream")
        stream = ArrowArrayStream.from_address(address)
        get_next = ctypes.PYFUNCTYPE(ctypes.c_int, ctypes.c_void_p, ctypes.POINTER(ArrowArray))(stream.get_next)
        rows = 0
        while True:
            array = ArrowArray()
            assert get_next(address, ctypes.byref(array)) == 0
            if not array.release:
                return rows
            rows += array.length
            ctypes.PYFUNCTYPE(None, ctypes.POINTER(ArrowArray))(array.release)(ctypes.byref(array))

    scenario = sys.argv[1]
    if scenario == "next":
        rows = sum(batch.num_rows for batch in iterator())
    elif scenario == "stream":
        rows = pyarrow.table(iterator()).num_rows
    elif scenario == "stream-gil-held":
        rows = pull_with_gil_held(iterator().__arrow_c_stream__())
    assert rows == 10_000, rows
    print("ok")
    """
)


@pytest.mark.parametrize("scenario", ["next", "stream", "stream-gil-held"])
def test_pulling_releases_the_gil(tmp_path: Path, scenario: str) -> None:
    """Waiting for a batch lets other Python threads run, whichever way the batches are pulled."""
    script = tmp_path / "gil.py"
    script.write_text(_GIL_SCRIPT)
    try:
        result = subprocess.run(
            [sys.executable, str(script), scenario], capture_output=True, text=True, timeout=60, check=False
        )
    except subprocess.TimeoutExpired:
        pytest.fail(f"{scenario}: the read deadlocked, so a pull held the GIL while waiting for a batch")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"
