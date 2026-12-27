"""Reader sources other than a local path: in-memory buffers, file-like objects and URLs."""

import io
import itertools
import threading
import time
import weakref
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pyarrow
import pyarrow.compute as pc
import pyarrow.parquet
import pytest

from disco.parquet import ParquetDataset, ParquetDatasetWriter, ParquetFile
from tests.conftest import S3DatasetFixture, s3_options, s3_url

DATA = [{"idx": i, "value": f"val-{i}"} for i in range(100)]


def _parquet_bytes() -> bytes:
    sink = io.BytesIO()
    pyarrow.parquet.write_table(pyarrow.Table.from_pylist(DATA), sink, row_group_size=40)
    return sink.getvalue()


def _read_all(file: ParquetFile) -> list[dict[str, Any]]:
    return list(itertools.chain.from_iterable(batch.to_pylist() for batch in file.read_row_batches()))


def _assert_reads_fully(file: ParquetFile) -> None:
    assert _read_all(file) == DATA
    assert file.metadata().num_rows == len(DATA)
    assert file.metadata().num_row_groups == 3
    assert file.read_row_group(1).to_pylist() == DATA[40:80]
    file.populate_metadata_cache()
    assert _read_all(file) == DATA
    assert file.read_row_group(2, column_names=["idx"]).to_pylist() == [{"idx": i} for i in range(80, 100)]


@pytest.mark.parametrize(
    "to_source",
    [bytes, bytearray, memoryview, lambda data: memoryview(data).cast("B", shape=[1, len(data)])],
    ids=["bytes", "bytearray", "memoryview", "memoryview-2d"],
)
def test_parquet_file_from_buffer(to_source: Callable[[bytes], bytes | bytearray | memoryview]) -> None:
    file = ParquetFile(to_source(_parquet_bytes()))
    assert file.source == "<bytes>"
    assert repr(file) == "ParquetFile:(<bytes>)"
    _assert_reads_fully(file)


def test_parquet_file_from_bytes_io() -> None:
    buffer = io.BytesIO(_parquet_bytes())
    # Left at the end, as after writing: the whole stream is still read, from its start.
    buffer.seek(0, io.SEEK_END)
    file = ParquetFile(buffer)
    assert file.source == "<file-like>"
    _assert_reads_fully(file)


def test_parquet_file_from_opened_file(tmp_path: Path) -> None:
    path = tmp_path / "file.parquet"
    path.write_bytes(_parquet_bytes())
    with path.open("rb") as opened:
        _assert_reads_fully(ParquetFile(opened))


def test_parquet_file_from_closed_file_raises(tmp_path: Path) -> None:
    """The file is read on demand, so it has to stay open, as with `pyarrow`."""
    path = tmp_path / "file.parquet"
    path.write_bytes(_parquet_bytes())
    with path.open("rb") as opened:
        file = ParquetFile(opened)
    with pytest.raises(ValueError, match="closed file"):
        file.metadata()


class _CountingReader(io.RawIOBase):
    """A seekable binary stream that counts the bytes read from it, and the reads."""

    def __init__(self, data: bytes) -> None:
        self._inner = io.BytesIO(data)
        self.bytes_read = 0
        self.reads = 0

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        return self._inner.seek(offset, whence)

    def readinto(self, buffer: Any) -> int:
        read = self._inner.readinto(buffer)
        self.bytes_read += read
        self.reads += 1
        return read


def test_file_like_is_read_in_few_large_reads() -> None:
    """One read for the footer and few for the data, however many pages there are.

    Each read is a call into Python, and for a file-like over a network a round trip: reading page
    by page used to take hundreds of calls for this file.
    """
    sink = io.BytesIO()
    table = pyarrow.table({"idx": range(10_000), "payload": [f"payload-{i:0>200}" for i in range(10_000)]})
    pyarrow.parquet.write_table(table, sink, row_group_size=1_000, data_page_size=4096, compression="none")

    stream = _CountingReader(sink.getvalue())
    file = ParquetFile(stream)
    assert file.metadata().num_row_groups == 10
    assert stream.reads == 1

    stream.reads = 0
    assert ParquetFile(stream).read().equals(table)
    assert stream.reads == 1 + 1

    stream.reads = 0
    batches = list(ParquetFile(stream).read_row_batches(batch_size=300, column_names=["idx"]))
    assert sum(batch.num_rows for batch in batches) == 10_000
    assert stream.reads == 1 + 1


def test_file_like_is_streamed_by_the_calling_thread() -> None:
    class Reader(_CountingReader):
        def readinto(self, buffer: Any) -> int:
            threads.add(threading.get_ident())
            return super().readinto(buffer)

    threads: set[int] = set()
    # Incompressible, so that the row groups are read one by one, and decoded by several threads.
    table = pyarrow.table({f"column-{i}": pc.random(800_000, initializer=i) for i in range(4)})
    sink = io.BytesIO()
    pyarrow.parquet.write_table(table, sink, row_group_size=200_000, use_dictionary=False)
    file = ParquetFile(Reader(sink.getvalue()))
    assert pyarrow.table(file.read_row_batches(batch_size=70_000)).equals(table)
    # Not in the order of the file either.
    reversed_groups = pyarrow.concat_tables([table.slice(start, 200_000) for start in (600_000, 0)])
    assert pyarrow.table(file.read_row_batches(row_group_ids=[3, 0])).equals(reversed_groups)
    assert threads == {threading.get_ident()}
    # `read()` may read on the threads that decode.
    assert file.read().equals(table)
    assert file.read(row_group_ids=[3, 0]).equals(reversed_groups)


def test_file_like_that_fails_or_is_dropped_midway() -> None:
    class Failing(_CountingReader):
        broken = False

        def readinto(self, buffer: Any) -> int:
            if self.broken:
                raise OSError("unplugged")
            return super().readinto(buffer)

    # Eight row groups, which are read one by one.
    table = pyarrow.table({f"column-{i}": pc.random(1_600_000, initializer=i) for i in range(4)})
    sink = io.BytesIO()
    pyarrow.parquet.write_table(table, sink, row_group_size=200_000, use_dictionary=False)
    stream = Failing(sink.getvalue())
    batches = ParquetFile(stream).read_row_batches()
    next(batches)
    stream.broken = True
    with pytest.raises(OSError, match="unplugged"):
        list(batches)
    assert list(batches) == []

    # The background task of a dropped iterator ends, and lets go of the file.
    stream.broken = False
    batches = ParquetFile(stream).read_row_batches()
    next(batches)
    dropped = weakref.ref(stream)
    del batches, stream
    deadline = time.monotonic() + 10
    while dropped() is not None and time.monotonic() < deadline:
        time.sleep(0.01)
    assert dropped() is None


def test_first_batch_of_file_like_waits_for_one_row_group() -> None:
    # Too large to be read together, but with fewer rows than are decoded at once later.
    table = pyarrow.table({f"column-{i}": pc.random(60_000, initializer=i) for i in range(40)})
    sink = io.BytesIO()
    pyarrow.parquet.write_table(table, sink, row_group_size=20_000, use_dictionary=False)
    stream = _CountingReader(sink.getvalue())
    # Without read-ahead, as if calls were fast, whatever the first one took.
    batches = ParquetFile(stream, read_ahead_bytes=0).read_row_batches(batch_size=1_000)
    first = next(batches)
    assert stream.reads == 1 + 1
    assert pyarrow.Table.from_batches([first, *batches]).equals(table)
    assert stream.reads == 1 + 3


def test_file_like_with_slow_calls_is_read_in_fewer() -> None:
    class Slow(_CountingReader):
        def readinto(self, buffer: Any) -> int:
            time.sleep(0.02)
            return super().readinto(buffer)

    # Six row groups of 6 MiB, more than is read together if calls are fast.
    table = pyarrow.table({f"column-{i}": pc.random(1_200_000, initializer=i) for i in range(4)})
    sink = io.BytesIO()
    pyarrow.parquet.write_table(table, sink, row_group_size=200_000, use_dictionary=False)

    stream = Slow(sink.getvalue())
    assert ParquetFile(stream).read().equals(table)
    assert stream.reads == 1 + 1

    # A stream starts with two row groups, not to wait long for the first batch.
    stream.reads = 0
    batches = ParquetFile(stream).read_row_batches()
    first = next(batches)
    assert stream.reads == 1 + 1
    assert pyarrow.Table.from_batches([first, *batches]).equals(table)
    assert stream.reads == 1 + 2

    stream.reads = 0
    assert ParquetFile(stream, read_ahead_bytes=0).read().equals(table)
    assert stream.reads == 1 + 6


def test_bytes_io_can_change_after_opening() -> None:
    buffer = io.BytesIO(_parquet_bytes())
    file = ParquetFile(buffer)
    buffer.write(bytes(100))
    buffer.close()
    _assert_reads_fully(file)
    with pytest.raises(ValueError, match="closed file"):
        ParquetFile(buffer)


def test_projected_stream_schema_follows_file_order() -> None:
    file = ParquetFile(_parquet_bytes())
    names = ["value", "idx", "value"]
    batches = file.read_row_batches(column_names=names)
    assert batches.schema.names == ["idx", "value"]
    assert pyarrow.table(batches).to_pylist() == DATA
    assert file.read(row_group_ids=[], column_names=names).schema.names == ["idx", "value"]


def test_small_file_and_footer_are_reused_until_cleared() -> None:
    stream = _CountingReader(_parquet_bytes())
    file = ParquetFile(stream)
    assert _read_all(file) == DATA
    assert file.metadata().num_rows == len(DATA)
    assert file.read().to_pylist() == DATA
    assert stream.reads == 1
    file.clear_metadata_cache()
    assert file.read_row_group(1).to_pylist() == DATA[40:80]
    assert stream.reads == 2


def test_file_like_invalid_read_sizes() -> None:
    class Broken(io.BytesIO):
        def read(self, size: int | None = -1, /) -> bytes:
            assert size is not None
            return bytes(size + 1)

    with pytest.raises(OSError, match="asked for at most"):
        ParquetFile(Broken(_parquet_bytes())).read()


def test_file_like_interrupted_read_is_retried() -> None:
    class Interrupted(io.BytesIO):
        first = True

        def read(self, size: int | None = -1, /) -> bytes:
            if self.first:
                self.first = False
                raise InterruptedError
            return super().read(size)

    assert ParquetFile(Interrupted(_parquet_bytes())).read().to_pylist() == DATA


def test_footer_is_read_once() -> None:
    """A `ParquetFile` keeps the footer it read: `metadata()` and every read after it reuse it."""
    stream = _CountingReader(_parquet_bytes_large())
    file = ParquetFile(stream)
    assert file.metadata().num_row_groups == 10
    assert stream.reads == 1
    assert file.read_row_group(3).num_rows == 1_000
    assert file.metadata().num_rows == 10_000
    assert sum(batch.num_rows for batch in file.read_row_batches(row_group_ids=[4])) == 1_000
    assert stream.reads == 1 + 1 + 1


def test_file_like_is_read_on_demand() -> None:
    """Only the footer and the column chunks a read needs come from the stream, not the whole file."""
    data = _parquet_bytes_large()
    stream = _CountingReader(data)
    file = ParquetFile(stream)
    assert stream.bytes_read == 0
    assert file.metadata().num_rows == 10_000
    after_footer = stream.bytes_read
    assert 0 < after_footer < len(data) // 10
    assert file.read_row_group(3, column_names=["idx"]).num_rows == 1_000
    assert stream.bytes_read - after_footer < len(data) // 10


def _parquet_bytes_large() -> bytes:
    sink = io.BytesIO()
    table = pyarrow.table({"idx": range(10_000), "payload": [f"payload-{i:0>200}" for i in range(10_000)]})
    pyarrow.parquet.write_table(table, sink, row_group_size=1_000, compression="none")
    return sink.getvalue()


def test_file_like_read_from_threads() -> None:
    """Readers on several threads share the stream's one position without mixing up reads."""
    data = _parquet_bytes_large()
    expected = pyarrow.parquet.read_table(io.BytesIO(data))
    file = ParquetFile(_CountingReader(data))
    with ThreadPoolExecutor(max_workers=4) as pool:
        tables = list(pool.map(lambda rg: file.read_row_group(rg), range(10)))
    assert pyarrow.concat_tables(tables).equals(expected)


def test_non_seekable_file_like_is_read_whole() -> None:
    class Pipe(io.RawIOBase):
        def __init__(self, data: bytes) -> None:
            self._inner = io.BytesIO(data)

        def readable(self) -> bool:
            return True

        def seekable(self) -> bool:
            return False

        def readinto(self, buffer: Any) -> int:
            return self._inner.readinto(buffer)

    file = ParquetFile(io.BufferedReader(Pipe(_parquet_bytes())))
    assert file.source == "<file-like>"
    _assert_reads_fully(file)


class _TrickleReader(_CountingReader):
    """A raw stream handing out at most a few bytes per `read()`, as a pipe or socket may."""

    def readinto(self, buffer: Any) -> int:
        with memoryview(buffer) as view:
            return super().readinto(view[:7])


def test_short_reads_are_completed() -> None:
    """A raw stream may return fewer bytes than asked for; every read is still completed."""
    stream = _TrickleReader(_parquet_bytes())
    file = ParquetFile(stream)
    _assert_reads_fully(file)
    assert stream.bytes_read > 0


def test_duck_typed_stream_without_seek_is_read_whole() -> None:
    """An object outside `io` that only has `read(size)` is read whole, in chunks."""

    class Source:
        def __init__(self, data: bytes) -> None:
            self._inner = io.BytesIO(data)
            self.sizes: list[int] = []

        def read(self, size: int = -1, /) -> bytes:
            self.sizes.append(size)
            return self._inner.read(size)

    source = Source(_parquet_bytes())
    file = ParquetFile(source)
    assert source.sizes
    assert all(size > 0 for size in source.sizes)
    _assert_reads_fully(file)


def test_parquet_file_from_write_only_file_raises(tmp_path: Path) -> None:
    with (tmp_path / "file.parquet").open("wb") as opened, pytest.raises(TypeError, match="readable"):
        ParquetFile(opened)


def test_bytearray_is_copied() -> None:
    """Unlike `bytes`, a `bytearray` can change after the call, which must not affect the file."""
    data = bytearray(_parquet_bytes())
    file = ParquetFile(data)
    data[:] = bytes(len(data))
    _assert_reads_fully(file)


def test_parquet_file_from_text_file_raises(tmp_path: Path) -> None:
    path = tmp_path / "file.parquet"
    path.write_bytes(b"PAR1")
    with path.open("r") as opened, pytest.raises(TypeError, match="binary mode"):
        ParquetFile(opened)  # type: ignore[arg-type]


def test_parquet_file_from_unsupported_type_raises() -> None:
    with pytest.raises(TypeError, match="int"):
        ParquetFile(42)  # type: ignore[arg-type]


def test_parquet_file_from_invalid_bytes_raises() -> None:
    file = ParquetFile(b"definitely not parquet")
    with pytest.raises(ValueError):
        file.metadata()


def test_parquet_file_from_path_still_works(tmp_path: Path) -> None:
    path = tmp_path / "file.parquet"
    path.write_bytes(_parquet_bytes())
    assert ParquetFile(path).source == str(path)
    _assert_reads_fully(ParquetFile(str(path)))


def test_parquet_file_from_file_url(tmp_path: Path) -> None:
    path = tmp_path / "file.parquet"
    path.write_bytes(_parquet_bytes())
    _assert_reads_fully(ParquetFile(path.as_uri()))


def test_parquet_dataset_from_file_url(tmp_path: Path) -> None:
    table = pyarrow.Table.from_pylist(DATA)
    for i in range(2):
        pyarrow.parquet.write_table(table.slice(i * 50, 50), tmp_path / f"part-{i}.parquet")
    (tmp_path / "ignored.txt").write_text("not parquet")

    dataset = ParquetDataset(tmp_path.as_uri() + "/")
    assert dataset.num_files == 2
    assert [row for batch in dataset.read_row_batches() for row in batch.to_pylist()] == DATA
    assert dataset.metadata().num_rows == len(DATA)

    assert dataset.files == ["part-0.parquet", "part-1.parquet"]
    assert dataset.source == tmp_path.as_uri() + "/"

    # Relative to the URL by default; from the root of the store with a leading "/", which for
    # `file://` is the absolute path.
    for excluded_name in ["part-0.parquet", str(tmp_path / "part-0.parquet")]:
        excluded = ParquetDataset(tmp_path.as_uri(), exclude_files=[excluded_name])
        assert excluded.files == ["part-1.parquet"]
        assert excluded.exclude_files == ["part-0.parquet"]
        assert excluded.metadata().num_rows == 50


def test_parquet_file_from_memory_url_missing_raises() -> None:
    file = ParquetFile("memory:///does/not/exist.parquet")
    assert file.source == "memory:///does/not/exist.parquet"
    with pytest.raises(OSError, match="not found"):
        file.metadata()


def test_parquet_dataset_from_empty_memory_url() -> None:
    dataset = ParquetDataset("memory:///no-such-dataset/")
    assert dataset.num_files == 0
    assert dataset.source == "memory:///no-such-dataset/"


def test_parquet_file_from_s3_url(
    s3_single_file: tuple[str, list[dict[str, Any]]], s3_dataset: S3DatasetFixture
) -> None:
    key, expected_data = s3_single_file
    file = ParquetFile(f"s3://{s3_dataset.bucket}/{key}", storage_options=s3_options(s3_dataset))
    assert file.source == f"s3://{s3_dataset.bucket}/{key}"
    assert list(itertools.chain.from_iterable(b.to_pylist() for b in file.read_row_batches())) == expected_data
    assert file.metadata().num_rows == len(expected_data)
    assert file.read_row_group(0).to_pylist() == expected_data


def test_parquet_dataset_from_s3_url(s3_dataset: S3DatasetFixture) -> None:
    url = f"s3://{s3_dataset.bucket}/{s3_dataset.prefix}"
    dataset = ParquetDataset(url, storage_options=s3_options(s3_dataset), prefetch_files=1)
    assert dataset.num_files == 2
    assert [row for batch in dataset.read_row_batches() for row in batch.to_pylist()] == s3_dataset.data

    assert dataset.files == ["part-01-of-02.parquet", "part-02-of-02.parquet"]

    assert s3_dataset.sidecar_key is not None
    with_sidecar = ParquetDataset(
        url, storage_options=s3_options(s3_dataset), metadata_sidecar_file=f"/{s3_dataset.sidecar_key}"
    )
    assert with_sidecar.metadata().num_row_groups == 2

    for excluded_name in ["part-01-of-02.parquet", f"/{s3_dataset.prefix}part-01-of-02.parquet"]:
        excluded = ParquetDataset(url, storage_options=s3_options(s3_dataset), exclude_files=[excluded_name])
        assert excluded.files == ["part-02-of-02.parquet"]
        assert [row for batch in excluded.read_row_batches() for row in batch.to_pylist()] == s3_dataset.data[50:]


def test_storage_options_for_a_local_path_raise(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="only apply to a URL"):
        ParquetDataset(tmp_path, storage_options={"aws_region": "x"})
    with pytest.raises(ValueError, match="only apply to a URL"):
        ParquetFile(tmp_path / "x.parquet", storage_options={"aws_region": "x"})


def test_non_url_string_is_a_path() -> None:
    with pytest.raises(FileNotFoundError):
        ParquetFile("not a url")
    with pytest.raises(FileNotFoundError):
        ParquetDataset("not a url")


def test_unsupported_url_scheme_raises() -> None:
    with pytest.raises(OSError, match="ftp://"):
        ParquetFile("ftp://host/file.parquet")
    with pytest.raises(OSError, match="ftp://"):
        ParquetDataset("ftp://host/dataset/")


def test_dataset_from_http_url_raises() -> None:
    with pytest.raises(ValueError, match="HTTP"):
        ParquetDataset("https://example.com/dataset/")


def test_local_sidecar_relative_or_absolute(tmp_path: Path) -> None:
    """A sidecar is named relative to the dataset, or by an absolute path anywhere."""
    dataset_dir = tmp_path / "ds"
    dataset_dir.mkdir()
    table = pyarrow.table({"a": list(range(10))})
    pyarrow.parquet.write_table(table.slice(0, 5), dataset_dir / "part-0.parquet")
    pyarrow.parquet.write_table(table.slice(5), dataset_dir / "part-1.parquet")
    collector: list[Any] = []
    for name in ["part-0.parquet", "part-1.parquet"]:
        metadata = pyarrow.parquet.read_metadata(dataset_dir / name)
        metadata.set_file_path(name)
        collector.append(metadata)
    collector[0].append_row_groups(collector[1])
    outside = tmp_path / "elsewhere" / "_metadata"
    outside.parent.mkdir()
    collector[0].write_metadata_file(outside)

    dataset = ParquetDataset(dataset_dir, metadata_sidecar_file=str(outside))
    assert dataset.metadata_sidecar_file == str(outside)
    assert dataset.files == ["part-0.parquet", "part-1.parquet"]
    assert dataset.metadata().num_rows == 10

    (dataset_dir / "_metadata").write_bytes(outside.read_bytes())
    assert ParquetDataset(dataset_dir, metadata_sidecar_file=True).metadata().num_rows == 10


@pytest.mark.parametrize("name", ["a b", "ts=2024-01-01 00%3A00", "a[1]", "a~b", "a#b?c"])
def test_keys_with_special_characters(name: str) -> None:
    """Keys are used as they are listed, not percent-encoded once more."""
    table = pyarrow.table({"x": [1, 2]})
    url = f"memory:///special-{quote(name, safe='')}"
    with ParquetDatasetWriter(url, table.schema) as writer:
        writer.write(table)
    dataset = ParquetDataset(url)
    assert dataset.read() == table
    assert pyarrow.Table.from_batches(dataset.read_row_batches()) == table
    assert dataset.metadata().num_rows == 2
    assert ParquetFile(f"{url}/{dataset.files[0]}").read() == table


def test_credentials_from_the_environment(s3_dataset: S3DatasetFixture, monkeypatch: pytest.MonkeyPatch) -> None:
    """Options not given are taken from the environment, as it is when the file is opened."""
    options = s3_options(s3_dataset)
    given = {key: value for key, value in options.items() if "access_key" not in key}
    for key in options.keys() - given.keys():
        monkeypatch.setenv(key.upper(), options[key])
    assert ParquetDataset(s3_url(s3_dataset), storage_options=given).num_files > 0
    monkeypatch.setenv("AWS_ENDPOINT", "http://127.0.0.1:1")
    assert ParquetDataset(s3_url(s3_dataset), storage_options=given).num_files > 0, "explicit options win"
