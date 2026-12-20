"""Reader sources other than a local path: in-memory buffers, file-like objects and URLs."""

import io
import itertools
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pyarrow
import pyarrow.parquet
import pytest

from disco.parquet import ParquetDataset, ParquetFile
from tests.conftest import S3DatasetFixture, s3_config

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
    """A seekable binary stream that counts the bytes read from it."""

    def __init__(self, data: bytes) -> None:
        self._inner = io.BytesIO(data)
        self.bytes_read = 0

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        return self._inner.seek(offset, whence)

    def readinto(self, buffer: Any) -> int:
        read = self._inner.readinto(buffer)
        self.bytes_read += read
        return read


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
    _assert_reads_fully(ParquetFile.from_url(path.as_uri()))


def test_parquet_dataset_from_file_url(tmp_path: Path) -> None:
    table = pyarrow.Table.from_pylist(DATA)
    for i in range(2):
        pyarrow.parquet.write_table(table.slice(i * 50, 50), tmp_path / f"part-{i}.parquet")
    (tmp_path / "ignored.txt").write_text("not parquet")

    dataset = ParquetDataset.from_url(tmp_path.as_uri() + "/")
    assert dataset.num_files == 2
    assert [row for batch in dataset.read_row_batches() for row in batch.to_pylist()] == DATA
    assert dataset.metadata().num_rows == len(DATA)

    # `exclude_keys` are keys within the store: for `file://` the absolute path without its leading "/".
    first_key = str(tmp_path / "part-0.parquet").lstrip("/")
    excluded = ParquetDataset.from_url(tmp_path.as_uri(), exclude_keys=[first_key])
    assert excluded.num_files == 1
    assert excluded.metadata().num_rows == 50


def test_parquet_file_from_memory_url_missing_raises() -> None:
    file = ParquetFile.from_url("memory:///does/not/exist.parquet")
    assert file.source == "does/not/exist.parquet"
    with pytest.raises(OSError, match="not found"):
        file.metadata()


def test_parquet_dataset_from_empty_memory_url() -> None:
    dataset = ParquetDataset.from_url("memory:///no-such-dataset/")
    assert dataset.num_files == 0
    assert dataset.source == "no-such-dataset/"


def test_parquet_file_from_s3_url(
    s3_single_file: tuple[str, list[dict[str, Any]]], s3_dataset: S3DatasetFixture
) -> None:
    key, expected_data = s3_single_file
    file = ParquetFile.from_url(f"s3://{s3_dataset.bucket}/{key}", storage_options=_s3_options(s3_dataset))
    assert file.source == key
    assert list(itertools.chain.from_iterable(b.to_pylist() for b in file.read_row_batches())) == expected_data
    assert file.metadata().num_rows == len(expected_data)
    assert file.read_row_group(0).to_pylist() == expected_data


def test_parquet_dataset_from_s3_url(s3_dataset: S3DatasetFixture) -> None:
    url = f"s3://{s3_dataset.bucket}/{s3_dataset.prefix}"
    dataset = ParquetDataset.from_url(url, storage_options=_s3_options(s3_dataset), prefetch_files=1)
    assert dataset.num_files == 2
    assert [row for batch in dataset.read_row_batches() for row in batch.to_pylist()] == s3_dataset.data

    with_sidecar = ParquetDataset.from_url(
        url, storage_options=_s3_options(s3_dataset), metadata_sidecar_key=s3_dataset.sidecar_key
    )
    assert with_sidecar.metadata().num_row_groups == 2

    excluded = ParquetDataset.from_url(
        url,
        storage_options=_s3_options(s3_dataset),
        exclude_keys=[f"{s3_dataset.prefix}part-01-of-02.parquet"],
    )
    assert [row for batch in excluded.read_row_batches() for row in batch.to_pylist()] == s3_dataset.data[50:]


def test_from_s3_matches_from_url(s3_dataset: S3DatasetFixture) -> None:
    from_s3 = ParquetDataset.from_s3(s3_config(s3_dataset), s3_dataset.prefix)
    from_url = ParquetDataset.from_url(
        f"s3://{s3_dataset.bucket}/{s3_dataset.prefix}", storage_options=_s3_options(s3_dataset)
    )
    assert from_s3.files == from_url.files
    assert from_s3.source == from_url.source


def test_from_url_invalid_url_raises() -> None:
    with pytest.raises(ValueError, match="Invalid URL"):
        ParquetFile.from_url("not a url")
    with pytest.raises(ValueError, match="Invalid URL"):
        ParquetDataset.from_url("not a url")


def test_from_url_unsupported_scheme_raises() -> None:
    with pytest.raises(OSError, match="ftp://"):
        ParquetFile.from_url("ftp://host/file.parquet")
    with pytest.raises(OSError, match="ftp://"):
        ParquetDataset.from_url("ftp://host/dataset/")


def test_dataset_from_http_url_raises() -> None:
    with pytest.raises(ValueError, match="HTTP"):
        ParquetDataset.from_url("https://example.com/dataset/")


def _s3_options(fixture: S3DatasetFixture) -> dict[str, str]:
    return {
        "aws_endpoint": fixture.endpoint_url,
        "aws_region": fixture.region,
        "aws_access_key_id": "test",
        "aws_secret_access_key": "test",
        "aws_allow_http": "true",
    }
