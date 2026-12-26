"""The benchmark cases: an operation, on a storage, done by a library.

Every library does each operation the way its documentation suggests, with the same settings where
the libraries have them: snappy compression, the same row group size and batch size. What takes a
library more than a few plain calls is left out (see `supported`). Where those calls do only part of
the operation, or our code does part of the work, `Library.partial` says so, and so does the report.
"""

import asyncio
import io
import shutil
import subprocess
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from itertools import chain
from pathlib import Path
from typing import IO, Any, cast

import pyarrow
import pyarrow.dataset
import pyarrow.fs
import pyarrow.ipc
import pyarrow.parquet

from benchmarks.data import PROJECTED_COLUMNS
from benchmarks.env import Env
from benchmarks.pyfiles import PyReader, PyWriter


@dataclass(frozen=True)
class Operation:
    name: str
    description: str
    storage_kinds: tuple[str, ...]
    """The kinds of storage (see `storage_kind`) the operation runs on."""
    writes: bool = False


_SOURCES = ("local", "memory", "bytesio", "file", "pyfile", "http", "s3")

OPERATIONS = [
    Operation("read_file", "Read a whole file into a table", (*_SOURCES, "pipe")),
    Operation(
        "stream_file",
        "Iterate over the record batches of a file; also measures the time to the first batch",
        (*_SOURCES, "pipe"),
    ),
    Operation("read_metadata", "Open a file and read its footer", _SOURCES),
    Operation("read_columns", f"Read {len(PROJECTED_COLUMNS)} of the columns of a file", _SOURCES),
    Operation("read_row_group", "Read the last row group of a file", _SOURCES),
    Operation("read_dataset", "Read a dataset of several large files into one table", ("local", "s3")),
    Operation("read_small_files", "Read a dataset of many small files into one table", ("local", "s3")),
    Operation("stream_dataset", "Iterate over the record batches of the dataset of large files", ("local", "s3")),
    Operation("write_file", "Write a table to one file", ("local", "bytesio", "file", "pyfile", "s3"), writes=True),
    Operation("write_dataset", "Write a table as a dataset of several files", ("local", "s3"), writes=True),
]
OPERATIONS_BY_NAME = {operation.name: operation for operation in OPERATIONS}


def storage_kind(storage: str) -> str:
    """`s3+20ms` is S3 behind a latency proxy: its kind is `s3`."""
    return storage.partition("+")[0]


class Unsupported(Exception):
    """The library has no API for the operation on this storage."""


@dataclass
class Outcome:
    rows: int
    data: Any = None
    """What was read (an Arrow table or a list of batches), kept only when verifying."""
    first_batch_s: float | None = None
    written: str | None = None
    """Where the data was written: a local path, `s3:<key>`, or `bytes` (then in `written_bytes`)."""
    written_bytes: bytes | None = None
    calls: int | None = None
    """Read or write calls made on a Python file-like."""


@dataclass
class Prepared:
    run: Callable[[], Outcome]
    reset: Callable[[], None] | None = None
    """Called before every run, untimed, e.g. to delete what the previous run wrote."""


# Helpers shared by the libraries.


def _local(env: Env, relative: str) -> str:
    return str(Path(env.data_dir) / relative)


def _out_dir(env: Env, library: str, operation: str, storage: str) -> Path:
    path = Path(env.work_dir) / library / operation / storage
    path.mkdir(parents=True, exist_ok=True)
    return path


def _out_key(library: str, operation: str, storage: str) -> str:
    return f"out/{library}/{operation}/{storage}"


def _pyfile_delay(env: Env, storage: str) -> float:
    return env.pyfile_delays_ms.get(storage, 0.0) / 1000


def _open_pipe(path: str) -> Any:
    """A file object that cannot seek."""
    return subprocess.Popen(["cat", path], stdout=subprocess.PIPE).stdout


def _read_pipe(path: str) -> io.BytesIO:
    """For libraries that have to seek."""
    with _open_pipe(path) as pipe:
        return io.BytesIO(pipe.read())


def _open_sink(path: Path, env: Env, storage: str) -> Any:
    """A file object to write to: the standard library's, or one implemented in Python."""
    return open(path, "wb") if storage == "file" else PyWriter(path, _pyfile_delay(env, storage))


def _stream(batches: Iterable[Any], start: float, verify: bool) -> Outcome:
    rows, first, kept = 0, None, []
    for batch in batches:
        if first is None:
            first = time.perf_counter() - start
        rows += batch.num_rows
        if verify:
            kept.append(batch)
    return Outcome(rows, kept if verify else None, first_batch_s=first)


def _close(source: Any) -> int | None:
    """Close `source` if it is a file object; returns its call count if it is one of ours."""
    if hasattr(source, "close"):
        source.close()
    return getattr(source, "calls", None)


def _write_source(env: Env) -> Any:
    """The table the write cases write, typed `Any`: arro3's stubs do not see a pyarrow table as
    the Arrow stream it is."""
    # Don't prime PyArrow's allocator with a full Parquet decode before measuring a writer.
    # Fault in the mapped pages before measuring RSS so the input isn't charged to the write.
    with pyarrow.memory_map(str(Path(env.work_dir) / "input.arrow")) as source:
        sum(memoryview(source.read_buffer())[::4096])
        source.seek(0)
        return pyarrow.ipc.open_file(source).read_all()


def _rows_per_file(env: Env) -> int:
    return -(-env.num_rows // env.dataset_files)


def _local_reset(path: Path) -> Callable[[], None]:
    def reset() -> None:
        if path.is_dir():
            shutil.rmtree(path)
        elif path.exists():
            path.unlink()

    return reset


class Library:
    name: str
    partial: dict[str, str] = {}
    """The operations the library only does in part, and what is missing."""

    def prepare(self, operation: str, storage: str, env: Env, verify: bool) -> Prepared:
        method = getattr(self, operation, None)
        if method is None:
            raise Unsupported(operation)
        prepared: Prepared = method(storage, env, verify)
        return prepared


class PyArrow(Library):
    name = "pyarrow"

    def _filesystem(self, storage: str, env: Env) -> pyarrow.fs.S3FileSystem:
        return pyarrow.fs.S3FileSystem(
            access_key=env.s3_access_key,
            secret_key=env.s3_secret_key,
            region=env.s3_region,
            scheme="http",
            endpoint_override=env.s3[storage].removeprefix("http://"),
        )

    def _source(self, storage: str, env: Env, relative: str) -> Callable[[], tuple[Any, Any]]:
        """A function opening the source anew for each run: something `pyarrow.parquet` reads, and
        the filesystem it is on."""
        kind = storage_kind(storage)
        path = _local(env, relative)
        if kind == "local":
            return lambda: (path, None)
        if kind == "memory":
            data = Path(path).read_bytes()
            return lambda: (pyarrow.BufferReader(data), None)
        if kind == "bytesio":
            data = Path(path).read_bytes()
            return lambda: (io.BytesIO(data), None)
        if kind == "file":
            return lambda: (open(path, "rb"), None)
        if kind == "pipe":
            return lambda: (_read_pipe(path), None)
        if kind == "pyfile":
            delay = _pyfile_delay(env, storage)
            return lambda: (PyReader(path, delay), None)
        if kind == "http":
            # pyarrow has no HTTP filesystem of its own; fsspec's is what its documentation points to.
            import fsspec.implementations.http

            url = f"{env.http[storage]}/{relative}"
            return lambda: (fsspec.implementations.http.HTTPFileSystem(skip_instance_cache=True).open(url, "rb"), None)
        if kind == "s3":
            return lambda: (f"{env.bucket}/{relative}", self._filesystem(storage, env))
        raise Unsupported(storage)

    def read_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_source = self._source(storage, env, env.file)

        def run() -> Outcome:
            source, filesystem = open_source()
            table = pyarrow.parquet.read_table(source, filesystem=filesystem)
            return Outcome(table.num_rows, table, calls=_close(source))

        return Prepared(run)

    def stream_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_source = self._source(storage, env, env.file)

        def run() -> Outcome:
            start = time.perf_counter()
            source, filesystem = open_source()
            file = pyarrow.parquet.ParquetFile(source, filesystem=filesystem)
            outcome = _stream(file.iter_batches(batch_size=env.batch_size), start, verify)
            file.close()
            outcome.calls = _close(source)
            return outcome

        return Prepared(run)

    def read_metadata(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_source = self._source(storage, env, env.file)

        def run() -> Outcome:
            source, filesystem = open_source()
            file = pyarrow.parquet.ParquetFile(source, filesystem=filesystem)
            rows = file.metadata.num_rows
            file.close()
            return Outcome(rows, calls=_close(source))

        return Prepared(run)

    def read_columns(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_source = self._source(storage, env, env.file)

        def run() -> Outcome:
            source, filesystem = open_source()
            table = pyarrow.parquet.read_table(source, columns=PROJECTED_COLUMNS, filesystem=filesystem)
            return Outcome(table.num_rows, table, calls=_close(source))

        return Prepared(run)

    def read_row_group(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_source = self._source(storage, env, env.file)

        def run() -> Outcome:
            source, filesystem = open_source()
            file = pyarrow.parquet.ParquetFile(source, filesystem=filesystem)
            table = file.read_row_group(file.num_row_groups - 1)
            file.close()
            return Outcome(table.num_rows, table, calls=_close(source))

        return Prepared(run)

    def _read_directory(self, storage: str, env: Env, relative: str) -> Prepared:
        open_source = self._source(storage, env, relative)

        def run() -> Outcome:
            source, filesystem = open_source()
            table = pyarrow.parquet.read_table(source, filesystem=filesystem)
            return Outcome(table.num_rows, table)

        return Prepared(run)

    def read_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read_directory(storage, env, env.dataset)

    def read_small_files(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read_directory(storage, env, env.small_files)

    def stream_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_source = self._source(storage, env, env.dataset)

        def run() -> Outcome:
            start = time.perf_counter()
            source, filesystem = open_source()
            dataset = pyarrow.dataset.dataset(source, filesystem=filesystem, format="parquet")
            return _stream(dataset.to_batches(batch_size=env.batch_size), start, verify)

        return Prepared(run)

    def write_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        table = _write_source(env)
        kind = storage_kind(storage)
        options: dict[str, Any] = {"compression": "snappy", "row_group_size": env.row_group_size}
        if kind == "bytesio":

            def run_bytesio() -> Outcome:
                sink = io.BytesIO()
                pyarrow.parquet.write_table(table, sink, **options)
                return Outcome(table.num_rows, written="bytes", written_bytes=sink.getvalue() if verify else None)

            return Prepared(run_bytesio)
        if kind == "s3":
            key = f"{_out_key(self.name, 'write_file', storage)}/file.parquet"

            def run_s3() -> Outcome:
                pyarrow.parquet.write_table(
                    table, f"{env.bucket}/{key}", filesystem=self._filesystem(storage, env), **options
                )
                return Outcome(table.num_rows, written=f"s3:{key}")

            return Prepared(run_s3)
        path = _out_dir(env, self.name, "write_file", storage) / "file.parquet"
        if kind == "local":

            def run_local() -> Outcome:
                pyarrow.parquet.write_table(table, path, **options)
                return Outcome(table.num_rows, written=str(path))

            return Prepared(run_local, _local_reset(path))
        if kind in ("file", "pyfile"):

            def run_pyfile() -> Outcome:
                sink = _open_sink(path, env, storage)
                # A Python file object, which pyarrow wraps; the stubs only know `typing.IO`.
                pyarrow.parquet.write_table(table, cast(IO[bytes], sink), **options)
                return Outcome(table.num_rows, written=str(path), calls=_close(sink))

            return Prepared(run_pyfile, _local_reset(path))
        raise Unsupported(storage)

    def write_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        table = _write_source(env)
        if storage_kind(storage) == "local":
            directory = _out_dir(env, self.name, "write_dataset", storage) / "dataset"
            base_dir, written, reset = str(directory), str(directory), _local_reset(directory)
        else:
            key = f"{_out_key(self.name, 'write_dataset', storage)}/dataset"
            base_dir, written = f"{env.bucket}/{key}", f"s3:{key}"
            reset = None
        file_options = pyarrow.dataset.ParquetFileFormat().make_write_options(compression="snappy")

        def run() -> Outcome:
            pyarrow.dataset.write_dataset(
                table,
                base_dir,
                format="parquet",
                filesystem=self._filesystem(storage, env) if storage_kind(storage) == "s3" else None,
                file_options=file_options,
                max_rows_per_file=_rows_per_file(env),
                max_rows_per_group=min(env.row_group_size, _rows_per_file(env)),
                basename_template="part-{i}.parquet",
                existing_data_behavior="overwrite_or_ignore",
            )
            return Outcome(table.num_rows, written=written)

        return Prepared(run, reset)


class PyArrowLowMemory(PyArrow):
    """The system allocator and one CPU thread: pyarrow's least memory."""

    name = "pyarrow-lowmem"

    def prepare(self, operation: str, storage: str, env: Env, verify: bool) -> Prepared:
        pyarrow.set_memory_pool(pyarrow.system_memory_pool())
        pyarrow.set_cpu_count(1)
        return super().prepare(operation, storage, env, verify)


class Arro3(Library):
    name = "arro3"
    partial = {
        "read_metadata": "only tells the schema",
        "read_columns": "reads all columns, and the others are dropped",
        "read_dataset": "has no datasets: the benchmark reads the files at once and joins them",
        "read_small_files": "has no datasets: the benchmark reads the files at once and joins them",
        "stream_dataset": "has no datasets: the benchmark streams the files one after another",
        "write_dataset": "has no datasets: the benchmark splits the table and writes the files one after another",
    }

    def _store(self, storage: str, env: Env, stores: Any = None) -> Any:
        """An HTTP or S3 store, from arro3's own store classes unless `stores` names others."""
        from arro3.io import store as arro3_store  # type: ignore[attr-defined]  # not re-exported in its stub

        arro3_store = stores or arro3_store
        kind = storage_kind(storage)
        if kind == "http":
            return arro3_store.HTTPStore.from_url(env.http[storage], client_options={"allow_http": "true"})
        if kind == "s3":
            url = f"s3://{env.bucket}"
            config = {
                "aws_endpoint": env.s3[storage],
                "aws_region": env.s3_region,
                "aws_access_key_id": env.s3_access_key,
                "aws_secret_access_key": env.s3_secret_key,
                "aws_virtual_hosted_style_request": "false",
            }
            client = {"allow_http": "true"}
            return arro3_store.S3Store.from_url(url, config=config, client_options=client)
        raise Unsupported(storage)

    def _source(self, storage: str, env: Env, relative: str) -> Callable[[], Any]:
        """A function opening the source anew for each run, for `arro3.io.read_parquet`."""
        kind = storage_kind(storage)
        path = _local(env, relative)
        if kind == "local":
            return lambda: path
        if kind == "memory":
            data = Path(path).read_bytes()
            return lambda: data
        if kind == "bytesio":
            data = Path(path).read_bytes()
            return lambda: io.BytesIO(data)
        if kind == "file":
            return lambda: open(path, "rb")
        if kind == "pipe":
            return lambda: _read_pipe(path)
        if kind == "pyfile":
            delay = _pyfile_delay(env, storage)
            return lambda: PyReader(path, delay)
        raise Unsupported(storage)

    def _read_table(self, storage: str, env: Env, relative: str) -> Callable[[], Outcome]:
        import arro3.io

        kind = storage_kind(storage)
        if kind in ("http", "s3"):

            async def read() -> Any:
                return await arro3.io.read_parquet_async(relative, store=self._store(storage, env))

            def run_remote() -> Outcome:
                table = asyncio.run(read())
                return Outcome(table.num_rows, table)

            return run_remote
        open_source = self._source(storage, env, relative)

        def run() -> Outcome:
            source = open_source()
            table = arro3.io.read_parquet(source, batch_size=env.batch_size).read_all()
            return Outcome(table.num_rows, table, calls=_close(source))

        return run

    def read_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        return Prepared(self._read_table(storage, env, env.file))

    def _open(self, storage: str, env: Env) -> Callable[[], Any]:
        """Like `_source`, for anything but reading a whole remote file. arro3 has nothing else for
        those; obstore (by arro3's author) opens a file-like on a store, which arro3 reads like any
        other. Its stores are separate classes from arro3's, built from the same settings."""
        if storage_kind(storage) not in ("http", "s3"):
            return self._source(storage, env, env.file)
        import obstore

        return lambda: obstore.open_reader(self._store(storage, env, obstore.store), env.file)

    def stream_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        import arro3.io

        open_source = self._open(storage, env)

        def run() -> Outcome:
            start = time.perf_counter()
            source = open_source()
            outcome = _stream(arro3.io.read_parquet(source, batch_size=env.batch_size), start, verify)
            outcome.calls = _close(source)
            return outcome

        return Prepared(run)

    def read_metadata(self, storage: str, env: Env, verify: bool) -> Prepared:
        """arro3 reads the footer, but only tells the schema from it."""
        import arro3.io

        open_source = self._open(storage, env)

        def run() -> Outcome:
            source = open_source()
            schema = arro3.io.read_parquet(source).schema
            return Outcome(0, schema, calls=_close(source))

        return Prepared(run)

    def read_columns(self, storage: str, env: Env, verify: bool) -> Prepared:
        """arro3 can only select columns after reading them all."""
        import arro3.core
        import arro3.io

        if storage_kind(storage) in ("http", "s3"):
            read = self._read_table(storage, env, env.file)

            def run_remote() -> Outcome:
                table = read().data.select(PROJECTED_COLUMNS)
                return Outcome(table.num_rows, table)

            return Prepared(run_remote)
        open_source = self._source(storage, env, env.file)

        def run() -> Outcome:
            source = open_source()
            batches = arro3.io.read_parquet(source, batch_size=env.batch_size)
            table = arro3.core.Table.from_batches([batch.select(PROJECTED_COLUMNS) for batch in batches])
            return Outcome(table.num_rows, table, calls=_close(source))

        return Prepared(run)

    def _read_directory(self, storage: str, env: Env, relative: str) -> Prepared:
        """arro3 has no datasets, so each file is read on its own, all at once."""
        import arro3.core
        import arro3.io

        def concatenate(tables: Iterable[Any]) -> Outcome:
            table = arro3.core.Table.from_batches([batch for table in tables for batch in table.to_batches()])
            return Outcome(table.num_rows, table)

        if storage_kind(storage) == "s3":
            import obstore

            async def read() -> list[Any]:
                files = await obstore.list(self._store(storage, env, obstore.store), f"{relative}/").collect_async()
                store = self._store(storage, env)
                return await asyncio.gather(*(arro3.io.read_parquet_async(file["path"], store=store) for file in files))

            return Prepared(lambda: concatenate(asyncio.run(read())))

        def read_one(path: Path) -> Any:
            return arro3.io.read_parquet(path, batch_size=env.batch_size).read_all()

        def run() -> Outcome:
            with ThreadPoolExecutor() as pool:
                return concatenate(pool.map(read_one, sorted(Path(_local(env, relative)).glob("*.parquet"))))

        return Prepared(run)

    def read_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read_directory(storage, env, env.dataset)

    def read_small_files(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read_directory(storage, env, env.small_files)

    def stream_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        """arro3 has no datasets, so the files are streamed one after another."""
        import arro3.io

        def sources() -> Iterable[Any]:
            if storage_kind(storage) == "local":
                yield from sorted(Path(_local(env, env.dataset)).glob("*.parquet"))
                return
            import obstore

            store = self._store(storage, env, obstore.store)
            for file in obstore.list(store, f"{env.dataset}/").collect():
                yield obstore.open_reader(store, file["path"])

        def run() -> Outcome:
            start = time.perf_counter()
            readers = (arro3.io.read_parquet(source, batch_size=env.batch_size) for source in sources())
            return _stream(chain.from_iterable(readers), start, verify)

        return Prepared(run)

    def _write_s3(self, table: Any, storage: str, env: Env, files: dict[str, tuple[int, int]]) -> None:
        """Write rows `offset, length` of `table` to each key. arro3 needs a sink that can seek, which
        obstore's are not, so each file is encoded in memory and then uploaded."""
        import arro3.io
        import obstore

        store = self._store(storage, env, obstore.store)
        for key, (offset, length) in files.items():
            sink = io.BytesIO()
            part = table.slice(offset, length)
            arro3.io.write_parquet(part, sink, compression="snappy", max_row_group_size=env.row_group_size)
            obstore.put(store, key, sink.getvalue())

    def write_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        import arro3.io

        table = _write_source(env)
        kind = storage_kind(storage)
        if kind == "s3":
            key = f"{_out_key(self.name, 'write_file', storage)}/file.parquet"

            def run_s3() -> Outcome:
                self._write_s3(table, storage, env, {key: (0, table.num_rows)})
                return Outcome(table.num_rows, written=f"s3:{key}")

            return Prepared(run_s3)
        path = _out_dir(env, self.name, "write_file", storage) / "file.parquet"

        def run() -> Outcome:
            sink: Any
            if kind == "bytesio":
                sink = io.BytesIO()
            elif kind in ("file", "pyfile"):
                sink = _open_sink(path, env, storage)
            elif kind == "local":
                sink = str(path)
            else:
                raise Unsupported(storage)
            arro3.io.write_parquet(table, sink, compression="snappy", max_row_group_size=env.row_group_size)
            data = sink.getvalue() if verify and isinstance(sink, io.BytesIO) else None
            written = "bytes" if kind == "bytesio" else str(path)
            return Outcome(table.num_rows, written=written, written_bytes=data, calls=_close(sink))

        return Prepared(run, _local_reset(path))

    def write_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        """arro3 has no datasets, so each file is written on its own, one after another."""
        import arro3.io

        table, per_file = _write_source(env), _rows_per_file(env)
        parts = {f"part-{i}.parquet": (i * per_file, per_file) for i in range(env.dataset_files)}
        if storage_kind(storage) == "s3":
            key = f"{_out_key(self.name, 'write_dataset', storage)}/dataset"

            def run_s3() -> Outcome:
                self._write_s3(table, storage, env, {f"{key}/{name}": part for name, part in parts.items()})
                return Outcome(table.num_rows, written=f"s3:{key}")

            return Prepared(run_s3)
        directory = _out_dir(env, self.name, "write_dataset", storage) / "dataset"

        def run() -> Outcome:
            directory.mkdir()
            for name, (offset, length) in parts.items():
                part: Any = table.slice(offset, length)
                arro3.io.write_parquet(
                    part, directory / name, compression="snappy", max_row_group_size=env.row_group_size
                )
            return Outcome(table.num_rows, written=str(directory))

        return Prepared(run, _local_reset(directory))


class DuckDB(Library):
    """S3 and HTTP go through DuckDB's `httpfs` extension, which it downloads the first time."""

    name = "duckdb"

    def _connect(self, storage: str, env: Env) -> Any:
        import duckdb

        # Extensions not built by DuckDB itself, such as conda-forge's, are not signed.
        connection = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        # Every run stands for a first read, so none may find the file's contents in a cache.
        connection.execute("SET enable_external_file_cache = false")
        if storage_kind(storage) in ("http", "s3"):
            connection.install_extension("httpfs")
            connection.load_extension("httpfs")
        if storage_kind(storage) == "s3":
            connection.execute(
                f"CREATE SECRET (TYPE s3, KEY_ID '{env.s3_access_key}', SECRET '{env.s3_secret_key}', "
                f"REGION '{env.s3_region}', ENDPOINT '{env.s3[storage].removeprefix('http://')}', "
                "URL_STYLE 'path', USE_SSL false)"
            )
        return connection

    def _connection(self, storage: str, env: Env) -> Callable[[], Any]:
        """A function returning the connection for a run: a new one if it is a client of a server."""
        if storage_kind(storage) in ("http", "s3"):
            return lambda: self._connect(storage, env)
        connection = self._connect(storage, env)
        return lambda: connection

    def _source(self, storage: str, env: Env, relative: str) -> Callable[[], Any]:
        """A function opening the source anew for each run: a path, URL or file object."""
        kind = storage_kind(storage)
        path = _local(env, relative)
        if kind == "local":
            return lambda: path
        if kind in ("memory", "bytesio"):  # it does not take `bytes`
            data = Path(path).read_bytes()
            return lambda: io.BytesIO(data)
        if kind == "file":
            return lambda: open(path, "rb")
        if kind == "pipe":
            return lambda: _read_pipe(path)
        if kind == "pyfile":
            delay = _pyfile_delay(env, storage)
            return lambda: PyReader(path, delay)
        if kind == "http":
            return lambda: f"{env.http[storage]}/{relative}"
        return lambda: f"s3://{env.bucket}/{relative}"

    def _read(self, storage: str, env: Env, relative: str, query: Callable[[Any], Any]) -> Prepared:
        """Run what `query` makes of the relation of all rows and columns."""
        connect, open_source = self._connection(storage, env), self._source(storage, env, relative)

        def run() -> Outcome:
            source = open_source()
            table = query(connect().read_parquet(source)).to_arrow_table()
            return Outcome(table.num_rows, table, calls=_close(source))

        return Prepared(run)

    def read_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read(storage, env, env.file, lambda file: file)

    def read_columns(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read(storage, env, env.file, lambda file: file.project(", ".join(PROJECTED_COLUMNS)))

    def read_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read(storage, env, f"{env.dataset}/*.parquet", lambda files: files)

    def read_small_files(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read(storage, env, f"{env.small_files}/*.parquet", lambda files: files)

    def stream_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._stream(storage, env, env.file, verify)

    def stream_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._stream(storage, env, f"{env.dataset}/*.parquet", verify)

    def _stream(self, storage: str, env: Env, relative: str, verify: bool) -> Prepared:
        connect, open_source = self._connection(storage, env), self._source(storage, env, relative)

        def run() -> Outcome:
            start = time.perf_counter()
            source = open_source()
            file = connect().read_parquet(source)
            outcome = _stream(file.to_arrow_reader(env.batch_size), start, verify)
            outcome.calls = _close(source)
            return outcome

        return Prepared(run)

    def read_metadata(self, storage: str, env: Env, verify: bool) -> Prepared:
        """DuckDB counts the rows from the footer alone."""
        connect, open_source = self._connection(storage, env), self._source(storage, env, env.file)

        def run() -> Outcome:
            source = open_source()
            [(rows,)] = connect().read_parquet(source).count("*").fetchall()
            return Outcome(rows, calls=_close(source))

        return Prepared(run)

    def read_row_group(self, storage: str, env: Env, verify: bool) -> Prepared:
        """A row group is a range of row numbers, which DuckDB finds with the footer."""
        connect, open_source = self._connection(storage, env), self._source(storage, env, env.file)

        def run() -> Outcome:
            connection, source = connect(), open_source()
            first = (
                "SELECT sum(row_group_num_rows) - last(row_group_num_rows ORDER BY row_group_id) "
                f"FROM parquet_metadata('{source}') WHERE column_id = 0"
            )
            [(start,)] = connection.sql(first).fetchall()
            table = connection.read_parquet(source).filter(f"file_row_number >= {start}").to_arrow_table()
            return Outcome(table.num_rows, table)

        return Prepared(run)

    def _write_options(self, env: Env) -> str:
        return f"FORMAT parquet, COMPRESSION snappy, ROW_GROUP_SIZE {env.row_group_size}"

    def write_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        connect, table = self._connection(storage, env), _write_source(env)
        kind = storage_kind(storage)
        if kind == "bytesio":
            return self._write_memory(connect(), table, env, verify)
        path = _out_dir(env, self.name, "write_file", storage) / "file.parquet"
        key = f"{_out_key(self.name, 'write_file', storage)}/file.parquet"
        target, written = (f"s3://{env.bucket}/{key}", f"s3:{key}") if kind == "s3" else (str(path), str(path))

        def run() -> Outcome:
            connection = connect()
            connection.register("source", table)
            connection.execute(f"COPY source TO '{target}' ({self._write_options(env)})")
            return Outcome(table.num_rows, written=written)

        return Prepared(run, _local_reset(path))

    def _write_memory(self, connection: Any, table: Any, env: Env, verify: bool) -> Prepared:
        """DuckDB writes to paths only, but also to those of an fsspec file system: here the one in
        memory, whose files are `io.BytesIO`."""
        import fsspec

        memory = fsspec.filesystem("memory")
        connection.register_filesystem(memory)
        connection.register("source", table)

        def run() -> Outcome:
            connection.execute(f"COPY source TO 'memory://file.parquet' ({self._write_options(env)})")
            data = memory.cat("/file.parquet") if verify else None
            memory.rm("/file.parquet")
            return Outcome(table.num_rows, written="bytes", written_bytes=data)

        return Prepared(run)

    def write_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        connect, table = self._connection(storage, env), _write_source(env)
        directory = _out_dir(env, self.name, "write_dataset", storage) / "dataset"
        key = f"{_out_key(self.name, 'write_dataset', storage)}/dataset"
        remote = storage_kind(storage) == "s3"
        target, written = (f"s3://{env.bucket}/{key}", f"s3:{key}") if remote else (str(directory), str(directory))
        # DuckDB splits files by row groups, not rows.
        groups = -(-_rows_per_file(env) // env.row_group_size)
        options = (
            f"FORMAT parquet, COMPRESSION snappy, ROW_GROUP_SIZE {-(-_rows_per_file(env) // groups)}, "
            f"ROW_GROUPS_PER_FILE {groups}, OVERWRITE_OR_IGNORE"
        )

        def run() -> Outcome:
            connection = connect()
            connection.register("source", table)
            connection.execute(f"COPY source TO '{target}' ({options})")
            return Outcome(table.num_rows, written=written)

        return Prepared(run, _local_reset(directory))


class Disco(Library):
    name = "disco-parquet"

    def arguments(self, name: str, storage: str) -> dict[str, Any]:
        """Extra arguments for the class `name`."""
        return {}

    def _source(self, storage: str, env: Env, relative: str) -> Callable[[], tuple[Any, dict[str, str] | None]]:
        """A function opening the source anew for each run, with the `storage_options` it needs."""
        kind = storage_kind(storage)
        path = _local(env, relative)
        if kind == "local":
            return lambda: (path, None)
        if kind == "memory":
            data = Path(path).read_bytes()
            return lambda: (data, None)
        if kind == "bytesio":
            data = Path(path).read_bytes()
            return lambda: (io.BytesIO(data), None)
        if kind == "file":
            return lambda: (open(path, "rb"), None)
        if kind == "pipe":
            return lambda: (_open_pipe(path), None)
        if kind == "pyfile":
            delay = _pyfile_delay(env, storage)
            return lambda: (PyReader(path, delay), None)
        if kind == "http":
            url = f"{env.http[storage]}/{relative}"
            return lambda: (url, {"allow_http": "true"})
        if kind == "s3":
            url, options = f"s3://{env.bucket}/{relative}", env.s3_options(storage)
            return lambda: (url, options)
        raise Unsupported(storage)

    def _file(self, storage: str, env: Env) -> Callable[[], tuple[Any, Any]]:
        from disco.parquet import ParquetFile

        open_source = self._source(storage, env, env.file)

        def open_file() -> tuple[Any, Any]:
            source, options = open_source()
            return ParquetFile(source, storage_options=options, **self.arguments("ParquetFile", storage)), source

        return open_file

    def read_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_file = self._file(storage, env)

        def run() -> Outcome:
            file, source = open_file()
            table = file.read()
            return Outcome(table.num_rows, table, calls=_close(source))

        return Prepared(run)

    def stream_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_file = self._file(storage, env)

        def run() -> Outcome:
            start = time.perf_counter()
            file, source = open_file()
            outcome = _stream(file.read_row_batches(batch_size=env.batch_size), start, verify)
            outcome.calls = _close(source)
            return outcome

        return Prepared(run)

    def read_metadata(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_file = self._file(storage, env)

        def run() -> Outcome:
            file, source = open_file()
            rows = file.metadata().num_rows
            return Outcome(rows, calls=_close(source))

        return Prepared(run)

    def read_columns(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_file = self._file(storage, env)

        def run() -> Outcome:
            file, source = open_file()
            table = file.read(column_names=PROJECTED_COLUMNS)
            return Outcome(table.num_rows, table, calls=_close(source))

        return Prepared(run)

    def read_row_group(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_file = self._file(storage, env)

        def run() -> Outcome:
            file, source = open_file()
            table = file.read_row_group(file.metadata().num_row_groups - 1)
            return Outcome(table.num_rows, table, calls=_close(source))

        return Prepared(run)

    def _dataset(self, storage: str, env: Env, relative: str) -> Callable[[], Any]:
        from disco.parquet import ParquetDataset

        if storage_kind(storage) == "local":
            source, options = _local(env, relative), None
        else:
            source, options = f"s3://{env.bucket}/{relative}/", env.s3_options(storage)
        return lambda: ParquetDataset(source, storage_options=options, **self.arguments("ParquetDataset", storage))

    def _read_directory(self, storage: str, env: Env, relative: str) -> Prepared:
        open_dataset = self._dataset(storage, env, relative)

        def run() -> Outcome:
            table = open_dataset().read()
            return Outcome(table.num_rows, table)

        return Prepared(run)

    def stream_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        open_dataset = self._dataset(storage, env, env.dataset)

        def run() -> Outcome:
            start = time.perf_counter()
            return _stream(open_dataset().read_row_batches(batch_size=env.batch_size), start, verify)

        return Prepared(run)

    def read_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read_directory(storage, env, env.dataset)

    def read_small_files(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read_directory(storage, env, env.small_files)

    def write_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        from disco.parquet import ParquetFileWriter

        table = _write_source(env)
        kind = storage_kind(storage)
        options: dict[str, Any] = {"compression": "snappy", "target_rows_per_row_group": env.row_group_size}

        def write(sink: Any, storage_options: dict[str, str] | None = None) -> None:
            with ParquetFileWriter(
                sink,
                table.schema,
                storage_options=storage_options,
                **options,
                **self.arguments("ParquetFileWriter", storage),
            ) as writer:
                writer.write_table(table)

        if kind == "bytesio":

            def run_bytesio() -> Outcome:
                sink = io.BytesIO()
                write(sink)
                return Outcome(table.num_rows, written="bytes", written_bytes=sink.getvalue() if verify else None)

            return Prepared(run_bytesio)
        if kind == "s3":
            key = f"{_out_key(self.name, 'write_file', storage)}/file.parquet"
            url, storage_options = f"s3://{env.bucket}/{key}", env.s3_options(storage)

            def run_s3() -> Outcome:
                write(url, storage_options)
                return Outcome(table.num_rows, written=f"s3:{key}")

            return Prepared(run_s3)
        path = _out_dir(env, self.name, "write_file", storage) / "file.parquet"
        if kind == "local":

            def run_local() -> Outcome:
                write(path)
                return Outcome(table.num_rows, written=str(path))

            return Prepared(run_local, _local_reset(path))
        if kind in ("file", "pyfile"):

            def run_pyfile() -> Outcome:
                sink = _open_sink(path, env, storage)
                write(sink)
                return Outcome(table.num_rows, written=str(path), calls=_close(sink))

            return Prepared(run_pyfile, _local_reset(path))
        raise Unsupported(storage)

    def write_dataset(self, storage: str, env: Env, verify: bool) -> Prepared:
        from disco.parquet import ParquetDatasetWriter

        table = _write_source(env)
        if storage_kind(storage) == "local":
            directory = _out_dir(env, self.name, "write_dataset", storage) / "dataset"
            target, options, written, reset = str(directory), None, str(directory), _local_reset(directory)
        else:
            key = f"{_out_key(self.name, 'write_dataset', storage)}/dataset"
            target, options, written = f"s3://{env.bucket}/{key}", env.s3_options(storage), f"s3:{key}"
            reset = None

        def run() -> Outcome:
            with ParquetDatasetWriter(
                target,
                table.schema,
                storage_options=options,
                compression="snappy",
                target_rows_per_row_group=min(env.row_group_size, _rows_per_file(env)),
                target_rows_per_file=_rows_per_file(env),
                **self.arguments("ParquetDatasetWriter", storage),
            ) as writer:
                writer.write_table(table)
            return Outcome(table.num_rows, written=written)

        return Prepared(run, reset)


class DiscoLowMemory(Disco):
    """disco-parquet with the arguments that save most of its memory, and cost less than an order of
    magnitude of its speed. Turning everything down saves little more, and takes up to 40 times as
    long for what is far away: small files one by one, or small row groups with nothing read ahead."""

    name = "disco-parquet-lowmem"

    def arguments(self, name: str, storage: str) -> dict[str, Any]:
        if name == "ParquetFileWriter":
            return {"max_concurrent_io_ops": 1}
        if name == "ParquetDatasetWriter":
            return {"max_concurrent_io_ops": 1, "max_concurrent_files": 1}
        if storage_kind(storage) in ("http", "s3"):
            dataset = {"max_concurrent_io_ops": 32, "prefetch_files": 0} if name == "ParquetDataset" else {}
            return {"read_ahead_bytes": 8 * 1024 * 1024} | dataset
        if name == "ParquetDataset":
            return {"prefetch_files": 0, "read_ahead_batches": 0}
        return {"max_concurrent_io_ops": 1, "read_ahead_batches": 0, "read_ahead_bytes": 0}


LIBRARIES: dict[str, Library] = {
    library.name: library
    for library in (
        PyArrow(),
        PyArrowLowMemory(),
        Arro3(),
        DuckDB(),
        Disco(),
        DiscoLowMemory(),
    )
}


@dataclass(frozen=True)
class Case:
    operation: str
    storage: str
    library: str

    @property
    def id(self) -> str:
        return f"{self.operation}/{self.storage}/{self.library}"

    @classmethod
    def parse(cls, case_id: str) -> "Case":
        operation, storage, library = case_id.split("/")
        return cls(operation, storage, library)

    def prepare(self, env: Env, verify: bool = False) -> Prepared:
        return LIBRARIES[self.library].prepare(self.operation, self.storage, env, verify)


_FILE_OBJECTS = {"memory", "bytesio", "file", "pyfile"}


def supported(library: str, operation: str, kind: str) -> bool:
    """Whether the library can do the operation with a few obvious lines."""
    if library == "arro3":
        return operation != "read_row_group"
    if library == "duckdb":
        # It names file objects itself, and only queries on names tell where row groups start. It
        # writes to paths only.
        return not (
            (operation == "read_row_group" and kind in _FILE_OBJECTS)
            or (operation == "write_file" and kind in ("file", "pyfile"))
        )
    return True


def all_cases(storages: Iterable[str]) -> list[Case]:
    storages = list(storages)
    return [
        Case(operation.name, storage, library)
        for operation in OPERATIONS
        for storage in storages
        if storage_kind(storage) in operation.storage_kinds
        for library in LIBRARIES
        if supported(library, operation.name, storage_kind(storage))
    ]
