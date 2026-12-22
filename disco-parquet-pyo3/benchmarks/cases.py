"""The benchmark cases: an operation, on a storage, done by a library.

Every library does each operation the way its documentation suggests, with the same settings where
the libraries have them: snappy compression, the same row group size and batch size. An operation a
library has no API for is left out rather than emulated.
"""

import asyncio
import io
import shutil
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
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


OPERATIONS = [
    Operation("read_file", "Read a whole file into a table", ("local", "memory", "bytesio", "pyfile", "http", "s3")),
    Operation(
        "stream_file",
        "Iterate over the record batches of a file; also measures the time to the first batch",
        ("local", "memory", "bytesio", "pyfile", "http", "s3"),
    ),
    Operation("read_metadata", "Open a file and read its footer", ("local", "pyfile", "http", "s3")),
    Operation(
        "read_columns", f"Read {len(PROJECTED_COLUMNS)} of the 8 columns of a file", ("local", "pyfile", "http", "s3")
    ),
    Operation("read_row_group", "Read the last row group of a file", ("local", "pyfile", "http", "s3")),
    Operation("read_dataset", "Read a dataset of several large files into one table", ("local", "s3")),
    Operation("read_small_files", "Read a dataset of many small files into one table", ("local", "s3")),
    Operation("write_file", "Write a table to one file", ("local", "bytesio", "pyfile", "s3"), writes=True),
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
        if kind == "pyfile":
            delay = _pyfile_delay(env, storage)

            def run_pyfile() -> Outcome:
                sink = PyWriter(path, delay)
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


class PyArrowConfigured(PyArrow):
    """pyarrow with another memory pool and CPU thread count, set before the case is prepared."""

    pool = "mimalloc"
    cpu_threads: int | None = None

    def prepare(self, operation: str, storage: str, env: Env, verify: bool) -> Prepared:
        pyarrow.set_memory_pool(getattr(pyarrow, f"{self.pool}_memory_pool")())
        if self.cpu_threads is not None:
            pyarrow.set_cpu_count(self.cpu_threads)
        return super().prepare(operation, storage, env, verify)


class PyArrowSystem(PyArrowConfigured):
    name = "pyarrow-system"
    pool = "system"


class PyArrowJemalloc(PyArrowConfigured):
    name = "pyarrow-jemalloc"
    pool = "jemalloc"


class PyArrowLowMemory(PyArrowConfigured):
    """The system allocator and one CPU thread: pyarrow's least memory."""

    name = "pyarrow-lowmem"
    pool = "system"
    cpu_threads = 1


class Arro3(Library):
    name = "arro3"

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

    def stream_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        import arro3.io

        if storage_kind(storage) in ("http", "s3"):
            import obstore

            # arro3 has no remote streaming of its own; obstore (by arro3's author) opens a
            # file-like on a store, which arro3 reads like any other. Its stores are separate
            # classes from arro3's, so the client is built from the same settings.
            def open_source() -> Any:
                store = self._store(storage, env, obstore.store)
                return obstore.open_reader(store, env.file)
        else:
            open_source = self._source(storage, env, env.file)

        def run() -> Outcome:
            start = time.perf_counter()
            source = open_source()
            outcome = _stream(arro3.io.read_parquet(source, batch_size=env.batch_size), start, verify)
            outcome.calls = _close(source)
            return outcome

        return Prepared(run)

    def write_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        import arro3.io

        table = _write_source(env)
        kind = storage_kind(storage)
        path = _out_dir(env, self.name, "write_file", storage) / "file.parquet"

        def run() -> Outcome:
            sink: Any
            if kind == "bytesio":
                sink = io.BytesIO()
            elif kind == "pyfile":
                sink = PyWriter(path, _pyfile_delay(env, storage))
            elif kind == "local":
                sink = str(path)
            else:
                raise Unsupported(storage)
            arro3.io.write_parquet(table, sink, compression="snappy", max_row_group_size=env.row_group_size)
            data = sink.getvalue() if verify and isinstance(sink, io.BytesIO) else None
            written = "bytes" if kind == "bytesio" else str(path)
            return Outcome(table.num_rows, written=written, written_bytes=data, calls=_close(sink))

        return Prepared(run, _local_reset(path))


class DuckDB(Library):
    """Local files only: S3 needs an extension that DuckDB downloads at run time."""

    name = "duckdb"

    def _connect(self) -> Any:
        import duckdb

        connection = duckdb.connect()
        # Every run stands for a first read, so none may find the file's contents in a cache.
        connection.execute("SET enable_external_file_cache = false")
        return connection

    def _read(self, env: Env, columns: str) -> Prepared:
        connection = self._connect()
        query = f"SELECT {columns} FROM read_parquet('{_local(env, env.file)}')"

        def run() -> Outcome:
            table = connection.sql(query).to_arrow_table()
            return Outcome(table.num_rows, table)

        return Prepared(run)

    def read_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read(env, "*")

    def read_columns(self, storage: str, env: Env, verify: bool) -> Prepared:
        return self._read(env, ", ".join(PROJECTED_COLUMNS))

    def stream_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        connection = self._connect()
        query = f"SELECT * FROM read_parquet('{_local(env, env.file)}')"

        def run() -> Outcome:
            start = time.perf_counter()
            return _stream(connection.sql(query).to_arrow_reader(env.batch_size), start, verify)

        return Prepared(run)

    def write_file(self, storage: str, env: Env, verify: bool) -> Prepared:
        connection, table = self._connect(), _write_source(env)
        path = _out_dir(env, self.name, "write_file", storage) / "file.parquet"
        connection.register("source", table)

        def run() -> Outcome:
            connection.execute(
                f"COPY source TO '{path}' (FORMAT parquet, COMPRESSION snappy, ROW_GROUP_SIZE {env.row_group_size})"
            )
            return Outcome(table.num_rows, written=str(path))

        return Prepared(run, _local_reset(path))


class Disco(Library):
    name = "disco-parquet"
    # Extra constructor arguments, by class name.
    options: dict[str, dict[str, Any]] = {}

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
            return ParquetFile(source, storage_options=options, **self.options.get("ParquetFile", {})), source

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

    def _read_directory(self, storage: str, env: Env, relative: str) -> Prepared:
        from disco.parquet import ParquetDataset

        if storage_kind(storage) == "local":
            source, options = _local(env, relative), None
        else:
            source, options = f"s3://{env.bucket}/{relative}/", env.s3_options(storage)

        def run() -> Outcome:
            table = ParquetDataset(source, storage_options=options, **self.options.get("ParquetDataset", {})).read()
            return Outcome(table.num_rows, table)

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
                **self.options.get("ParquetFileWriter", {}),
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
        if kind == "pyfile":
            delay = _pyfile_delay(env, storage)

            def run_pyfile() -> Outcome:
                sink = PyWriter(path, delay)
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
                **self.options.get("ParquetDatasetWriter", {}),
            ) as writer:
                writer.write_table(table)
            return Outcome(table.num_rows, written=written)

        return Prepared(run, reset)


class DiscoLowMemory(Disco):
    """disco-parquet with every argument that trades speed for memory at its lowest."""

    name = "disco-parquet-lowmem"
    options = {
        "ParquetFile": {"max_concurrent_io_ops": 1, "read_ahead_batches": 0, "read_ahead_bytes": 0},
        "ParquetDataset": {
            "max_concurrent_io_ops": 1,
            "prefetch_files": 0,
            "read_ahead_batches": 0,
            "read_ahead_bytes": 0,
        },
        "ParquetFileWriter": {"max_concurrent_io_ops": 1},
        "ParquetDatasetWriter": {"max_concurrent_files": 1, "max_concurrent_io_ops": 1},
    }


LIBRARIES: dict[str, Library] = {
    library.name: library
    for library in (
        PyArrow(),
        PyArrowSystem(),
        PyArrowJemalloc(),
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


_DUCKDB_OPERATIONS = {"read_file", "stream_file", "read_columns", "write_file"}
_ARRO3_SOURCES = {
    "read_file": {"local", "memory", "bytesio", "pyfile", "http", "s3"},
    # Remote: through obstore's file-like, a third-party adapter like fsspec is for pyarrow.
    "stream_file": {"local", "memory", "bytesio", "pyfile", "http", "s3"},
    "write_file": {"local", "bytesio", "pyfile"},
}


def all_cases(storages: Iterable[str]) -> list[Case]:
    storages = list(storages)
    return [
        Case(operation.name, storage, library)
        for operation in OPERATIONS
        for storage in storages
        if storage_kind(storage) in operation.storage_kinds
        for library in LIBRARIES
        if library != "arro3" or storage_kind(storage) in _ARRO3_SOURCES.get(operation.name, set())
        if library != "duckdb" or (storage == "local" and operation.name in _DUCKDB_OPERATIONS)
    ]
