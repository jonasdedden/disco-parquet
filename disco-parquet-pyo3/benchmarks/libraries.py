"""How each library does every operation: with a few plain calls, as its documentation suggests, and the
same settings where the libraries have them: snappy compression, the row group size and the batch size.

`benchmarks.cases` opens the sources and sinks, times the calls and closes what it opened. The methods
are named after the operations. Reads take what `Library.source` opens and return a table, batches, or
the number of rows; writes take a table and what `Library.sink` opens. All of that is timed, and only
`__init__` is not.
"""

# Every library is imported here, for every case: an import where it is used would count as the memory
# of that case.
import asyncio
import io
import subprocess
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import arro3.core
import arro3.io
import duckdb
import fsspec
import obstore
import pyarrow
import pyarrow.dataset
import pyarrow.fs
import pyarrow.parquet
from arro3.io import store as arro3_store  # type: ignore[attr-defined]  # not re-exported in its stub
from fsspec.implementations.http import HTTPFileSystem

from benchmarks.data import PROJECTED_COLUMNS
from benchmarks.env import Env, storage_kind
from benchmarks.pyfiles import PyReader, PyWriter
from disco.parquet import ParquetDataset, ParquetDatasetWriter, ParquetFile, ParquetFileWriter


class Library:
    name: str
    partial: dict[str, str] = {}
    """The operations the library only does in part, and what is missing."""
    reads_pipes = False
    """Others have to seek, and are given the contents of a pipe in a `BytesIO`."""

    def __init__(self, env: Env, storage: str) -> None:
        self.env, self.storage, self.kind = env, storage, storage_kind(storage)
        self.rows_per_file = -(-env.num_rows // env.dataset_files)

    def memory(self, data: bytes) -> Any:
        """What the library reads bytes in memory from."""
        return data

    def remote(self, path: str) -> Any:
        """What the library reads or writes `path` on the server with: its URL."""
        base = self.env.http[self.storage] if self.kind == "http" else f"s3://{self.env.bucket}"
        return f"{base}/{path}"

    def source(self, path: str) -> Callable[[], Any]:
        """A function that opens the fixture at `path` anew for every run."""
        local = str(Path(self.env.data_dir) / path)
        if self.kind == "local":
            return lambda: local
        if self.kind in ("memory", "bytesio"):
            data = Path(local).read_bytes()
            wrap = self.memory if self.kind == "memory" else io.BytesIO
            return lambda: wrap(data)
        if self.kind == "file":
            return lambda: open(local, "rb")
        if self.kind == "pipe":
            return lambda: self._pipe(local)
        if self.kind == "pyfile":
            delay = self.env.pyfile_delays_ms[self.storage] / 1000
            return lambda: PyReader(local, delay)
        return lambda: self.remote(path)

    def _pipe(self, path: str) -> Any:
        pipe: Any = subprocess.Popen(["cat", path], stdout=subprocess.PIPE).stdout
        if self.reads_pipes:
            return pipe
        with pipe:
            return io.BytesIO(pipe.read())

    def sink(self, path: str) -> Callable[[], Any]:
        """A function that opens the output at `path` anew for every run."""
        local = Path(self.env.work_dir) / path
        local.parent.mkdir(parents=True, exist_ok=True)
        if self.kind == "local":
            return lambda: str(local)
        if self.kind == "bytesio":
            return io.BytesIO
        if self.kind == "file":
            return lambda: open(local, "wb")
        if self.kind == "pyfile":
            delay = self.env.pyfile_delays_ms[self.storage] / 1000
            return lambda: PyWriter(local, delay)
        return lambda: self.remote(path)


class PyArrow(Library):
    name = "pyarrow"

    def memory(self, data: bytes) -> Any:
        return pyarrow.BufferReader(data)

    def remote(self, path: str) -> Any:
        if self.kind == "s3":
            return f"{self.env.bucket}/{path}"
        # pyarrow has no HTTP filesystem of its own; fsspec's is what its documentation points to.
        return HTTPFileSystem(skip_instance_cache=True).open(super().remote(path), "rb")

    def filesystem(self) -> pyarrow.fs.S3FileSystem | None:
        if self.kind != "s3":
            return None
        return pyarrow.fs.S3FileSystem(
            access_key=self.env.s3_access_key,
            secret_key=self.env.s3_secret_key,
            region=self.env.s3_region,
            scheme="http",
            endpoint_override=self.env.s3[self.storage].removeprefix("http://"),
        )

    def open(self, source: Any) -> pyarrow.parquet.ParquetFile:
        return pyarrow.parquet.ParquetFile(source, filesystem=self.filesystem())

    def read_file(self, source: Any) -> Any:
        return pyarrow.parquet.read_table(source, filesystem=self.filesystem())

    read_dataset = read_small_files = read_file

    def read_columns(self, source: Any) -> Any:
        return pyarrow.parquet.read_table(source, columns=PROJECTED_COLUMNS, filesystem=self.filesystem())

    def read_metadata(self, source: Any) -> Any:
        with self.open(source) as file:
            return file.metadata.num_rows

    def read_row_group(self, source: Any) -> Any:
        with self.open(source) as file:
            return file.read_row_group(file.num_row_groups - 1)

    def stream_file(self, source: Any) -> Iterator[Any]:
        with self.open(source) as file:
            yield from file.iter_batches(batch_size=self.env.batch_size)

    def stream_dataset(self, source: Any) -> Iterator[Any]:
        dataset = pyarrow.dataset.dataset(source, filesystem=self.filesystem(), format="parquet")
        yield from dataset.to_batches(batch_size=self.env.batch_size)

    def write_file(self, table: Any, sink: Any) -> None:
        pyarrow.parquet.write_table(
            table, sink, filesystem=self.filesystem(), compression="snappy", row_group_size=self.env.row_group_size
        )

    def write_dataset(self, table: Any, sink: Any) -> None:
        pyarrow.dataset.write_dataset(
            table,
            sink,
            format="parquet",
            filesystem=self.filesystem(),
            file_options=pyarrow.dataset.ParquetFileFormat().make_write_options(compression="snappy"),
            max_rows_per_file=self.rows_per_file,
            max_rows_per_group=min(self.env.row_group_size, self.rows_per_file),
            basename_template="part-{i}.parquet",
            existing_data_behavior="overwrite_or_ignore",
        )


class PyArrowLowMemory(PyArrow):
    """The system allocator and one CPU thread: pyarrow's least memory."""

    name = "pyarrow-lowmem"

    def __init__(self, env: Env, storage: str) -> None:
        super().__init__(env, storage)
        pyarrow.set_memory_pool(pyarrow.system_memory_pool())
        pyarrow.set_cpu_count(1)


class Arro3(Library):
    """arro3 reads remote files only whole. For the rest, obstore (by arro3's author) opens a file object on
    a store, which arro3 reads like any other. Its stores are other classes than arro3's."""

    name = "arro3"
    partial = {
        "read_metadata": "only tells the schema",
        "read_columns": "reads all columns, and the others are dropped",
        "read_dataset": "has no datasets: the benchmark reads the files at once and joins them",
        "read_small_files": "has no datasets: the benchmark reads the files at once and joins them",
        "stream_dataset": "has no datasets: the benchmark streams the files one after another",
        "write_dataset": "has no datasets: the benchmark splits the table and writes the files one after another",
    }

    def remote(self, path: str) -> Any:
        return path

    def store(self, stores: Any) -> Any:
        """A store of the server, from the module `stores`."""
        client = {"allow_http": "true"}
        if self.kind == "http":
            return stores.HTTPStore.from_url(self.env.http[self.storage], client_options=client)
        config = self.env.s3_options(self.storage)
        del config["aws_allow_http"]
        return stores.S3Store.from_url(f"s3://{self.env.bucket}", config=config, client_options=client)

    def open(self, source: Any) -> Any:
        return obstore.open_reader(self.store(obstore.store), source) if self.kind in ("http", "s3") else source

    def batches(self, source: Any) -> Any:
        return arro3.io.read_parquet(source, batch_size=self.env.batch_size)

    def read_file(self, source: Any) -> Any:
        if self.kind not in ("http", "s3"):
            return self.batches(source).read_all()

        async def read() -> Any:
            return await arro3.io.read_parquet_async(source, store=self.store(arro3_store))

        return asyncio.run(read())

    def read_columns(self, source: Any) -> Any:
        if self.kind in ("http", "s3"):
            return self.read_file(source).select(PROJECTED_COLUMNS)
        return arro3.core.Table.from_batches([batch.select(PROJECTED_COLUMNS) for batch in self.batches(source)])

    def read_metadata(self, source: Any) -> Any:
        return arro3.io.read_parquet(self.open(source)).schema

    def stream_file(self, source: Any) -> Iterator[Any]:
        yield from self.batches(self.open(source))

    def read_dataset(self, source: Any) -> Any:
        async def read() -> list[Any]:
            files = await obstore.list(self.store(obstore.store), f"{source}/").collect_async()
            store = self.store(arro3_store)
            return await asyncio.gather(*(arro3.io.read_parquet_async(file["path"], store=store) for file in files))

        def join(tables: Iterable[Any]) -> Any:
            return arro3.core.Table.from_batches([batch for table in tables for batch in table.to_batches()])

        if self.kind == "s3":
            return join(asyncio.run(read()))
        with ThreadPoolExecutor() as pool:
            return join(pool.map(self.read_file, sorted(Path(source).glob("*.parquet"))))

    read_small_files = read_dataset

    def stream_dataset(self, source: Any) -> Iterator[Any]:
        if self.kind == "local":
            for path in sorted(Path(source).glob("*.parquet")):
                yield from self.batches(path)
            return
        store = self.store(obstore.store)
        for file in obstore.list(store, f"{source}/").collect():
            yield from self.batches(obstore.open_reader(store, file["path"]))

    def write(self, table: Any, sink: Any, store: Any = None) -> None:
        """arro3 needs a sink that can seek, which obstore's are not, so what goes to a store is encoded in
        memory and then uploaded."""
        target = sink if store is None else io.BytesIO()
        arro3.io.write_parquet(table, target, compression="snappy", max_row_group_size=self.env.row_group_size)
        if store is not None:
            obstore.put(store, sink, target.getvalue())

    def write_file(self, table: Any, sink: Any) -> None:
        self.write(table, sink, self.store(obstore.store) if self.kind == "s3" else None)

    def write_dataset(self, table: Any, sink: Any) -> None:
        store = self.store(obstore.store) if self.kind == "s3" else None
        if store is None:
            Path(sink).mkdir()
        for index in range(self.env.dataset_files):
            part = table.slice(index * self.rows_per_file, self.rows_per_file)
            self.write(part, f"{sink}/part-{index}.parquet", store)


class DuckDB(Library):
    """S3 and HTTP go through DuckDB's `httpfs` extension, which it downloads the first time."""

    name = "duckdb"

    def __init__(self, env: Env, storage: str) -> None:
        super().__init__(env, storage)
        # A client of a server is made anew for every run instead, as for the other libraries.
        self.connection = None if self.kind in ("http", "s3") else self.connect()

    def memory(self, data: bytes) -> Any:
        return io.BytesIO(data)  # it does not take `bytes`

    def connect(self) -> duckdb.DuckDBPyConnection:
        # Extensions not built by DuckDB itself, such as conda-forge's, are not signed.
        connection = duckdb.connect(config={"allow_unsigned_extensions": "true"})
        # Every run stands for a first read, so none may find the file's contents in a cache.
        connection.execute("SET enable_external_file_cache = false")
        if self.kind in ("http", "s3"):
            connection.install_extension("httpfs")
            connection.load_extension("httpfs")
        if self.kind == "s3":
            connection.execute(
                f"CREATE SECRET (TYPE s3, KEY_ID '{self.env.s3_access_key}', SECRET '{self.env.s3_secret_key}', "
                f"REGION '{self.env.s3_region}', ENDPOINT '{self.env.s3[self.storage].removeprefix('http://')}', "
                "URL_STYLE 'path', USE_SSL false)"
            )
        return connection

    def open(self, source: Any) -> duckdb.DuckDBPyRelation:
        return (self.connection or self.connect()).read_parquet(source)

    def stream(self, source: Any) -> Iterator[Any]:
        relation = self.open(source)
        yield from relation.to_arrow_reader(self.env.batch_size)

    def read_file(self, source: Any) -> Any:
        return self.open(source).to_arrow_table()

    def read_columns(self, source: Any) -> Any:
        return self.open(source).project(", ".join(PROJECTED_COLUMNS)).to_arrow_table()

    def read_dataset(self, source: Any) -> Any:
        return self.read_file(f"{source}/*.parquet")

    read_small_files = read_dataset

    def read_metadata(self, source: Any) -> Any:
        """The rows are counted with the footer alone."""
        [(rows,)] = self.open(source).count("*").fetchall()
        return rows

    def read_row_group(self, source: Any) -> Any:
        """A row group is a range of row numbers, which DuckDB finds with the footer."""
        connection = self.connection or self.connect()
        first = (
            "SELECT sum(row_group_num_rows) - last(row_group_num_rows ORDER BY row_group_id) "
            f"FROM parquet_metadata('{source}') WHERE column_id = 0"
        )
        [(start,)] = connection.sql(first).fetchall()
        return connection.read_parquet(source).filter(f"file_row_number >= {start}").to_arrow_table()

    def stream_file(self, source: Any) -> Iterator[Any]:
        return self.stream(source)

    def stream_dataset(self, source: Any) -> Iterator[Any]:
        return self.stream(f"{source}/*.parquet")

    def write(self, table: Any, target: str, options: str) -> None:
        connection = self.connection or self.connect()
        connection.register("source", table)
        if target.startswith("memory:") and not connection.filesystem_is_registered("memory"):
            connection.register_filesystem(fsspec.filesystem("memory"))
        connection.execute(f"COPY source TO '{target}' (FORMAT parquet, COMPRESSION snappy, {options})")

    def write_file(self, table: Any, sink: Any) -> Any:
        options = f"ROW_GROUP_SIZE {self.env.row_group_size}"
        if self.kind != "bytesio":
            return self.write(table, sink, options)
        # DuckDB writes to paths only, but also to those of an fsspec file system: here the one in memory,
        # whose files are `io.BytesIO`.
        self.write(table, "memory://file.parquet", options)
        return fsspec.filesystem("memory").store.pop("/file.parquet")

    def write_dataset(self, table: Any, sink: Any) -> None:
        # DuckDB splits files by row groups, not rows.
        groups = -(-self.rows_per_file // self.env.row_group_size)
        size = -(-self.rows_per_file // groups)
        self.write(table, sink, f"ROW_GROUP_SIZE {size}, ROW_GROUPS_PER_FILE {groups}, OVERWRITE_OR_IGNORE")


class Disco(Library):
    name = "disco-parquet"
    reads_pipes = True

    def arguments(self, name: str) -> dict[str, Any]:
        """The arguments of the class `name` besides the source or sink."""
        if self.kind == "s3":
            return {"storage_options": self.env.s3_options(self.storage)}
        return {"storage_options": {"allow_http": "true"} if self.kind == "http" else None}

    def open(self, source: Any) -> ParquetFile:
        return ParquetFile(source, **self.arguments("ParquetFile"))

    def dataset(self, source: str) -> ParquetDataset:
        return ParquetDataset(f"{source}/" if self.kind == "s3" else source, **self.arguments("ParquetDataset"))

    def read_file(self, source: Any) -> Any:
        return self.open(source).read()

    def read_columns(self, source: Any) -> Any:
        return self.open(source).read(column_names=PROJECTED_COLUMNS)

    def read_metadata(self, source: Any) -> Any:
        return self.open(source).metadata().num_rows

    def read_row_group(self, source: Any) -> Any:
        file = self.open(source)
        return file.read_row_group(file.metadata().num_row_groups - 1)

    def read_dataset(self, source: Any) -> Any:
        return self.dataset(source).read()

    read_small_files = read_dataset

    def stream_file(self, source: Any) -> Iterable[Any]:
        return self.open(source).read_row_batches(batch_size=self.env.batch_size)

    def stream_dataset(self, source: Any) -> Iterable[Any]:
        return self.dataset(source).read_row_batches(batch_size=self.env.batch_size)

    def write_file(self, table: Any, sink: Any) -> None:
        with ParquetFileWriter(
            sink,
            table.schema,
            compression="snappy",
            target_rows_per_row_group=self.env.row_group_size,
            **self.arguments("ParquetFileWriter"),
        ) as writer:
            writer.write_table(table)

    def write_dataset(self, table: Any, sink: Any) -> None:
        with ParquetDatasetWriter(
            sink,
            table.schema,
            compression="snappy",
            target_rows_per_row_group=min(self.env.row_group_size, self.rows_per_file),
            target_rows_per_file=self.rows_per_file,
            **self.arguments("ParquetDatasetWriter"),
        ) as writer:
            writer.write_table(table)


class DiscoLowMemory(Disco):
    """disco-parquet with the arguments that save most of its memory, and cost less than an order of
    magnitude of its speed. Turning everything down saves little more, and takes up to 40 times as
    long for what is far away: small files one by one, or small row groups with nothing read ahead."""

    name = "disco-parquet-lowmem"

    def arguments(self, name: str) -> dict[str, Any]:
        far = {"read_ahead_bytes": 8 * 1024 * 1024}
        near = {"read_ahead_batches": 0}
        remote = self.kind in ("http", "s3")
        return (
            super().arguments(name)
            | {
                "ParquetFile": far if remote else near | {"max_concurrent_io_ops": 1, "read_ahead_bytes": 0},
                "ParquetDataset": {"prefetch_files": 0} | (far | {"max_concurrent_io_ops": 32} if remote else near),
                "ParquetFileWriter": {"max_concurrent_io_ops": 1},
                "ParquetDatasetWriter": {"max_concurrent_io_ops": 1, "max_concurrent_files": 1},
            }[name]
        )


LIBRARIES: dict[str, type[Library]] = {
    library.name: library for library in (PyArrow, PyArrowLowMemory, Arro3, DuckDB, Disco, DiscoLowMemory)
}
