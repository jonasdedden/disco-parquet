"""The benchmark cases: an operation, on a storage, done by a library.

What takes a library more than a few plain calls is left out (see `supported`). Where those calls do
only part of the operation, or our code does part of the work, `Library.partial` says so, and so does
the report.
"""

import shutil
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow.ipc

from benchmarks.data import PROJECTED_COLUMNS
from benchmarks.env import Env, storage_kind
from benchmarks.libraries import LIBRARIES, Library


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


def _close(file: Any) -> int | None:
    """Close `file` if it is a file object; returns its call count if it is one of ours."""
    if hasattr(file, "close"):
        file.close()
    return getattr(file, "calls", None)


def _stream(batches: Iterable[Any], start: float, verify: bool) -> Outcome:
    rows, first, kept = 0, None, []
    for batch in batches:
        if first is None:
            first = time.perf_counter() - start
        rows += batch.num_rows
        if verify:
            kept.append(batch)
    return Outcome(rows, kept if verify else None, first_batch_s=first)


def _prepare_read(library: Library, operation: str, verify: bool) -> Prepared:
    env = library.env
    fixture = {"read_dataset": env.dataset, "stream_dataset": env.dataset, "read_small_files": env.small_files}
    open_source, read = library.source(fixture.get(operation, env.file)), getattr(library, operation)

    def run() -> Outcome:
        start = time.perf_counter()
        source = open_source()
        result = read(source)
        if operation.startswith("stream_"):
            outcome = _stream(result, start, verify)
        elif isinstance(result, int):
            outcome = Outcome(result)
        else:
            outcome = Outcome(getattr(result, "num_rows", 0), result)  # a table, or only a schema
        outcome.calls = _close(source)
        return outcome

    return Prepared(run)


def _table_to_write(env: Env) -> Any:
    # Don't prime PyArrow's allocator with a full Parquet decode before measuring a writer.
    # Fault in the mapped pages before measuring RSS so the input isn't charged to the write.
    with pyarrow.memory_map(str(Path(env.work_dir) / "input.arrow")) as source:
        sum(memoryview(source.read_buffer())[::4096])
        source.seek(0)
        return pyarrow.ipc.open_file(source).read_all()


def _prepare_write(library: Library, operation: str, verify: bool) -> Prepared:
    path = f"out/{library.name}/{operation}/{library.storage}/output"
    local = Path(library.env.work_dir) / path
    written = {"s3": f"s3:{path}", "bytesio": "bytes"}.get(library.kind, str(local))
    table, open_sink, write = _table_to_write(library.env), library.sink(path), getattr(library, operation)

    def run() -> Outcome:
        sink = open_sink()
        sink = write(table, sink) or sink  # DuckDB returns a `BytesIO` of its own
        data = sink.getvalue() if verify and library.kind == "bytesio" else None
        return Outcome(table.num_rows, written=written, written_bytes=data, calls=_close(sink))

    def reset() -> None:
        if local.is_dir():
            shutil.rmtree(local)
        else:
            local.unlink(missing_ok=True)

    return Prepared(run, reset)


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
        library = LIBRARIES[self.library](env, self.storage)
        prepare = _prepare_write if OPERATIONS_BY_NAME[self.operation].writes else _prepare_read
        return prepare(library, self.operation, verify)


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
