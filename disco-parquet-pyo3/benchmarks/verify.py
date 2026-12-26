"""Checking that a case read or wrote the right data, so the benchmarks compare equal work."""

from pathlib import Path
from typing import Any

import pyarrow
import pyarrow.fs
import pyarrow.parquet

from benchmarks.cases import Case, Outcome, storage_kind
from benchmarks.data import PROJECTED_COLUMNS
from benchmarks.env import Env


def _to_pyarrow(data: Any) -> pyarrow.Table:
    """A pyarrow table from a table or batch of any library, or a list of them."""
    if isinstance(data, list):
        parts = [_to_pyarrow(part) for part in data]
        return pyarrow.concat_tables(parts) if parts else pyarrow.table({})
    if hasattr(data, "__arrow_c_stream__"):
        return pyarrow.table(data)
    return pyarrow.Table.from_batches([pyarrow.record_batch(data)])


def _normalised(table: pyarrow.Table) -> pyarrow.Table:
    table = table.replace_schema_metadata(None).combine_chunks()
    # Files of a dataset can hold the rows in another order. Without an id, one float is as unique.
    return table.sort_by("id" if "id" in table.column_names else "value") if table.num_rows else table


def _expected(case: Case, env: Env) -> pyarrow.Table:
    source = pyarrow.parquet.read_table(env.file_path)
    if case.operation == "read_columns":
        return source.select(PROJECTED_COLUMNS)
    if case.operation == "read_row_group":
        file = pyarrow.parquet.ParquetFile(env.file_path)
        return file.read_row_group(file.num_row_groups - 1)
    if case.operation == "read_small_files":
        return pyarrow.parquet.read_table(Path(env.data_dir) / env.small_files)
    return source


def _written(case: Case, outcome: Outcome, env: Env) -> pyarrow.Table:
    assert outcome.written is not None, "a write case must say where it wrote"
    if outcome.written == "bytes":
        assert outcome.written_bytes is not None
        return pyarrow.parquet.read_table(pyarrow.BufferReader(outcome.written_bytes))
    if outcome.written.startswith("s3:"):
        filesystem = pyarrow.fs.S3FileSystem(
            access_key=env.s3_access_key,
            secret_key=env.s3_secret_key,
            region=env.s3_region,
            scheme="http",
            endpoint_override=env.s3[storage_kind(case.storage)].removeprefix("http://"),
        )
        return pyarrow.parquet.read_table(f"{env.bucket}/{outcome.written[3:]}", filesystem=filesystem)
    return pyarrow.parquet.read_table(outcome.written)


def check(case: Case, outcome: Outcome, env: Env) -> None:
    """Raise `AssertionError` if `outcome` is not what `case` should have produced."""
    if case.operation == "read_metadata":
        if outcome.data is not None:  # arro3 only tells the schema
            assert pyarrow.schema(outcome.data).names == pyarrow.parquet.read_schema(env.file_path).names
        else:
            assert outcome.rows == env.num_rows, outcome.rows
        return
    expected = _normalised(_expected(case, env))
    assert outcome.rows == expected.num_rows, (outcome.rows, expected.num_rows)
    if case.operation in ("write_file", "write_dataset"):
        actual = _written(case, outcome, env)
    else:
        assert outcome.data is not None, "a read case must return what it read when verifying"
        actual = _to_pyarrow(outcome.data)
    actual = _normalised(actual)
    if sorted(actual.column_names) == sorted(expected.column_names):
        # disco-parquet returns projected columns in file order, pyarrow in the order asked for.
        actual = actual.select(expected.column_names)
    assert actual.schema.equals(expected.schema), f"{actual.schema}\n!=\n{expected.schema}"
    assert actual.equals(expected), "the data differs"
    if case.operation in ("stream_file", "stream_dataset"):
        assert outcome.first_batch_s is not None
