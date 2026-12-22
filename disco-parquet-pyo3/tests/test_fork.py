import os
import signal
import warnings
from collections.abc import Callable
from pathlib import Path

import pyarrow
import pytest

from disco.parquet import ParquetDataset, ParquetDatasetWriter, ParquetFile, ParquetFileWriter
from tests.conftest import S3DatasetFixture, s3_options, s3_url

TABLE = pyarrow.table({"a": range(100_000)})

pytestmark = pytest.mark.skipif(not hasattr(os, "fork"), reason="requires fork")


def succeeds_in_fork(work: Callable[[], object]) -> bool:
    """Run `work` in a forked child, which has the library's state but none of its threads."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:
        signal.alarm(20)  # Kills a child that hangs.
        status = 1
        try:
            work()
            status = 0
        finally:
            os._exit(status)
    return os.waitpid(pid, 0)[1] == 0


def test_forked_child_reads_and_writes(tmp_path: Path) -> None:
    def write_file(path: Path) -> None:
        with ParquetFileWriter(path, TABLE.schema) as writer:
            writer.write_table(TABLE)

    def write_dataset() -> None:
        with ParquetDatasetWriter(tmp_path / "dataset", TABLE.schema) as writer:
            writer.write_table(TABLE)

    path = tmp_path / "file.parquet"
    write_file(path)
    assert ParquetFile(path).read().num_rows == 100_000

    assert succeeds_in_fork(lambda: write_file(tmp_path / "child.parquet"))
    assert ParquetFile(tmp_path / "child.parquet").read() == TABLE
    assert succeeds_in_fork(lambda: ParquetFile(path).read())
    assert succeeds_in_fork(lambda: list(ParquetFile(path).read_row_batches()))
    assert succeeds_in_fork(write_dataset)


def test_forked_child_reads_from_s3(s3_dataset: S3DatasetFixture) -> None:
    def read() -> None:
        assert ParquetDataset(s3_url(s3_dataset), storage_options=s3_options(s3_dataset)).read().num_rows > 0

    read()
    assert succeeds_in_fork(read)
