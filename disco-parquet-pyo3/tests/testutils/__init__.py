import enum
import logging
import re
import shutil
import subprocess
import sys
import tempfile
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path
from typing import NamedTuple

import pyarrow.parquet
import pytest

from disco.parquet import ParquetDataset

LOGGER = logging.getLogger(__name__)

#: The IO tests shell out to `strace`. It needs no special privileges here, because it only traces a
#: process the test itself spawns, so these tests are skipped purely on the binary being missing —
#: never on "this looks like CI".
requires_strace = pytest.mark.skipif(shutil.which("strace") is None, reason="`strace` is not installed")


class IOEvent(enum.Enum):
    OPENAT = "openat"
    FSTAT = "fstat"
    STATX = "statx"
    IOCTL = "ioctl"
    FCNTL = "fcntl"
    LSEEK = "lseek"
    READ = "read"
    # Positioned reads, which the local reader uses so that it needs neither a duplicated
    # descriptor nor an `lseek` per range.
    PREAD64 = "pread64"
    WRITE = "write"
    PWRITE64 = "pwrite64"
    CLOSE = "close"
    GETDENTS64 = "getdents64"


#: Syscalls that move data, and so carry a byte count worth accounting for.
DATA_TRANSFER_EVENTS = frozenset({IOEvent.READ, IOEvent.PREAD64, IOEvent.WRITE, IOEvent.PWRITE64})

#: Trailing `, count) = returned` of a read/write line, or `, count, offset) = returned` for the
#: positioned variants. Anchored at the end of the line, because the quoted data buffer strace
#: prints can itself contain something that looks like `, 123)`.
_TRANSFER_SIZES = re.compile(r",\s*(\d+)(?:,\s*\d+)?\)\s*=\s*(\d+)\s*$")


class SubprocessOutput(NamedTuple):
    stdout: str
    stderr: str


class IOStats(NamedTuple):
    """Syscall counts and byte volumes for IO against one path.

    `bytes_requested` is what the process asked the kernel for — the `count` argument — and
    `bytes_transferred` is what it actually got back. Tracking both matters because a read buffer
    that is filled beyond what the caller needed shows up here and nowhere in the syscall counts:
    over-large read-ahead trades bytes for syscalls, and can transfer the same data more than once.
    """

    events: Counter[IOEvent]
    bytes_requested: Counter[IOEvent]
    bytes_transferred: Counter[IOEvent]

    def total_bytes_requested(self) -> int:
        return sum(self.bytes_requested.values())

    def total_bytes_transferred(self) -> int:
        return sum(self.bytes_transferred.values())


def div_ceil(a: int, b: int) -> int:
    """Integer division a/b, rounded up: how many groups of `b` it takes to hold `a`."""
    return -(-a // b)


def strace_script(
    script_path: Path, events: str, python_executable: str | None = None, additional_args: Sequence[str] = ()
) -> SubprocessOutput:
    """Helper function for calling `strace` on a Python script."""
    # strace writes its trace to stderr; with capture_output=True this goes through a pipe,
    # which can deadlock once the pipe buffer (~64 KB) fills up if the traced process produces
    # large volumes of syscall output.  Use strace's -o flag to write directly to a temp file.
    with tempfile.NamedTemporaryFile(mode="r", suffix=".strace", delete=False) as tmp:
        tmp_path = tmp.name

    strace_cmd = [
        "strace",
        "-e",
        f"trace={events}",
        "-y",  # Decode file descriptors to show paths
        "-o",
        tmp_path,
        *additional_args,
        python_executable or sys.executable,
        str(script_path),
    ]

    result = subprocess.run(
        strace_cmd,
        capture_output=True,
        text=True,
        check=True,
    )

    strace_output = Path(tmp_path).read_text()
    Path(tmp_path).unlink(missing_ok=True)
    # strace -o writes the trace to the file; stderr of the process itself goes to result.stderr
    return SubprocessOutput(result.stdout, strace_output)


_PID_PREFIX = re.compile(r"^(\d+)\s+")
_RESUMED = re.compile(r"^<\.\.\. \w+ resumed>")


def _join_interrupted_calls(lines: Iterable[str]) -> Iterator[str]:
    """Strace lines without the PID prefix `-f` adds, and with each call that another thread's
    interrupted (`<unfinished ...>`, then `<... name resumed>`) put back on one line."""
    unfinished: dict[str, str] = {}
    for line in lines:
        match = _PID_PREFIX.match(line)
        pid = match.group(1) if match else ""
        line = line[match.end() :] if match else line
        if line.endswith("<unfinished ...>"):
            unfinished[pid] = line.removesuffix("<unfinished ...>").rstrip()
        elif resumed := _RESUMED.match(line):
            yield unfinished.pop(pid, "") + line[resumed.end() :]
        else:
            yield line


def trace_io_syscalls(
    script_path: Path, path_filter: Path, python_executable: str | None = None, additional_args: Sequence[str] = ()
) -> IOStats:
    """Trace the IO a Python script performs against `path_filter`, by count and by byte volume.

    `script_path` must not live inside `path_filter`: lines are matched by substring, and CPython
    additionally puts a script's own directory on `sys.path`, so a script placed inside the traced
    directory would have its own reads and every import's directory scan counted as well.
    """
    # https://man7.org/linux/man-pages/man1/strace.1.html
    # https://unix.stackexchange.com/questions/702244/what-is-the-complete-list-of-file-functions-equivalent-to-the-strace-e-file-o
    # https://gitlab.com/strace/strace/-/blob/master/src/linux/x86_64/syscallent.h
    # => syscalls such as `read`, `pread`, `readv`, ... (and write-equivalents) are all "TD" which corresponds to the "-e %desc"
    output = strace_script(script_path, "%desc", python_executable, additional_args)

    LOGGER.info(f"Strace output:\nSTDOUT:{output.stdout}\nSTDERR:{output.stderr}")

    events: Counter[IOEvent] = Counter()
    bytes_requested: Counter[IOEvent] = Counter()
    bytes_transferred: Counter[IOEvent] = Counter()
    for line in _join_interrupted_calls(output.stderr.split("\n")):
        if str(path_filter) not in line:
            continue
        syscall, _, __ = line.partition("(")
        event = IOEvent(syscall.strip())
        events[event] += 1
        if event in DATA_TRANSFER_EVENTS and (sizes := _TRANSFER_SIZES.search(line)):
            bytes_requested[event] += int(sizes.group(1))
            bytes_transferred[event] += int(sizes.group(2))

    return IOStats(events, bytes_requested, bytes_transferred)


def row_group_sizes(path: Path) -> list[int]:
    """Rows in each row group of a Parquet file, read independently of `disco.parquet` with pyarrow."""
    metadata = pyarrow.parquet.ParquetFile(path).metadata
    return [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)]


def row_groups_by_file(dataset: ParquetDataset) -> dict[str, list[int]]:
    """Rows in each row group of every file of a dataset, keyed by the file's path in the dataset.

    Read from `ParquetDataset.metadata()`, so it reflects the sidecar file when one is configured.
    """
    result: dict[str, list[int]] = {}
    for row_group in dataset.metadata().row_groups:
        result.setdefault(row_group.file_name, []).append(row_group.num_rows)
    return result
