import enum
import logging
import subprocess
import sys
import tempfile
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import NamedTuple

LOGGER = logging.getLogger(__name__)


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


class SubprocessOutput(NamedTuple):
    stdout: str
    stderr: str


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


def trace_io_syscalls(
    script_path: Path, path_filter: Path, python_executable: str | None = None, additional_args: Sequence[str] = ()
) -> Counter[IOEvent]:
    """Helper function for tracing the number of IO syscalls to a certain directory performed by a Python script."""
    # https://man7.org/linux/man-pages/man1/strace.1.html
    # https://unix.stackexchange.com/questions/702244/what-is-the-complete-list-of-file-functions-equivalent-to-the-strace-e-file-o
    # https://gitlab.com/strace/strace/-/blob/master/src/linux/x86_64/syscallent.h
    # => syscalls such as `read`, `pread`, `readv`, ... (and write-equivalents) are all "TD" which corresponds to the "-e %desc"
    output = strace_script(script_path, "%desc", python_executable, additional_args)

    LOGGER.info(f"Strace output:\nSTDOUT:{output.stdout}\nSTDERR:{output.stderr}")

    # TODO: Besides just an enum of the IOEvent type, this in the future could hold more information about the syscalls
    io_events: list[IOEvent] = []
    for line in output.stderr.split("\n"):
        if str(path_filter) in line:
            syscall, _, __ = line.partition("(")
            io_events.append(IOEvent(syscall.strip()))

    return Counter(io_events)
