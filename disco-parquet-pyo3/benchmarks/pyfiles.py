"""File-like objects implemented in Python, so that every call made on them runs Python code."""

import io
import os
import time
from collections.abc import Buffer
from pathlib import Path


class PyReader(io.RawIOBase):
    """A read-only, seekable file whose `readinto` is Python code calling `os.preadv`.

    With `delay_s`, every read call first sleeps that long, as a file-like over a network or a slow
    device would; `calls` counts the read calls.
    """

    def __init__(self, path: str | Path, delay_s: float = 0.0) -> None:
        super().__init__()
        self._fd = os.open(path, os.O_RDONLY)
        self._size = os.fstat(self._fd).st_size
        self._position = 0
        self._delay_s = delay_s
        self.calls = 0

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def readinto(self, buffer: Buffer) -> int:
        self.calls += 1
        if self._delay_s:
            time.sleep(self._delay_s)
        read = os.preadv(self._fd, [buffer], self._position)
        self._position += read
        return read

    def seek(self, offset: int, whence: int = os.SEEK_SET) -> int:
        base = {os.SEEK_SET: 0, os.SEEK_CUR: self._position, os.SEEK_END: self._size}[whence]
        self._position = base + offset
        return self._position

    def tell(self) -> int:
        return self._position

    def close(self) -> None:
        if not self.closed:
            os.close(self._fd)
        super().close()


class PyWriter(io.RawIOBase):
    """A write-only file whose `write` is Python code calling `os.write`.

    With `delay_s`, every write call first sleeps that long; `calls` counts the write calls.
    """

    def __init__(self, path: str | Path, delay_s: float = 0.0) -> None:
        super().__init__()
        self._fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        self._position = 0
        self._delay_s = delay_s
        self.calls = 0

    def writable(self) -> bool:
        return True

    def write(self, data: Buffer) -> int:
        self.calls += 1
        if self._delay_s:
            time.sleep(self._delay_s)
        view = memoryview(data)
        written = 0
        while written < len(view):
            written += os.write(self._fd, view[written:])
        self._position += written
        return written

    def tell(self) -> int:
        return self._position

    def close(self) -> None:
        if not self.closed:
            os.close(self._fd)
        super().close()
