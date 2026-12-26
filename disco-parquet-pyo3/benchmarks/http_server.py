"""A static file server with HTTP range requests and keep-alive, run as its own process.

Usage: `python -m benchmarks.http_server ROOT`; prints `PORT <n>` once it listens on 127.0.0.1.
Answers HEAD and GET (whole file or a single `Range`), sending file bodies with `sendfile`.
"""

import email.utils
import os
import socket
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"  # keep-alive: without it every request would open a new connection
    root: Path

    def setup(self) -> None:
        super().setup()
        # Headers and body go out as separate writes. With Nagle's algorithm on, a small body then
        # waits for the client's delayed ACK of the headers, about 40 ms per request. Real servers
        # set TCP_NODELAY; without it, a client that reads more small ranges is punished unfairly.
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def _resolve(self) -> Path | None:
        path = (self.root / self.path.split("?", 1)[0].lstrip("/")).resolve()
        if not path.is_relative_to(self.root) or not path.is_file():
            self.send_error(404)
            return None
        return path

    def _send_headers(self, path: Path, status: int, length: int, content_range: str | None = None) -> None:
        stat = path.stat()
        self.send_response(status)
        self.send_header("Content-Length", str(length))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Last-Modified", email.utils.formatdate(stat.st_mtime, usegmt=True))
        self.send_header("ETag", f'"{stat.st_ino:x}-{stat.st_mtime_ns:x}-{stat.st_size:x}"')
        if content_range is not None:
            self.send_header("Content-Range", content_range)
        self.end_headers()

    def do_HEAD(self) -> None:
        if (path := self._resolve()) is not None:
            self._send_headers(path, 200, path.stat().st_size)

    def do_GET(self) -> None:
        if (path := self._resolve()) is None:
            return
        size = path.stat().st_size
        start, end = 0, size - 1
        spec = self.headers.get("Range")
        if spec is not None:
            first, _, last = spec.removeprefix("bytes=").partition("-")
            if first:
                start, end = int(first), min(int(last) if last else size - 1, size - 1)
            else:
                start = max(size - int(last), 0)
            if start > end:
                self.send_error(416)
                return
            self._send_headers(path, 206, end - start + 1, f"bytes {start}-{end}/{size}")
        else:
            self._send_headers(path, 200, size)
        self.wfile.flush()
        with path.open("rb") as file:
            offset, remaining = start, end - start + 1
            while remaining > 0:
                sent = os.sendfile(self.connection.fileno(), file.fileno(), offset, remaining)
                if sent == 0:
                    break
                offset += sent
                remaining -= sent

    def log_message(self, format: str, *args: object) -> None:
        pass


class Server(ThreadingHTTPServer):
    # The default listen backlog of 5 overflows when a client opens several connections at once
    # (through the latency proxy, all of them arrive together): the kernel drops the excess
    # connection attempts, which the client retries only after a second. That made concurrent
    # range requests look a second slow.
    request_queue_size = 128


def main() -> None:
    Handler.root = Path(sys.argv[1]).resolve()
    server = Server(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    sys.stdout.write(f"PORT {server.server_port}\n")
    sys.stdout.flush()
    server.serve_forever()


if __name__ == "__main__":
    main()
