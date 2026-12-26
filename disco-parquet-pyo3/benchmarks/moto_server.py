"""A moto S3 server in its own process, the fallback when no container runtime is available.

Usage: `python -m benchmarks.moto_server`; prints `PORT <n>` once it listens on 127.0.0.1.
"""

import sys
import threading

from moto.server import ThreadedMotoServer


def main() -> None:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    sys.stdout.write(f"PORT {server.get_host_and_port()[1]}\n")
    sys.stdout.flush()
    threading.Event().wait()


if __name__ == "__main__":
    main()
