"""A TCP proxy that adds network latency, run as its own process.

Usage: `python -m benchmarks.latency_proxy HOST:PORT RTT_MS`; prints `PORT <n>` once it listens.

Every chunk of data is delayed by half the round-trip time in each direction, like a long cable:
the delay does not limit bandwidth, and data keeps flowing while earlier chunks are in flight. A new
connection first waits a full round trip, as a TCP handshake would. So a request on an open
connection takes one RTT more than without the proxy, and one on a new connection two.
"""

import asyncio
import sys


async def _delay_line(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, delay: float) -> None:
    loop = asyncio.get_running_loop()
    queue: asyncio.Queue[tuple[float, bytes]] = asyncio.Queue()

    async def receive() -> None:
        while data := await reader.read(1 << 18):
            queue.put_nowait((loop.time() + delay, data))
        queue.put_nowait((loop.time() + delay, b""))

    receiving = asyncio.create_task(receive())
    try:
        while True:
            due, data = await queue.get()
            if (wait := due - loop.time()) > 0:
                await asyncio.sleep(wait)
            if not data:
                if writer.can_write_eof():
                    writer.write_eof()
                break
            writer.write(data)
            await writer.drain()
    except ConnectionError:
        pass
    finally:
        receiving.cancel()


async def main() -> None:
    host, _, port = sys.argv[1].rpartition(":")
    rtt = float(sys.argv[2]) / 1000

    async def handle(client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter) -> None:
        await asyncio.sleep(rtt)  # the handshake
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(host, int(port))
        except OSError:
            client_writer.close()
            return
        await asyncio.gather(
            _delay_line(client_reader, upstream_writer, rtt / 2),
            _delay_line(upstream_reader, client_writer, rtt / 2),
            return_exceptions=True,
        )
        for writer in (client_writer, upstream_writer):
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    sys.stdout.write(f"PORT {server.sockets[0].getsockname()[1]}\n")
    sys.stdout.flush()
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
