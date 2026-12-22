"""Starting the HTTP server, the S3 server and latency proxies in front of them."""

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path

import boto3

VERSITYGW_IMAGE = "docker.io/versity/versitygw:latest"


@contextmanager
def python_server(module: str, *args: str) -> Iterator[int]:
    """Run `python -m benchmarks.<module> args...` until the context exits; yields its port."""
    process = subprocess.Popen(
        [sys.executable, "-m", f"benchmarks.{module}", *args],
        stdout=subprocess.PIPE,
        text=True,
        cwd=Path(__file__).parent.parent,
    )
    try:
        assert process.stdout is not None
        # Skip what the server itself prints (moto announces itself) up to our `PORT` line.
        while (line := process.stdout.readline()) and not line.startswith("PORT "):
            pass
        if not line:
            raise RuntimeError(f"benchmarks.{module} exited before it listened")
        yield int(line.split()[1])
    finally:
        process.terminate()
        process.wait(10)


def container_runtime() -> str | None:
    for runtime in ("podman", "docker"):
        if (path := shutil.which(runtime)) is not None:
            if subprocess.run([path, "info"], capture_output=True, check=False).returncode == 0:
                return path
    return None


def versitygw_binary() -> str | None:
    return os.environ.get("VERSITYGW") or shutil.which("versitygw")


@contextmanager
def versitygw(access_key: str, secret_key: str) -> Iterator[tuple[str, str]]:
    """Run versitygw in front of a tmpfs; yield its endpoint and container ID or path."""
    if (binary := versitygw_binary()) is not None:
        with socket.create_server(("127.0.0.1", 0)) as free, tempfile.TemporaryDirectory(dir="/dev/shm") as data:
            address = f"127.0.0.1:{free.getsockname()[1]}"
            free.close()
            process = subprocess.Popen(
                [binary, "--port", address, "--keep-alive", "--quiet", "posix", data],
                env=os.environ | {"ROOT_ACCESS_KEY": access_key, "ROOT_SECRET_KEY": secret_key},
                stdout=subprocess.DEVNULL,
            )
            try:
                yield f"http://{address}", binary
            finally:
                process.terminate()
                process.wait(10)
        return
    runtime = container_runtime()
    if runtime is None:
        raise RuntimeError("versitygw is not on PATH or at $VERSITYGW, and there is no podman or docker to run it")
    container = (
        subprocess.run(
            [
                runtime,
                "run",
                "-d",
                "--rm",
                "-p",
                "127.0.0.1::7070",
                "-e",
                f"ROOT_ACCESS_KEY={access_key}",
                "-e",
                f"ROOT_SECRET_KEY={secret_key}",
                # Off by default: every response would close its connection, so that every request
                # paid for a new one, two round trips through the latency proxy instead of one.
                # S3 itself keeps connections alive.
                "-e",
                "VGW_KEEP_ALIVE=true",
                "--tmpfs",
                "/data:size=16g",
                VERSITYGW_IMAGE,
                "posix",
                "/data",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        .stdout.strip()
        .splitlines()[-1]
    )
    try:
        port = subprocess.run([runtime, "port", container, "7070"], capture_output=True, text=True, check=True)
        yield f"http://{port.stdout.splitlines()[0].strip()}", container
    finally:
        subprocess.run([runtime, "rm", "-f", container], capture_output=True, check=False)


@contextmanager
def s3_server(kind: str, access_key: str, secret_key: str) -> Iterator[tuple[str, str]]:
    """Yields the endpoint and the kind of server started: `kind` is `versitygw`, `moto` or `auto`
    (versitygw if there is a binary or a container runtime, moto otherwise)."""
    if kind == "auto":
        kind = "versitygw" if versitygw_binary() or container_runtime() else "moto"
    if kind == "versitygw":
        with versitygw(access_key, secret_key) as (endpoint, _):
            yield endpoint, kind
    elif kind == "moto":
        with python_server("moto_server") as port:
            yield f"http://127.0.0.1:{port}", kind
    else:
        raise ValueError(f"unknown S3 server {kind!r}")


def s3_client(endpoint: str, access_key: str, secret_key: str, region: str):  # type: ignore[no-untyped-def]
    return boto3.client(
        "s3", endpoint_url=endpoint, aws_access_key_id=access_key, aws_secret_access_key=secret_key, region_name=region
    )


def upload_directory(client, bucket: str, directory: Path, deadline_s: float = 60) -> None:  # type: ignore[no-untyped-def]
    """Create `bucket` (waiting for the server to come up) and upload every file below `directory`."""
    start = time.monotonic()
    while True:
        try:
            client.create_bucket(Bucket=bucket)
            break
        except Exception:
            if time.monotonic() - start > deadline_s:
                raise
            time.sleep(0.25)
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            client.upload_file(str(path), bucket, path.relative_to(directory).as_posix())


@contextmanager
def latency_proxies(endpoints: dict[str, str], rtts_ms: list[float]) -> Iterator[dict[str, str]]:
    """For every endpoint (by storage name) and RTT, a latency proxy in front of it; yields all
    endpoints by storage name, the proxied ones named like `s3+20ms`."""
    result = dict(endpoints)
    with ExitStack() as stack:
        for name, endpoint in endpoints.items():
            target = endpoint.removeprefix("http://").rstrip("/")
            for rtt in rtts_ms:
                port = stack.enter_context(python_server("latency_proxy", target, str(rtt)))
                result[f"{name}+{rtt:g}ms"] = f"http://127.0.0.1:{port}"
        yield result
