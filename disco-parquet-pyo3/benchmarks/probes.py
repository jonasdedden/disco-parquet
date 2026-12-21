"""Controls for the frontier report. Run separately from the timed benchmark suite."""

import gc
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
from collections import Counter
from pathlib import Path
from time import perf_counter, process_time
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from fsspec.implementations.http import HTTPFileSystem

import disco.parquet as dp
from benchmarks.__main__ import environment, parse_args
from benchmarks.cases import PyArrow, _write_source, all_cases
from benchmarks.data import PROJECTED_COLUMNS
from benchmarks.env import Env
from benchmarks.http_server import Handler, Server
from benchmarks.servers import container_runtime, latency_proxies, s3_client, upload_directory, versitygw
from benchmarks.worker import _memory_kib, _reset_peak


def s3_metadata(env: Env, *, bundle: bool = False) -> list[dict[str, Any]]:
    """Keep the connection but not the footer in the reuse arm. No data reads."""
    measurements = []
    for storage in env.s3:
        path = f"{env.bucket}/{'bundle' if bundle else 'disco'}.parquet"
        options = env.s3_options(storage)
        fs = PyArrow()._filesystem(storage, env)
        file = dp.ParquetFile(f"s3://{path}", storage_options=options)
        for i in range(21):
            modes = (
                [("disco-parquet", False)]
                if bundle
                else [(lib, reuse) for lib in ("disco-parquet", "pyarrow") for reuse in (False, True)]
            )
            random.Random(i).shuffle(modes)
            for library, reuse in modes:
                # Attribute client construction separately, including the disco file handle.
                start = perf_counter()
                if library == "pyarrow":
                    client = fs if reuse else PyArrow()._filesystem(storage, env)
                    ready = perf_counter()
                    with pq.ParquetFile(f"{env.bucket}/arrow.parquet", filesystem=client) as parquet:
                        rows = parquet.metadata.num_rows
                    del parquet, client
                else:
                    reader = file if reuse else dp.ParquetFile(f"s3://{path}", storage_options=options)
                    if reuse:
                        reader.clear_metadata_cache()
                    ready = perf_counter()
                    rows = reader.metadata().num_rows
                    del reader
                end = perf_counter()
                assert rows == env.num_rows
                if i:
                    measurements.append(
                        dict(
                            storage=storage,
                            library=library,
                            reuse=reuse,
                            bundle=bundle,
                            setup_s=ready - start,
                            wall_s=end - start,
                        )
                    )
    return measurements


def trace_s3(env: Env) -> tuple[list[dict[str, Any]], Counter[str]]:
    """Separate object keys make request counts attributable without timing a logging proxy."""
    runtime = container_runtime()
    assert runtime
    with versitygw(env.s3_access_key, env.s3_secret_key) as (endpoint, container):
        client = s3_client(endpoint, env.s3_access_key, env.s3_secret_key, env.s3_region)
        upload_directory(client, env.bucket, Path(env.data_dir))
        for key in ("disco.parquet", "arrow.parquet", "bundle.parquet"):
            client.copy_object(Bucket=env.bucket, Key=key, CopySource=f"{env.bucket}/{env.file}")
        with latency_proxies({"s3": endpoint}, [20]) as env.s3:
            measurements = s3_metadata(env)
            # Linux-only attribution control. Select the host's bundled roots instead of
            # scanning the certificate directory as well. Confined to this loopback HTTP probe.
            bundle = Path("/etc/ssl/certs/ca-certificates.crt")
            if bundle.is_file() and not {"SSL_CERT_FILE", "SSL_CERT_DIR"}.intersection(os.environ):
                raw = subprocess.check_output(
                    [sys.executable, "-m", "benchmarks.probes", "--bundle"],
                    env={**os.environ, "SSL_CERT_FILE": str(bundle)},
                    input=env.to_json(),
                    text=True,
                )
                measurements.extend(json.loads(raw))
        logs = subprocess.check_output([runtime, "logs", container], text=True, stderr=subprocess.STDOUT)
        counts: Counter[str] = Counter()
        for line in logs.splitlines():
            fields = line.split(" | ")
            if len(fields) > 6 and fields[5] in {"HEAD", "GET"}:
                counts[f"{fields[5]} {fields[6]}"] += 1
        return measurements, counts


def http_requests(env: Env) -> dict[str, Any]:
    """Measure request counts and response payloads, not timings, on an instrumented origin."""
    requests: list[tuple[str, int]] = []

    def summary(rows: int) -> dict[str, int]:
        return {
            "heads": sum(method == "HEAD" for method, _ in requests),
            "gets": sum(method == "GET" for method, _ in requests),
            "bytes": sum(length for _, length in requests),
            "rows": rows,
        }

    class CountingHandler(Handler):
        def _send_headers(self, path: Path, status: int, length: int, content_range: str | None = None) -> None:
            requests.append((self.command, length if self.command == "GET" else 0))
            super()._send_headers(path, status, length, content_range)

    CountingHandler.root = Path(env.data_dir).resolve()
    counts = {}
    with Server(("127.0.0.1", 0), CountingHandler) as server:
        origin = f"http://127.0.0.1:{server.server_port}"
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            with latency_proxies({"http": origin}, [20]) as env.http:
                for case in all_cases(env.http):
                    if case.library not in {"disco-parquet", "pyarrow", "arro3"}:
                        continue
                    requests.clear()
                    outcome = case.prepare(env).run()
                    counts[case.id] = summary(outcome.rows)
                    del outcome
            # Attribution only: how many excess bytes come from fsspec's default read-ahead?
            requests.clear()
            fs = HTTPFileSystem(cache_type="none", skip_instance_cache=True)
            with fs.open(f"{origin}/{env.file}", "rb") as source:
                projected = pq.read_table(source, columns=PROJECTED_COLUMNS)
            counts["read_columns/http/fsspec-no-cache"] = summary(projected.num_rows)
        finally:
            server.shutdown()
            thread.join()
    return counts


def write_trial(env: Env, library: str, source: str, group: int) -> dict[str, Any]:
    """One local write in a fresh process. Vary input preparation, width or row-group limit."""
    data = pq.read_table(env.file_path) if source == "parquet" else _write_source(env)
    # Keep identical backing buffers resident. Only the number of encoded columns changes.
    if source.startswith("float"):
        table = pa.table({f"column_{i}": data["value"] for i in range(int(source.removeprefix("float")))})
    else:
        table = data
    path = Path(env.work_dir) / "probe.parquet"
    # PyArrow's pool high-water mark cannot be reset. Record both readings, not their
    # difference: an earlier decode may already have set a much higher peak.
    pool = pa.default_memory_pool()
    pool_before = pool.max_memory()
    gc.collect()
    if not _reset_peak():
        raise RuntimeError("Linux VmHWM reset required")
    baseline = _memory_kib("VmRSS")
    start, cpu = perf_counter(), process_time()
    if library == "pyarrow":
        pq.write_table(table, path, compression="snappy", row_group_size=group)
    else:
        with dp.ParquetFileWriter(path, table.schema, compression="snappy", target_rows_per_row_group=group) as writer:
            writer.write_table(table)
    wall_s, cpu_s = perf_counter() - start, process_time() - cpu
    peak = _memory_kib("VmHWM")
    pool_peak = pool.max_memory()
    assert peak is not None and baseline is not None
    metadata = pq.read_metadata(path)
    assert metadata.num_rows == table.num_rows and metadata.num_row_groups == -(-table.num_rows // group)
    return dict(
        library=library,
        source=source,
        group=group,
        wall_s=wall_s,
        cpu_s=cpu_s,
        baseline_mib=baseline / 1024,
        rss_mib=peak / 1024,
        peak_mib=(peak - baseline) / 1024,
        pool_before_mib=pool_before / 2**20 if library == "pyarrow" and pool_before is not None else None,
        pool_mib=pool_peak / 2**20 if library == "pyarrow" and pool_peak is not None else None,
        input_bytes=table.nbytes,
        chunks=table.column(0).num_chunks,
        output_bytes=path.stat().st_size,
    )


def main() -> None:
    if sys.argv[1:] == ["--bundle"]:
        sys.stdout.write(json.dumps(s3_metadata(Env.from_json(sys.stdin.read()), bundle=True)))
        return
    if len(sys.argv) > 2:
        _, library, source, group = sys.argv
        result = write_trial(Env.from_json(sys.stdin.read()), library, source, int(group))
        sys.stdout.write(json.dumps(result))
        return
    args = parse_args(["--s3=none", "--no-http"])
    with tempfile.TemporaryDirectory() as root, environment(args, Path(root)) as (env, _):
        counts = http_requests(env)
        timings, requests = trace_s3(env)
        writes = []
        for seed in range(5):
            jobs = [
                (lib, src, g)
                for lib in ("pyarrow", "disco-parquet")
                for src, g in (
                    ("parquet", 131072),
                    ("ipc", 16384),
                    ("ipc", 131072),
                    ("ipc", 1048576),
                    ("float1", 131072),
                    ("float8", 131072),
                )
            ]
            random.Random(seed).shuffle(jobs)
            for lib, src, group_size in jobs:
                raw = subprocess.check_output(
                    [sys.executable, "-m", "benchmarks.probes", lib, src, str(group_size)],
                    text=True,
                    input=env.to_json(),
                )
                writes.append(json.loads(raw))
        Path(sys.argv[1]).write_text(
            json.dumps(dict(http=counts, s3=timings, requests=requests, writes=writes), indent=1) + "\n"
        )


if __name__ == "__main__":
    main()
