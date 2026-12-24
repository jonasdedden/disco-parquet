"""Runs one benchmark case in a fresh process: `python -m benchmarks.worker CASE ENV_FILE REPEAT MAX_SECONDS`.

Prints one JSON object: the measurements of every timed run, or the error. A fresh process per case
keeps one case's caches, allocations and threads from distorting the next.
"""

import gc
import json
import os
import sys
import threading
import time
import traceback
from pathlib import Path
from typing import Any

from benchmarks.cases import Case, Unsupported
from benchmarks.env import Env

_STATUS = Path("/proc/self/status")
_CLEAR_REFS = Path("/proc/self/clear_refs")


def _memory_kib(field: str) -> int | None:
    try:
        for line in _STATUS.read_text().splitlines():
            if line.startswith(f"{field}:"):
                return int(line.split()[1])
    except OSError:
        pass
    return None


def _reset_peak() -> bool:
    """Reset the peak resident set size of this process to its current size (Linux only)."""
    try:
        _CLEAR_REFS.write_text("5")
        return True
    except OSError:
        return False


def _spin() -> None:
    while True:
        pass


def _busy_thread() -> int:
    """Start a thread that never stops running Python code; returns its CPU clock."""
    thread = threading.Thread(target=_spin, daemon=True)
    thread.start()
    assert thread.ident is not None
    return time.pthread_getcpuclockid(thread.ident)


def measure(case: Case, env: Env, repeat: int, max_seconds: float) -> dict[str, Any]:
    # Keep imports out of the measurement, including for the other libraries' cases.
    import arro3.io  # noqa: F401
    import fsspec.implementations.http  # noqa: F401

    import disco.parquet  # noqa: F401

    prepared = case.prepare(env)
    busy = _busy_thread() if env.busy else None

    def cpu_time() -> float:
        return time.process_time() - (time.clock_gettime(busy) if busy is not None else 0)

    gc.collect()
    tracks_peak = _reset_peak()
    baseline = _memory_kib("VmRSS")
    runs: list[dict[str, Any]] = []
    budget_start = time.perf_counter()
    # The peak includes warm-up. Remote cases still open new clients on each invocation.
    for index in range(repeat + 1):
        if prepared.reset is not None:
            prepared.reset()
        gc.collect()
        wall_start, cpu_start = time.perf_counter(), cpu_time()
        outcome = prepared.run()
        wall, cpu = time.perf_counter() - wall_start, cpu_time() - cpu_start
        rows = outcome.rows
        outcome.data = None
        if index == 0:
            continue
        runs.append(
            {
                "wall_s": wall,
                "cpu_s": cpu,
                "first_batch_s": outcome.first_batch_s,
                "calls": outcome.calls,
                "rows": rows,
            }
        )
        if time.perf_counter() - budget_start > max_seconds:
            break
    # The highest resident set over the warm-up and every timed run, above the baseline: what the
    # case needs at most, including memory the allocator kept from an earlier run.
    peak = _memory_kib("VmHWM") if tracks_peak else None
    return {
        "runs": runs,
        "baseline_mib": baseline / 1024 if baseline is not None else None,
        "rss_mib": peak / 1024 if peak is not None else None,
        "peak_mib": (peak - baseline) / 1024 if peak is not None and baseline is not None else None,
    }


def main() -> None:
    case_id, env_file, repeat, max_seconds = sys.argv[1:5]
    case = Case.parse(case_id)
    env = Env.from_json(Path(env_file).read_text())
    try:
        result = measure(case, env, int(repeat), float(max_seconds))
    except Unsupported as error:
        result = {"case": case_id, "unsupported": str(error)}
    except Exception:
        result = {"case": case_id, "error": traceback.format_exc(limit=8)}
    sys.stdout.write(json.dumps(result) + "\n")
    sys.stdout.flush()
    # Skip interpreter teardown: pyarrow occasionally aborts in it ("terminate called without an
    # active exception") after a read from a Python file object, which would turn a measured case
    # into a failed one.
    os._exit(0)


if __name__ == "__main__":
    main()
