"""Turning the measurements into a Markdown report."""

import importlib.metadata
import os
import platform
import statistics
from pathlib import Path
from typing import Any

from benchmarks.cases import LIBRARIES, OPERATIONS, Case
from benchmarks.env import Env

_THROUGHPUT_OPERATIONS = {"read_file", "stream_file", "write_file", "read_dataset", "write_dataset"}


def summarise(result: dict[str, Any]) -> dict[str, Any] | None:
    """Median wall time and friends of one case, or `None` if it has no runs."""
    trials = result["trials"]
    if not trials or not all(t.get("runs") for t in trials):
        return None

    def median(key: str) -> float | None:
        values = []
        for trial in trials:
            samples = [run[key] for run in trial["runs"] if run.get(key) is not None]
            if samples:
                values.append(statistics.median(samples))
        return statistics.median(values) if values else None

    return {
        "wall_s": median("wall_s"),
        "min_wall_s": min(run["wall_s"] for t in trials for run in t["runs"]),
        "cpu_s": median("cpu_s"),
        "first_batch_s": median("first_batch_s"),
        "peak_mib": statistics.median(t["peak_mib"] for t in trials)
        if all(t["peak_mib"] is not None for t in trials)
        else None,
        "calls": median("calls"),
        "runs": sum(len(t["runs"]) for t in trials),
    }


def _time(seconds: float) -> str:
    if seconds >= 10:
        return f"{seconds:.1f} s"
    if seconds >= 1:
        return f"{seconds:.2f} s"
    milliseconds = seconds * 1000
    return (
        f"{milliseconds:.0f} ms"
        if milliseconds >= 100
        else f"{milliseconds:.1f} ms"
        if milliseconds >= 1
        else f"{milliseconds:.2f} ms"
    )


def _comparison_table(rows: dict[str, dict[str, float | str]], libraries: list[str]) -> list[str]:
    """One row per storage, one column per library, the fastest in bold and the others relative to it."""
    lines = ["| storage | " + " | ".join(libraries) + " |", "|---|" + "---:|" * len(libraries)]
    for storage, cells in rows.items():
        values = [cell for cell in cells.values() if isinstance(cell, float)]
        best = min(values) if values else None
        rendered = []
        for library in libraries:
            cell = cells.get(library, "—")
            if isinstance(cell, float):
                text = _time(cell)
                rendered.append(f"**{text}**" if cell == best else f"{text} ({cell / best:.2f}×)" if best else text)
            else:
                rendered.append(str(cell))
        lines.append(f"| {storage} | " + " | ".join(rendered) + " |")
    return lines


def _version(distribution: str) -> str:
    try:
        return importlib.metadata.version(distribution)
    except importlib.metadata.PackageNotFoundError:
        return "?"


def _cpu() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "?"


def render(results: list[dict[str, Any]], env: Env, settings: dict[str, Any]) -> str:
    by_case = {result["case"]: result for result in results}
    summaries = {case_id: summarise(result) for case_id, result in by_case.items()}
    libraries = [lib for lib in LIBRARIES if any(Case.parse(key).library == lib for key in by_case)]
    lines = [
        "# disco-parquet vs. pyarrow vs. arro3",
        "",
        f"- Machine: {_cpu()}, {os.cpu_count()} logical CPUs, {platform.system()} {platform.release()}",
        f"- Python {platform.python_version()}; disco-parquet {_version('disco-parquet')}, pyarrow {_version('pyarrow')}, "
        f"arro3-io {_version('arro3-io')}, fsspec {_version('fsspec')}",
        f"- Data: {env.num_rows:,} rows × 8 columns, {env.file_size / 2**20:.1f} MiB as one snappy file written by pyarrow, "
        f"row groups of {env.row_group_size:,} rows, batches of {env.batch_size:,} rows; "
        f"the same rows split into {env.dataset_files} files; {env.small_file_count} small files of {env.small_file_rows:,} rows",
        f"- S3 server: {settings.get('s3_server', 'none')}; HTTP server: Python `http.server` with `sendfile`; "
        "`+Nms` adds N ms of round-trip time through a delay-line proxy; `pyfile+Nms` sleeps N ms per call of a "
        "Python file-like",
        f"- Median of {settings['trials']} fresh processes per case, each with a warm-up and up to {settings['repeat']} timed runs",
        "",
        "Times are wall-clock; the fastest library is in bold, the others are relative to it. "
        "— means no result. PyArrow over HTTP uses fsspec.",
    ]
    for operation in OPERATIONS:
        storages: dict[str, dict[str, float | str]] = {}
        first_batch: dict[str, dict[str, float | str]] = {}
        for case_id, summary in summaries.items():
            case = Case.parse(case_id)
            if case.operation != operation.name:
                continue
            result = by_case[case_id]
            if summary is not None and summary["wall_s"] is not None:
                cell: float | str = summary["wall_s"]
            elif any("error" in trial for trial in result["trials"]):
                cell = "error"
            else:
                cell = "—"
            storages.setdefault(case.storage, {})[case.library] = cell
            if summary is not None and summary["first_batch_s"] is not None:
                first_batch.setdefault(case.storage, {})[case.library] = summary["first_batch_s"]
        if not storages:
            continue
        lines += ["", f"## `{operation.name}`: {operation.description}", ""]
        lines += _comparison_table(storages, libraries)
        if first_batch:
            lines += ["", "Time to the first batch:", ""]
            lines += _comparison_table(first_batch, libraries)
    lines += [
        "",
        "## All measurements",
        "",
        "MB/s relates the size of the one-file fixture to the median time (the dataset holds the same data). "
        "CPU is process CPU time across threads. "
        "Peak memory is RSS growth above the prepared baseline, including warm-up. Calls are read or write calls on a Python "
        "file-like.",
        "",
        "| case | median | min | MB/s | CPU-s | first batch | peak MiB | calls | runs |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for case_id, summary in summaries.items():
        result = by_case[case_id]
        if summary is None:
            reason = "error" if any("error" in t for t in result["trials"]) else "no runs"
            lines.append(f"| `{case_id}` | {reason} |  |  |  |  |  |  |  |")
            continue
        wall = summary["wall_s"]
        throughput = (
            f"{env.file_size / wall / 1e6:.0f}" if Case.parse(case_id).operation in _THROUGHPUT_OPERATIONS else ""
        )
        cells = [
            _time(wall),
            _time(summary["min_wall_s"]),
            throughput,
            f"{summary['cpu_s']:.6f}",
            _time(summary["first_batch_s"]) if summary["first_batch_s"] is not None else "",
            f"{summary['peak_mib']:.0f}" if summary["peak_mib"] is not None else "",
            f"{summary['calls']:.0f}" if summary["calls"] is not None else "",
            str(summary["runs"]),
        ]
        lines.append(f"| `{case_id}` | " + " | ".join(cells) + " |")
    errors = [t for result in results for t in result["trials"] if "error" in t]
    if errors:
        lines += ["", "## Errors", ""]
        for result in errors:
            lines += [f"`{result['case']}`:", "", "```", result["error"].rstrip(), "```", ""]
    return "\n".join(lines) + "\n"
