"""Turning the measurements into a Markdown report."""

import importlib.metadata
import os
import platform
import subprocess
from collections.abc import Mapping
from pathlib import Path
from statistics import median
from typing import Any

from benchmarks.cases import OPERATIONS, Case
from benchmarks.libraries import LIBRARIES

_THROUGHPUT_OPERATIONS = {"read_file", "stream_file", "write_file", "read_dataset", "stream_dataset", "write_dataset"}


def machine() -> dict[str, Any]:
    processor = platform.processor()
    try:
        cpuinfo = Path("/proc/cpuinfo").read_text().splitlines()
        processor = next(line.split(":", 1)[1].strip() for line in cpuinfo if line.startswith("model name"))
    except (OSError, StopIteration):
        pass
    return {"cpus": os.cpu_count(), "processor": processor, "system": platform.platform()}


def versions() -> dict[str, str]:
    names = ("disco-parquet", "pyarrow", "arro3-io", "duckdb", "obstore", "fsspec")
    return {"python": platform.python_version()} | {name: importlib.metadata.version(name) for name in names}


def revision() -> str:
    """The commit checked out, which is what `just bench` builds; empty outside of a repository."""
    command = ["git", "describe", "--always", "--dirty", "--exclude=*"]
    try:
        process = subprocess.run(command, cwd=Path(__file__).parent, capture_output=True, text=True, check=False)
    except OSError:
        return ""
    return process.stdout.strip()


def summarise(trials: list[dict[str, Any]]) -> dict[str, float] | None:
    """The medians over the processes of a case, which count the same however many runs each has; or
    `None` if one failed."""
    if not trials or any("error" in trial for trial in trials):
        return None
    summary = {}
    for key in ("wall_s", "cpu_s", "first_batch_s", "peak_mib", "calls"):
        values = [trial[key] for trial in trials if trial.get(key) is not None]
        if len(values) == len(trials):
            summary[key] = float(median(values))
    return summary


def _time(seconds: float) -> str:
    if seconds >= 1:
        return f"{seconds:.1f} s" if seconds >= 10 else f"{seconds:.2f} s"
    milliseconds = seconds * 1000
    digits = 0 if milliseconds >= 100 else 1 if milliseconds >= 1 else 2
    return f"{milliseconds:.{digits}f} ms"


def _comparison_table(rows: dict[str, dict[str, float | None]], libraries: list[str], partial: set[str]) -> list[str]:
    """One row per storage, one column per library, the fastest in bold and the others relative to it."""
    names = [f"{library}\\*" if library in partial else library for library in libraries]
    lines = ["| storage | " + " | ".join(names) + " |", "|---|" + "---:|" * len(libraries)]
    for storage, cells in rows.items():
        best = min((cell for cell in cells.values() if cell is not None), default=0)
        rendered = []
        for library in libraries:
            cell = cells.get(library)
            if cell is None:
                rendered.append("error" if library in cells else "—")
            else:
                rendered.append(f"**{_time(cell)}**" if cell == best else f"{_time(cell)} ({cell / best:.2f}×)")
        lines.append(f"| {storage} | " + " | ".join(rendered) + " |")
    return lines


def _scenario(name: str, run: dict[str, Any]) -> list[str]:
    settings, size = run["settings"], run["file_size"]
    cases = {Case.parse(case_id): summarise(trials) for case_id, trials in run["cases"].items()}
    environment = f", on {settings['cpus']} CPUs" if settings["cpus"] else ""
    environment += ", next to a Python thread that never pauses" if settings["busy"] else ""
    lines = [
        f"## {name}",
        "",
        f"- Data: `{settings['table']}` table of {settings['rows']:,} rows × {run['columns']} columns, "
        f"{size / 2**20:.1f} MiB as one snappy file written by pyarrow, in row groups of "
        f"{settings['row_group_size']:,} rows; the same rows split into {settings['dataset_files']} files; "
        f"{settings['small_files']} small files of {settings['small_file_rows']:,} rows",
        f"- Batches of {settings['batch_size']:,} rows; S3 server: {run.get('s3_server', 'none')}",
        f"- Medians of {settings['trials']} process{'es' if settings['trials'] > 1 else ''} per case, each with a warm-up and up to {settings['repeat']} "
        f"timed runs{environment}",
    ]
    for operation in OPERATIONS:
        mine = {case: summary for case, summary in cases.items() if case.operation == operation.name}
        if not mine:
            continue
        libraries = [library for library in LIBRARIES if any(case.library == library for case in mine)]
        notes = {library: LIBRARIES[library].partial.get(operation.name) for library in libraries}
        partial = {library for library, note in notes.items() if note}
        lines += ["", f"### `{operation.name}`: {operation.description}", ""]
        times = {case: summary["wall_s"] if summary else None for case, summary in mine.items()}
        lines += _comparison_table(_by_storage(times), libraries, partial)
        first = {
            case: summary["first_batch_s"] for case, summary in mine.items() if summary and "first_batch_s" in summary
        }
        if first:
            lines += ["", "Time to the first batch:", "", *_comparison_table(_by_storage(first), libraries, partial)]
        for library in sorted(partial):
            lines += ["", f"\\* {library} {notes[library]}."]
    lines += [
        "",
        "### All measurements",
        "",
        "| case | time | MB/s | CPU time | first batch | peak MiB | calls |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for case, summary in cases.items():
        if summary is None:
            lines.append(f"| `{case.id}` | error |  |  |  |  |  |")
            continue
        cells = [
            _time(summary["wall_s"]),
            f"{size / summary['wall_s'] / 1e6:.0f}" if case.operation in _THROUGHPUT_OPERATIONS else "",
            _time(summary["cpu_s"]),
            _time(summary["first_batch_s"]) if "first_batch_s" in summary else "",
            f"{summary['peak_mib']:.1f}" if "peak_mib" in summary else "",
            f"{summary['calls']:.0f}" if "calls" in summary else "",
        ]
        lines.append(f"| `{case.id}` | " + " | ".join(cells) + " |")
    for case_id, trials in run["cases"].items():
        for error in {trial["error"] for trial in trials if "error" in trial}:
            lines += ["", f"Error of `{case_id}`:", "", "```", error.rstrip(), "```"]
    return [*lines, ""]


def _by_storage(values: Mapping[Case, float | None]) -> dict[str, dict[str, float | None]]:
    rows: dict[str, dict[str, float | None]] = {}
    for case, value in values.items():
        rows.setdefault(case.storage, {})[case.library] = value
    return rows


def render(data: dict[str, Any]) -> str:
    """The report on what `results.json` holds."""
    machine = data["machine"]
    lines = [
        "# disco-parquet vs. PyArrow vs. arro3 vs. DuckDB",
        "",
        f"- Machine: {machine['processor']}, {machine['cpus']} logical CPUs, {machine['system']}",
        "- Versions: " + ", ".join(f"{name} {version}" for name, version in data["versions"].items()),
        f"- Commit: {data['revision'] or 'unknown'}",
        "",
        "Times are wall-clock, the fastest in bold and the others relative to it; — is not a case. `+Nms` adds N ms of "
        "round-trip time, or N ms per call of a Python file object. Peak memory is the growth of the resident set "
        "above the prepared process, including the warm-up. MB/s relates the size of the one-file fixture to the "
        "time. Calls are read or write calls on a Python file object. \\* marks a library that does only part of the "
        "operation itself.",
        "",
    ]
    for name, run in data["scenarios"].items():
        lines += _scenario(name, run)
    return "\n".join(lines)
