"""Compare disco-parquet with pyarrow, arro3 and DuckDB: `python -m benchmarks --help`."""

import argparse
import json
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from datetime import datetime
from pathlib import Path
from statistics import median
from typing import Any

import pyarrow.ipc

from benchmarks.cases import OPERATIONS, Case, all_cases
from benchmarks.data import SHAPES, make_table, write_fixtures
from benchmarks.env import Env
from benchmarks.libraries import LIBRARIES
from benchmarks.report import machine, render, revision, versions
from benchmarks.scenarios import COMMON, SCENARIOS
from benchmarks.servers import latency_proxies, python_server, s3_client, s3_server, upload_directory


def _floats(text: str) -> list[float]:
    return [float(part) for part in text.split(",") if part.strip()]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m benchmarks", description=__doc__)
    parser.add_argument(
        "--scenario", default="", help=f"comma-separated presets of the arguments below, or all: {', '.join(SCENARIOS)}"
    )
    parser.add_argument("--rows", type=int, default=2_000_000, help="rows of the table (default: %(default)s)")
    parser.add_argument("--table", choices=list(SHAPES), default="mixed", help="(default: %(default)s)")
    parser.add_argument("--cpus", type=int, help="CPUs the measured process may use (default: all; Linux only)")
    parser.add_argument("--busy", action="store_true", help="keep another Python thread of the process busy")
    parser.add_argument("--row-group-size", type=int, default=128 * 1024, help="(default: %(default)s)")
    parser.add_argument("--batch-size", type=int, default=64 * 1024, help="(default: %(default)s)")
    parser.add_argument("--dataset-files", type=int, default=8, help="files of the dataset (default: %(default)s)")
    parser.add_argument(
        "--small-files", type=int, default=100, help="files of the small-file dataset (default: %(default)s)"
    )
    parser.add_argument("--small-file-rows", type=int, default=1_000, help="rows per small file (default: %(default)s)")
    parser.add_argument(
        "--rtt-ms", default="20", help="comma-separated round-trip times to add to HTTP and S3 (default: %(default)s)"
    )
    parser.add_argument(
        "--pyfile-delay-ms",
        default="1",
        help="comma-separated per-call delays of a Python file-like (default: %(default)s)",
    )
    parser.add_argument(
        "--s3",
        choices=["auto", "versitygw", "moto", "none"],
        default="auto",
        help="S3 server: versitygw (from PATH, or in a podman or docker container), moto in a process, or none; "
        "auto takes versitygw if it is available (default: %(default)s)",
    )
    parser.add_argument("--no-http", action="store_true", help="skip the HTTP storages")
    parser.add_argument("--repeat", type=int, default=5, help="timed runs per case (default: %(default)s)")
    parser.add_argument("--trials", type=int, default=1, help="independent worker processes per case")
    parser.add_argument(
        "--max-seconds", type=float, default=30, help="stop repeating a case after this long, once it has a run"
    )
    parser.add_argument("--timeout", type=float, default=900, help="give up on a case after this long")
    parser.add_argument(
        "--filter",
        action="append",
        default=[],
        help="only cases whose id (operation/storage/library) matches this regex; all of them if repeated",
    )
    parser.add_argument("--operations", default=",".join(op.name for op in OPERATIONS), help="comma-separated")
    parser.add_argument("--libraries", default=",".join(LIBRARIES), help="comma-separated")
    parser.add_argument("--out", type=Path, help="(default: a new directory in benchmarks/results)")
    parser.add_argument("--list", action="store_true", help="only list the cases")
    args = parser.parse_args(argv)
    if args.trials < 1 or args.repeat < 1:
        parser.error("--trials and --repeat must be positive")
    for name, known in (("scenario", {"all", *SCENARIOS}), ("libraries", LIBRARIES)):
        if unknown := {part for part in getattr(args, name).split(",") if part} - set(known):
            parser.error(f"unknown {name}: {', '.join(sorted(unknown))}")
    return args


def scenarios(argv: list[str]) -> dict[str, list[str]]:
    """The arguments of every scenario asked for, or those given as the scenario `custom`."""
    names = [name for name in parse_args(argv).scenario.split(",") if name]
    if "all" in names:
        names = list(SCENARIOS)
    return {name: [*COMMON, *SCENARIOS[name], *argv] for name in names} or {"custom": argv}


def storages(args: argparse.Namespace) -> list[str]:
    names = ["local", "memory", "bytesio", "file", "pipe", "pyfile"]
    names += [f"pyfile+{delay:g}ms" for delay in _floats(args.pyfile_delay_ms)]
    for remote, enabled in (("http", not args.no_http), ("s3", args.s3 != "none")):
        if enabled:
            names += [remote] + [f"{remote}+{rtt:g}ms" for rtt in _floats(args.rtt_ms)]
    return names


def cases_of(args: argparse.Namespace) -> list[Case]:
    operations, libraries = args.operations.split(","), args.libraries.split(",")
    return [
        case
        for case in all_cases(storages(args))
        if case.operation in operations
        and case.library in libraries
        and all(re.search(pattern, case.id) for pattern in args.filter)
    ]


@contextmanager
def environment(args: argparse.Namespace, root: Path) -> Iterator[tuple[Env, dict[str, Any]]]:
    """Write the fixtures and start the servers; yields the environment for the workers, and what else
    there is to know about the fixtures."""
    data_dir, work_dir = root / "data", root / "work"
    data_dir.mkdir(parents=True)
    work_dir.mkdir()
    sys.stderr.write(f"Writing fixtures of {args.rows:,} rows to {data_dir}\n")
    table = make_table(args.rows, args.table)
    # Identical batches for every writer, with no Parquet decode inside the worker.
    with pyarrow.ipc.new_file(str(work_dir / "input.arrow"), table.schema) as writer:
        writer.write_table(table, max_chunksize=args.row_group_size)
    layout = write_fixtures(
        data_dir,
        table,
        dataset_files=args.dataset_files,
        small_files=args.small_files,
        small_file_rows=args.small_file_rows,
        row_group_size=args.row_group_size,
    )
    env = Env(
        data_dir=str(data_dir),
        work_dir=str(work_dir),
        file=layout.file,
        dataset=layout.dataset,
        small_files=layout.small_files,
        num_rows=args.rows,
        row_group_size=args.row_group_size,
        batch_size=args.batch_size,
        busy=args.busy,
        dataset_files=args.dataset_files,
        pyfile_delays_ms={"pyfile": 0.0} | {f"pyfile+{d:g}ms": d for d in _floats(args.pyfile_delay_ms)},
    )
    facts: dict[str, Any] = {"columns": table.num_columns, "file_size": (data_dir / layout.file).stat().st_size}
    rtts = _floats(args.rtt_ms)
    with ExitStack() as stack:
        if not args.no_http:
            port = stack.enter_context(python_server("http_server", str(data_dir)))
            env.http = stack.enter_context(latency_proxies({"http": f"http://127.0.0.1:{port}"}, rtts))
        if args.s3 != "none":
            endpoint, kind = stack.enter_context(s3_server(args.s3, env.s3_access_key, env.s3_secret_key))
            facts["s3_server"] = kind
            sys.stderr.write(f"Uploading fixtures to {kind} at {endpoint}\n")
            client = s3_client(endpoint, env.s3_access_key, env.s3_secret_key, env.s3_region)
            upload_directory(client, env.bucket, data_dir)
            env.s3 = stack.enter_context(latency_proxies({"s3": endpoint}, rtts))
        yield env, facts


def run_case(case: Case, env_file: Path, args: argparse.Namespace) -> dict[str, Any]:
    """The medians and every run of the case in a new process, or its `error`."""
    limits = [str(args.repeat), str(args.max_seconds)]
    command = [sys.executable, "-m", "benchmarks.worker", case.id, str(env_file), *limits]
    if args.cpus:
        # Only the worker: the servers it talks to would not run on the same machine either.
        command = ["taskset", "-c", f"0-{args.cpus - 1}", *command]
    try:
        process = subprocess.run(
            command, capture_output=True, text=True, timeout=args.timeout, cwd=Path(__file__).parent.parent, check=False
        )
    except subprocess.TimeoutExpired:
        return {"error": f"timed out after {args.timeout:g} s"}
    lines = process.stdout.strip().splitlines()
    if process.returncode != 0 or not lines:
        return {"error": f"exit code {process.returncode}\n{process.stderr[-4000:]}"}
    result: dict[str, Any] = json.loads(lines[-1])
    if "error" in result:
        return result
    medians = {}
    for key in ("wall_s", "cpu_s", "first_batch_s", "calls"):
        if values := [run[key] for run in result["runs"] if run[key] is not None]:
            medians[key] = median(values)
    return medians | result


def run_scenario(name: str, argv: list[str]) -> dict[str, Any]:
    args = parse_args(argv)
    cases = cases_of(args)
    measured: dict[str, list[dict[str, Any]]] = {case.id: [] for case in cases}
    # Interleave independent trials, not different libraries in the same process.
    order = [case for trial in range(args.trials) for case in random.Random(trial).sample(cases, len(cases))]
    root = Path(tempfile.mkdtemp(prefix="disco-bench-"))
    try:
        with environment(args, root) as (env, facts):
            env_file = root / "env.json"
            env_file.write_text(env.to_json())
            for index, case in enumerate(order, 1):
                started = time.perf_counter()
                result = run_case(case, env_file, args)
                measured[case.id].append(result)
                status = "error" if "error" in result else "ok"
                seconds = time.perf_counter() - started
                sys.stderr.write(f"[{name} {index}/{len(order)}] {case.id}: {status} ({seconds:.1f} s)\n")
    finally:
        shutil.rmtree(root, ignore_errors=True)
    kept = ("table", "rows", "row_group_size", "batch_size", "dataset_files", "small_files", "small_file_rows")
    settings = {key: getattr(args, key) for key in (*kept, "cpus", "busy", "trials", "repeat")}
    return {"args": argv, "settings": settings, **facts, "cases": measured}


def main(argv: list[str] | None = None) -> None:
    argv = sys.argv[1:] if argv is None else argv
    args = parse_args(argv)
    selected = scenarios(argv)
    cases = {name: cases_of(parse_args(arguments)) for name, arguments in selected.items()}
    if args.list:
        sys.stdout.write("".join(f"{name}: {case.id}\n" for name in cases for case in cases[name]))
        return
    if not any(cases.values()):
        raise SystemExit("No case matches")
    out: Path = args.out or Path(__file__).parent / "results" / f"{datetime.now():%Y-%m-%dT%H-%M-%S}"
    out.mkdir(parents=True, exist_ok=True)
    data: dict[str, Any] = {"machine": machine(), "versions": versions(), "revision": revision(), "scenarios": {}}
    failed = False
    for name, arguments in selected.items():
        if not cases[name]:
            continue
        run = data["scenarios"][name] = run_scenario(name, arguments)
        failed |= any("error" in trial for trials in run["cases"].values() for trial in trials)
        # After every scenario, as all of them take hours.
        (out / "results.json").write_text(json.dumps(data, indent=1) + "\n")
        (out / "report.md").write_text(render(data))
    sys.stdout.write(f"{out / 'report.md'}\n{out / 'results.json'}\n")
    if failed:
        raise SystemExit("Some cases failed: see the errors in the report")


if __name__ == "__main__":
    main()
