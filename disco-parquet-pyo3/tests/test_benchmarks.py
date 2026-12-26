"""The benchmarks run, and compare equal work: what each library reads or writes is checked against
what pyarrow reads from the fixtures, on a tiny table.
"""

import json
import tempfile
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pytest

from benchmarks.__main__ import cases_of, environment, main, parse_args, scenarios
from benchmarks.cases import LIBRARIES, OPERATIONS, Case, all_cases
from benchmarks.env import Env
from benchmarks.report import summarise
from benchmarks.scenarios import SCENARIOS
from benchmarks.verify import check

SMALL = [
    "--rows=5000",
    "--row-group-size=1000",
    "--batch-size=700",
    "--dataset-files=3",
    "--small-files=4",
    "--small-file-rows=100",
    "--rtt-ms=2",
    "--pyfile-delay-ms=0.2",
    "--s3=moto",
]
# Every library does every operation on one storage of each kind. Those left out differ only in how
# the source is opened, so there one library stands for all.
CASES = [
    case
    for case in all_cases(["local", "bytesio", "pyfile", "http", "s3"])
    # DuckDB would download its `httpfs` extension, and pyarrow-lowmem runs the same code as pyarrow.
    if not (case.library == "duckdb" and case.storage in ("http", "s3"))
    and not (case.library == "pyarrow-lowmem" and case.storage != "local")
] + [
    Case("read_file", storage, "disco-parquet")
    for storage in ("memory", "file", "pipe", "pyfile+0.2ms", "http+2ms", "s3+2ms")
]


@pytest.fixture(scope="module")
def bench_env() -> Iterator[Env]:
    with tempfile.TemporaryDirectory() as root, environment(parse_args(SMALL), Path(root)) as (env, _):
        yield env


def run_and_check(case: Case, env: Env) -> None:
    # Unlike a benchmark worker, this interpreter runs other cases too.
    pool, threads = pa.default_memory_pool(), pa.cpu_count()
    try:
        prepared = case.prepare(env, verify=True)
        for _ in range(2):  # a second run must work too: the benchmarks repeat every case
            if prepared.reset is not None:
                prepared.reset()
            check(case, prepared.run(), env)
    finally:
        pa.set_cpu_count(threads)
        pa.set_memory_pool(pool)


@pytest.mark.parametrize("case", CASES, ids=[case.id for case in CASES])
def test_case(bench_env: Env, case: Case) -> None:
    run_and_check(case, bench_env)


def test_every_operation_and_library_is_covered() -> None:
    assert {case.operation for case in CASES} == {operation.name for operation in OPERATIONS}
    assert {case.library for case in CASES} == set(LIBRARIES)


@pytest.mark.parametrize("shape", ["wide", "text", "nested"])
def test_table_shapes(shape: str) -> None:
    """The other tables can be written and read back by every library, and have the projected columns."""
    args = parse_args(["--rows=3000", f"--table={shape}", "--row-group-size=1000", "--no-http", "--s3=none"])
    with tempfile.TemporaryDirectory() as root, environment(args, Path(root)) as (env, _):
        for case in all_cases(["local"]):
            run_and_check(case, env)


def test_scenarios() -> None:
    selected = scenarios(["--scenario=all", "--rows=10", "--filter=/disco-parquet$"])
    assert list(selected) == list(SCENARIOS)
    for name, arguments in selected.items():
        args = parse_args(arguments)
        assert args.rows == 10  # the command line wins
        cases = cases_of(args)
        assert cases, name
        assert {case.library for case in cases} == {"disco-parquet"}  # but its filter only narrows
        assert len(cases) < len(cases_of(parse_args(arguments[:-1]))), name


def test_unknown_names_are_errors() -> None:
    for argument in ("--scenario=wdie", "--libraries=pyarow"):
        with pytest.raises(SystemExit):
            parse_args([argument])


def test_measuring(tmp_path: Path) -> None:
    """From the command line to the files: every run is kept, with the calls on Python file objects."""
    cases = "--filter=^(read_file/pyfile|stream_dataset/local)/(disco-parquet|arro3)$"
    main([*SMALL, "--no-http", "--s3=none", "--trials=2", "--repeat=2", cases, f"--out={tmp_path}"])
    run = json.loads((tmp_path / "results.json").read_text())["scenarios"]["custom"]
    assert set(run["cases"]) == {
        f"{operation}/{library}"
        for operation in ("read_file/pyfile", "stream_dataset/local")
        for library in ("disco-parquet", "arro3")
    }
    for case_id, trials in run["cases"].items():
        assert [len(trial["runs"]) for trial in trials] == [2, 2]
        for trial in trials:
            assert trial["wall_s"] > 0
            assert ("calls" in trial) == case_id.startswith("read_file/pyfile")
            assert ("first_batch_s" in trial) == case_id.startswith("stream_dataset")
    report = (tmp_path / "report.md").read_text()
    assert "5,000 rows × 8 columns" in report
    assert "| storage | arro3\\* | disco-parquet |" in report
    assert "\\* arro3 has no datasets" in report


def test_failures_are_reported(tmp_path: Path) -> None:
    only = ["--no-http", "--s3=none", "--filter=^read_file/local/pyarrow$", "--timeout=0.01"]
    with pytest.raises(SystemExit, match="failed"):
        main([*SMALL, *only, f"--out={tmp_path}"])
    assert "timed out" in (tmp_path / "report.md").read_text()


def test_summary() -> None:
    trials = [{"wall_s": wall, "cpu_s": 1.0, "peak_mib": peak} for wall, peak in ((1.0, 5.0), (9.0, None), (2.0, 7.0))]
    # Memory that one process did not tell is left out, rather than the median of the others.
    assert summarise(trials) == {"wall_s": 2.0, "cpu_s": 1.0}
    assert summarise([*trials, {"error": "failed"}]) is None
