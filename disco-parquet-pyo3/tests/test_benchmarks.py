"""Every benchmark case runs and produces the right data, on a tiny table.

Guards the benchmarks in `benchmarks/` against rotting, and makes sure the libraries they compare do
the same work: each case's output is checked against what pyarrow reads from the fixtures.
"""

import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest

pa = pytest.importorskip("pyarrow")
pytest.importorskip("arro3.io")
pytest.importorskip("fsspec")
pytest.importorskip("aiohttp")

from benchmarks import plot_frontier  # noqa: E402
from benchmarks.__main__ import environment, parse_args, storages  # noqa: E402
from benchmarks.cases import Case, Unsupported, all_cases  # noqa: E402
from benchmarks.env import Env  # noqa: E402
from benchmarks.plot import Result, frontier, load, separated, show  # noqa: E402
from benchmarks.report import summarise  # noqa: E402
from benchmarks.verify import check  # noqa: E402

ARGS = parse_args(
    [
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
)
CASES = all_cases(storages(ARGS))


@pytest.fixture(scope="module")
def bench_env() -> Iterator[Env]:
    with tempfile.TemporaryDirectory() as root, environment(ARGS, Path(root)) as (env, _):
        yield env


@pytest.mark.parametrize("case", CASES, ids=[case.id for case in CASES])
def test_case(bench_env: Env, case: Case) -> None:
    # Unlike a benchmark worker, this interpreter runs other cases too.
    pool, threads = pa.default_memory_pool(), pa.cpu_count()
    try:
        prepared = case.prepare(bench_env, verify=True)
        for _ in range(2):  # a second run must work too: the benchmarks repeat every case
            if prepared.reset is not None:
                prepared.reset()
            check(case, prepared.run(), bench_env)
    except Unsupported:
        pytest.fail(f"{case.id} should not have been scheduled")
    finally:
        pa.set_cpu_count(threads)
        pa.set_memory_pool(pool)


def test_every_operation_and_library_is_covered() -> None:
    assert {case.operation for case in CASES} == {
        "read_file",
        "stream_file",
        "read_metadata",
        "read_columns",
        "read_row_group",
        "read_dataset",
        "read_small_files",
        "stream_dataset",
        "write_file",
        "write_dataset",
    }
    assert {case.library for case in CASES} == {
        "pyarrow",
        "pyarrow-system",
        "pyarrow-jemalloc",
        "pyarrow-lowmem",
        "arro3",
        "duckdb",
        "disco-parquet",
        "disco-parquet-lowmem",
    }


def test_only_what_a_library_cannot_do_is_left_out() -> None:
    kinds = {(c.operation, c.storage.split("+")[0], c.library) for c in CASES}
    missing = {
        (library, operation, kind)
        for operation, kind, _ in kinds
        for library in {c.library for c in CASES}
        if (operation, kind, library) not in kinds
    }
    memory = {"memory", "bytesio", "file", "pyfile"}
    assert missing == {("arro3", "read_row_group", kind) for kind in memory | {"local", "http", "s3"}} | {
        ("duckdb", "read_row_group", kind) for kind in memory
    } | {("duckdb", "write_file", "file"), ("duckdb", "write_file", "pyfile")}


def point(name: str, wall: float, cpu: float, rss: float) -> Result:
    return Result(name, dict(wall_s=wall, cpu_s=cpu, peak_mib=rss), [(wall, cpu, rss)] * 3)


def test_equal_points_and_near_ties_do_not_eliminate_each_other() -> None:
    a = point("pyarrow", 1, 1, 10)
    b = point("arro3", 1, 1, 10)
    c = point("disco-parquet", 1.01, 1, 9.9)
    group = [a, b, c]
    assert all(frontier(p, group) and not separated(p, group) for p in group)
    assert not frontier(point("pyarrow-system", 1, 1.1, 10), group)


def test_third_dimension_and_variant_threshold() -> None:
    base = point("pyarrow", 1, 1, 100)
    alt = point("pyarrow-system", 1.1, 1.1, 75)
    assert frontier(alt, [base, alt]) and show(alt, [base, alt])
    smaller_gain = point("pyarrow-system", 1.1, 1.1, 80)
    assert not show(smaller_gain, [base, smaller_gain])
    # Don't call a median advantage clear if the processes overlap.
    alt.samples[0] = (1.1, 1.1, 101)
    assert not separated(alt, [base, alt])
    assert not show(alt, [base, alt])


def test_trials_have_equal_weight_and_missing_ram_is_not_a_win() -> None:
    def trial(value: int, n: int, peak: int | None) -> dict[str, object]:
        return {"runs": [{"wall_s": value, "cpu_s": value, "rows": 100}] * n, "peak_mib": peak}

    row = {"case": "read_file/local/pyarrow", "trials": [trial(1, 5, 0), trial(2, 1, 2), trial(3, 1, 4)]}
    summary = summarise(row)
    assert summary is not None and summary["wall_s"] == 2 and summary["peak_mib"] == 2
    data = {
        "settings": {"trials": 3},
        "env": dict(num_rows=100, row_group_size=20, small_file_count=4, small_file_rows=5),
        "results": [row, row],
    }
    with pytest.raises(ValueError, match="Duplicate"):
        load(data)
    row["trials"] = [trial(1, 1, None)] * 3
    with pytest.raises(ValueError, match="missing RSS"):
        load(data)


@pytest.mark.parametrize("shape", ["wide", "text", "nested"])
def test_table_shapes(shape: str) -> None:
    """The other tables can be written and read back by every library, and have the projected columns."""
    args = parse_args(["--rows=3000", f"--table={shape}", "--row-group-size=1000", "--no-http", "--s3=none"])
    with tempfile.TemporaryDirectory() as root, environment(args, Path(root)) as (env, _):
        for case in all_cases(["local"]):
            prepared = case.prepare(env, verify=True)
            if prepared.reset is not None:
                prepared.reset()
            check(case, prepared.run(), env)


def test_frontier_plots(tmp_path: Path) -> None:
    """The committed charts are what the committed measurements give."""
    run = Path(plot_frontier.__file__).parent / "runs" / "2026-12-24"
    (tmp_path / "results.json").write_bytes((run / "results.json").read_bytes())
    plot_frontier.main(tmp_path)
    for path in run.glob("*.svg"):
        assert (tmp_path / path.name).read_text() == path.read_text()
