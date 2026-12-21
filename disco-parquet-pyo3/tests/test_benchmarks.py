"""Every benchmark case runs and produces the right data, on a tiny table.

Guards the benchmarks in `benchmarks/` against rotting, and makes sure the libraries they compare do
the same work: each case's output is checked against what pyarrow reads from the fixtures.
"""

import tempfile
from collections.abc import Iterator
from pathlib import Path

import pytest

pytest.importorskip("arro3.io")
pytest.importorskip("obstore")
pytest.importorskip("fsspec")
pytest.importorskip("aiohttp")

from benchmarks.__main__ import environment, parse_args, storages  # noqa: E402
from benchmarks.cases import Case, Unsupported, all_cases  # noqa: E402
from benchmarks.env import Env  # noqa: E402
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
    try:
        prepared = case.prepare(bench_env, verify=True)
    except Unsupported:
        pytest.skip("the library has no API for this")
    for _ in range(2):  # a second run must work too: the benchmarks repeat every case
        if prepared.reset is not None:
            prepared.reset()
        check(case, prepared.run(), bench_env)


def test_every_operation_and_library_is_covered() -> None:
    assert {case.operation for case in CASES} == {
        "read_file",
        "stream_file",
        "read_metadata",
        "read_columns",
        "read_row_group",
        "read_dataset",
        "read_small_files",
        "write_file",
        "write_dataset",
    }
    assert {case.library for case in CASES} == {
        "pyarrow",
        "pyarrow-system",
        "pyarrow-jemalloc",
        "pyarrow-lowmem",
        "arro3",
        "disco-parquet",
        "disco-parquet-lowmem",
    }
