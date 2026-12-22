"""Measure every library's defaults across tasks, inputs and environments, for `benchmarks.plot_frontier`:

    python -m benchmarks.frontier RUN_DIRECTORY [SCENARIO ...]

Runs `python -m benchmarks` once per scenario and collects the measurements of every process in
`RUN_DIRECTORY/results.json`, replacing those of the scenarios given (default: all).

    python -m benchmarks.frontier RUN_DIRECTORY LABEL=PATH ...

measures only disco-parquet, in the builds installed below each PATH, oldest first.
"""

import json
import os
import platform
import subprocess
import sys
import tempfile
from importlib.metadata import version
from itertools import product
from pathlib import Path
from statistics import median
from typing import Any

# arro3 streams remote files through obstore with a request per small read, which takes up to a
# minute each: measured once, in `core`.
NO_REMOTE_ARRO3_STREAMS = r"^(?!stream_file/(s3|http)[^/]*/arro3)"
LOCAL_AND_S3 = NO_REMOTE_ARRO3_STREAMS + r".*/(local|s3|s3\+20ms)/"
LOCAL_AND_FAR = NO_REMOTE_ARRO3_STREAMS + r".*/(local|s3\+20ms)/"

# What differs from the defaults of `python -m benchmarks`: 2 M rows of 8 mixed columns in row
# groups of 131,072 rows, every storage and every CPU.
SCENARIOS: dict[str, list[str]] = {
    "core": [],
    "wide": ["--table=wide", "--rows=200000", "--row-group-size=50000", f"--filter={LOCAL_AND_S3}"],
    "text": ["--table=text", "--rows=500000", f"--filter={LOCAL_AND_S3}"],
    "nested": ["--table=nested", "--rows=500000", f"--filter={LOCAL_AND_S3}"],
    "small-row-groups": ["--row-group-size=16384", f"--filter={LOCAL_AND_FAR}"],
    "large-row-groups": ["--row-group-size=1000000", f"--filter={LOCAL_AND_FAR}"],
    "1-cpu": ["--cpus=1", f"--filter={LOCAL_AND_FAR}"],
    "2-cpus": ["--cpus=2", f"--filter={LOCAL_AND_FAR}"],
    "far-away": ["--rtt-ms=100", f"--filter={NO_REMOTE_ARRO3_STREAMS}.*/s3\\+100ms/", "--no-http"],
}
COMMON = ["--trials=3", "--repeat=3", "--max-seconds=10", "--libraries=disco-parquet,pyarrow,arro3,duckdb"]
# Where versions of disco-parquet are compared: the scenario whose arguments apply, and which cases.
VERSIONED = {"core": LOCAL_AND_S3, "small-row-groups": r"^stream_file/(s3|s3\+20ms)/"}


def trial(result: dict[str, Any]) -> dict[str, float]:
    runs = result["runs"]
    values = {key: median(run[key] for run in runs) for key in ("wall_s", "cpu_s")}
    first = [run["first_batch_s"] for run in runs if run["first_batch_s"] is not None]
    return values | {"peak_mib": result["peak_mib"]} | ({"first_batch_s": median(first)} if first else {})


def measure(args: list[str], path: str = "") -> dict[str, Any]:
    env = os.environ | ({"PYTHONPATH": f"{path}:{os.environ.get('PYTHONPATH', '')}"} if path else {})
    with tempfile.TemporaryDirectory() as scratch:
        command = [sys.executable, "-m", "benchmarks", *COMMON, *args, f"--out={scratch}"]
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL, env=env)
        raw: dict[str, Any] = json.loads((Path(scratch) / "results.json").read_text())
    return raw


def main(out: Path, names: list[str]) -> None:
    out.mkdir(parents=True, exist_ok=True)
    path = out / "results.json"
    data = json.loads(path.read_text()) if path.exists() else {"scenarios": {}}
    data["machine"] = {"cpus": os.cpu_count(), "processor": platform.processor(), "system": platform.platform()}
    data["versions"] = {name: version(name) for name in ("pyarrow", "arro3-io", "duckdb", "obstore", "fsspec")}
    data["revision"] = os.environ.get("REVISION", "")
    if names and "=" in names[0]:
        versions = [name.split("=", 1) for name in names]
        measured: dict[str, Any] = {label: {"cases": {}} for label, _ in versions}
        for turn in range(len(versions)):  # each is measured first, second, ... once, as machines drift
            for (label, build), (scenario, cases) in product(versions[turn:] + versions[:turn], VERSIONED.items()):
                only = ["--trials=1", "--libraries=disco-parquet", f"--filter={cases}"]
                for row in measure([*SCENARIOS[scenario], *only], build)["results"]:
                    key = f"{scenario}/{row['case']}"
                    measured[label]["cases"].setdefault(key, []).append(trial(row["trials"][0]))
        data["versions_measured"] = measured
        path.write_text(json.dumps(data, indent=1) + "\n")
        return
    for name in names or SCENARIOS:
        raw = measure(SCENARIOS[name])
        data["scenarios"][name] = {
            "args": SCENARIOS[name],
            "file_size": raw["env"]["file_size"],
            "cases": {row["case"]: [trial(result) for result in row["trials"]] for row in raw["results"]},
        }
        path.write_text(json.dumps(data, indent=1) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2:])
