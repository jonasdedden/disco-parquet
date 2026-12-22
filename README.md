<p align="center">
  <img alt="disco-parquet: fast Parquet for Python and Rust, with a small memory footprint" src="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/banner.svg" width="100%">
</p>

<p align="center">
  <a href="https://pypi.org/project/disco-parquet/"><img alt="PyPI" src="https://img.shields.io/pypi/v/disco-parquet?logo=pypi&logoColor=white&color=2370cd"></a>
  <a href="https://crates.io/crates/disco-parquet-core"><img alt="crates.io" src="https://img.shields.io/crates/v/disco-parquet-core?logo=rust&color=e76624"></a>
  <a href="https://github.com/jonasdedden/disco-parquet/blob/main/disco-parquet-pyo3/pyproject.toml"><img alt="Python" src="https://img.shields.io/python/required-version-toml?tomlFilePath=https%3A%2F%2Fraw.githubusercontent.com%2Fjonasdedden%2Fdisco-parquet%2Fmain%2Fdisco-parquet-pyo3%2Fpyproject.toml&logo=python&logoColor=white"></a>
  <a href="https://github.com/jonasdedden/disco-parquet/blob/main/Cargo.toml"><img alt="MSRV" src="https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Fjonasdedden%2Fdisco-parquet%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&logo=rust&color=6a4ce2"></a>
  <a href="#license"><img alt="License: MIT or Apache-2.0" src="https://img.shields.io/badge/license-MIT%20or%20Apache--2.0-008a17"></a>
  <br>
  <a href="https://github.com/jonasdedden/disco-parquet/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/jonasdedden/disco-parquet/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="https://jonasdedden.github.io/disco-parquet/"><img alt="Documentation" src="https://img.shields.io/badge/docs-github.io-2370cd"></a>
  <a href="https://mypy.readthedocs.io/en/stable/command_line.html#cmdoption-mypy-strict"><img alt="Types: mypy --strict" src="https://img.shields.io/static/v1?label=types&message=mypy%20--strict&color=2a6db2"></a>
  <a href="https://github.com/astral-sh/ruff"><img alt="Ruff" src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json"></a>
  <a href="https://github.com/astral-sh/uv"><img alt="uv" src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json"></a>
</p>

**disco-parquet** reads and writes Parquet files and datasets, locally and in the cloud.
It is a Python package written in Rust, on top of [arrow-rs](https://github.com/apache/arrow-rs).

```sh
pip install disco-parquet
```

## Quick start

```python
import pyarrow as pa
from disco.parquet import ParquetDataset, ParquetDatasetWriter, ParquetFile, ParquetFileWriter

table = pa.table({"id": range(100_000), "name": ["disco"] * 100_000})

# Write a file and read it back
with ParquetFileWriter("dance.parquet", table.schema) as writer:
    writer.write(table)

assert ParquetFile("dance.parquet").read() == table

# Split a table into files of 25,000 rows, then stream them in batches of 1,000
with ParquetDatasetWriter("dances/", table.schema, target_rows_per_file=25_000) as writer:
    writer.write(table)

for batch in ParquetDataset("dances/").read_row_batches(batch_size=1_000):
    ...
```

S3, GCS and Azure URLs work wherever a path does:

```python
file = ParquetFile("s3://bucket/dance.parquet", storage_options={"aws_region": "eu-west-1"})
names = file.read(column_names=["name"])
```

## Why disco-parquet?

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/pipeline-dark.svg">
  <img alt="Row groups are fetched ahead from any source, decoded in the background and handed out as batches of your size to any Arrow library" src="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/pipeline-light.svg" width="100%">
</picture>

- **Small footprint.** You choose the batch, row group and file sizes, and data can be larger than memory.
- **Everywhere.** Local files, S3, GCS, Azure, HTTP, `bytes` and Python file objects.
- **Order and types are kept.** Rows come back in the order they were written, and types only change if you ask.
- **Plays well with others.** Pass data to and from PyArrow, Polars, DuckDB and any other library that supports the
  [Arrow PyCapsule interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html).

## Benchmarks

Across 29 workloads, disco-parquet is faster than PyArrow in 24, uses less memory in 26 and less CPU time in 28.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/memory-dark.svg">
  <img alt="Time against peak memory for six workloads: disco-parquet, PyArrow and arro3" src="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/memory-light.svg" width="100%">
</picture>

Less CPU time leaves more of the machine for your own code:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/cpu-dark.svg">
  <img alt="Time against CPU-seconds for six workloads: disco-parquet, PyArrow and arro3" src="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/cpu-light.svg" width="100%">
</picture>

Every call to a slow file object costs time. To write a file, disco-parquet makes 92 calls and PyArrow 1,968. PyArrow
reads with even fewer calls, 4 instead of 17:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/calls-dark.svg">
  <img alt="Time against the number of read or write calls on a Python file object: disco-parquet, PyArrow and arro3" src="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/calls-light.svg" width="100%">
</picture>

**Where others win:** PyArrow streams a local file and reads a single local row group faster, using 5 to 9 times the
memory. arro3 needs a third less memory to write a file, but takes three times as long.

<details>
<summary>Setup</summary>
<br>

- **Data:** one 90 MiB Snappy file with 2 million rows, 8 columns and row groups of 131,072 rows.
- **Machine:** 4 vCPUs (Intel Xeon, 2.30 GHz). S3 is a local server with 20 ms of added round-trip time.
- **Versions:** disco-parquet at `72692b4`, PyArrow 26.0.1, arro3 0.9.1. arro3 is missing where it lacks the feature.
- **Method:** the median of 3 fresh processes with up to 3 runs each. Memory is the peak growth during the runs.
- **Other settings:** other allocators and a single thread for PyArrow, and the lowest memory limits for disco-parquet.

The numbers for all workloads are in
[`benchmarks.json`](https://github.com/jonasdedden/disco-parquet/blob/main/assets/benchmarks.json). The harness is on the
[`bench/frontier-audit`](https://github.com/jonasdedden/disco-parquet/tree/bench/frontier-audit/disco-parquet-pyo3/benchmarks)
branch.

</details>

## Documentation

The [documentation](https://jonasdedden.github.io/disco-parquet/) has the full
[API reference](https://jonasdedden.github.io/disco-parquet/dev/reference/disco/parquet/).
To use the core from Rust, see [`disco-parquet-core`](https://crates.io/crates/disco-parquet-core).

## Contributing

Issues and pull requests are welcome.
[CONTRIBUTING.md](https://github.com/jonasdedden/disco-parquet/blob/main/CONTRIBUTING.md) explains the setup.

## License

[MIT](https://github.com/jonasdedden/disco-parquet/blob/main/LICENSE-MIT) or
[Apache-2.0](https://github.com/jonasdedden/disco-parquet/blob/main/LICENSE-APACHE), at your option.
