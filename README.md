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

<img alt="Row groups are fetched ahead from any source, decoded in parallel and handed out as batches of your size to any Arrow library" src="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/pipeline.svg" width="100%">

- **Small footprint.** You choose the batch, row group and file sizes, and data can be larger than memory.
- **Everywhere.** Local files, S3, GCS, Azure, HTTP, `bytes` and Python file objects.
- **Order and types are kept.** Rows come back in the order they were written, and types only change if you ask.
- **Plays well with others.** Pass data to and from PyArrow, Polars, DuckDB and any other library that supports the
  [Arrow PyCapsule interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html).

## Benchmarks

Reading and writing 216 workloads: tables that are plain, wide, nested or full of text, on one to four CPUs, locally
and remotely. In none of them does another library do as well in time, CPU and memory at once.

<img alt="Time, CPU and memory of PyArrow, arro3 and DuckDB in every workload, relative to disco-parquet" src="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/frontier.svg" width="100%">

Compared with PyArrow, disco-parquet is faster in 202 workloads, needs less memory in 194 and less CPU in 188.

<img alt="Table of the time, CPU and memory PyArrow takes for each task, in multiples of disco-parquet" src="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/table.svg" width="100%">

It also keeps the number of calls low, which matters when each of them is slow. PyArrow needs even fewer for reading.

<img alt="Time against the number of calls on a slow Python file object" src="https://raw.githubusercontent.com/jonasdedden/disco-parquet/main/assets/calls.svg" width="100%">

**Where others win:**

- **PyArrow** is faster in 14 workloads, half of them with long text. It also needs less memory to read the metadata of
  local and HTTP files, and to write files with many columns.
- **arro3** needs less memory in 42 of its 54 workloads, but is slower in all of them.
- **DuckDB** writes a local file faster in 6 of 8 workloads, with 4 to 9 times the memory.

<details>
<summary>Setup</summary>

Measured at [`ef40100`](https://github.com/jonasdedden/disco-parquet/commit/ef40100) on 4 x86-64 cores running Linux,
against PyArrow 27.0.0, arro3 0.9.1 and DuckDB 2.0.1. Values are medians of three processes. Remote storage is a local
server with added latency. Memory is what a process grows by at its peak.

arro3 and DuckDB only run the workloads they support in the benchmarks. Three arro3 results are beyond 64×, and drawn
at the edge of the chart. The [benchmark report](https://github.com/jonasdedden/disco-parquet/pull/43) has the harness
and more charts, measured on a slightly older version.

</details>

## Documentation

The [documentation](https://jonasdedden.github.io/disco-parquet/) has the full
[API reference](https://jonasdedden.github.io/disco-parquet/dev/reference/disco/parquet/).
To use the core from Rust, see [`disco-parquet-core`](https://crates.io/crates/disco-parquet-core).

## Contributing

Issues and pull requests are welcome.
[CONTRIBUTING.md](https://github.com/jonasdedden/disco-parquet/blob/main/CONTRIBUTING.md) explains the setup.

## License

MIT or Apache-2.0, at your option.
