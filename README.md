# disco-parquet

[![CI](https://github.com/jonasdedden/disco-parquet/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/jonasdedden/disco-parquet/actions/workflows/ci.yml)
[![Documentation](https://img.shields.io/badge/docs-github.io-blue.svg)](https://jonasdedden.github.io/disco-parquet/)
[![Python](https://img.shields.io/python/required-version-toml?tomlFilePath=https%3A%2F%2Fraw.githubusercontent.com%2Fjonasdedden%2Fdisco-parquet%2Fmain%2Fdisco-parquet-pyo3%2Fpyproject.toml)](https://github.com/jonasdedden/disco-parquet/blob/main/disco-parquet-pyo3/pyproject.toml)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Fjonasdedden%2Fdisco-parquet%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&logo=rust)](https://github.com/jonasdedden/disco-parquet/blob/main/Cargo.toml)
[![Types: mypy --strict](https://img.shields.io/static/v1?label=types&message=mypy%20--strict&color=2a6db2)](https://mypy.readthedocs.io/en/stable/command_line.html#cmdoption-mypy-strict)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![uv](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/uv/main/assets/badge/v0.json)](https://github.com/astral-sh/uv)

This is a Python package written in Rust offering readers, writers and miscellaneous other tooling for Parquet data
(both individual files as well as datasets).

It builds on the [Apache Arrow](https://arrow.apache.org/docs/index.html) framework and specifically the
[arrow-rs crate](https://docs.rs/crate/arrow/latest) ([GitHub](https://github.com/apache/arrow-rs)).

### Documentation

The documentation is published at <https://jonasdedden.github.io/disco-parquet/>, with the
[API reference](https://jonasdedden.github.io/disco-parquet/dev/reference/disco/parquet/) for every class and
function of `disco.parquet`. It is generated from the docstrings, which are also what your editor shows. To build it
locally, run `just docs` or `just docs-serve` in `disco-parquet-pyo3/`.

## Features

- Readers for parquet files (`disco.parquet.ParquetFile`) and datasets (`disco.parquet.ParquetDataset`).
    - The readers provide the functionality to tune the number of rows that are to be read per each `RecordBatch` down
      to the fundamental lower limit, the [data page size](https://parquet.apache.org/docs/file-format/configurations/).
      This differs from, for example, the upstream `pyarrow` readers, where the smallest unit that can be read is always
      an entire row group, which can be hundreds of thousands or even millions of rows, which can lead to a
      significant memory footprint.
- Writers for parquet files (`disco.parquet.ParquetFileWriter`) and datasets (`disco.parquet.ParquetDatasetWriter`).
    - Much attention has been given to the size of row groups and files that can be written by these writers to make
      this very configurable and un-opinionated from our side. The underlying implementation will always try to respect
      the given constraints, either by buffering the input if the `RecordBatch` is too small, or by splitting and
      distributing the `RecordBatch` over many row groups and/or files if the input is too large.

## General vision

#### Resource footprint

The main intention of this package is to be as small as possible in terms of the resource footprint, specifically RAM
consumption. A problem with the upstream `pyarrow` package is that it is pretty opinionated about how to use the
available RAM and also suffers from a surprising amount of memory leaks. Much importance is given to never hold more
data in RAM than absolutely necessary and only if not doing it would inflict not acceptable performance drawbacks.

For the same reason the extension uses the system allocator. Built from source with
`maturin build --release --features mimalloc` (in `disco-parquet-pyo3/`), it allocates with mimalloc instead: whole-file
reads take up to a quarter less time, at 1.5 to 2.5 times the peak memory.

#### Correctness

Although we can't guarantee perfectness, we try to strive for seamless and fully correct roundtrips of data between
Python <-> parquet. This for example includes always preserving correct order of rows, even in Parquet dataset
applications, where other libraries tend to loosen guarantees of correctly ordered data to enable performance
improvements. Moreover, we try to preserve data & schema information as much as possible and never up- or downcast data
or types without the users specific wish.

#### Performance

Performance is not our highest importance right now, (for example, we're mostly single-threaded on reads & writes),
although it is on our agenda to provide multithreaded and async interfaces which should provide much more performance
(ideally similar or greater than `pyarrow`). If performance is of high importance and people can be fine with using more
resources, upstream libraries such as [Dask](https://www.dask.org/) (Python/Pandas), [Ray](https://www.ray.io/) (
Python/C++),
[Datafusion](https://datafusion.apache.org/) (Rust/arrow-rs) or [Daft](https://www.getdaft.io/) (Rust/arrow-rs on Ray)
are probably better choices.

#### Independence from `pyarrow` and supporting the PyCapsule interface

While we right now are hardcoded to `pyarrow.RecordBatch` as our main means for input and output interactions with
Python, in the long term we aim to support the general
[PyCapsule interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html),
which would allow us to interact with a broad array of other tools and frameworks (notable mentions are
`numpy`, `pandas`, `polars` and others) without having to do a roundtrip through `pyarrow`.

## Example usage

```python
from pathlib import Path

import pyarrow

from disco.parquet import ParquetFileWriter, ParquetFile

schema = pyarrow.schema(
    [
        pyarrow.field("A", type=pyarrow.string()),
    ]
)

batch = pyarrow.RecordBatch.from_pylist(
    [
        {"A": "Hello world."},
        {"A": "This is great!"}
    ],
    schema=schema,
)

path = Path("test.parquet")

with ParquetFileWriter(path, schema) as writer:
    writer.write_batch(batch)

assert ParquetFile(path).read_row_group(0) == pyarrow.Table.from_batches([batch])
```
