# disco-parquet Tech Docs

This is a Python package written in Rust offering readers, writers and miscellaneous other tooling for Parquet data
(both individual files as well as datasets).

It builds on the [Apache Arrow](https://arrow.apache.org/docs/index.html) framework and specifically the
[arrow-rs crate](https://docs.rs/crate/arrow/latest) ([GitHub](https://github.com/apache/arrow-rs)).

### Documentation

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
- Basic statistic modules (`disco.parquet.Parquet[File/Dataset].column_statistics`) for retrieving line, byte or UTF-8
  character counts.
    - These work by applying Rust-based and efficient compute kernels on the Arrow arrays that columns are represented
      by. This is done both with
      upstream [arrow compute kernels](https://docs.rs/arrow/latest/arrow/compute/index.html),
      if available and suitable for our needs, or custom tuned ones. The results of these compute kernels is then
      extrapolated to the estimated total number of rows of the entire dataset.

## General vision

#### Resource footprint

The main intention of this package is to be as small as possible in terms of the resource footprint, specifically RAM
consumption. A problem with the upstream `pyarrow` package is that it is pretty opinionated about how to use the
available RAM and also suffers from a surprising amount of memory leaks. Much importance is given to never hold more
data in RAM than absolutely necessary and only if not doing it would inflict not acceptable performance drawbacks.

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
