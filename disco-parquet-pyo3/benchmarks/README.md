# Benchmarks

`just bench` compares disco-parquet with [PyArrow](https://arrow.apache.org/docs/python/parquet.html),
[arro3](https://kylebarron.dev/arro3/) and [DuckDB](https://duckdb.org/docs/stable/clients/python/overview): wall
time, CPU time, peak memory, time to the first batch and calls on Python file objects.

```sh
just bench                                 # the default table on every storage
just bench --rows 500000 --repeat 3        # smaller and quicker
just bench --filter '^read_file/(local|s3)' --libraries disco-parquet,pyarrow
just bench --filter 's3\+' --rtt-ms 5,50   # only S3 behind latency, at two round-trip times
just bench --scenario wide,busy            # presets for other inputs and environments
just bench --scenario all                  # all of them, about two and a half hours
just bench --scenario all --list           # the cases, without running them
```

Each run writes `report.md` and `results.json`, which holds every single measurement, to a new directory in
`benchmarks/results/`. Git ignores it: please don't commit results.

## Cases

A case is an operation on a storage by a library, such as `read_file/s3+20ms/pyarrow`.

- **Operations**: read or stream a file or a dataset, read 100 small files, 2 columns, one row
  group or the footer, and write a file or a dataset.
- **Scenarios**, in [scenarios.py](scenarios.py): 100 columns, long text, nested types, other row group sizes, 8M rows,
  fewer CPUs, more latency, and another Python thread that never pauses. Arguments given as well win over those of the
  scenario, and `--filter` narrows its cases.

| Storage | What it is |
|---|---|
| `local` | a file path |
| `memory`, `bytesio` | the file's bytes in memory, as they are or in an `io.BytesIO` |
| `file`, `pipe` | a file from `open()`, and a pipe, which cannot seek |
| `pyfile`, `pyfile+Nms` | a file object written in Python, which sleeps N ms per call (`--pyfile-delay-ms`) |
| `http`, `http+Nms` | a local HTTP server, behind a proxy that adds N ms of round-trip time (`--rtt-ms`) |
| `s3`, `s3+Nms` | the same with a local S3 server (`--s3`) |

The S3 server is [versitygw](https://github.com/versity/versitygw), from the `PATH`, from `VERSITYGW` or in a podman or
docker container. Without any of them it is moto, which is made for tests, not for speed.

## Libraries

Every library does what it can do with a few plain calls, all in [libraries.py](libraries.py), with snappy compression,
the same row group and batch sizes, and otherwise its defaults. Clients of remote storage are created inside the timed
code.

- **PyArrow** reads HTTP through fsspec, as it has no HTTP file system of its own.
- **arro3** streams remote files through obstore, and files for S3 are encoded in memory and then uploaded. It has no
  datasets, no column selection and no metadata but the schema. Our code does the rest, and the report marks those
  cases. It cannot select row groups.
- **DuckDB** uses its `httpfs` extension for HTTP and S3, which it downloads the first time. Its cache of file contents
  is off. It cannot select row groups of file objects, nor write to them, except for a `BytesIO`.
- **`disco-parquet-lowmem`** and **`pyarrow-lowmem`** are set up for less memory: see `DiscoLowMemory` and
  `PyArrowLowMemory` in [libraries.py](libraries.py).

`tests/test_benchmarks.py` runs every operation of every library on a tiny table and checks the data against PyArrow.

## How it is measured

- Every case runs in a fresh process, with a warm-up and up to `--repeat` timed runs. `--trials` repeats that in more
  processes, in another random order each. The report shows the median of the processes' medians.
- Peak memory is the growth of the resident set above the prepared process, over the warm-up and all runs (Linux only).
  Tables to write are memory-mapped before, so they don't count.
- CPU time is that of the measured process, without servers and proxies.

Keep in mind:

- Everything runs on one machine. Local reads come from the page cache, and the proxy adds latency but neither limits
  bandwidth nor loses packets. Compare the libraries with each other, not the numbers with a real network.
- The HTTP server and the proxy are written in Python, which bounds the throughput.
- Differences of a few percent, or of a few MiB, mean little.
