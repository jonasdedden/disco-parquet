# disco-parquet vs. pyarrow vs. arro3

- Machine: Intel(R) Core(TM) Ultra 7 258V, 8 logical CPUs, Linux 7.3.7-2-cachyos
- Python 3.12.13; disco-parquet 0.1.0, pyarrow 26.0.1, arro3-io 0.9.1, obstore 0.12.1, fsspec 2026.9.0
- Data: 2,000,000 rows × 8 columns, 90.2 MiB as one snappy file written by pyarrow, row groups of 131,072 rows, batches of 65,536 rows; a dataset of 32 such files; 500 small files of 1,000 rows
- S3 server: versitygw; HTTP server: Python `http.server` with `sendfile`; `+Nms` adds N ms of round-trip time through a delay-line proxy; `pyfile+Nms` sleeps N ms per call of a Python file-like
- Median of 5 runs after a warm-up run, each case in a fresh process

Times are wall-clock; the fastest library is in bold, the others are relative to it. — means the library has no API for it.

## `read_dataset`: Read a dataset of several large files into one table

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | **34.5 ms** | — | — | 153 ms (4.42×) | 110 ms (3.19×) | 36.0 ms (1.04×) | 95.2 ms (2.76×) |
| s3 | 71.0 ms (1.58×) | — | — | 169 ms (3.75×) | **44.9 ms** | 46.2 ms (1.03×) | 214 ms (4.76×) |
| s3+20ms | 604 ms (3.48×) | — | — | 601 ms (3.46×) | **173 ms** | 202 ms (1.16×) | 1.79 s (10.34×) |

## `read_small_files`: Read a dataset of many small files into one table

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 60.0 ms (1.93×) | — | — | 119 ms (3.85×) | 57.9 ms (1.87×) | **31.0 ms** | 59.1 ms (1.91×) |
| s3 | 282 ms (6.74×) | — | — | 260 ms (6.21×) | 139 ms (3.33×) | **41.9 ms** | 207 ms (4.95×) |
| s3+20ms | 6.36 s (28.34×) | — | — | 6.47 s (28.86×) | 240 ms (1.07×) | **224 ms** | 11.9 s (53.11×) |

## `write_dataset`: Write a table as a dataset of several files

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | error | — | — | error | **464 ms** | error | error |
| s3 | error | — | — | error | **726 ms** | error | error |
| s3+20ms | error | — | — | error | **1.85 s** | error | error |

## All measurements

MB/s relates the size of the one-file fixture to the median time (the dataset holds the same data). CPU is process CPU time over wall time: above 1 means several threads were busy. Peak memory is the growth of the resident set during a run. Calls are read or write calls on a Python file-like.

| case | median | min | MB/s | CPU/wall | first batch | peak MiB | calls | runs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `read_dataset/local/pyarrow` | 34.5 ms | 33.4 ms | 2739 | 6.22 |  | 428 |  | 5 |
| `read_dataset/local/pyarrow-lowmem` | 153 ms | 152 ms | 619 | 1.09 |  | 198 |  | 5 |
| `read_dataset/local/arro3` | 110 ms | 105 ms | 859 | 1.00 |  | 197 |  | 5 |
| `read_dataset/local/disco-parquet` | 36.0 ms | 34.0 ms | 2628 | 3.43 |  | 240 |  | 5 |
| `read_dataset/local/disco-parquet-lowmem` | 95.2 ms | 94.0 ms | 993 | 0.94 |  | 203 |  | 5 |
| `read_dataset/s3/pyarrow` | 71.0 ms | 68.8 ms | 1332 | 3.61 |  | 429 |  | 5 |
| `read_dataset/s3/pyarrow-lowmem` | 169 ms | 166 ms | 561 | 1.25 |  | 199 |  | 5 |
| `read_dataset/s3/arro3` | 44.9 ms | 42.3 ms | 2106 | 4.02 |  | 292 |  | 5 |
| `read_dataset/s3/disco-parquet` | 46.2 ms | 44.9 ms | 2048 | 3.86 |  | 303 |  | 5 |
| `read_dataset/s3/disco-parquet-lowmem` | 214 ms | 206 ms | 442 | 0.74 |  | 254 |  | 5 |
| `read_dataset/s3+20ms/pyarrow` | 604 ms | 583 ms | 157 | 0.50 |  | 410 |  | 5 |
| `read_dataset/s3+20ms/pyarrow-lowmem` | 601 ms | 593 ms | 157 | 0.38 |  | 193 |  | 5 |
| `read_dataset/s3+20ms/arro3` | 173 ms | 157 ms | 545 | 1.10 |  | 320 |  | 5 |
| `read_dataset/s3+20ms/disco-parquet` | 202 ms | 179 ms | 469 | 0.92 |  | 301 |  | 5 |
| `read_dataset/s3+20ms/disco-parquet-lowmem` | 1.79 s | 1.77 s | 53 | 0.13 |  | 266 |  | 5 |
| `read_small_files/local/pyarrow` | 60.0 ms | 58.4 ms |  | 5.81 |  | 112 |  | 5 |
| `read_small_files/local/pyarrow-lowmem` | 119 ms | 114 ms |  | 1.54 |  | 64 |  | 5 |
| `read_small_files/local/arro3` | 57.9 ms | 57.8 ms |  | 1.00 |  | 50 |  | 5 |
| `read_small_files/local/disco-parquet` | 31.0 ms | 29.8 ms |  | 3.04 |  | 58 |  | 5 |
| `read_small_files/local/disco-parquet-lowmem` | 59.1 ms | 56.3 ms |  | 0.91 |  | 48 |  | 5 |
| `read_small_files/s3/pyarrow` | 282 ms | 273 ms |  | 2.32 |  | 109 |  | 5 |
| `read_small_files/s3/pyarrow-lowmem` | 260 ms | 259 ms |  | 1.76 |  | 64 |  | 5 |
| `read_small_files/s3/arro3` | 139 ms | 136 ms |  | 1.70 |  | 100 |  | 5 |
| `read_small_files/s3/disco-parquet` | 41.9 ms | 38.8 ms |  | 2.76 |  | 73 |  | 5 |
| `read_small_files/s3/disco-parquet-lowmem` | 207 ms | 169 ms |  | 0.64 |  | 75 |  | 5 |
| `read_small_files/s3+20ms/pyarrow` | 6.36 s | 6.34 s |  | 0.29 |  | 88 |  | 3 |
| `read_small_files/s3+20ms/pyarrow-lowmem` | 6.47 s | 6.42 s |  | 0.20 |  | 63 |  | 3 |
| `read_small_files/s3+20ms/arro3` | 240 ms | 227 ms |  | 0.99 |  | 105 |  | 5 |
| `read_small_files/s3+20ms/disco-parquet` | 224 ms | 213 ms |  | 0.61 |  | 70 |  | 5 |
| `read_small_files/s3+20ms/disco-parquet-lowmem` | 11.9 s | 11.8 s |  | 0.05 |  | 73 |  | 2 |
| `write_dataset/local/pyarrow` | error |  |  |  |  |  |  |  |
| `write_dataset/local/pyarrow-lowmem` | error |  |  |  |  |  |  |  |
| `write_dataset/local/arro3` | 464 ms | 458 ms | 204 | 0.99 |  | 20 |  | 5 |
| `write_dataset/local/disco-parquet` | error |  |  |  |  |  |  |  |
| `write_dataset/local/disco-parquet-lowmem` | error |  |  |  |  |  |  |  |
| `write_dataset/s3/pyarrow` | error |  |  |  |  |  |  |  |
| `write_dataset/s3/pyarrow-lowmem` | error |  |  |  |  |  |  |  |
| `write_dataset/s3/arro3` | 726 ms | 694 ms | 130 | 0.74 |  | 24 |  | 5 |
| `write_dataset/s3/disco-parquet` | error |  |  |  |  |  |  |  |
| `write_dataset/s3/disco-parquet-lowmem` | error |  |  |  |  |  |  |  |
| `write_dataset/s3+20ms/pyarrow` | error |  |  |  |  |  |  |  |
| `write_dataset/s3+20ms/pyarrow-lowmem` | error |  |  |  |  |  |  |  |
| `write_dataset/s3+20ms/arro3` | 1.85 s | 1.59 s | 51 | 0.49 |  | 23 |  | 5 |
| `write_dataset/s3+20ms/disco-parquet` | error |  |  |  |  |  |  |  |
| `write_dataset/s3+20ms/disco-parquet-lowmem` | error |  |  |  |  |  |  |  |

## Errors

`write_dataset/local/pyarrow`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 353, in run
    pyarrow.dataset.write_dataset(
  File "<repo>/disco-parquet-pyo3/.venv/lib/python3.12/site-packages/pyarrow/dataset.py", line 1035, in write_dataset
    _filesystemdataset_write(
  File "pyarrow/_dataset.pyx", line 4189, in pyarrow._dataset._filesystemdataset_write
  File "pyarrow/error.pxi", line 92, in pyarrow.lib.check_status
pyarrow.lib.ArrowInvalid: max_rows_per_group must be less than or equal to max_rows_per_file
```

`write_dataset/local/pyarrow-lowmem`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 353, in run
    pyarrow.dataset.write_dataset(
  File "<repo>/disco-parquet-pyo3/.venv/lib/python3.12/site-packages/pyarrow/dataset.py", line 1035, in write_dataset
    _filesystemdataset_write(
  File "pyarrow/_dataset.pyx", line 4189, in pyarrow._dataset._filesystemdataset_write
  File "pyarrow/error.pxi", line 92, in pyarrow.lib.check_status
pyarrow.lib.ArrowInvalid: max_rows_per_group must be less than or equal to max_rows_per_file
```

`write_dataset/local/disco-parquet`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 792, in run
    with ParquetDatasetWriter(
         ^^^^^^^^^^^^^^^^^^^^^
ValueError: Invalid parameters: 'target_rows_per_file' can't be less than 'target_rows_per_row_group'! (it was 62500 vs. 131072)
```

`write_dataset/local/disco-parquet-lowmem`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 792, in run
    with ParquetDatasetWriter(
         ^^^^^^^^^^^^^^^^^^^^^
ValueError: Invalid parameters: 'target_rows_per_file' can't be less than 'target_rows_per_row_group'! (it was 62500 vs. 131072)
```

`write_dataset/s3/pyarrow`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 353, in run
    pyarrow.dataset.write_dataset(
  File "<repo>/disco-parquet-pyo3/.venv/lib/python3.12/site-packages/pyarrow/dataset.py", line 1035, in write_dataset
    _filesystemdataset_write(
  File "pyarrow/_dataset.pyx", line 4189, in pyarrow._dataset._filesystemdataset_write
  File "pyarrow/error.pxi", line 92, in pyarrow.lib.check_status
pyarrow.lib.ArrowInvalid: max_rows_per_group must be less than or equal to max_rows_per_file
```

`write_dataset/s3/pyarrow-lowmem`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 353, in run
    pyarrow.dataset.write_dataset(
  File "<repo>/disco-parquet-pyo3/.venv/lib/python3.12/site-packages/pyarrow/dataset.py", line 1035, in write_dataset
    _filesystemdataset_write(
  File "pyarrow/_dataset.pyx", line 4189, in pyarrow._dataset._filesystemdataset_write
  File "pyarrow/error.pxi", line 92, in pyarrow.lib.check_status
pyarrow.lib.ArrowInvalid: max_rows_per_group must be less than or equal to max_rows_per_file
```

`write_dataset/s3/disco-parquet`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 792, in run
    with ParquetDatasetWriter(
         ^^^^^^^^^^^^^^^^^^^^^
ValueError: Invalid parameters: 'target_rows_per_file' can't be less than 'target_rows_per_row_group'! (it was 62500 vs. 131072)
```

`write_dataset/s3/disco-parquet-lowmem`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 792, in run
    with ParquetDatasetWriter(
         ^^^^^^^^^^^^^^^^^^^^^
ValueError: Invalid parameters: 'target_rows_per_file' can't be less than 'target_rows_per_row_group'! (it was 62500 vs. 131072)
```

`write_dataset/s3+20ms/pyarrow`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 353, in run
    pyarrow.dataset.write_dataset(
  File "<repo>/disco-parquet-pyo3/.venv/lib/python3.12/site-packages/pyarrow/dataset.py", line 1035, in write_dataset
    _filesystemdataset_write(
  File "pyarrow/_dataset.pyx", line 4189, in pyarrow._dataset._filesystemdataset_write
  File "pyarrow/error.pxi", line 92, in pyarrow.lib.check_status
pyarrow.lib.ArrowInvalid: max_rows_per_group must be less than or equal to max_rows_per_file
```

`write_dataset/s3+20ms/pyarrow-lowmem`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 353, in run
    pyarrow.dataset.write_dataset(
  File "<repo>/disco-parquet-pyo3/.venv/lib/python3.12/site-packages/pyarrow/dataset.py", line 1035, in write_dataset
    _filesystemdataset_write(
  File "pyarrow/_dataset.pyx", line 4189, in pyarrow._dataset._filesystemdataset_write
  File "pyarrow/error.pxi", line 92, in pyarrow.lib.check_status
pyarrow.lib.ArrowInvalid: max_rows_per_group must be less than or equal to max_rows_per_file
```

`write_dataset/s3+20ms/disco-parquet`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 792, in run
    with ParquetDatasetWriter(
         ^^^^^^^^^^^^^^^^^^^^^
ValueError: Invalid parameters: 'target_rows_per_file' can't be less than 'target_rows_per_row_group'! (it was 62500 vs. 131072)
```

`write_dataset/s3+20ms/disco-parquet-lowmem`:

```
Traceback (most recent call last):
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 89, in main
    result = measure(case, env, int(repeat), float(max_seconds))
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/worker.py", line 58, in measure
    outcome = prepared.run()
              ^^^^^^^^^^^^^^
  File "<checkout>/disco-parquet-pyo3/benchmarks/cases.py", line 792, in run
    with ParquetDatasetWriter(
         ^^^^^^^^^^^^^^^^^^^^^
ValueError: Invalid parameters: 'target_rows_per_file' can't be less than 'target_rows_per_row_group'! (it was 62500 vs. 131072)
```

