# disco-parquet vs. pyarrow vs. arro3

- Machine: Intel(R) Core(TM) Ultra 7 258V, 8 logical CPUs, Linux 7.3.7-2-cachyos
- Python 3.12.13; disco-parquet 0.1.0, pyarrow 26.0.1, arro3-io 0.9.1, obstore 0.12.1, fsspec 2026.9.0
- Data: 2,000,000 rows × 8 columns, 91.2 MiB as one snappy file written by pyarrow, row groups of 32,768 rows, batches of 65,536 rows; a dataset of 32 such files; 500 small files of 1,000 rows
- S3 server: versitygw; HTTP server: Python `http.server` with `sendfile`; `+Nms` adds N ms of round-trip time through a delay-line proxy; `pyfile+Nms` sleeps N ms per call of a Python file-like
- Median of 5 runs after a warm-up run, each case in a fresh process

Times are wall-clock; the fastest library is in bold, the others are relative to it. — means the library has no API for it.

## `write_dataset`: Write a table as a dataset of several files

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | **109 ms** | — | — | 114 ms (1.04×) | 543 ms (4.97×) | 238 ms (2.18×) | 459 ms (4.20×) |
| s3 | 176 ms (1.01×) | — | — | **175 ms** | 771 ms (4.42×) | 416 ms (2.38×) | 958 ms (5.49×) |
| s3+20ms | 657 ms (1.00×) | — | — | **656 ms** | 1.58 s (2.41×) | 833 ms (1.27×) | 1.59 s (2.43×) |

## All measurements

MB/s relates the size of the one-file fixture to the median time (the dataset holds the same data). CPU is process CPU time over wall time: above 1 means several threads were busy. Peak memory is the growth of the resident set during a run. Calls are read or write calls on a Python file-like.

| case | median | min | MB/s | CPU/wall | first batch | peak MiB | calls | runs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `write_dataset/local/pyarrow` | 109 ms | 106 ms | 874 | 6.97 |  | 383 |  | 5 |
| `write_dataset/local/pyarrow-lowmem` | 114 ms | 111 ms | 839 | 7.08 |  | 375 |  | 5 |
| `write_dataset/local/arro3` | 543 ms | 534 ms | 176 | 0.99 |  | 15 |  | 5 |
| `write_dataset/local/disco-parquet` | 238 ms | 234 ms | 401 | 1.96 |  | 33 |  | 5 |
| `write_dataset/local/disco-parquet-lowmem` | 459 ms | 451 ms | 208 | 0.99 |  | 24 |  | 5 |
| `write_dataset/s3/pyarrow` | 176 ms | 167 ms | 542 | 4.67 |  | 667 |  | 5 |
| `write_dataset/s3/pyarrow-lowmem` | 175 ms | 168 ms | 548 | 4.35 |  | 728 |  | 5 |
| `write_dataset/s3/arro3` | 771 ms | 750 ms | 124 | 0.73 |  | 20 |  | 5 |
| `write_dataset/s3/disco-parquet` | 416 ms | 358 ms | 230 | 1.37 |  | 42 |  | 5 |
| `write_dataset/s3/disco-parquet-lowmem` | 958 ms | 795 ms | 100 | 0.78 |  | 33 |  | 5 |
| `write_dataset/s3+20ms/pyarrow` | 657 ms | 643 ms | 146 | 1.46 |  | 649 |  | 5 |
| `write_dataset/s3+20ms/pyarrow-lowmem` | 656 ms | 642 ms | 146 | 1.43 |  | 670 |  | 5 |
| `write_dataset/s3+20ms/arro3` | 1.58 s | 1.54 s | 61 | 0.40 |  | 19 |  | 5 |
| `write_dataset/s3+20ms/disco-parquet` | 833 ms | 820 ms | 115 | 0.78 |  | 41 |  | 5 |
| `write_dataset/s3+20ms/disco-parquet-lowmem` | 1.59 s | 1.40 s | 60 | 0.41 |  | 31 |  | 5 |
