# disco-parquet vs. pyarrow vs. arro3

- Machine: Intel(R) Core(TM) Ultra 7 258V, 8 logical CPUs, Linux 7.3.7-2-cachyos
- Python 3.12.13; disco-parquet 0.1.0, pyarrow 26.0.1, arro3-io 0.9.1, obstore 0.12.1, fsspec 2026.9.0
- Data: 2,000,000 rows × 8 columns, 90.2 MiB as one snappy file written by pyarrow, row groups of 131,072 rows, batches of 65,536 rows; a dataset of 8 such files; 100 small files of 1,000 rows
- S3 server: versitygw; HTTP server: Python `http.server` with `sendfile`; `+Nms` adds N ms of round-trip time through a delay-line proxy; `pyfile+Nms` sleeps N ms per call of a Python file-like
- Median of 5 runs after a warm-up run, each case in a fresh process

Times are wall-clock; the fastest library is in bold, the others are relative to it. — means the library has no API for it.

## `read_file`: Read a whole file into a table

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **27.6 ms** | — |
| s3 | — | — | — | — | — | **41.6 ms** | — |
| s3+20ms | — | — | — | — | — | **175 ms** | — |

## `stream_file`: Iterate over the record batches of a file; also measures the time to the first batch

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **84.9 ms** | — |
| s3 | — | — | — | — | — | **97.0 ms** | — |
| s3+20ms | — | — | — | — | — | **232 ms** | — |

Time to the first batch:

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **4.5 ms** | — |
| s3 | — | — | — | — | — | **17.6 ms** | — |
| s3+20ms | — | — | — | — | — | **117 ms** | — |

## `read_metadata`: Open a file and read its footer

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **0.07 ms** | — |
| s3 | — | — | — | — | — | **3.5 ms** | — |
| s3+20ms | — | — | — | — | — | **47.2 ms** | — |

## `read_columns`: Read 2 of the 8 columns of a file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **5.9 ms** | — |
| s3 | — | — | — | — | — | **15.9 ms** | — |
| s3+20ms | — | — | — | — | — | **131 ms** | — |

## `read_row_group`: Read the last row group of a file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **1.7 ms** | — |
| s3 | — | — | — | — | — | **7.1 ms** | — |
| s3+20ms | — | — | — | — | — | **74.6 ms** | — |

## `read_dataset`: Read a dataset of several large files into one table

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **29.4 ms** | — |
| s3 | — | — | — | — | — | **41.4 ms** | — |
| s3+20ms | — | — | — | — | — | **194 ms** | — |

## `read_small_files`: Read a dataset of many small files into one table

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **5.6 ms** | — |
| s3 | — | — | — | — | — | **12.6 ms** | — |
| s3+20ms | — | — | — | — | — | **112 ms** | — |

## `write_file`: Write a table to one file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **369 ms** | — |
| s3 | — | — | — | — | — | **437 ms** | — |
| s3+20ms | — | — | — | — | — | **533 ms** | — |

## `write_dataset`: Write a table as a dataset of several files

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | — | — | — | — | **192 ms** | — |
| s3 | — | — | — | — | — | **337 ms** | — |
| s3+20ms | — | — | — | — | — | **675 ms** | — |

## All measurements

MB/s relates the size of the one-file fixture to the median time (the dataset holds the same data). CPU is process CPU time over wall time: above 1 means several threads were busy. Peak memory is the growth of the resident set during a run. Calls are read or write calls on a Python file-like.

| case | median | min | MB/s | CPU/wall | first batch | peak MiB | calls | runs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `read_file/local/disco-parquet` | 27.6 ms | 27.4 ms | 3433 | 3.68 |  | 385 |  | 5 |
| `read_file/s3/disco-parquet` | 41.6 ms | 39.2 ms | 2274 | 3.56 |  | 518 |  | 5 |
| `read_file/s3+20ms/disco-parquet` | 175 ms | 162 ms | 539 | 0.85 |  | 514 |  | 5 |
| `stream_file/local/disco-parquet` | 84.9 ms | 84.2 ms | 1114 | 1.03 | 4.5 ms | 71 |  | 5 |
| `stream_file/s3/disco-parquet` | 97.0 ms | 92.9 ms | 976 | 1.16 | 17.6 ms | 205 |  | 5 |
| `stream_file/s3+20ms/disco-parquet` | 232 ms | 217 ms | 408 | 0.58 | 117 ms | 197 |  | 5 |
| `read_metadata/local/disco-parquet` | 0.07 ms | 0.06 ms |  | 0.99 |  | 5 |  | 5 |
| `read_metadata/s3/disco-parquet` | 3.5 ms | 3.2 ms |  | 0.80 |  | 20 |  | 5 |
| `read_metadata/s3+20ms/disco-parquet` | 47.2 ms | 45.9 ms |  | 0.07 |  | 18 |  | 5 |
| `read_columns/local/disco-parquet` | 5.9 ms | 5.2 ms |  | 3.01 |  | 195 |  | 5 |
| `read_columns/s3/disco-parquet` | 15.9 ms | 14.7 ms |  | 1.68 |  | 262 |  | 5 |
| `read_columns/s3+20ms/disco-parquet` | 131 ms | 129 ms |  | 0.32 |  | 288 |  | 5 |
| `read_row_group/local/disco-parquet` | 1.7 ms | 1.7 ms |  | 1.00 |  | 27 |  | 5 |
| `read_row_group/s3/disco-parquet` | 7.1 ms | 6.9 ms |  | 0.80 |  | 54 |  | 5 |
| `read_row_group/s3+20ms/disco-parquet` | 74.6 ms | 74.3 ms |  | 0.08 |  | 64 |  | 5 |
| `read_dataset/local/disco-parquet` | 29.4 ms | 26.9 ms | 3215 | 3.53 |  | 451 |  | 5 |
| `read_dataset/s3/disco-parquet` | 41.4 ms | 39.0 ms | 2287 | 3.38 |  | 516 |  | 5 |
| `read_dataset/s3+20ms/disco-parquet` | 194 ms | 192 ms | 488 | 0.71 |  | 462 |  | 5 |
| `read_small_files/local/disco-parquet` | 5.6 ms | 5.5 ms |  | 3.21 |  | 76 |  | 5 |
| `read_small_files/s3/disco-parquet` | 12.6 ms | 11.9 ms |  | 2.15 |  | 105 |  | 5 |
| `read_small_files/s3+20ms/disco-parquet` | 112 ms | 108 ms |  | 0.33 |  | 85 |  | 5 |
| `write_file/local/disco-parquet` | 369 ms | 367 ms | 256 | 0.99 |  | 72 |  | 5 |
| `write_file/s3/disco-parquet` | 437 ms | 424 ms | 217 | 0.95 |  | 131 |  | 5 |
| `write_file/s3+20ms/disco-parquet` | 533 ms | 518 ms | 177 | 0.79 |  | 128 |  | 5 |
| `write_dataset/local/disco-parquet` | 192 ms | 190 ms | 493 | 1.96 |  | 195 |  | 5 |
| `write_dataset/s3/disco-parquet` | 337 ms | 322 ms | 281 | 1.27 |  | 199 |  | 5 |
| `write_dataset/s3+20ms/disco-parquet` | 675 ms | 653 ms | 140 | 0.70 |  | 226 |  | 5 |
