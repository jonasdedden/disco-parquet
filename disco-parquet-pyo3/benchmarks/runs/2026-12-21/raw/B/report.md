# disco-parquet vs. pyarrow vs. arro3

- Machine: Intel(R) Core(TM) Ultra 7 258V, 8 logical CPUs, Linux 7.3.7-2-cachyos
- Python 3.12.13; disco-parquet 0.1.0, pyarrow 26.0.1, arro3-io 0.9.1, obstore 0.12.1, fsspec 2026.9.0
- Data: 2,000,000 rows × 8 columns, 90.0 MiB as one snappy file written by pyarrow, row groups of 16,384 rows, batches of 65,536 rows; a dataset of 8 such files; 100 small files of 1,000 rows
- S3 server: versitygw; HTTP server: Python `http.server` with `sendfile`; `+Nms` adds N ms of round-trip time through a delay-line proxy; `pyfile+Nms` sleeps N ms per call of a Python file-like
- Median of 5 runs after a warm-up run, each case in a fresh process

Times are wall-clock; the fastest library is in bold, the others are relative to it. — means the library has no API for it.

## `read_file`: Read a whole file into a table

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 36.3 ms (1.15×) | — | — | 160 ms (5.05×) | 114 ms (3.61×) | **31.6 ms** | 88.5 ms (2.80×) |
| s3 | **56.8 ms** | — | — | 173 ms (3.05×) | 247 ms (4.35×) | 58.6 ms (1.03×) | 189 ms (3.34×) |
| s3+20ms | **218 ms** | — | — | 342 ms (1.57×) | 3.23 s (14.84×) | 221 ms (1.01×) | 1.81 s (8.30×) |

## `stream_file`: Iterate over the record batches of a file; also measures the time to the first batch

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 96.0 ms (1.17×) | — | — | 167 ms (2.04×) | 93.3 ms (1.14×) | 82.5 ms (1.01×) | **81.8 ms** |
| s3 | 119 ms (1.16×) | — | — | 185 ms (1.81×) | 7.64 s (74.75×) | **102 ms** | 199 ms (1.95×) |
| s3+20ms | **272 ms** | — | — | 344 ms (1.26×) | error | 508 ms (1.87×) | 1.83 s (6.73×) |

Time to the first batch:

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 6.6 ms (2.16×) | — | — | 9.3 ms (3.04×) | 3.4 ms (1.10×) | 3.5 ms (1.15×) | **3.1 ms** |
| s3 | 15.9 ms (2.19×) | — | — | 17.8 ms (2.45×) | 246 ms (33.85×) | 8.0 ms (1.10×) | **7.3 ms** |
| s3+20ms | **112 ms** | — | — | 117 ms (1.04×) | — | 123 ms (1.09×) | 122 ms (1.09×) |

## `read_metadata`: Open a file and read its footer

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 0.49 ms (1.78×) | — | — | 0.49 ms (1.81×) | 0.29 ms (1.05×) | 0.27 ms (1.01×) | **0.27 ms** |
| s3 | **3.0 ms** | — | — | 3.1 ms (1.06×) | 4.8 ms (1.64×) | 4.3 ms (1.46×) | 4.8 ms (1.63×) |
| s3+20ms | 70.8 ms (1.01×) | — | — | 72.6 ms (1.04×) | 74.0 ms (1.06×) | **70.1 ms** | 73.0 ms (1.04×) |

## `read_columns`: Read 2 of the 8 columns of a file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 9.5 ms (1.18×) | — | — | 39.2 ms (4.85×) | — | **8.1 ms** | 14.6 ms (1.81×) |
| s3 | 61.8 ms (1.85×) | — | — | 60.3 ms (1.80×) | — | **33.5 ms** | 75.3 ms (2.25×) |
| s3+20ms | 903 ms (5.19×) | — | — | 900 ms (5.17×) | — | **174 ms** | 1.67 s (9.61×) |

## `read_row_group`: Read the last row group of a file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 1.1 ms (2.47×) | — | — | 1.2 ms (2.61×) | — | **0.44 ms** | 0.51 ms (1.15×) |
| s3 | **4.4 ms** | — | — | 4.6 ms (1.06×) | — | 5.7 ms (1.30×) | 5.7 ms (1.31×) |
| s3+20ms | 96.4 ms (1.00×) | — | — | 98.6 ms (1.02×) | — | **96.2 ms** | 98.5 ms (1.02×) |

## `write_file`: Write a table to one file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 442 ms (1.25×) | — | — | 442 ms (1.25×) | 416 ms (1.17×) | 357 ms (1.01×) | **354 ms** |
| s3 | 497 ms (1.20×) | — | — | 498 ms (1.20×) | 541 ms (1.30×) | **415 ms** | 628 ms (1.51×) |
| s3+20ms | 576 ms (1.14×) | — | — | 590 ms (1.17×) | 580 ms (1.15×) | **503 ms** | 913 ms (1.82×) |

## All measurements

MB/s relates the size of the one-file fixture to the median time (the dataset holds the same data). CPU is process CPU time over wall time: above 1 means several threads were busy. Peak memory is the growth of the resident set during a run. Calls are read or write calls on a Python file-like.

| case | median | min | MB/s | CPU/wall | first batch | peak MiB | calls | runs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `read_file/local/pyarrow` | 36.3 ms | 34.6 ms | 2597 | 5.93 |  | 512 |  | 5 |
| `read_file/local/pyarrow-lowmem` | 160 ms | 159 ms | 591 | 1.05 |  | 276 |  | 5 |
| `read_file/local/arro3` | 114 ms | 107 ms | 827 | 1.00 |  | 172 |  | 5 |
| `read_file/local/disco-parquet` | 31.6 ms | 29.9 ms | 2987 | 3.29 |  | 192 |  | 5 |
| `read_file/local/disco-parquet-lowmem` | 88.5 ms | 87.6 ms | 1066 | 0.99 |  | 180 |  | 5 |
| `read_file/s3/pyarrow` | 56.8 ms | 50.9 ms | 1661 | 4.23 |  | 513 |  | 5 |
| `read_file/s3/pyarrow-lowmem` | 173 ms | 167 ms | 545 | 1.08 |  | 251 |  | 5 |
| `read_file/s3/arro3` | 247 ms | 242 ms | 382 | 0.65 |  | 208 |  | 5 |
| `read_file/s3/disco-parquet` | 58.6 ms | 55.6 ms | 1609 | 2.91 |  | 242 |  | 5 |
| `read_file/s3/disco-parquet-lowmem` | 189 ms | 182 ms | 498 | 0.80 |  | 230 |  | 5 |
| `read_file/s3+20ms/pyarrow` | 218 ms | 203 ms | 433 | 1.13 |  | 517 |  | 5 |
| `read_file/s3+20ms/pyarrow-lowmem` | 342 ms | 322 ms | 276 | 0.55 |  | 249 |  | 5 |
| `read_file/s3+20ms/arro3` | 3.23 s | 3.22 s | 29 | 0.10 |  | 209 |  | 5 |
| `read_file/s3+20ms/disco-parquet` | 221 ms | 203 ms | 427 | 0.78 |  | 248 |  | 5 |
| `read_file/s3+20ms/disco-parquet-lowmem` | 1.81 s | 1.80 s | 52 | 0.15 |  | 252 |  | 5 |
| `stream_file/local/pyarrow` | 96.0 ms | 90.6 ms | 982 | 2.16 | 6.6 ms | 280 |  | 5 |
| `stream_file/local/pyarrow-lowmem` | 167 ms | 162 ms | 565 | 0.99 | 9.3 ms | 158 |  | 5 |
| `stream_file/local/arro3` | 93.3 ms | 92.9 ms | 1011 | 1.00 | 3.4 ms | 23 |  | 5 |
| `stream_file/local/disco-parquet` | 82.5 ms | 81.7 ms | 1143 | 1.03 | 3.5 ms | 23 |  | 5 |
| `stream_file/local/disco-parquet-lowmem` | 81.8 ms | 81.1 ms | 1153 | 1.00 | 3.1 ms | 21 |  | 5 |
| `stream_file/s3/pyarrow` | 119 ms | 118 ms | 793 | 1.89 | 15.9 ms | 262 |  | 5 |
| `stream_file/s3/pyarrow-lowmem` | 185 ms | 183 ms | 510 | 0.95 | 17.8 ms | 159 |  | 5 |
| `stream_file/s3/arro3` | 7.64 s | 7.61 s | 12 | 0.59 | 246 ms | 38 |  | 2 |
| `stream_file/s3/disco-parquet` | 102 ms | 98.2 ms | 923 | 1.51 | 8.0 ms | 63 |  | 5 |
| `stream_file/s3/disco-parquet-lowmem` | 199 ms | 195 ms | 474 | 0.90 | 7.3 ms | 52 |  | 5 |
| `stream_file/s3+20ms/pyarrow` | 272 ms | 264 ms | 346 | 0.86 | 112 ms | 274 |  | 5 |
| `stream_file/s3+20ms/pyarrow-lowmem` | 344 ms | 330 ms | 274 | 0.53 | 117 ms | 158 |  | 5 |
| `stream_file/s3+20ms/arro3` | error |  |  |  |  |  |  |  |
| `stream_file/s3+20ms/disco-parquet` | 508 ms | 499 ms | 186 | 0.39 | 123 ms | 79 |  | 5 |
| `stream_file/s3+20ms/disco-parquet-lowmem` | 1.83 s | 1.81 s | 51 | 0.16 | 122 ms | 53 |  | 5 |
| `read_metadata/local/pyarrow` | 0.49 ms | 0.46 ms |  | 0.99 |  | 4 |  | 5 |
| `read_metadata/local/pyarrow-lowmem` | 0.49 ms | 0.48 ms |  | 0.99 |  | 4 |  | 5 |
| `read_metadata/local/arro3` | 0.29 ms | 0.28 ms |  | 1.00 |  | 6 |  | 5 |
| `read_metadata/local/disco-parquet` | 0.27 ms | 0.27 ms |  | 1.00 |  | 4 |  | 5 |
| `read_metadata/local/disco-parquet-lowmem` | 0.27 ms | 0.26 ms |  | 1.00 |  | 4 |  | 5 |
| `read_metadata/s3/pyarrow` | 3.0 ms | 1.8 ms |  | 0.38 |  | 4 |  | 5 |
| `read_metadata/s3/pyarrow-lowmem` | 3.1 ms | 1.9 ms |  | 0.36 |  | 4 |  | 5 |
| `read_metadata/s3/arro3` | 4.8 ms | 4.1 ms |  | 0.62 |  | 7 |  | 5 |
| `read_metadata/s3/disco-parquet` | 4.3 ms | 4.0 ms |  | 0.74 |  | 9 |  | 5 |
| `read_metadata/s3/disco-parquet-lowmem` | 4.8 ms | 4.0 ms |  | 0.66 |  | 9 |  | 5 |
| `read_metadata/s3+20ms/pyarrow` | 70.8 ms | 69.9 ms |  | 0.04 |  | 4 |  | 5 |
| `read_metadata/s3+20ms/pyarrow-lowmem` | 72.6 ms | 68.7 ms |  | 0.04 |  | 4 |  | 5 |
| `read_metadata/s3+20ms/arro3` | 74.0 ms | 72.3 ms |  | 0.08 |  | 7 |  | 5 |
| `read_metadata/s3+20ms/disco-parquet` | 70.1 ms | 68.8 ms |  | 0.07 |  | 9 |  | 5 |
| `read_metadata/s3+20ms/disco-parquet-lowmem` | 73.0 ms | 71.4 ms |  | 0.06 |  | 9 |  | 5 |
| `read_columns/local/pyarrow` | 9.5 ms | 8.8 ms |  | 5.80 |  | 185 |  | 5 |
| `read_columns/local/pyarrow-lowmem` | 39.2 ms | 36.5 ms |  | 1.09 |  | 97 |  | 5 |
| `read_columns/local/disco-parquet` | 8.1 ms | 6.8 ms |  | 2.39 |  | 69 |  | 5 |
| `read_columns/local/disco-parquet-lowmem` | 14.6 ms | 13.5 ms |  | 0.98 |  | 65 |  | 5 |
| `read_columns/s3/pyarrow` | 61.8 ms | 59.5 ms |  | 2.12 |  | 194 |  | 5 |
| `read_columns/s3/pyarrow-lowmem` | 60.3 ms | 58.4 ms |  | 1.70 |  | 93 |  | 5 |
| `read_columns/s3/disco-parquet` | 33.5 ms | 32.2 ms |  | 1.81 |  | 102 |  | 5 |
| `read_columns/s3/disco-parquet-lowmem` | 75.3 ms | 73.1 ms |  | 0.73 |  | 93 |  | 5 |
| `read_columns/s3+20ms/pyarrow` | 903 ms | 896 ms |  | 0.30 |  | 167 |  | 5 |
| `read_columns/s3+20ms/pyarrow-lowmem` | 900 ms | 879 ms |  | 0.26 |  | 96 |  | 5 |
| `read_columns/s3+20ms/disco-parquet` | 174 ms | 171 ms |  | 0.35 |  | 99 |  | 5 |
| `read_columns/s3+20ms/disco-parquet-lowmem` | 1.67 s | 1.66 s |  | 0.09 |  | 86 |  | 5 |
| `read_row_group/local/pyarrow` | 1.1 ms | 0.95 ms |  | 1.12 |  | 24 |  | 5 |
| `read_row_group/local/pyarrow-lowmem` | 1.2 ms | 0.95 ms |  | 0.71 |  | 10 |  | 5 |
| `read_row_group/local/disco-parquet` | 0.44 ms | 0.44 ms |  | 1.00 |  | 7 |  | 5 |
| `read_row_group/local/disco-parquet-lowmem` | 0.51 ms | 0.42 ms |  | 1.00 |  | 7 |  | 5 |
| `read_row_group/s3/pyarrow` | 4.4 ms | 4.1 ms |  | 0.60 |  | 22 |  | 5 |
| `read_row_group/s3/pyarrow-lowmem` | 4.6 ms | 4.6 ms |  | 0.39 |  | 10 |  | 5 |
| `read_row_group/s3/disco-parquet` | 5.7 ms | 5.5 ms |  | 0.68 |  | 12 |  | 5 |
| `read_row_group/s3/disco-parquet-lowmem` | 5.7 ms | 5.5 ms |  | 0.65 |  | 12 |  | 5 |
| `read_row_group/s3+20ms/pyarrow` | 96.4 ms | 90.4 ms |  | 0.07 |  | 26 |  | 5 |
| `read_row_group/s3+20ms/pyarrow-lowmem` | 98.6 ms | 97.0 ms |  | 0.06 |  | 10 |  | 5 |
| `read_row_group/s3+20ms/disco-parquet` | 96.2 ms | 95.0 ms |  | 0.07 |  | 12 |  | 5 |
| `read_row_group/s3+20ms/disco-parquet-lowmem` | 98.5 ms | 97.5 ms |  | 0.08 |  | 12 |  | 5 |
| `write_file/local/pyarrow` | 442 ms | 440 ms | 213 | 1.00 |  | 1 |  | 5 |
| `write_file/local/pyarrow-lowmem` | 442 ms | 440 ms | 213 | 0.99 |  | 19 |  | 5 |
| `write_file/local/arro3` | 416 ms | 404 ms | 227 | 1.00 |  | 10 |  | 5 |
| `write_file/local/disco-parquet` | 357 ms | 356 ms | 264 | 1.00 |  | 11 |  | 5 |
| `write_file/local/disco-parquet-lowmem` | 354 ms | 354 ms | 266 | 1.00 |  | 12 |  | 5 |
| `write_file/s3/pyarrow` | 497 ms | 486 ms | 190 | 0.98 |  | 7 |  | 5 |
| `write_file/s3/pyarrow-lowmem` | 498 ms | 489 ms | 189 | 0.95 |  | 61 |  | 5 |
| `write_file/s3/arro3` | 541 ms | 517 ms | 174 | 1.07 |  | 41 |  | 5 |
| `write_file/s3/disco-parquet` | 415 ms | 406 ms | 227 | 0.99 |  | 32 |  | 5 |
| `write_file/s3/disco-parquet-lowmem` | 628 ms | 604 ms | 150 | 0.64 |  | 26 |  | 5 |
| `write_file/s3+20ms/pyarrow` | 576 ms | 571 ms | 164 | 0.83 |  | 37 |  | 5 |
| `write_file/s3+20ms/pyarrow-lowmem` | 590 ms | 573 ms | 160 | 0.81 |  | 63 |  | 5 |
| `write_file/s3+20ms/arro3` | 580 ms | 556 ms | 163 | 0.93 |  | 49 |  | 5 |
| `write_file/s3+20ms/disco-parquet` | 503 ms | 499 ms | 188 | 0.81 |  | 42 |  | 5 |
| `write_file/s3+20ms/disco-parquet-lowmem` | 913 ms | 881 ms | 103 | 0.46 |  | 26 |  | 5 |

## Errors

`stream_file/s3+20ms/arro3`:

```
timed out after 180 s
```

