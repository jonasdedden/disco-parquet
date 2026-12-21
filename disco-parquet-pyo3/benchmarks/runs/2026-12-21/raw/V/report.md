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
| local | — | 36.0 ms (1.22×) | **29.4 ms** | 145 ms (4.92×) | — | — | — |
| s3 | — | 49.0 ms (1.01×) | **48.7 ms** | 160 ms (3.28×) | — | — | — |
| s3+20ms | — | 201 ms (1.14×) | **177 ms** | 301 ms (1.70×) | — | — | — |

## `stream_file`: Iterate over the record batches of a file; also measures the time to the first batch

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | 93.8 ms (1.16×) | **80.6 ms** | 168 ms (2.08×) | — | — | — |
| s3 | — | 122 ms (1.14×) | **108 ms** | 190 ms (1.77×) | — | — | — |
| s3+20ms | — | 249 ms (1.02×) | **243 ms** | 332 ms (1.37×) | — | — | — |

Time to the first batch:

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | 7.1 ms (1.09×) | **6.5 ms** | 10.5 ms (1.61×) | — | — | — |
| s3 | — | 17.7 ms (1.04×) | 18.9 ms (1.11×) | **17.0 ms** | — | — | — |
| s3+20ms | — | **90.2 ms** | 94.5 ms (1.05×) | 97.5 ms (1.08×) | — | — | — |

## `read_metadata`: Open a file and read its footer

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | 0.16 ms (1.06×) | **0.15 ms** | 0.17 ms (1.08×) | — | — | — |
| s3 | — | **1.4 ms** | 1.8 ms (1.26×) | 1.8 ms (1.23×) | — | — | — |
| s3+20ms | — | **46.4 ms** | 47.7 ms (1.03×) | 47.9 ms (1.03×) | — | — | — |

## `read_columns`: Read 2 of the 8 columns of a file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | 9.5 ms (1.25×) | **7.6 ms** | 34.5 ms (4.53×) | — | — | — |
| s3 | — | 21.2 ms (1.14×) | **18.6 ms** | 40.5 ms (2.18×) | — | — | — |
| s3+20ms | — | **196 ms** | 198 ms (1.01×) | 204 ms (1.04×) | — | — | — |

## `read_row_group`: Read the last row group of a file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | 2.8 ms (1.12×) | **2.5 ms** | 4.1 ms (1.65×) | — | — | — |
| s3 | — | **5.4 ms** | 5.5 ms (1.02×) | 6.5 ms (1.21×) | — | — | — |
| s3+20ms | — | **75.6 ms** | 77.1 ms (1.02×) | 77.6 ms (1.03×) | — | — | — |

## `read_dataset`: Read a dataset of several large files into one table

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | 34.2 ms (1.14×) | **30.1 ms** | 165 ms (5.49×) | — | — | — |
| s3 | — | 54.1 ms (1.09×) | **49.6 ms** | 183 ms (3.70×) | — | — | — |
| s3+20ms | — | 304 ms (1.03×) | **294 ms** | 358 ms (1.22×) | — | — | — |

## `read_small_files`: Read a dataset of many small files into one table

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | 14.2 ms (1.04×) | **13.6 ms** | 22.5 ms (1.65×) | — | — | — |
| s3 | — | 58.0 ms (1.09×) | 58.9 ms (1.11×) | **53.1 ms** | — | — | — |
| s3+20ms | — | **1.38 s** | 1.39 s (1.00×) | 1.42 s (1.02×) | — | — | — |

## `write_file`: Write a table to one file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | **500 ms** | 501 ms (1.00×) | 500 ms (1.00×) | — | — | — |
| s3 | — | **551 ms** | 552 ms (1.00×) | 569 ms (1.03×) | — | — | — |
| s3+20ms | — | 647 ms (1.01×) | 643 ms (1.00×) | **640 ms** | — | — | — |

## `write_dataset`: Write a table as a dataset of several files

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | — | **127 ms** | 134 ms (1.05×) | 135 ms (1.06×) | — | — | — |
| s3 | — | **215 ms** | 267 ms (1.24×) | 255 ms (1.19×) | — | — | — |
| s3+20ms | — | 462 ms (1.01×) | 467 ms (1.03×) | **455 ms** | — | — | — |

## All measurements

MB/s relates the size of the one-file fixture to the median time (the dataset holds the same data). CPU is process CPU time over wall time: above 1 means several threads were busy. Peak memory is the growth of the resident set during a run. Calls are read or write calls on a Python file-like.

| case | median | min | MB/s | CPU/wall | first batch | peak MiB | calls | runs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `read_file/local/pyarrow-system` | 36.0 ms | 35.1 ms | 2631 | 5.57 |  | 334 |  | 5 |
| `read_file/local/pyarrow-jemalloc` | 29.4 ms | 28.7 ms | 3219 | 6.30 |  | 443 |  | 5 |
| `read_file/local/pyarrow-lowmem` | 145 ms | 140 ms | 654 | 1.03 |  | 286 |  | 5 |
| `read_file/s3/pyarrow-system` | 49.0 ms | 47.7 ms | 1930 | 4.41 |  | 317 |  | 5 |
| `read_file/s3/pyarrow-jemalloc` | 48.7 ms | 44.8 ms | 1943 | 4.20 |  | 470 |  | 5 |
| `read_file/s3/pyarrow-lowmem` | 160 ms | 152 ms | 593 | 1.07 |  | 313 |  | 5 |
| `read_file/s3+20ms/pyarrow-system` | 201 ms | 181 ms | 471 | 1.11 |  | 365 |  | 5 |
| `read_file/s3+20ms/pyarrow-jemalloc` | 177 ms | 175 ms | 536 | 1.18 |  | 489 |  | 5 |
| `read_file/s3+20ms/pyarrow-lowmem` | 301 ms | 291 ms | 314 | 0.58 |  | 279 |  | 5 |
| `stream_file/local/pyarrow-system` | 93.8 ms | 92.5 ms | 1008 | 2.38 | 7.1 ms | 227 |  | 5 |
| `stream_file/local/pyarrow-jemalloc` | 80.6 ms | 79.5 ms | 1174 | 2.46 | 6.5 ms | 269 |  | 5 |
| `stream_file/local/pyarrow-lowmem` | 168 ms | 165 ms | 564 | 0.98 | 10.5 ms | 205 |  | 5 |
| `stream_file/s3/pyarrow-system` | 122 ms | 120 ms | 772 | 2.00 | 17.7 ms | 236 |  | 5 |
| `stream_file/s3/pyarrow-jemalloc` | 108 ms | 105 ms | 880 | 2.02 | 18.9 ms | 265 |  | 5 |
| `stream_file/s3/pyarrow-lowmem` | 190 ms | 187 ms | 497 | 0.95 | 17.0 ms | 203 |  | 5 |
| `stream_file/s3+20ms/pyarrow-system` | 249 ms | 245 ms | 381 | 0.99 | 90.2 ms | 219 |  | 5 |
| `stream_file/s3+20ms/pyarrow-jemalloc` | 243 ms | 231 ms | 390 | 0.91 | 94.5 ms | 298 |  | 5 |
| `stream_file/s3+20ms/pyarrow-lowmem` | 332 ms | 320 ms | 285 | 0.54 | 97.5 ms | 203 |  | 5 |
| `read_metadata/local/pyarrow-system` | 0.16 ms | 0.15 ms |  | 1.00 |  | 3 |  | 5 |
| `read_metadata/local/pyarrow-jemalloc` | 0.15 ms | 0.15 ms |  | 1.00 |  | 3 |  | 5 |
| `read_metadata/local/pyarrow-lowmem` | 0.17 ms | 0.15 ms |  | 0.97 |  | 3 |  | 5 |
| `read_metadata/s3/pyarrow-system` | 1.4 ms | 1.2 ms |  | 0.43 |  | 3 |  | 5 |
| `read_metadata/s3/pyarrow-jemalloc` | 1.8 ms | 1.4 ms |  | 0.34 |  | 3 |  | 5 |
| `read_metadata/s3/pyarrow-lowmem` | 1.8 ms | 1.4 ms |  | 0.35 |  | 3 |  | 5 |
| `read_metadata/s3+20ms/pyarrow-system` | 46.4 ms | 45.4 ms |  | 0.04 |  | 3 |  | 5 |
| `read_metadata/s3+20ms/pyarrow-jemalloc` | 47.7 ms | 47.0 ms |  | 0.04 |  | 3 |  | 5 |
| `read_metadata/s3+20ms/pyarrow-lowmem` | 47.9 ms | 47.3 ms |  | 0.04 |  | 3 |  | 5 |
| `read_columns/local/pyarrow-system` | 9.5 ms | 8.6 ms |  | 5.69 |  | 114 |  | 5 |
| `read_columns/local/pyarrow-jemalloc` | 7.6 ms | 6.5 ms |  | 5.41 |  | 168 |  | 5 |
| `read_columns/local/pyarrow-lowmem` | 34.5 ms | 32.7 ms |  | 1.09 |  | 87 |  | 5 |
| `read_columns/s3/pyarrow-system` | 21.2 ms | 19.0 ms |  | 3.16 |  | 112 |  | 5 |
| `read_columns/s3/pyarrow-jemalloc` | 18.6 ms | 16.9 ms |  | 2.98 |  | 194 |  | 5 |
| `read_columns/s3/pyarrow-lowmem` | 40.5 ms | 38.7 ms |  | 1.23 |  | 88 |  | 5 |
| `read_columns/s3+20ms/pyarrow-system` | 196 ms | 192 ms |  | 0.39 |  | 109 |  | 5 |
| `read_columns/s3+20ms/pyarrow-jemalloc` | 198 ms | 194 ms |  | 0.37 |  | 202 |  | 5 |
| `read_columns/s3+20ms/pyarrow-lowmem` | 204 ms | 198 ms |  | 0.31 |  | 90 |  | 5 |
| `read_row_group/local/pyarrow-system` | 2.8 ms | 2.3 ms |  | 1.93 |  | 57 |  | 5 |
| `read_row_group/local/pyarrow-jemalloc` | 2.5 ms | 2.0 ms |  | 1.81 |  | 80 |  | 5 |
| `read_row_group/local/pyarrow-lowmem` | 4.1 ms | 3.5 ms |  | 0.94 |  | 22 |  | 5 |
| `read_row_group/s3/pyarrow-system` | 5.4 ms | 5.3 ms |  | 1.09 |  | 55 |  | 5 |
| `read_row_group/s3/pyarrow-jemalloc` | 5.5 ms | 4.8 ms |  | 1.18 |  | 84 |  | 5 |
| `read_row_group/s3/pyarrow-lowmem` | 6.5 ms | 6.1 ms |  | 0.72 |  | 22 |  | 5 |
| `read_row_group/s3+20ms/pyarrow-system` | 75.6 ms | 73.0 ms |  | 0.17 |  | 58 |  | 5 |
| `read_row_group/s3+20ms/pyarrow-jemalloc` | 77.1 ms | 74.8 ms |  | 0.12 |  | 79 |  | 5 |
| `read_row_group/s3+20ms/pyarrow-lowmem` | 77.6 ms | 73.9 ms |  | 0.11 |  | 22 |  | 5 |
| `read_dataset/local/pyarrow-system` | 34.2 ms | 33.2 ms | 2767 | 6.20 |  | 303 |  | 5 |
| `read_dataset/local/pyarrow-jemalloc` | 30.1 ms | 28.9 ms | 3148 | 6.23 |  | 408 |  | 5 |
| `read_dataset/local/pyarrow-lowmem` | 165 ms | 162 ms | 574 | 1.06 |  | 228 |  | 5 |
| `read_dataset/s3/pyarrow-system` | 54.1 ms | 52.1 ms | 1748 | 4.38 |  | 293 |  | 5 |
| `read_dataset/s3/pyarrow-jemalloc` | 49.6 ms | 49.2 ms | 1908 | 4.22 |  | 393 |  | 5 |
| `read_dataset/s3/pyarrow-lowmem` | 183 ms | 156 ms | 516 | 1.09 |  | 241 |  | 5 |
| `read_dataset/s3+20ms/pyarrow-system` | 304 ms | 292 ms | 311 | 0.82 |  | 325 |  | 5 |
| `read_dataset/s3+20ms/pyarrow-jemalloc` | 294 ms | 286 ms | 322 | 0.77 |  | 405 |  | 5 |
| `read_dataset/s3+20ms/pyarrow-lowmem` | 358 ms | 353 ms | 264 | 0.52 |  | 240 |  | 5 |
| `read_small_files/local/pyarrow-system` | 14.2 ms | 13.7 ms |  | 5.71 |  | 23 |  | 5 |
| `read_small_files/local/pyarrow-jemalloc` | 13.6 ms | 13.5 ms |  | 5.76 |  | 73 |  | 5 |
| `read_small_files/local/pyarrow-lowmem` | 22.5 ms | 22.4 ms |  | 1.69 |  | 21 |  | 5 |
| `read_small_files/s3/pyarrow-system` | 58.0 ms | 56.2 ms |  | 2.26 |  | 24 |  | 5 |
| `read_small_files/s3/pyarrow-jemalloc` | 58.9 ms | 57.2 ms |  | 2.35 |  | 80 |  | 5 |
| `read_small_files/s3/pyarrow-lowmem` | 53.1 ms | 52.7 ms |  | 1.78 |  | 22 |  | 5 |
| `read_small_files/s3+20ms/pyarrow-system` | 1.38 s | 1.38 s |  | 0.26 |  | 24 |  | 5 |
| `read_small_files/s3+20ms/pyarrow-jemalloc` | 1.39 s | 1.37 s |  | 0.26 |  | 79 |  | 5 |
| `read_small_files/s3+20ms/pyarrow-lowmem` | 1.42 s | 1.41 s |  | 0.20 |  | 22 |  | 5 |
| `write_file/local/pyarrow-system` | 500 ms | 495 ms | 189 | 0.99 |  | 24 |  | 5 |
| `write_file/local/pyarrow-jemalloc` | 501 ms | 498 ms | 189 | 1.00 |  | 0 |  | 5 |
| `write_file/local/pyarrow-lowmem` | 500 ms | 497 ms | 189 | 1.00 |  | 1 |  | 5 |
| `write_file/s3/pyarrow-system` | 551 ms | 543 ms | 172 | 0.97 |  | 33 |  | 5 |
| `write_file/s3/pyarrow-jemalloc` | 552 ms | 548 ms | 171 | 0.97 |  | 34 |  | 5 |
| `write_file/s3/pyarrow-lowmem` | 569 ms | 549 ms | 166 | 0.94 |  | 58 |  | 5 |
| `write_file/s3+20ms/pyarrow-system` | 647 ms | 637 ms | 146 | 0.83 |  | 29 |  | 5 |
| `write_file/s3+20ms/pyarrow-jemalloc` | 643 ms | 637 ms | 147 | 0.84 |  | 54 |  | 5 |
| `write_file/s3+20ms/pyarrow-lowmem` | 640 ms | 637 ms | 148 | 0.83 |  | 30 |  | 5 |
| `write_dataset/local/pyarrow-system` | 127 ms | 126 ms | 742 | 6.19 |  | 160 |  | 5 |
| `write_dataset/local/pyarrow-jemalloc` | 134 ms | 128 ms | 706 | 6.07 |  | 131 |  | 5 |
| `write_dataset/local/pyarrow-lowmem` | 135 ms | 133 ms | 701 | 6.08 |  | 163 |  | 5 |
| `write_dataset/s3/pyarrow-system` | 215 ms | 187 ms | 441 | 4.94 |  | 291 |  | 5 |
| `write_dataset/s3/pyarrow-jemalloc` | 267 ms | 246 ms | 355 | 4.58 |  | 317 |  | 5 |
| `write_dataset/s3/pyarrow-lowmem` | 255 ms | 228 ms | 371 | 5.11 |  | 301 |  | 5 |
| `write_dataset/s3+20ms/pyarrow-system` | 462 ms | 447 ms | 205 | 1.94 |  | 308 |  | 5 |
| `write_dataset/s3+20ms/pyarrow-jemalloc` | 467 ms | 457 ms | 203 | 1.98 |  | 291 |  | 5 |
| `write_dataset/s3+20ms/pyarrow-lowmem` | 455 ms | 444 ms | 208 | 1.96 |  | 299 |  | 5 |
