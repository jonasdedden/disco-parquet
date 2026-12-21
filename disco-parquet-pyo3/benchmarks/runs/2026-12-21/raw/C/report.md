# disco-parquet vs. pyarrow vs. arro3

- Machine: Intel(R) Core(TM) Ultra 7 258V, 8 logical CPUs, Linux 7.3.7-2-cachyos
- Python 3.12.13; disco-parquet 0.1.0, pyarrow 26.0.1, arro3-io 0.9.1, obstore 0.12.1, fsspec 2026.9.0
- Data: 2,000,000 rows × 8 columns, 73.4 MiB as one snappy file written by pyarrow, row groups of 1,048,576 rows, batches of 65,536 rows; a dataset of 8 such files; 100 small files of 1,000 rows
- S3 server: versitygw; HTTP server: Python `http.server` with `sendfile`; `+Nms` adds N ms of round-trip time through a delay-line proxy; `pyfile+Nms` sleeps N ms per call of a Python file-like
- Median of 5 runs after a warm-up run, each case in a fresh process

Times are wall-clock; the fastest library is in bold, the others are relative to it. — means the library has no API for it.

## `read_file`: Read a whole file into a table

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | **37.4 ms** | — | — | 139 ms (3.72×) | 95.5 ms (2.55×) | 41.6 ms (1.11×) | 75.2 ms (2.01×) |
| s3 | **49.0 ms** | — | — | 153 ms (3.13×) | 125 ms (2.56×) | 66.9 ms (1.37×) | 112 ms (2.29×) |
| s3+20ms | 184 ms (1.19×) | — | — | 301 ms (1.95×) | 215 ms (1.39×) | **155 ms** | 222 ms (1.43×) |

## `stream_file`: Iterate over the record batches of a file; also measures the time to the first batch

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 81.1 ms (1.12×) | — | — | 144 ms (1.99×) | 82.4 ms (1.14×) | **72.2 ms** | 73.5 ms (1.02×) |
| s3 | **95.4 ms** | — | — | 170 ms (1.78×) | 4.03 s (42.23×) | 102 ms (1.07×) | 105 ms (1.10×) |
| s3+20ms | 231 ms (1.20×) | — | — | 288 ms (1.50×) | 44.6 s (231.68×) | **192 ms** | 206 ms (1.07×) |

Time to the first batch:

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 9.8 ms (2.28×) | — | — | 13.5 ms (3.16×) | 4.6 ms (1.07×) | 4.5 ms (1.05×) | **4.3 ms** |
| s3 | **21.0 ms** | — | — | 32.5 ms (1.55×) | 225 ms (10.69×) | 34.4 ms (1.63×) | 35.0 ms (1.66×) |
| s3+20ms | 130 ms (1.12×) | — | — | 127 ms (1.09×) | 2.26 s (19.44×) | 126 ms (1.08×) | **116 ms** |

## `read_metadata`: Open a file and read its footer

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 0.13 ms (2.70×) | — | — | 0.10 ms (2.23×) | 0.06 ms (1.31×) | **0.05 ms** | 0.05 ms (1.13×) |
| s3 | **1.7 ms** | — | — | 1.8 ms (1.06×) | 2.2 ms (1.28×) | 3.7 ms (2.18×) | 3.7 ms (2.19×) |
| s3+20ms | 46.2 ms (1.02×) | — | — | **45.5 ms** | 68.8 ms (1.51×) | 47.7 ms (1.05×) | 48.5 ms (1.06×) |

## `read_columns`: Read 2 of the 8 columns of a file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 17.5 ms (2.67×) | — | — | 35.7 ms (5.45×) | — | **6.6 ms** | 9.4 ms (1.44×) |
| s3 | 25.6 ms (1.56×) | — | — | 42.8 ms (2.62×) | — | **16.4 ms** | 22.3 ms (1.37×) |
| s3+20ms | 141 ms (1.24×) | — | — | 158 ms (1.39×) | — | **113 ms** | 142 ms (1.25×) |

## `read_row_group`: Read the last row group of a file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | **38.3 ms** | — | — | 70.7 ms (1.85×) | — | 43.8 ms (1.14×) | 43.9 ms (1.15×) |
| s3 | **40.7 ms** | — | — | 85.3 ms (2.10×) | — | 60.3 ms (1.48×) | 57.3 ms (1.41×) |
| s3+20ms | 140 ms (1.05×) | — | — | 182 ms (1.37×) | — | **133 ms** | 134 ms (1.00×) |

## `write_file`: Write a table to one file

| storage | pyarrow | pyarrow-system | pyarrow-jemalloc | pyarrow-lowmem | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|---:|---:|---:|
| local | 219 ms (1.27×) | — | — | 221 ms (1.28×) | 206 ms (1.20×) | 172 ms (1.00×) | **172 ms** |
| s3 | 262 ms (1.12×) | — | — | 261 ms (1.11×) | 270 ms (1.15×) | **235 ms** | 311 ms (1.32×) |
| s3+20ms | 354 ms (1.05×) | — | — | 350 ms (1.04×) | **337 ms** | 340 ms (1.01×) | 538 ms (1.60×) |

## All measurements

MB/s relates the size of the one-file fixture to the median time (the dataset holds the same data). CPU is process CPU time over wall time: above 1 means several threads were busy. Peak memory is the growth of the resident set during a run. Calls are read or write calls on a Python file-like.

| case | median | min | MB/s | CPU/wall | first batch | peak MiB | calls | runs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `read_file/local/pyarrow` | 37.4 ms | 30.6 ms | 2055 | 4.42 |  | 568 |  | 5 |
| `read_file/local/pyarrow-lowmem` | 139 ms | 137 ms | 552 | 1.03 |  | 241 |  | 5 |
| `read_file/local/arro3` | 95.5 ms | 86.7 ms | 805 | 1.00 |  | 190 |  | 5 |
| `read_file/local/disco-parquet` | 41.6 ms | 39.6 ms | 1848 | 1.87 |  | 207 |  | 5 |
| `read_file/local/disco-parquet-lowmem` | 75.2 ms | 71.2 ms | 1022 | 0.99 |  | 205 |  | 5 |
| `read_file/s3/pyarrow` | 49.0 ms | 44.7 ms | 1569 | 3.65 |  | 547 |  | 5 |
| `read_file/s3/pyarrow-lowmem` | 153 ms | 144 ms | 501 | 1.02 |  | 271 |  | 5 |
| `read_file/s3/arro3` | 125 ms | 114 ms | 613 | 0.91 |  | 419 |  | 5 |
| `read_file/s3/disco-parquet` | 66.9 ms | 62.2 ms | 1149 | 1.59 |  | 391 |  | 5 |
| `read_file/s3/disco-parquet-lowmem` | 112 ms | 110 ms | 686 | 0.95 |  | 372 |  | 5 |
| `read_file/s3+20ms/pyarrow` | 184 ms | 176 ms | 418 | 1.00 |  | 547 |  | 5 |
| `read_file/s3+20ms/pyarrow-lowmem` | 301 ms | 284 ms | 255 | 0.53 |  | 264 |  | 5 |
| `read_file/s3+20ms/arro3` | 215 ms | 206 ms | 358 | 0.49 |  | 316 |  | 5 |
| `read_file/s3+20ms/disco-parquet` | 155 ms | 141 ms | 497 | 0.75 |  | 344 |  | 5 |
| `read_file/s3+20ms/disco-parquet-lowmem` | 222 ms | 217 ms | 347 | 0.48 |  | 368 |  | 5 |
| `stream_file/local/pyarrow` | 81.1 ms | 78.0 ms | 949 | 2.40 | 9.8 ms | 303 |  | 5 |
| `stream_file/local/pyarrow-lowmem` | 144 ms | 143 ms | 534 | 0.99 | 13.5 ms | 120 |  | 5 |
| `stream_file/local/arro3` | 82.4 ms | 81.2 ms | 933 | 1.00 | 4.6 ms | 31 |  | 5 |
| `stream_file/local/disco-parquet` | 72.2 ms | 71.4 ms | 1065 | 1.01 | 4.5 ms | 32 |  | 5 |
| `stream_file/local/disco-parquet-lowmem` | 73.5 ms | 73.0 ms | 1046 | 1.00 | 4.3 ms | 28 |  | 5 |
| `stream_file/s3/pyarrow` | 95.4 ms | 89.7 ms | 806 | 2.12 | 21.0 ms | 307 |  | 5 |
| `stream_file/s3/pyarrow-lowmem` | 170 ms | 166 ms | 452 | 0.93 | 32.5 ms | 119 |  | 5 |
| `stream_file/s3/arro3` | 4.03 s | 3.94 s | 19 | 0.66 | 225 ms | 45 |  | 4 |
| `stream_file/s3/disco-parquet` | 102 ms | 82.3 ms | 753 | 0.96 | 34.4 ms | 167 |  | 5 |
| `stream_file/s3/disco-parquet-lowmem` | 105 ms | 99.8 ms | 733 | 1.01 | 35.0 ms | 146 |  | 5 |
| `stream_file/s3+20ms/pyarrow` | 231 ms | 219 ms | 333 | 0.90 | 130 ms | 279 |  | 5 |
| `stream_file/s3+20ms/pyarrow-lowmem` | 288 ms | 285 ms | 267 | 0.57 | 127 ms | 118 |  | 5 |
| `stream_file/s3+20ms/arro3` | 44.6 s | 44.6 s | 2 | 0.11 | 2.26 s | 46 |  | 2 |
| `stream_file/s3+20ms/disco-parquet` | 192 ms | 184 ms | 400 | 0.53 | 126 ms | 150 |  | 5 |
| `stream_file/s3+20ms/disco-parquet-lowmem` | 206 ms | 179 ms | 373 | 0.59 | 116 ms | 149 |  | 5 |
| `read_metadata/local/pyarrow` | 0.13 ms | 0.11 ms |  | 1.00 |  | 3 |  | 5 |
| `read_metadata/local/pyarrow-lowmem` | 0.10 ms | 0.09 ms |  | 1.00 |  | 3 |  | 5 |
| `read_metadata/local/arro3` | 0.06 ms | 0.05 ms |  | 0.91 |  | 5 |  | 5 |
| `read_metadata/local/disco-parquet` | 0.05 ms | 0.04 ms |  | 0.99 |  | 4 |  | 5 |
| `read_metadata/local/disco-parquet-lowmem` | 0.05 ms | 0.04 ms |  | 0.99 |  | 4 |  | 5 |
| `read_metadata/s3/pyarrow` | 1.7 ms | 1.5 ms |  | 0.35 |  | 3 |  | 5 |
| `read_metadata/s3/pyarrow-lowmem` | 1.8 ms | 1.2 ms |  | 0.44 |  | 3 |  | 5 |
| `read_metadata/s3/arro3` | 2.2 ms | 1.8 ms |  | 0.28 |  | 7 |  | 5 |
| `read_metadata/s3/disco-parquet` | 3.7 ms | 3.5 ms |  | 0.78 |  | 9 |  | 5 |
| `read_metadata/s3/disco-parquet-lowmem` | 3.7 ms | 3.2 ms |  | 0.73 |  | 9 |  | 5 |
| `read_metadata/s3+20ms/pyarrow` | 46.2 ms | 45.3 ms |  | 0.04 |  | 3 |  | 5 |
| `read_metadata/s3+20ms/pyarrow-lowmem` | 45.5 ms | 44.8 ms |  | 0.04 |  | 3 |  | 5 |
| `read_metadata/s3+20ms/arro3` | 68.8 ms | 67.4 ms |  | 0.03 |  | 7 |  | 5 |
| `read_metadata/s3+20ms/disco-parquet` | 47.7 ms | 47.2 ms |  | 0.07 |  | 9 |  | 5 |
| `read_metadata/s3+20ms/disco-parquet-lowmem` | 48.5 ms | 47.0 ms |  | 0.08 |  | 9 |  | 5 |
| `read_columns/local/pyarrow` | 17.5 ms | 15.9 ms |  | 2.05 |  | 266 |  | 5 |
| `read_columns/local/pyarrow-lowmem` | 35.7 ms | 35.4 ms |  | 1.02 |  | 100 |  | 5 |
| `read_columns/local/disco-parquet` | 6.6 ms | 6.5 ms |  | 1.64 |  | 70 |  | 5 |
| `read_columns/local/disco-parquet-lowmem` | 9.4 ms | 9.3 ms |  | 0.98 |  | 56 |  | 5 |
| `read_columns/s3/pyarrow` | 25.6 ms | 24.0 ms |  | 1.54 |  | 227 |  | 5 |
| `read_columns/s3/pyarrow-lowmem` | 42.8 ms | 41.6 ms |  | 0.97 |  | 106 |  | 5 |
| `read_columns/s3/disco-parquet` | 16.4 ms | 14.9 ms |  | 1.32 |  | 156 |  | 5 |
| `read_columns/s3/disco-parquet-lowmem` | 22.3 ms | 20.7 ms |  | 0.87 |  | 119 |  | 5 |
| `read_columns/s3+20ms/pyarrow` | 141 ms | 140 ms |  | 0.30 |  | 239 |  | 5 |
| `read_columns/s3+20ms/pyarrow-lowmem` | 158 ms | 156 ms |  | 0.28 |  | 94 |  | 5 |
| `read_columns/s3+20ms/disco-parquet` | 113 ms | 105 ms |  | 0.21 |  | 123 |  | 5 |
| `read_columns/s3+20ms/disco-parquet-lowmem` | 142 ms | 136 ms |  | 0.19 |  | 129 |  | 5 |
| `read_row_group/local/pyarrow` | 38.3 ms | 37.0 ms |  | 2.16 |  | 355 |  | 5 |
| `read_row_group/local/pyarrow-lowmem` | 70.7 ms | 67.6 ms |  | 0.99 |  | 151 |  | 5 |
| `read_row_group/local/disco-parquet` | 43.8 ms | 43.4 ms |  | 0.99 |  | 87 |  | 5 |
| `read_row_group/local/disco-parquet-lowmem` | 43.9 ms | 41.6 ms |  | 1.00 |  | 89 |  | 5 |
| `read_row_group/s3/pyarrow` | 40.7 ms | 35.4 ms |  | 1.92 |  | 339 |  | 5 |
| `read_row_group/s3/pyarrow-lowmem` | 85.3 ms | 83.3 ms |  | 0.90 |  | 179 |  | 5 |
| `read_row_group/s3/disco-parquet` | 60.3 ms | 47.7 ms |  | 0.88 |  | 196 |  | 5 |
| `read_row_group/s3/disco-parquet-lowmem` | 57.3 ms | 53.6 ms |  | 0.89 |  | 194 |  | 5 |
| `read_row_group/s3+20ms/pyarrow` | 140 ms | 136 ms |  | 0.58 |  | 341 |  | 5 |
| `read_row_group/s3+20ms/pyarrow-lowmem` | 182 ms | 176 ms |  | 0.43 |  | 172 |  | 5 |
| `read_row_group/s3+20ms/disco-parquet` | 133 ms | 121 ms |  | 0.45 |  | 205 |  | 5 |
| `read_row_group/s3+20ms/disco-parquet-lowmem` | 134 ms | 127 ms |  | 0.39 |  | 220 |  | 5 |
| `write_file/local/pyarrow` | 219 ms | 219 ms | 351 | 1.00 |  | 2 |  | 5 |
| `write_file/local/pyarrow-lowmem` | 221 ms | 219 ms | 349 | 1.00 |  | 13 |  | 5 |
| `write_file/local/arro3` | 206 ms | 205 ms | 373 | 1.00 |  | 58 |  | 5 |
| `write_file/local/disco-parquet` | 172 ms | 171 ms | 447 | 1.00 |  | 53 |  | 5 |
| `write_file/local/disco-parquet-lowmem` | 172 ms | 170 ms | 447 | 1.00 |  | 53 |  | 5 |
| `write_file/s3/pyarrow` | 262 ms | 258 ms | 293 | 0.95 |  | 18 |  | 5 |
| `write_file/s3/pyarrow-lowmem` | 261 ms | 259 ms | 294 | 0.95 |  | 16 |  | 5 |
| `write_file/s3/arro3` | 270 ms | 264 ms | 285 | 1.01 |  | 96 |  | 5 |
| `write_file/s3/disco-parquet` | 235 ms | 216 ms | 328 | 0.86 |  | 68 |  | 5 |
| `write_file/s3/disco-parquet-lowmem` | 311 ms | 294 ms | 247 | 0.63 |  | 62 |  | 5 |
| `write_file/s3+20ms/pyarrow` | 354 ms | 350 ms | 217 | 0.70 |  | 26 |  | 5 |
| `write_file/s3+20ms/pyarrow-lowmem` | 350 ms | 349 ms | 220 | 0.70 |  | 45 |  | 5 |
| `write_file/s3+20ms/arro3` | 337 ms | 329 ms | 228 | 0.81 |  | 96 |  | 5 |
| `write_file/s3+20ms/disco-parquet` | 340 ms | 328 ms | 227 | 0.60 |  | 71 |  | 5 |
| `write_file/s3+20ms/disco-parquet-lowmem` | 538 ms | 535 ms | 143 | 0.39 |  | 64 |  | 5 |
