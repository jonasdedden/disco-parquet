# disco-parquet vs. pyarrow vs. arro3

- Machine: Intel(R) Core(TM) Ultra 7 258V, 8 logical CPUs, Linux 7.3.7-2-cachyos
- Python 3.12.13; disco-parquet 0.1.0, pyarrow 26.0.1, arro3-io 0.9.1, obstore 0.12.1, fsspec 2026.9.0
- Data: 2,000,000 rows × 8 columns, 90.2 MiB as one snappy file written by pyarrow, row groups of 131,072 rows, batches of 65,536 rows; a dataset of 8 such files; 100 small files of 1,000 rows
- S3 server: versitygw; HTTP server: Python `http.server` with `sendfile`; `+Nms` adds N ms of round-trip time through a delay-line proxy; `pyfile+Nms` sleeps N ms per call of a Python file-like
- Median of 5 runs after a warm-up run, each case in a fresh process

Times are wall-clock; the fastest library is in bold, the others are relative to it. — means the library has no API for it.

## `read_file`: Read a whole file into a table

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | **29.9 ms** | 109 ms (3.64×) | 32.1 ms (1.08×) | 88.6 ms (2.97×) |
| memory | 29.1 ms (1.11×) | 103 ms (3.92×) | **26.3 ms** | 84.1 ms (3.20×) |
| bytesio | **28.4 ms** | 108 ms (3.81×) | 35.8 ms (1.26×) | 91.0 ms (3.21×) |
| pyfile | 36.2 ms (1.10×) | 110 ms (3.34×) | **33.0 ms** | 99.0 ms (3.00×) |
| pyfile+1ms | **38.3 ms** | 4.78 s (124.78×) | 50.0 ms (1.31×) | 109 ms (2.84×) |
| http | 55.0 ms (1.48×) | 135 ms (3.62×) | **37.2 ms** | 131 ms (3.52×) |
| http+20ms | 215 ms (1.16×) | 607 ms (3.28×) | **185 ms** | 411 ms (2.22×) |
| s3 | 47.1 ms (1.05×) | 157 ms (3.52×) | **44.7 ms** | 135 ms (3.02×) |
| s3+20ms | 196 ms (1.11×) | 581 ms (3.29×) | **177 ms** | 372 ms (2.11×) |

## `stream_file`: Iterate over the record batches of a file; also measures the time to the first batch

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | **82.5 ms** | 95.7 ms (1.16×) | 84.6 ms (1.03×) | 85.5 ms (1.04×) |
| memory | **73.8 ms** | 96.1 ms (1.30×) | 89.8 ms (1.22×) | 79.4 ms (1.08×) |
| bytesio | **83.1 ms** | 94.5 ms (1.14×) | 85.5 ms (1.03×) | 83.9 ms (1.01×) |
| pyfile | 94.0 ms (1.08×) | 102 ms (1.18×) | **87.1 ms** | 88.9 ms (1.02×) |
| pyfile+1ms | **95.4 ms** | 4.82 s (50.53×) | 108 ms (1.13×) | 108 ms (1.14×) |
| http | 117 ms (1.23×) | 3.80 s (40.17×) | **94.6 ms** | 105 ms (1.11×) |
| http+20ms | 267 ms (1.17×) | 52.3 s (230.12×) | **227 ms** | 386 ms (1.70×) |
| s3 | **108 ms** | 4.50 s (41.57×) | 113 ms (1.04×) | 109 ms (1.00×) |
| s3+20ms | 235 ms (1.04×) | 54.2 s (240.82×) | **225 ms** | 381 ms (1.69×) |

Time to the first batch:

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | 7.1 ms (1.63×) | 4.5 ms (1.05×) | 4.5 ms (1.05×) | **4.3 ms** |
| memory | **3.4 ms** | 6.5 ms (1.89×) | 5.1 ms (1.48×) | 3.9 ms (1.12×) |
| bytesio | 5.6 ms (1.32×) | 4.5 ms (1.05×) | 4.3 ms (1.00×) | **4.3 ms** |
| pyfile | 9.6 ms (2.14×) | 4.9 ms (1.08×) | **4.5 ms** | 4.6 ms (1.02×) |
| pyfile+1ms | 11.1 ms (1.63×) | 196 ms (28.74×) | 6.9 ms (1.01×) | **6.8 ms** |
| http | 24.2 ms (2.14×) | 179 ms (15.88×) | 14.1 ms (1.25×) | **11.3 ms** |
| http+20ms | 101 ms (1.01×) | 2.17 s (21.92×) | 126 ms (1.27×) | **99.1 ms** |
| s3 | 17.2 ms (1.42×) | 215 ms (17.77×) | 20.3 ms (1.68×) | **12.1 ms** |
| s3+20ms | **84.9 ms** | 2.28 s (26.87×) | 120 ms (1.42×) | 101 ms (1.19×) |

## `read_metadata`: Open a file and read its footer

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | 0.16 ms (2.00×) | 0.09 ms (1.14×) | 0.09 ms (1.17×) | **0.08 ms** |
| pyfile | 0.18 ms (1.71×) | 0.12 ms (1.09×) | **0.11 ms** | 0.11 ms (1.00×) |
| pyfile+1ms | 1.3 ms (1.04×) | 3.4 ms (2.77×) | 1.3 ms (1.05×) | **1.2 ms** |
| http | **1.6 ms** | 2.2 ms (1.40×) | 3.4 ms (2.18×) | 3.5 ms (2.26×) |
| http+20ms | **46.6 ms** | 69.3 ms (1.49×) | 47.9 ms (1.03×) | 47.8 ms (1.03×) |
| s3 | **1.9 ms** | 2.5 ms (1.29×) | 3.5 ms (1.82×) | 3.6 ms (1.88×) |
| s3+20ms | **47.4 ms** | 71.7 ms (1.51×) | 48.7 ms (1.03×) | 48.6 ms (1.03×) |

## `read_columns`: Read 2 of the 8 columns of a file

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | 7.9 ms (1.18×) | — | **6.7 ms** | 16.3 ms (2.44×) |
| pyfile | 11.6 ms (1.13×) | — | **10.3 ms** | 16.3 ms (1.58×) |
| pyfile+1ms | 52.7 ms (1.20×) | — | **44.0 ms** | 70.2 ms (1.60×) |
| http | 98.9 ms (5.40×) | — | **18.3 ms** | 38.3 ms (2.09×) |
| http+20ms | 965 ms (7.14×) | — | **135 ms** | 305 ms (2.26×) |
| s3 | **18.1 ms** | — | 19.1 ms (1.06×) | 36.0 ms (1.99×) |
| s3+20ms | 199 ms (1.45×) | — | **137 ms** | 307 ms (2.24×) |

## `read_row_group`: Read the last row group of a file

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | **2.5 ms** | — | 3.1 ms (1.23×) | 2.7 ms (1.07×) |
| pyfile | **3.1 ms** | — | 3.2 ms (1.02×) | 3.5 ms (1.14×) |
| pyfile+1ms | **5.1 ms** | — | 5.9 ms (1.16×) | 5.8 ms (1.15×) |
| http | **6.6 ms** | — | 7.3 ms (1.10×) | 7.4 ms (1.11×) |
| http+20ms | 80.1 ms (1.07×) | — | **75.0 ms** | 75.8 ms (1.01×) |
| s3 | **5.0 ms** | — | 8.0 ms (1.59×) | 7.3 ms (1.45×) |
| s3+20ms | 77.0 ms (1.01×) | — | 77.5 ms (1.02×) | **76.2 ms** |

## `read_dataset`: Read a dataset of several large files into one table

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | **30.5 ms** | 107 ms (3.52×) | 34.9 ms (1.14×) | 90.6 ms (2.97×) |
| s3 | 49.1 ms (1.21×) | **40.5 ms** | 42.5 ms (1.05×) | 150 ms (3.71×) |
| s3+20ms | 290 ms (1.50×) | **193 ms** | 197 ms (1.02×) | 575 ms (2.98×) |

## `read_small_files`: Read a dataset of many small files into one table

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | 12.9 ms (2.13×) | 11.3 ms (1.86×) | **6.1 ms** | 16.4 ms (2.70×) |
| s3 | 56.8 ms (4.38×) | 35.5 ms (2.74×) | **13.0 ms** | 84.1 ms (6.49×) |
| s3+20ms | 1.41 s (12.76×) | **111 ms** | 118 ms (1.07×) | 2.46 s (22.29×) |

## `write_file`: Write a table to one file

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | 502 ms (1.27×) | 466 ms (1.18×) | 398 ms (1.01×) | **395 ms** |
| bytesio | 522 ms (1.25×) | 468 ms (1.12×) | **419 ms** | 433 ms (1.03×) |
| pyfile | 511 ms (1.29×) | 442 ms (1.12×) | **395 ms** | 402 ms (1.02×) |
| pyfile+1ms | 3.24 s (6.37×) | 15.3 s (30.14×) | **509 ms** | 535 ms (1.05×) |
| s3 | 558 ms (1.23×) | 544 ms (1.20×) | **453 ms** | 598 ms (1.32×) |
| s3+20ms | 651 ms (1.17×) | 616 ms (1.11×) | **555 ms** | 926 ms (1.67×) |

## `write_dataset`: Write a table as a dataset of several files

| storage | pyarrow | arro3 | disco-parquet | disco-parquet-lowmem |
|---|---:|---:|---:|---:|
| local | **128 ms** | 489 ms (3.82×) | 205 ms (1.61×) | 397 ms (3.11×) |
| s3 | **172 ms** | 726 ms (4.21×) | 347 ms (2.01×) | 636 ms (3.69×) |
| s3+20ms | **450 ms** | 1.26 s (2.79×) | 688 ms (1.53×) | 1.42 s (3.15×) |

## All measurements

MB/s relates the size of the one-file fixture to the median time (the dataset holds the same data). CPU is process CPU time over wall time: above 1 means several threads were busy. Peak memory is the growth of the resident set during a run. Calls are read or write calls on a Python file-like.

| case | median | min | MB/s | CPU/wall | first batch | peak MiB | calls | runs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `read_file/local/pyarrow` | 29.9 ms | 29.5 ms | 3167 | 6.06 |  | 485 |  | 5 |
| `read_file/local/arro3` | 109 ms | 94.7 ms | 869 | 1.00 |  | 206 |  | 5 |
| `read_file/local/disco-parquet` | 32.1 ms | 28.9 ms | 2945 | 3.31 |  | 249 |  | 5 |
| `read_file/local/disco-parquet-lowmem` | 88.6 ms | 84.2 ms | 1068 | 0.98 |  | 222 |  | 5 |
| `read_file/memory/pyarrow` | 29.1 ms | 27.3 ms | 3251 | 5.93 |  | 383 |  | 5 |
| `read_file/memory/arro3` | 103 ms | 91.0 ms | 917 | 1.00 |  | 207 |  | 5 |
| `read_file/memory/disco-parquet` | 26.3 ms | 25.9 ms | 3596 | 3.63 |  | 253 |  | 5 |
| `read_file/memory/disco-parquet-lowmem` | 84.1 ms | 77.8 ms | 1125 | 0.99 |  | 220 |  | 5 |
| `read_file/bytesio/pyarrow` | 28.4 ms | 26.6 ms | 3331 | 6.53 |  | 462 |  | 5 |
| `read_file/bytesio/arro3` | 108 ms | 100 ms | 874 | 1.00 |  | 204 |  | 5 |
| `read_file/bytesio/disco-parquet` | 35.8 ms | 34.1 ms | 2645 | 3.17 |  | 275 |  | 5 |
| `read_file/bytesio/disco-parquet-lowmem` | 91.0 ms | 88.7 ms | 1039 | 0.99 |  | 221 |  | 5 |
| `read_file/pyfile/pyarrow` | 36.2 ms | 34.9 ms | 2612 | 5.66 |  | 607 | 4 | 5 |
| `read_file/pyfile/arro3` | 110 ms | 106 ms | 857 | 1.00 |  | 205 | 3861 | 5 |
| `read_file/pyfile/disco-parquet` | 33.0 ms | 32.0 ms | 2864 | 3.36 |  | 264 | 17 | 5 |
| `read_file/pyfile/disco-parquet-lowmem` | 99.0 ms | 94.5 ms | 955 | 0.97 |  | 213 | 17 | 5 |
| `read_file/pyfile+1ms/pyarrow` | 38.3 ms | 34.9 ms | 2472 | 5.19 |  | 613 | 4 | 5 |
| `read_file/pyfile+1ms/arro3` | 4.78 s | 4.70 s | 20 | 0.11 |  | 202 | 3861 | 4 |
| `read_file/pyfile+1ms/disco-parquet` | 50.0 ms | 42.4 ms | 1891 | 2.35 |  | 261 | 17 | 5 |
| `read_file/pyfile+1ms/disco-parquet-lowmem` | 109 ms | 107 ms | 871 | 0.81 |  | 223 | 17 | 5 |
| `read_file/http/pyarrow` | 55.0 ms | 50.9 ms | 1718 | 3.90 |  | 553 |  | 5 |
| `read_file/http/arro3` | 135 ms | 120 ms | 702 | 0.94 |  | 356 |  | 5 |
| `read_file/http/disco-parquet` | 37.2 ms | 35.7 ms | 2541 | 4.47 |  | 331 |  | 5 |
| `read_file/http/disco-parquet-lowmem` | 131 ms | 118 ms | 723 | 1.04 |  | 324 |  | 5 |
| `read_file/http+20ms/pyarrow` | 215 ms | 203 ms | 440 | 1.08 |  | 596 |  | 5 |
| `read_file/http+20ms/arro3` | 607 ms | 576 ms | 156 | 0.28 |  | 370 |  | 5 |
| `read_file/http+20ms/disco-parquet` | 185 ms | 173 ms | 511 | 0.87 |  | 333 |  | 5 |
| `read_file/http+20ms/disco-parquet-lowmem` | 411 ms | 370 ms | 230 | 0.36 |  | 364 |  | 5 |
| `read_file/s3/pyarrow` | 47.1 ms | 42.4 ms | 2007 | 4.30 |  | 522 |  | 5 |
| `read_file/s3/arro3` | 157 ms | 143 ms | 601 | 0.91 |  | 295 |  | 5 |
| `read_file/s3/disco-parquet` | 44.7 ms | 40.1 ms | 2117 | 3.66 |  | 341 |  | 5 |
| `read_file/s3/disco-parquet-lowmem` | 135 ms | 116 ms | 702 | 0.97 |  | 367 |  | 5 |
| `read_file/s3+20ms/pyarrow` | 196 ms | 181 ms | 483 | 1.09 |  | 504 |  | 5 |
| `read_file/s3+20ms/arro3` | 581 ms | 564 ms | 163 | 0.28 |  | 271 |  | 5 |
| `read_file/s3+20ms/disco-parquet` | 177 ms | 166 ms | 536 | 0.92 |  | 377 |  | 5 |
| `read_file/s3+20ms/disco-parquet-lowmem` | 372 ms | 346 ms | 254 | 0.39 |  | 365 |  | 5 |
| `stream_file/local/pyarrow` | 82.5 ms | 79.7 ms | 1146 | 2.45 | 7.1 ms | 389 |  | 5 |
| `stream_file/local/arro3` | 95.7 ms | 94.9 ms | 988 | 1.00 | 4.5 ms | 31 |  | 5 |
| `stream_file/local/disco-parquet` | 84.6 ms | 83.5 ms | 1118 | 1.02 | 4.5 ms | 32 |  | 5 |
| `stream_file/local/disco-parquet-lowmem` | 85.5 ms | 83.5 ms | 1106 | 0.98 | 4.3 ms | 29 |  | 5 |
| `stream_file/memory/pyarrow` | 73.8 ms | 69.8 ms | 1281 | 2.58 | 3.4 ms | 213 |  | 5 |
| `stream_file/memory/arro3` | 96.1 ms | 91.4 ms | 985 | 0.99 | 6.5 ms | 32 |  | 5 |
| `stream_file/memory/disco-parquet` | 89.8 ms | 82.8 ms | 1053 | 0.99 | 5.1 ms | 27 |  | 5 |
| `stream_file/memory/disco-parquet-lowmem` | 79.4 ms | 77.0 ms | 1191 | 0.99 | 3.9 ms | 27 |  | 5 |
| `stream_file/bytesio/pyarrow` | 83.1 ms | 78.8 ms | 1139 | 2.42 | 5.6 ms | 323 |  | 5 |
| `stream_file/bytesio/arro3` | 94.5 ms | 93.3 ms | 1000 | 1.00 | 4.5 ms | 31 |  | 5 |
| `stream_file/bytesio/disco-parquet` | 85.5 ms | 83.8 ms | 1106 | 1.00 | 4.3 ms | 39 |  | 5 |
| `stream_file/bytesio/disco-parquet-lowmem` | 83.9 ms | 83.8 ms | 1127 | 1.00 | 4.3 ms | 39 |  | 5 |
| `stream_file/pyfile/pyarrow` | 94.0 ms | 90.9 ms | 1006 | 2.26 | 9.6 ms | 345 | 4 | 5 |
| `stream_file/pyfile/arro3` | 102 ms | 101 ms | 923 | 1.00 | 4.9 ms | 31 | 3861 | 5 |
| `stream_file/pyfile/disco-parquet` | 87.1 ms | 86.7 ms | 1086 | 1.00 | 4.5 ms | 43 | 17 | 5 |
| `stream_file/pyfile/disco-parquet-lowmem` | 88.9 ms | 87.9 ms | 1064 | 0.99 | 4.6 ms | 39 | 17 | 5 |
| `stream_file/pyfile+1ms/pyarrow` | 95.4 ms | 92.8 ms | 992 | 2.23 | 11.1 ms | 357 | 4 | 5 |
| `stream_file/pyfile+1ms/arro3` | 4.82 s | 4.66 s | 20 | 0.11 | 196 ms | 30 | 3861 | 4 |
| `stream_file/pyfile+1ms/disco-parquet` | 108 ms | 107 ms | 878 | 0.82 | 6.9 ms | 38 | 17 | 5 |
| `stream_file/pyfile+1ms/disco-parquet-lowmem` | 108 ms | 108 ms | 873 | 0.82 | 6.8 ms | 38 | 17 | 5 |
| `stream_file/http/pyarrow` | 117 ms | 112 ms | 809 | 2.02 | 24.2 ms | 398 |  | 5 |
| `stream_file/http/arro3` | 3.80 s | 3.71 s | 25 | 0.77 | 179 ms | 45 |  | 5 |
| `stream_file/http/disco-parquet` | 94.6 ms | 89.5 ms | 999 | 1.26 | 14.1 ms | 194 |  | 5 |
| `stream_file/http/disco-parquet-lowmem` | 105 ms | 101 ms | 898 | 1.17 | 11.3 ms | 132 |  | 5 |
| `stream_file/http+20ms/pyarrow` | 267 ms | 257 ms | 355 | 0.91 | 101 ms | 422 |  | 5 |
| `stream_file/http+20ms/arro3` | 52.3 s | 52.1 s | 2 | 0.11 | 2.17 s | 46 |  | 2 |
| `stream_file/http+20ms/disco-parquet` | 227 ms | 217 ms | 416 | 0.55 | 126 ms | 152 |  | 5 |
| `stream_file/http+20ms/disco-parquet-lowmem` | 386 ms | 377 ms | 245 | 0.34 | 99.1 ms | 145 |  | 5 |
| `stream_file/s3/pyarrow` | 108 ms | 101 ms | 874 | 2.03 | 17.2 ms | 379 |  | 5 |
| `stream_file/s3/arro3` | 4.50 s | 4.47 s | 21 | 0.69 | 215 ms | 45 |  | 4 |
| `stream_file/s3/disco-parquet` | 113 ms | 98.8 ms | 841 | 1.23 | 20.3 ms | 192 |  | 5 |
| `stream_file/s3/disco-parquet-lowmem` | 109 ms | 104 ms | 870 | 1.15 | 12.1 ms | 142 |  | 5 |
| `stream_file/s3+20ms/pyarrow` | 235 ms | 230 ms | 403 | 0.94 | 84.9 ms | 383 |  | 5 |
| `stream_file/s3+20ms/arro3` | 54.2 s | 54.1 s | 2 | 0.13 | 2.28 s | 47 |  | 2 |
| `stream_file/s3+20ms/disco-parquet` | 225 ms | 222 ms | 420 | 0.57 | 120 ms | 174 |  | 5 |
| `stream_file/s3+20ms/disco-parquet-lowmem` | 381 ms | 317 ms | 249 | 0.37 | 101 ms | 140 |  | 5 |
| `read_metadata/local/pyarrow` | 0.16 ms | 0.15 ms |  | 1.00 |  | 3 |  | 5 |
| `read_metadata/local/arro3` | 0.09 ms | 0.09 ms |  | 1.00 |  | 5 |  | 5 |
| `read_metadata/local/disco-parquet` | 0.09 ms | 0.09 ms |  | 0.99 |  | 3 |  | 5 |
| `read_metadata/local/disco-parquet-lowmem` | 0.08 ms | 0.07 ms |  | 0.99 |  | 3 |  | 5 |
| `read_metadata/pyfile/pyarrow` | 0.18 ms | 0.15 ms |  | 1.00 |  | 3 | 1 | 5 |
| `read_metadata/pyfile/arro3` | 0.12 ms | 0.10 ms |  | 0.98 |  | 5 | 3 | 5 |
| `read_metadata/pyfile/disco-parquet` | 0.11 ms | 0.10 ms |  | 1.00 |  | 3 | 1 | 5 |
| `read_metadata/pyfile/disco-parquet-lowmem` | 0.11 ms | 0.09 ms |  | 1.00 |  | 3 | 1 | 5 |
| `read_metadata/pyfile+1ms/pyarrow` | 1.3 ms | 1.2 ms |  | 0.16 |  | 3 | 1 | 5 |
| `read_metadata/pyfile+1ms/arro3` | 3.4 ms | 3.3 ms |  | 0.04 |  | 5 | 3 | 5 |
| `read_metadata/pyfile+1ms/disco-parquet` | 1.3 ms | 1.2 ms |  | 0.11 |  | 3 | 1 | 5 |
| `read_metadata/pyfile+1ms/disco-parquet-lowmem` | 1.2 ms | 1.2 ms |  | 0.11 |  | 3 | 1 | 5 |
| `read_metadata/http/pyarrow` | 1.6 ms | 1.2 ms |  | 0.55 |  | 3 |  | 5 |
| `read_metadata/http/arro3` | 2.2 ms | 1.5 ms |  | 0.39 |  | 6 |  | 5 |
| `read_metadata/http/disco-parquet` | 3.4 ms | 3.3 ms |  | 0.79 |  | 8 |  | 5 |
| `read_metadata/http/disco-parquet-lowmem` | 3.5 ms | 3.3 ms |  | 0.77 |  | 8 |  | 5 |
| `read_metadata/http+20ms/pyarrow` | 46.6 ms | 45.9 ms |  | 0.06 |  | 3 |  | 5 |
| `read_metadata/http+20ms/arro3` | 69.3 ms | 68.0 ms |  | 0.04 |  | 6 |  | 5 |
| `read_metadata/http+20ms/disco-parquet` | 47.9 ms | 47.4 ms |  | 0.08 |  | 8 |  | 5 |
| `read_metadata/http+20ms/disco-parquet-lowmem` | 47.8 ms | 46.6 ms |  | 0.08 |  | 8 |  | 5 |
| `read_metadata/s3/pyarrow` | 1.9 ms | 1.5 ms |  | 0.38 |  | 3 |  | 5 |
| `read_metadata/s3/arro3` | 2.5 ms | 1.7 ms |  | 0.38 |  | 7 |  | 5 |
| `read_metadata/s3/disco-parquet` | 3.5 ms | 3.4 ms |  | 0.77 |  | 8 |  | 5 |
| `read_metadata/s3/disco-parquet-lowmem` | 3.6 ms | 3.2 ms |  | 0.76 |  | 8 |  | 5 |
| `read_metadata/s3+20ms/pyarrow` | 47.4 ms | 46.5 ms |  | 0.04 |  | 3 |  | 5 |
| `read_metadata/s3+20ms/arro3` | 71.7 ms | 71.5 ms |  | 0.05 |  | 7 |  | 5 |
| `read_metadata/s3+20ms/disco-parquet` | 48.7 ms | 47.1 ms |  | 0.08 |  | 8 |  | 5 |
| `read_metadata/s3+20ms/disco-parquet-lowmem` | 48.6 ms | 47.4 ms |  | 0.08 |  | 9 |  | 5 |
| `read_columns/local/pyarrow` | 7.9 ms | 7.5 ms |  | 5.37 |  | 205 |  | 5 |
| `read_columns/local/disco-parquet` | 6.7 ms | 6.1 ms |  | 3.09 |  | 79 |  | 5 |
| `read_columns/local/disco-parquet-lowmem` | 16.3 ms | 13.3 ms |  | 0.98 |  | 72 |  | 5 |
| `read_columns/pyfile/pyarrow` | 11.6 ms | 10.0 ms |  | 4.09 |  | 177 | 33 | 5 |
| `read_columns/pyfile/disco-parquet` | 10.3 ms | 8.6 ms |  | 2.34 |  | 85 | 32 | 5 |
| `read_columns/pyfile/disco-parquet-lowmem` | 16.3 ms | 16.1 ms |  | 0.98 |  | 70 | 32 | 5 |
| `read_columns/pyfile+1ms/pyarrow` | 52.7 ms | 50.8 ms |  | 1.01 |  | 185 | 33 | 5 |
| `read_columns/pyfile+1ms/disco-parquet` | 44.0 ms | 42.7 ms |  | 0.63 |  | 83 | 32 | 5 |
| `read_columns/pyfile+1ms/disco-parquet-lowmem` | 70.2 ms | 68.4 ms |  | 0.49 |  | 69 | 32 | 5 |
| `read_columns/http/pyarrow` | 98.9 ms | 96.3 ms |  | 1.11 |  | 317 |  | 5 |
| `read_columns/http/disco-parquet` | 18.3 ms | 17.8 ms |  | 2.23 |  | 102 |  | 5 |
| `read_columns/http/disco-parquet-lowmem` | 38.3 ms | 37.2 ms |  | 0.93 |  | 94 |  | 5 |
| `read_columns/http+20ms/pyarrow` | 965 ms | 954 ms |  | 0.17 |  | 307 |  | 5 |
| `read_columns/http+20ms/disco-parquet` | 135 ms | 133 ms |  | 0.37 |  | 108 |  | 5 |
| `read_columns/http+20ms/disco-parquet-lowmem` | 305 ms | 292 ms |  | 0.20 |  | 89 |  | 5 |
| `read_columns/s3/pyarrow` | 18.1 ms | 16.7 ms |  | 3.25 |  | 192 |  | 5 |
| `read_columns/s3/disco-parquet` | 19.1 ms | 17.7 ms |  | 2.13 |  | 103 |  | 5 |
| `read_columns/s3/disco-parquet-lowmem` | 36.0 ms | 33.4 ms |  | 0.90 |  | 94 |  | 5 |
| `read_columns/s3+20ms/pyarrow` | 199 ms | 195 ms |  | 0.38 |  | 187 |  | 5 |
| `read_columns/s3+20ms/disco-parquet` | 137 ms | 129 ms |  | 0.36 |  | 117 |  | 5 |
| `read_columns/s3+20ms/disco-parquet-lowmem` | 307 ms | 307 ms |  | 0.18 |  | 96 |  | 5 |
| `read_row_group/local/pyarrow` | 2.5 ms | 2.3 ms |  | 1.71 |  | 75 |  | 5 |
| `read_row_group/local/disco-parquet` | 3.1 ms | 2.6 ms |  | 0.99 |  | 11 |  | 5 |
| `read_row_group/local/disco-parquet-lowmem` | 2.7 ms | 2.6 ms |  | 0.99 |  | 11 |  | 5 |
| `read_row_group/pyfile/pyarrow` | 3.1 ms | 2.8 ms |  | 1.74 |  | 84 | 2 | 5 |
| `read_row_group/pyfile/disco-parquet` | 3.2 ms | 2.4 ms |  | 1.00 |  | 12 | 2 | 5 |
| `read_row_group/pyfile/disco-parquet-lowmem` | 3.5 ms | 3.2 ms |  | 1.00 |  | 12 | 2 | 5 |
| `read_row_group/pyfile+1ms/pyarrow` | 5.1 ms | 4.2 ms |  | 0.97 |  | 86 | 2 | 5 |
| `read_row_group/pyfile+1ms/disco-parquet` | 5.9 ms | 5.4 ms |  | 0.61 |  | 12 | 2 | 5 |
| `read_row_group/pyfile+1ms/disco-parquet-lowmem` | 5.8 ms | 5.4 ms |  | 0.62 |  | 12 | 2 | 5 |
| `read_row_group/http/pyarrow` | 6.6 ms | 6.1 ms |  | 1.10 |  | 82 |  | 5 |
| `read_row_group/http/disco-parquet` | 7.3 ms | 6.9 ms |  | 0.80 |  | 22 |  | 5 |
| `read_row_group/http/disco-parquet-lowmem` | 7.4 ms | 6.3 ms |  | 0.90 |  | 23 |  | 5 |
| `read_row_group/http+20ms/pyarrow` | 80.1 ms | 79.4 ms |  | 0.18 |  | 84 |  | 5 |
| `read_row_group/http+20ms/disco-parquet` | 75.0 ms | 74.6 ms |  | 0.11 |  | 24 |  | 5 |
| `read_row_group/http+20ms/disco-parquet-lowmem` | 75.8 ms | 75.2 ms |  | 0.13 |  | 24 |  | 5 |
| `read_row_group/s3/pyarrow` | 5.0 ms | 4.4 ms |  | 1.08 |  | 71 |  | 5 |
| `read_row_group/s3/disco-parquet` | 8.0 ms | 7.4 ms |  | 0.80 |  | 23 |  | 5 |
| `read_row_group/s3/disco-parquet-lowmem` | 7.3 ms | 7.0 ms |  | 0.83 |  | 21 |  | 5 |
| `read_row_group/s3+20ms/pyarrow` | 77.0 ms | 73.7 ms |  | 0.17 |  | 83 |  | 5 |
| `read_row_group/s3+20ms/disco-parquet` | 77.5 ms | 74.8 ms |  | 0.12 |  | 23 |  | 5 |
| `read_row_group/s3+20ms/disco-parquet-lowmem` | 76.2 ms | 74.4 ms |  | 0.12 |  | 24 |  | 5 |
| `read_dataset/local/pyarrow` | 30.5 ms | 29.2 ms | 3103 | 6.20 |  | 444 |  | 5 |
| `read_dataset/local/arro3` | 107 ms | 101 ms | 882 | 1.00 |  | 199 |  | 5 |
| `read_dataset/local/disco-parquet` | 34.9 ms | 33.3 ms | 2711 | 3.46 |  | 274 |  | 5 |
| `read_dataset/local/disco-parquet-lowmem` | 90.6 ms | 89.5 ms | 1044 | 0.97 |  | 195 |  | 5 |
| `read_dataset/s3/pyarrow` | 49.1 ms | 47.2 ms | 1927 | 4.40 |  | 458 |  | 5 |
| `read_dataset/s3/arro3` | 40.5 ms | 39.6 ms | 2336 | 4.00 |  | 346 |  | 5 |
| `read_dataset/s3/disco-parquet` | 42.5 ms | 42.2 ms | 2227 | 3.78 |  | 333 |  | 5 |
| `read_dataset/s3/disco-parquet-lowmem` | 150 ms | 146 ms | 629 | 0.94 |  | 311 |  | 5 |
| `read_dataset/s3+20ms/pyarrow` | 290 ms | 286 ms | 327 | 0.80 |  | 433 |  | 5 |
| `read_dataset/s3+20ms/arro3` | 193 ms | 169 ms | 491 | 0.87 |  | 353 |  | 5 |
| `read_dataset/s3+20ms/disco-parquet` | 197 ms | 195 ms | 481 | 0.85 |  | 346 |  | 5 |
| `read_dataset/s3+20ms/disco-parquet-lowmem` | 575 ms | 572 ms | 164 | 0.26 |  | 285 |  | 5 |
| `read_small_files/local/pyarrow` | 12.9 ms | 12.4 ms |  | 5.58 |  | 39 |  | 5 |
| `read_small_files/local/arro3` | 11.3 ms | 11.2 ms |  | 1.00 |  | 16 |  | 5 |
| `read_small_files/local/disco-parquet` | 6.1 ms | 5.7 ms |  | 2.82 |  | 17 |  | 5 |
| `read_small_files/local/disco-parquet-lowmem` | 16.4 ms | 16.0 ms |  | 0.93 |  | 14 |  | 5 |
| `read_small_files/s3/pyarrow` | 56.8 ms | 54.3 ms |  | 2.27 |  | 40 |  | 5 |
| `read_small_files/s3/arro3` | 35.5 ms | 33.0 ms |  | 1.39 |  | 30 |  | 5 |
| `read_small_files/s3/disco-parquet` | 13.0 ms | 12.5 ms |  | 2.20 |  | 33 |  | 5 |
| `read_small_files/s3/disco-parquet-lowmem` | 84.1 ms | 68.4 ms |  | 0.50 |  | 28 |  | 5 |
| `read_small_files/s3+20ms/pyarrow` | 1.41 s | 1.39 s |  | 0.29 |  | 42 |  | 5 |
| `read_small_files/s3+20ms/arro3` | 111 ms | 110 ms |  | 0.44 |  | 30 |  | 5 |
| `read_small_files/s3+20ms/disco-parquet` | 118 ms | 109 ms |  | 0.34 |  | 33 |  | 5 |
| `read_small_files/s3+20ms/disco-parquet-lowmem` | 2.46 s | 2.44 s |  | 0.06 |  | 23 |  | 5 |
| `write_file/local/pyarrow` | 502 ms | 498 ms | 188 | 1.00 |  | 1 |  | 5 |
| `write_file/local/arro3` | 466 ms | 456 ms | 203 | 0.99 |  | 26 |  | 5 |
| `write_file/local/disco-parquet` | 398 ms | 392 ms | 238 | 0.99 |  | 28 |  | 5 |
| `write_file/local/disco-parquet-lowmem` | 395 ms | 391 ms | 240 | 1.00 |  | 27 |  | 5 |
| `write_file/bytesio/pyarrow` | 522 ms | 519 ms | 181 | 0.99 |  | 115 |  | 5 |
| `write_file/bytesio/arro3` | 468 ms | 465 ms | 202 | 1.00 |  | 116 |  | 5 |
| `write_file/bytesio/disco-parquet` | 419 ms | 417 ms | 226 | 0.99 |  | 112 |  | 5 |
| `write_file/bytesio/disco-parquet-lowmem` | 433 ms | 409 ms | 218 | 0.99 |  | 111 |  | 5 |
| `write_file/pyfile/pyarrow` | 511 ms | 511 ms | 185 | 0.99 |  | 25 | 1968 | 5 |
| `write_file/pyfile/arro3` | 442 ms | 440 ms | 214 | 1.00 |  | 27 | 12108 | 5 |
| `write_file/pyfile/disco-parquet` | 395 ms | 392 ms | 240 | 0.99 |  | 28 | 92 | 5 |
| `write_file/pyfile/disco-parquet-lowmem` | 402 ms | 396 ms | 235 | 0.99 |  | 29 | 92 | 5 |
| `write_file/pyfile+1ms/pyarrow` | 3.24 s | 3.00 s | 29 | 0.33 |  | 23 | 1968 | 5 |
| `write_file/pyfile+1ms/arro3` | 15.3 s | 15.2 s | 6 | 0.12 |  | 26 | 12108 | 2 |
| `write_file/pyfile+1ms/disco-parquet` | 509 ms | 507 ms | 186 | 0.79 |  | 28 | 92 | 5 |
| `write_file/pyfile+1ms/disco-parquet-lowmem` | 535 ms | 534 ms | 177 | 0.80 |  | 28 | 92 | 5 |
| `write_file/s3/pyarrow` | 558 ms | 543 ms | 169 | 0.96 |  | 52 |  | 5 |
| `write_file/s3/arro3` | 544 ms | 535 ms | 174 | 1.05 |  | 54 |  | 5 |
| `write_file/s3/disco-parquet` | 453 ms | 444 ms | 209 | 0.97 |  | 49 |  | 5 |
| `write_file/s3/disco-parquet-lowmem` | 598 ms | 584 ms | 158 | 0.70 |  | 42 |  | 5 |
| `write_file/s3+20ms/pyarrow` | 651 ms | 644 ms | 145 | 0.84 |  | 60 |  | 5 |
| `write_file/s3+20ms/arro3` | 616 ms | 609 ms | 153 | 0.90 |  | 61 |  | 5 |
| `write_file/s3+20ms/disco-parquet` | 555 ms | 534 ms | 170 | 0.80 |  | 54 |  | 5 |
| `write_file/s3+20ms/disco-parquet-lowmem` | 926 ms | 878 ms | 102 | 0.49 |  | 42 |  | 5 |
| `write_dataset/local/pyarrow` | 128 ms | 125 ms | 740 | 5.98 |  | 164 |  | 5 |
| `write_dataset/local/arro3` | 489 ms | 483 ms | 194 | 1.00 |  | 30 |  | 5 |
| `write_dataset/local/disco-parquet` | 205 ms | 203 ms | 461 | 1.95 |  | 72 |  | 5 |
| `write_dataset/local/disco-parquet-lowmem` | 397 ms | 396 ms | 238 | 0.99 |  | 50 |  | 5 |
| `write_dataset/s3/pyarrow` | 172 ms | 169 ms | 549 | 4.79 |  | 301 |  | 5 |
| `write_dataset/s3/arro3` | 726 ms | 693 ms | 130 | 0.73 |  | 39 |  | 5 |
| `write_dataset/s3/disco-parquet` | 347 ms | 344 ms | 273 | 1.29 |  | 98 |  | 5 |
| `write_dataset/s3/disco-parquet-lowmem` | 636 ms | 624 ms | 149 | 0.70 |  | 65 |  | 5 |
| `write_dataset/s3+20ms/pyarrow` | 450 ms | 435 ms | 210 | 1.91 |  | 294 |  | 5 |
| `write_dataset/s3+20ms/arro3` | 1.26 s | 1.24 s | 75 | 0.45 |  | 37 |  | 5 |
| `write_dataset/s3+20ms/disco-parquet` | 688 ms | 651 ms | 137 | 0.70 |  | 94 |  | 5 |
| `write_dataset/s3+20ms/disco-parquet-lowmem` | 1.42 s | 1.40 s | 67 | 0.33 |  | 70 |  | 5 |
