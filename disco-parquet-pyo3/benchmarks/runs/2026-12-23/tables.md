# Every number

**Frontier**: no other library is at least as good in wall time, CPU time and memory, and better in one. **Clear**: against each other library, even the worst process beats that library's best by more than 5% in at least one of the three.

| Library | Workloads | Fastest | Least CPU | Least memory | Frontier | Clear |
|---|---:|---:|---:|---:|---:|---:|
| disco-parquet | 322 | 296 | 292 | 193 | 320 | 302 |
| PyArrow | 322 | 18 | 7 | 24 | 49 | 18 |
| arro3 | 235 | 3 | 22 | 105 | 113 | 82 |
| DuckDB | 280 | 5 | 1 | 0 | 5 | 2 |

disco-parquet is ahead of every rival in all three at once in 171 of 322 workloads. Counting only two of the three, it is on the wall time/CPU time frontier in 316 and on the wall time/memory frontier in 318.

## Where disco-parquet is not on the frontier (2)

- Stream file, Local file, busy thread: arro3
- Stream file, BytesIO, busy thread: arro3

## All workloads

The frontier is that of the defaults, without the configurations for less memory.

| Workload | Library | Wall ms | First batch ms | CPU ms | Peak MiB | Frontier |
|---|---|---:|---:|---:|---:|---|
| Read file, Local file | disco-parquet | 38.8 |  | 131.1 | 223.0 | yes |
| Read file, Local file | PyArrow | 48.0 |  | 176.7 | 430.7 |  |
| Read file, Local file | arro3 | 137.9 |  | 137.9 | 191.3 | yes |
| Read file, Local file | DuckDB | 66.4 |  | 238.6 | 391.6 |  |
| Read file, Local file | disco-parquet, low memory | 124.4 |  | 124.3 | 206.9 |  |
| Read file, Local file | PyArrow, low memory | 173.4 |  | 183.3 | 248.8 |  |
| Read file, Buffer | disco-parquet | 36.1 |  | 124.2 | 223.4 | yes |
| Read file, Buffer | PyArrow | 41.8 |  | 160.1 | 320.6 |  |
| Read file, Buffer | arro3 | 127.8 |  | 127.7 | 200.1 | yes |
| Read file, Buffer | DuckDB | 104.6 |  | 271.0 | 576.8 |  |
| Read file, Buffer | disco-parquet, low memory | 115.7 |  | 115.6 | 203.9 |  |
| Read file, Buffer | PyArrow, low memory | 169.6 |  | 169.5 | 155.3 |  |
| Read file, BytesIO | disco-parquet | 34.7 |  | 124.9 | 221.7 | yes |
| Read file, BytesIO | PyArrow | 50.4 |  | 174.3 | 411.3 |  |
| Read file, BytesIO | arro3 | 138.4 |  | 138.4 | 202.5 | yes |
| Read file, BytesIO | DuckDB | 95.6 |  | 259.2 | 570.9 |  |
| Read file, BytesIO | disco-parquet, low memory | 116.5 |  | 116.5 | 197.2 |  |
| Read file, BytesIO | PyArrow, low memory | 163.3 |  | 171.6 | 249.1 |  |
| Read file, open() | disco-parquet | 42.5 |  | 138.2 | 296.3 | yes |
| Read file, open() | PyArrow | 49.8 |  | 177.2 | 401.0 |  |
| Read file, open() | arro3 | 146.8 |  | 146.8 | 202.9 | yes |
| Read file, open() | DuckDB | 101.8 |  | 263.6 | 577.9 |  |
| Read file, open() | disco-parquet, low memory | 125.0 |  | 124.9 | 213.8 |  |
| Read file, open() | PyArrow, low memory | 167.4 |  | 182.9 | 247.3 |  |
| Read file, Pipe | disco-parquet | 75.7 |  | 159.1 | 320.8 | yes |
| Read file, Pipe | PyArrow | 114.3 |  | 221.0 | 543.8 |  |
| Read file, Pipe | arro3 | 208.7 |  | 191.0 | 296.0 | yes |
| Read file, Pipe | DuckDB | 159.6 |  | 301.6 | 674.9 |  |
| Read file, Pipe | disco-parquet, low memory | 157.8 |  | 156.2 | 294.9 |  |
| Read file, Pipe | PyArrow, low memory | 233.8 |  | 224.9 | 377.7 |  |
| Read file, Python file | disco-parquet | 45.7 |  | 140.8 | 274.1 | yes |
| Read file, Python file | PyArrow | 59.9 |  | 186.7 | 497.7 |  |
| Read file, Python file | arro3 | 152.5 |  | 152.5 | 199.8 | yes |
| Read file, Python file | DuckDB | 135.9 |  | 305.9 | 569.8 |  |
| Read file, Python file | disco-parquet, low memory | 129.4 |  | 129.3 | 211.8 |  |
| Read file, Python file | PyArrow, low memory | 170.3 |  | 187.9 | 347.0 |  |
| Read file, Python file +1 ms | disco-parquet | 55.6 |  | 142.5 | 249.8 | yes |
| Read file, Python file +1 ms | PyArrow | 61.2 |  | 187.0 | 495.1 |  |
| Read file, Python file +1 ms | arro3 | 4,302.6 |  | 204.1 | 196.6 | yes |
| Read file, Python file +1 ms | DuckDB | 12,509.8 |  | 426.0 | 537.7 |  |
| Read file, Python file +1 ms | disco-parquet, low memory | 146.1 |  | 127.8 | 213.8 |  |
| Read file, Python file +1 ms | PyArrow, low memory | 172.6 |  | 189.2 | 336.2 |  |
| Read file, HTTP | disco-parquet | 55.0 |  | 162.2 | 254.0 | yes |
| Read file, HTTP | PyArrow | 120.6 |  | 248.0 | 502.0 |  |
| Read file, HTTP | arro3 | 182.9 |  | 189.3 | 322.6 |  |
| Read file, HTTP | DuckDB | 122.7 |  | 310.8 | 417.1 |  |
| Read file, HTTP | disco-parquet, low memory | 56.5 |  | 165.3 | 274.6 |  |
| Read file, HTTP | PyArrow, low memory | 200.0 |  | 250.0 | 345.5 |  |
| Read file, HTTP +20 ms | disco-parquet | 162.3 |  | 156.8 | 272.7 | yes |
| Read file, HTTP +20 ms | PyArrow | 266.0 |  | 227.2 | 503.0 |  |
| Read file, HTTP +20 ms | arro3 | 615.0 |  | 188.5 | 318.7 |  |
| Read file, HTTP +20 ms | DuckDB | 284.2 |  | 290.5 | 402.2 |  |
| Read file, HTTP +20 ms | disco-parquet, low memory | 165.6 |  | 163.1 | 266.8 |  |
| Read file, HTTP +20 ms | PyArrow, low memory | 305.0 |  | 233.0 | 372.8 |  |
| Read file, S3 | disco-parquet | 60.3 |  | 158.3 | 258.8 | yes |
| Read file, S3 | PyArrow | 67.3 |  | 191.5 | 420.2 |  |
| Read file, S3 | arro3 | 193.1 |  | 188.8 | 307.9 |  |
| Read file, S3 | DuckDB | 116.6 |  | 300.9 | 407.1 |  |
| Read file, S3 | disco-parquet, low memory | 58.7 |  | 153.9 | 257.4 |  |
| Read file, S3 | PyArrow, low memory | 184.1 |  | 200.5 | 257.1 |  |
| Read file, S3 +20 ms | disco-parquet | 147.1 |  | 163.4 | 264.9 | yes |
| Read file, S3 +20 ms | PyArrow | 217.9 |  | 193.9 | 411.9 |  |
| Read file, S3 +20 ms | arro3 | 597.9 |  | 184.2 | 263.1 | yes |
| Read file, S3 +20 ms | DuckDB | 274.1 |  | 302.9 | 408.1 |  |
| Read file, S3 +20 ms | disco-parquet, low memory | 138.7 |  | 160.6 | 271.8 |  |
| Read file, S3 +20 ms | PyArrow, low memory | 314.5 |  | 199.0 | 260.1 |  |
| Stream file, Local file | disco-parquet | 59.1 | 2.5 | 127.7 | 42.1 | yes |
| Stream file, Local file | PyArrow | 78.2 | 8.0 | 167.9 | 270.9 |  |
| Stream file, Local file | arro3 | 121.8 | 5.7 | 121.8 | 29.8 | yes |
| Stream file, Local file | DuckDB | 106.5 | 18.0 | 226.3 | 297.0 |  |
| Stream file, Local file | disco-parquet, low memory | 113.6 | 5.6 | 113.6 | 28.9 |  |
| Stream file, Local file | PyArrow, low memory | 169.1 | 12.4 | 169.5 | 199.2 |  |
| Stream file, Buffer | disco-parquet | 57.6 | 2.5 | 124.6 | 39.4 | yes |
| Stream file, Buffer | PyArrow | 63.1 | 3.1 | 151.4 | 130.7 |  |
| Stream file, Buffer | arro3 | 117.1 | 5.7 | 117.1 | 30.2 | yes |
| Stream file, Buffer | DuckDB | 153.1 | 58.2 | 260.3 | 476.0 |  |
| Stream file, Buffer | disco-parquet, low memory | 104.6 | 5.2 | 104.6 | 27.6 |  |
| Stream file, Buffer | PyArrow, low memory | 155.1 | 7.6 | 155.6 | 42.7 |  |
| Stream file, BytesIO | disco-parquet | 56.2 | 2.6 | 120.7 | 40.4 | yes |
| Stream file, BytesIO | PyArrow | 80.7 | 7.9 | 168.6 | 222.9 |  |
| Stream file, BytesIO | arro3 | 124.1 | 5.9 | 124.1 | 30.7 | yes |
| Stream file, BytesIO | DuckDB | 150.7 | 56.7 | 253.3 | 470.3 |  |
| Stream file, BytesIO | disco-parquet, low memory | 102.7 | 5.0 | 102.7 | 27.8 |  |
| Stream file, BytesIO | PyArrow, low memory | 173.3 | 12.1 | 173.7 | 137.3 |  |
| Stream file, open() | disco-parquet | 56.6 | 3.8 | 127.0 | 75.8 | yes |
| Stream file, open() | PyArrow | 82.0 | 8.5 | 169.8 | 235.0 |  |
| Stream file, open() | arro3 | 129.7 | 6.1 | 129.7 | 29.5 | yes |
| Stream file, open() | DuckDB | 159.6 | 58.9 | 257.6 | 476.5 |  |
| Stream file, open() | disco-parquet, low memory | 118.7 | 6.2 | 118.6 | 37.3 |  |
| Stream file, open() | PyArrow, low memory | 183.6 | 13.1 | 183.9 | 137.5 |  |
| Stream file, Pipe | disco-parquet | 99.3 | 41.7 | 166.8 | 130.6 | yes |
| Stream file, Pipe | PyArrow | 146.5 | 72.2 | 219.7 | 372.2 |  |
| Stream file, Pipe | arro3 | 186.2 | 63.1 | 168.5 | 120.7 | yes |
| Stream file, Pipe | DuckDB | 205.3 | 113.1 | 295.5 | 561.5 |  |
| Stream file, Pipe | disco-parquet, low memory | 146.6 | 45.4 | 144.3 | 118.1 |  |
| Stream file, Pipe | PyArrow, low memory | 239.7 | 75.6 | 222.8 | 274.7 |  |
| Stream file, Python file | disco-parquet | 55.9 | 3.6 | 124.7 | 75.5 | yes |
| Stream file, Python file | PyArrow | 95.6 | 14.7 | 182.0 | 264.4 |  |
| Stream file, Python file | arro3 | 134.7 | 6.5 | 134.7 | 29.5 | yes |
| Stream file, Python file | DuckDB | 191.8 | 94.5 | 295.7 | 511.1 |  |
| Stream file, Python file | disco-parquet, low memory | 114.6 | 5.8 | 114.6 | 39.1 |  |
| Stream file, Python file | PyArrow, low memory | 190.2 | 20.8 | 190.6 | 169.4 |  |
| Stream file, Python file +1 ms | disco-parquet | 74.0 | 6.2 | 133.6 | 75.6 | yes |
| Stream file, Python file +1 ms | PyArrow | 102.5 | 17.9 | 186.4 | 266.2 |  |
| Stream file, Python file +1 ms | arro3 | 4,305.2 | 185.7 | 206.0 | 29.8 | yes |
| Stream file, Python file +1 ms | DuckDB | 12,533.7 | 12,434.8 | 387.7 | 452.3 |  |
| Stream file, Python file +1 ms | disco-parquet, low memory | 131.9 | 8.1 | 113.6 | 37.1 |  |
| Stream file, Python file +1 ms | PyArrow, low memory | 192.4 | 21.9 | 188.7 | 168.0 |  |
| Stream file, HTTP | disco-parquet | 64.6 | 11.7 | 152.6 | 122.2 | yes |
| Stream file, HTTP | PyArrow | 161.6 | 38.6 | 252.6 | 316.9 |  |
| Stream file, HTTP | arro3 | 4,641.6 | 237.9 | 4,610.5 | 45.1 | yes |
| Stream file, HTTP | DuckDB | 162.6 | 68.4 | 307.9 | 291.1 |  |
| Stream file, HTTP | disco-parquet, low memory | 69.7 | 5.6 | 153.5 | 78.2 |  |
| Stream file, HTTP | PyArrow, low memory | 254.6 | 41.6 | 253.3 | 200.2 |  |
| Stream file, HTTP +20 ms | disco-parquet | 144.5 | 82.5 | 155.0 | 98.6 | yes |
| Stream file, HTTP +20 ms | PyArrow | 319.2 | 134.1 | 239.8 | 321.4 |  |
| Stream file, HTTP +20 ms | arro3 | 46,422.6 | 1,976.6 | 4,749.2 | 45.0 | yes |
| Stream file, HTTP +20 ms | DuckDB | 318.1 | 210.4 | 284.6 | 292.1 |  |
| Stream file, HTTP +20 ms | disco-parquet, low memory | 266.6 | 51.3 | 148.6 | 74.3 |  |
| Stream file, HTTP +20 ms | PyArrow, low memory | 404.5 | 134.3 | 231.2 | 206.8 |  |
| Stream file, S3 | disco-parquet | 72.5 | 14.0 | 151.3 | 120.3 | yes |
| Stream file, S3 | PyArrow | 96.9 | 15.4 | 180.2 | 281.9 |  |
| Stream file, S3 | arro3 | 5,498.7 | 275.7 | 4,767.9 | 46.3 | yes |
| Stream file, S3 | DuckDB | 156.7 | 59.0 | 289.4 | 293.0 |  |
| Stream file, S3 | disco-parquet, low memory | 68.5 | 6.5 | 144.9 | 78.9 |  |
| Stream file, S3 | PyArrow, low memory | 194.1 | 20.0 | 188.5 | 206.5 |  |
| Stream file, S3 +20 ms | disco-parquet | 140.4 | 75.4 | 158.6 | 96.9 | yes |
| Stream file, S3 +20 ms | PyArrow | 238.9 | 105.7 | 186.2 | 277.9 |  |
| Stream file, S3 +20 ms | arro3 | 47,927.9 | 2,012.4 | 5,034.6 | 44.5 | yes |
| Stream file, S3 +20 ms | DuckDB | 311.1 | 196.3 | 294.6 | 297.6 |  |
| Stream file, S3 +20 ms | disco-parquet, low memory | 250.2 | 48.7 | 150.6 | 69.4 |  |
| Stream file, S3 +20 ms | PyArrow, low memory | 336.0 | 108.7 | 196.6 | 206.4 |  |
| Metadata, Local file | disco-parquet | 0.1 |  | 0.1 | 3.5 | yes |
| Metadata, Local file | PyArrow | 0.3 |  | 0.3 | 2.7 | yes |
| Metadata, Local file | arro3 | 0.2 |  | 0.2 | 5.3 |  |
| Metadata, Local file | DuckDB | 2.2 |  | 2.2 | 3.7 |  |
| Metadata, Local file | disco-parquet, low memory | 0.1 |  | 0.1 | 3.5 |  |
| Metadata, Local file | PyArrow, low memory | 0.3 |  | 0.3 | 2.6 |  |
| Metadata, Buffer | disco-parquet | 0.1 |  | 0.1 | 3.4 | yes |
| Metadata, Buffer | PyArrow | 0.3 |  | 0.3 | 2.5 | yes |
| Metadata, Buffer | arro3 | 0.2 |  | 0.2 | 5.2 |  |
| Metadata, Buffer | DuckDB | 24.9 |  | 25.0 | 93.5 |  |
| Metadata, Buffer | disco-parquet, low memory | 0.1 |  | 0.1 | 3.4 |  |
| Metadata, Buffer | PyArrow, low memory | 0.3 |  | 0.3 | 2.4 |  |
| Metadata, BytesIO | disco-parquet | 0.2 |  | 0.2 | 3.4 | yes |
| Metadata, BytesIO | PyArrow | 0.3 |  | 0.3 | 2.4 | yes |
| Metadata, BytesIO | arro3 | 0.2 |  | 0.2 | 5.2 |  |
| Metadata, BytesIO | DuckDB | 25.1 |  | 25.1 | 93.5 |  |
| Metadata, BytesIO | disco-parquet, low memory | 0.1 |  | 0.1 | 3.4 |  |
| Metadata, BytesIO | PyArrow, low memory | 0.3 |  | 0.3 | 2.3 |  |
| Metadata, open() | disco-parquet | 0.2 |  | 0.2 | 3.4 | yes |
| Metadata, open() | PyArrow | 0.3 |  | 0.3 | 2.4 | yes |
| Metadata, open() | arro3 | 0.2 |  | 0.2 | 5.2 |  |
| Metadata, open() | DuckDB | 29.1 |  | 29.2 | 93.5 |  |
| Metadata, open() | disco-parquet, low memory | 0.2 |  | 0.2 | 3.4 |  |
| Metadata, open() | PyArrow, low memory | 0.3 |  | 0.3 | 2.3 |  |
| Metadata, Python file | disco-parquet | 0.2 |  | 0.2 | 3.4 | yes |
| Metadata, Python file | PyArrow | 0.3 |  | 0.3 | 2.6 | yes |
| Metadata, Python file | arro3 | 0.2 |  | 0.2 | 5.2 |  |
| Metadata, Python file | DuckDB | 67.3 |  | 67.4 | 184.8 |  |
| Metadata, Python file | disco-parquet, low memory | 0.2 |  | 0.2 | 3.4 |  |
| Metadata, Python file | PyArrow, low memory | 0.3 |  | 0.3 | 2.4 |  |
| Metadata, Python file +1 ms | disco-parquet | 1.3 |  | 0.2 | 3.4 | yes |
| Metadata, Python file +1 ms | PyArrow | 1.4 |  | 0.3 | 2.5 | yes |
| Metadata, Python file +1 ms | arro3 | 3.4 |  | 0.2 | 5.2 | yes |
| Metadata, Python file +1 ms | DuckDB | 12,434.0 |  | 168.0 | 185.6 |  |
| Metadata, Python file +1 ms | disco-parquet, low memory | 1.3 |  | 0.2 | 3.4 |  |
| Metadata, Python file +1 ms | PyArrow, low memory | 1.4 |  | 0.3 | 2.4 |  |
| Metadata, HTTP | disco-parquet | 0.7 |  | 0.5 | 7.9 | yes |
| Metadata, HTTP | PyArrow | 1.9 |  | 1.4 | 2.7 | yes |
| Metadata, HTTP | arro3 | 4.6 |  | 4.0 | 8.7 |  |
| Metadata, HTTP | DuckDB | 16.3 |  | 16.9 | 51.4 |  |
| Metadata, HTTP | disco-parquet, low memory | 0.7 |  | 0.6 | 7.9 |  |
| Metadata, HTTP | PyArrow, low memory | 1.8 |  | 1.4 | 2.7 |  |
| Metadata, HTTP +20 ms | disco-parquet | 21.0 |  | 0.5 | 7.9 | yes |
| Metadata, HTTP +20 ms | PyArrow | 63.1 |  | 1.7 | 2.8 | yes |
| Metadata, HTTP +20 ms | arro3 | 86.2 |  | 4.3 | 8.7 |  |
| Metadata, HTTP +20 ms | DuckDB | 120.6 |  | 19.5 | 50.9 |  |
| Metadata, HTTP +20 ms | disco-parquet, low memory | 21.4 |  | 0.6 | 7.9 |  |
| Metadata, HTTP +20 ms | PyArrow, low memory | 63.9 |  | 2.1 | 2.7 |  |
| Metadata, S3 | disco-parquet | 0.9 |  | 0.6 | 8.4 | yes |
| Metadata, S3 | PyArrow | 1.4 |  | 0.9 | 11.6 |  |
| Metadata, S3 | arro3 | 4.8 |  | 4.2 | 9.4 |  |
| Metadata, S3 | DuckDB | 18.4 |  | 18.4 | 51.6 |  |
| Metadata, S3 | disco-parquet, low memory | 0.7 |  | 0.5 | 8.4 |  |
| Metadata, S3 | PyArrow, low memory | 1.5 |  | 0.9 | 11.5 |  |
| Metadata, S3 +20 ms | disco-parquet | 21.5 |  | 0.6 | 8.4 | yes |
| Metadata, S3 +20 ms | PyArrow | 63.5 |  | 1.4 | 11.6 |  |
| Metadata, S3 +20 ms | arro3 | 87.2 |  | 5.0 | 9.4 |  |
| Metadata, S3 +20 ms | DuckDB | 122.0 |  | 20.2 | 51.0 |  |
| Metadata, S3 +20 ms | disco-parquet, low memory | 21.5 |  | 0.6 | 8.4 |  |
| Metadata, S3 +20 ms | PyArrow, low memory | 63.6 |  | 1.3 | 11.5 |  |
| 2 columns, Local file | disco-parquet | 9.2 |  | 25.6 | 63.5 | yes |
| 2 columns, Local file | PyArrow | 10.9 |  | 30.4 | 150.4 |  |
| 2 columns, Local file | arro3 | 139.3 |  | 139.2 | 195.6 |  |
| 2 columns, Local file | DuckDB | 14.5 |  | 45.9 | 115.5 |  |
| 2 columns, Local file | disco-parquet, low memory | 23.3 |  | 23.3 | 59.3 |  |
| 2 columns, Local file | PyArrow, low memory | 27.6 |  | 29.3 | 81.4 |  |
| 2 columns, Buffer | disco-parquet | 8.0 |  | 22.2 | 65.3 | yes |
| 2 columns, Buffer | PyArrow | 6.9 |  | 24.6 | 108.1 | yes |
| 2 columns, Buffer | arro3 | 127.3 |  | 127.3 | 204.4 |  |
| 2 columns, Buffer | DuckDB | 42.6 |  | 74.0 | 238.6 |  |
| 2 columns, Buffer | disco-parquet, low memory | 21.4 |  | 21.4 | 55.0 |  |
| 2 columns, Buffer | PyArrow, low memory | 26.7 |  | 26.7 | 51.0 |  |
| 2 columns, BytesIO | disco-parquet | 8.0 |  | 22.7 | 69.0 | yes |
| 2 columns, BytesIO | PyArrow | 11.4 |  | 32.1 | 148.4 |  |
| 2 columns, BytesIO | arro3 | 137.5 |  | 137.3 | 195.0 |  |
| 2 columns, BytesIO | DuckDB | 42.4 |  | 75.4 | 224.3 |  |
| 2 columns, BytesIO | disco-parquet, low memory | 21.6 |  | 21.6 | 55.0 |  |
| 2 columns, BytesIO | PyArrow, low memory | 30.6 |  | 35.1 | 83.7 |  |
| 2 columns, open() | disco-parquet | 10.9 |  | 26.4 | 69.2 | yes |
| 2 columns, open() | PyArrow | 12.0 |  | 32.1 | 144.9 |  |
| 2 columns, open() | arro3 | 146.8 |  | 146.8 | 196.7 |  |
| 2 columns, open() | DuckDB | 44.9 |  | 76.7 | 223.6 |  |
| 2 columns, open() | disco-parquet, low memory | 19.3 |  | 19.3 | 56.8 |  |
| 2 columns, open() | PyArrow, low memory | 28.7 |  | 33.6 | 78.9 |  |
| 2 columns, Python file | disco-parquet | 10.7 |  | 27.4 | 69.5 | yes |
| 2 columns, Python file | PyArrow | 14.9 |  | 35.8 | 148.4 |  |
| 2 columns, Python file | arro3 | 148.2 |  | 148.2 | 197.3 |  |
| 2 columns, Python file | DuckDB | 80.2 |  | 112.3 | 261.3 |  |
| 2 columns, Python file | disco-parquet, low memory | 19.4 |  | 19.4 | 61.0 |  |
| 2 columns, Python file | PyArrow, low memory | 30.6 |  | 38.7 | 87.0 |  |
| 2 columns, Python file +1 ms | disco-parquet | 40.3 |  | 27.6 | 69.5 | yes |
| 2 columns, Python file +1 ms | PyArrow | 47.8 |  | 39.0 | 139.7 |  |
| 2 columns, Python file +1 ms | arro3 | 4,289.5 |  | 191.7 | 195.7 |  |
| 2 columns, Python file +1 ms | DuckDB | 12,434.5 |  | 208.7 | 236.0 |  |
| 2 columns, Python file +1 ms | disco-parquet, low memory | 55.4 |  | 21.2 | 61.0 |  |
| 2 columns, Python file +1 ms | PyArrow, low memory | 48.9 |  | 36.9 | 85.8 |  |
| 2 columns, HTTP | disco-parquet | 23.7 |  | 35.0 | 85.8 | yes |
| 2 columns, HTTP | PyArrow | 101.6 |  | 119.8 | 294.2 |  |
| 2 columns, HTTP | arro3 | 190.0 |  | 196.4 | 285.2 |  |
| 2 columns, HTTP | DuckDB | 53.1 |  | 81.5 | 155.1 |  |
| 2 columns, HTTP | disco-parquet, low memory | 24.3 |  | 34.0 | 90.6 |  |
| 2 columns, HTTP | PyArrow, low memory | 104.3 |  | 122.8 | 247.5 |  |
| 2 columns, HTTP +20 ms | disco-parquet | 88.1 |  | 35.4 | 88.4 | yes |
| 2 columns, HTTP +20 ms | PyArrow | 879.6 |  | 151.6 | 290.6 |  |
| 2 columns, HTTP +20 ms | arro3 | 620.0 |  | 200.3 | 331.9 |  |
| 2 columns, HTTP +20 ms | DuckDB | 207.9 |  | 80.2 | 152.8 |  |
| 2 columns, HTTP +20 ms | disco-parquet, low memory | 89.0 |  | 35.8 | 91.5 |  |
| 2 columns, HTTP +20 ms | PyArrow, low memory | 865.4 |  | 125.5 | 234.1 |  |
| 2 columns, S3 | disco-parquet | 20.9 |  | 34.7 | 88.1 | yes |
| 2 columns, S3 | PyArrow | 23.2 |  | 42.1 | 148.3 |  |
| 2 columns, S3 | arro3 | 194.4 |  | 192.1 | 333.2 |  |
| 2 columns, S3 | DuckDB | 51.4 |  | 82.0 | 153.9 |  |
| 2 columns, S3 | disco-parquet, low memory | 19.7 |  | 33.0 | 88.9 |  |
| 2 columns, S3 | PyArrow, low memory | 36.1 |  | 46.5 | 91.6 |  |
| 2 columns, S3 +20 ms | disco-parquet | 82.3 |  | 34.1 | 91.9 | yes |
| 2 columns, S3 +20 ms | PyArrow | 225.3 |  | 49.5 | 136.2 |  |
| 2 columns, S3 +20 ms | arro3 | 616.0 |  | 202.9 | 343.0 |  |
| 2 columns, S3 +20 ms | DuckDB | 207.6 |  | 84.5 | 154.1 |  |
| 2 columns, S3 +20 ms | disco-parquet, low memory | 83.3 |  | 35.7 | 90.7 |  |
| 2 columns, S3 +20 ms | PyArrow, low memory | 225.0 |  | 46.1 | 85.7 |  |
| Row group, Local file | disco-parquet | 1.7 |  | 3.0 | 14.3 | yes |
| Row group, Local file | PyArrow | 2.2 |  | 4.2 | 56.9 |  |
| Row group, Local file | DuckDB | 9.8 |  | 10.7 | 25.1 |  |
| Row group, Local file | disco-parquet, low memory | 2.6 |  | 2.6 | 11.4 |  |
| Row group, Local file | PyArrow, low memory | 3.9 |  | 3.9 | 20.8 |  |
| Row group, Buffer | disco-parquet | 1.8 |  | 2.9 | 15.4 | yes |
| Row group, Buffer | PyArrow | 1.9 |  | 3.7 | 42.7 |  |
| Row group, Buffer | disco-parquet, low memory | 2.4 |  | 2.4 | 11.3 |  |
| Row group, Buffer | PyArrow, low memory | 3.7 |  | 3.7 | 15.6 |  |
| Row group, BytesIO | disco-parquet | 1.6 |  | 2.6 | 15.5 | yes |
| Row group, BytesIO | PyArrow | 2.3 |  | 4.5 | 53.9 |  |
| Row group, BytesIO | disco-parquet, low memory | 2.5 |  | 2.5 | 11.3 |  |
| Row group, BytesIO | PyArrow, low memory | 3.6 |  | 3.6 | 18.5 |  |
| Row group, open() | disco-parquet | 2.2 |  | 3.3 | 17.5 | yes |
| Row group, open() | PyArrow | 2.5 |  | 4.3 | 51.9 |  |
| Row group, open() | disco-parquet, low memory | 2.8 |  | 2.8 | 12.8 |  |
| Row group, open() | PyArrow, low memory | 3.9 |  | 3.8 | 18.4 |  |
| Row group, Python file | disco-parquet | 2.2 |  | 3.3 | 16.5 | yes |
| Row group, Python file | PyArrow | 2.6 |  | 4.5 | 55.9 |  |
| Row group, Python file | disco-parquet, low memory | 3.0 |  | 3.0 | 12.8 |  |
| Row group, Python file | PyArrow, low memory | 4.1 |  | 4.1 | 18.6 |  |
| Row group, Python file +1 ms | disco-parquet | 4.4 |  | 3.4 | 15.8 | yes |
| Row group, Python file +1 ms | PyArrow | 5.3 |  | 4.9 | 51.9 |  |
| Row group, Python file +1 ms | disco-parquet, low memory | 5.1 |  | 3.0 | 12.7 |  |
| Row group, Python file +1 ms | PyArrow, low memory | 6.3 |  | 4.1 | 18.1 |  |
| Row group, HTTP | disco-parquet | 3.3 |  | 4.3 | 20.5 | yes |
| Row group, HTTP | PyArrow | 6.0 |  | 7.5 | 60.6 |  |
| Row group, HTTP | DuckDB | 26.3 |  | 27.6 | 64.5 |  |
| Row group, HTTP | disco-parquet, low memory | 3.4 |  | 4.3 | 22.2 |  |
| Row group, HTTP | PyArrow, low memory | 7.6 |  | 7.0 | 21.5 |  |
| Row group, HTTP +20 ms | disco-parquet | 44.9 |  | 4.4 | 21.3 | yes |
| Row group, HTTP +20 ms | PyArrow | 89.1 |  | 8.2 | 54.6 |  |
| Row group, HTTP +20 ms | DuckDB | 194.2 |  | 31.8 | 64.6 |  |
| Row group, HTTP +20 ms | disco-parquet, low memory | 45.5 |  | 4.9 | 21.0 |  |
| Row group, HTTP +20 ms | PyArrow, low memory | 90.7 |  | 7.4 | 23.4 |  |
| Row group, S3 | disco-parquet | 3.8 |  | 4.4 | 21.9 | yes |
| Row group, S3 | PyArrow | 5.0 |  | 5.6 | 63.8 |  |
| Row group, S3 | DuckDB | 30.2 |  | 29.6 | 64.8 |  |
| Row group, S3 | disco-parquet, low memory | 3.9 |  | 4.0 | 21.2 |  |
| Row group, S3 | PyArrow, low memory | 6.2 |  | 5.0 | 30.5 |  |
| Row group, S3 +20 ms | disco-parquet | 45.5 |  | 4.6 | 21.4 | yes |
| Row group, S3 +20 ms | PyArrow | 88.4 |  | 6.9 | 57.9 |  |
| Row group, S3 +20 ms | DuckDB | 198.0 |  | 33.9 | 64.0 |  |
| Row group, S3 +20 ms | disco-parquet, low memory | 45.3 |  | 4.4 | 20.7 |  |
| Row group, S3 +20 ms | PyArrow, low memory | 90.6 |  | 6.5 | 30.2 |  |
| Read dataset, Local file | disco-parquet | 37.3 |  | 136.9 | 205.1 | yes |
| Read dataset, Local file | PyArrow | 46.5 |  | 173.5 | 333.3 |  |
| Read dataset, Local file | arro3 | 148.5 |  | 149.0 | 203.3 | yes |
| Read dataset, Local file | DuckDB | 63.6 |  | 240.4 | 401.6 |  |
| Read dataset, Local file | disco-parquet, low memory | 38.5 |  | 141.4 | 201.5 |  |
| Read dataset, Local file | PyArrow, low memory | 175.6 |  | 190.2 | 219.0 |  |
| Read dataset, S3 | disco-parquet | 56.1 |  | 151.3 | 236.6 | yes |
| Read dataset, S3 | PyArrow | 69.1 |  | 198.3 | 332.5 |  |
| Read dataset, S3 | arro3 | 114.9 |  | 227.2 | 296.8 |  |
| Read dataset, S3 | DuckDB | 122.7 |  | 308.4 | 415.0 |  |
| Read dataset, S3 | disco-parquet, low memory | 56.5 |  | 154.7 | 254.4 |  |
| Read dataset, S3 | PyArrow, low memory | 175.9 |  | 199.6 | 248.9 |  |
| Read dataset, S3 +20 ms | disco-parquet | 148.7 |  | 157.7 | 255.8 | yes |
| Read dataset, S3 +20 ms | PyArrow | 314.8 |  | 197.5 | 334.2 |  |
| Read dataset, S3 +20 ms | arro3 | 272.0 |  | 227.7 | 299.0 |  |
| Read dataset, S3 +20 ms | DuckDB | 308.0 |  | 303.4 | 402.2 |  |
| Read dataset, S3 +20 ms | disco-parquet, low memory | 149.5 |  | 161.2 | 248.5 |  |
| Read dataset, S3 +20 ms | PyArrow, low memory | 365.2 |  | 203.5 | 249.2 |  |
| Small files, Local file | disco-parquet | 9.4 |  | 20.9 | 21.3 | yes |
| Small files, Local file | PyArrow | 19.0 |  | 60.3 | 30.1 |  |
| Small files, Local file | arro3 | 24.0 |  | 24.3 | 29.9 |  |
| Small files, Local file | DuckDB | 10.9 |  | 30.8 | 28.4 |  |
| Small files, Local file | disco-parquet, low memory | 9.8 |  | 21.8 | 20.8 |  |
| Small files, Local file | PyArrow, low memory | 30.5 |  | 41.7 | 18.9 |  |
| Small files, S3 | disco-parquet | 12.0 |  | 25.3 | 34.7 | yes |
| Small files, S3 | PyArrow | 73.4 |  | 124.5 | 39.6 |  |
| Small files, S3 | arro3 | 70.2 |  | 65.4 | 30.7 | yes |
| Small files, S3 | DuckDB | 85.0 |  | 101.8 | 77.6 |  |
| Small files, S3 | disco-parquet, low memory | 14.0 |  | 26.2 | 26.6 |  |
| Small files, S3 | PyArrow, low memory | 67.4 |  | 108.2 | 30.6 |  |
| Small files, S3 +20 ms | disco-parquet | 55.5 |  | 25.8 | 34.9 | yes |
| Small files, S3 +20 ms | PyArrow | 1,285.7 |  | 153.0 | 38.4 |  |
| Small files, S3 +20 ms | arro3 | 173.4 |  | 67.8 | 28.8 | yes |
| Small files, S3 +20 ms | DuckDB | 447.3 |  | 108.6 | 77.2 |  |
| Small files, S3 +20 ms | disco-parquet, low memory | 117.4 |  | 28.2 | 25.4 |  |
| Small files, S3 +20 ms | PyArrow, low memory | 1,281.8 |  | 117.3 | 30.3 |  |
| Stream dataset, Local file | disco-parquet | 59.7 | 3.9 | 132.6 | 59.0 | yes |
| Stream dataset, Local file | PyArrow | 45.9 | 21.5 | 169.7 | 285.3 | yes |
| Stream dataset, Local file | arro3 | 123.9 | 6.0 | 123.9 | 29.2 | yes |
| Stream dataset, Local file | DuckDB | 90.7 | 17.1 | 226.7 | 285.3 |  |
| Stream dataset, Local file | disco-parquet, low memory | 113.8 | 5.5 | 113.8 | 28.2 |  |
| Stream dataset, Local file | PyArrow, low memory | 169.8 | 61.9 | 185.6 | 174.3 |  |
| Stream dataset, S3 | disco-parquet | 97.1 | 20.5 | 161.8 | 196.1 | yes |
| Stream dataset, S3 | PyArrow | 69.6 | 31.2 | 196.9 | 276.9 | yes |
| Stream dataset, S3 | arro3 | 5,528.7 | 275.5 | 4,713.9 | 49.2 | yes |
| Stream dataset, S3 | DuckDB | 143.2 | 62.8 | 296.4 | 287.2 |  |
| Stream dataset, S3 | disco-parquet, low memory | 84.9 | 6.7 | 144.1 | 69.5 |  |
| Stream dataset, S3 | PyArrow, low memory | 175.8 | 93.3 | 204.4 | 157.5 |  |
| Stream dataset, S3 +20 ms | disco-parquet | 200.6 | 102.9 | 159.8 | 170.2 | yes |
| Stream dataset, S3 +20 ms | PyArrow | 292.6 | 161.1 | 205.7 | 238.4 |  |
| Stream dataset, S3 +20 ms | DuckDB | 324.7 | 228.8 | 299.9 | 286.5 |  |
| Stream dataset, S3 +20 ms | disco-parquet, low memory | 455.9 | 71.5 | 171.9 | 73.9 |  |
| Stream dataset, S3 +20 ms | PyArrow, low memory | 325.7 | 176.3 | 204.7 | 169.4 |  |
| Write file, Local file | disco-parquet | 67.2 |  | 213.0 | 29.3 | yes |
| Write file, Local file | PyArrow | 710.1 |  | 709.9 | 72.6 |  |
| Write file, Local file | arro3 | 560.8 |  | 560.5 | 27.2 | yes |
| Write file, Local file | DuckDB | 147.1 |  | 463.1 | 223.9 |  |
| Write file, Local file | disco-parquet, low memory | 67.6 |  | 211.6 | 29.9 |  |
| Write file, Local file | PyArrow, low memory | 662.0 |  | 661.8 | 59.1 |  |
| Write file, BytesIO | disco-parquet | 73.6 |  | 220.9 | 72.7 | yes |
| Write file, BytesIO | PyArrow | 657.0 |  | 656.9 | 163.5 |  |
| Write file, BytesIO | arro3 | 541.9 |  | 541.9 | 114.9 |  |
| Write file, BytesIO | DuckDB | 140.8 |  | 478.3 | 487.3 |  |
| Write file, BytesIO | disco-parquet, low memory | 69.3 |  | 220.0 | 74.4 |  |
| Write file, BytesIO | PyArrow, low memory | 708.9 |  | 708.8 | 149.4 |  |
| Write file, open() | disco-parquet | 71.6 |  | 218.1 | 31.7 | yes |
| Write file, open() | PyArrow | 717.7 |  | 717.6 | 73.6 |  |
| Write file, open() | arro3 | 549.1 |  | 548.9 | 27.1 | yes |
| Write file, open() | disco-parquet, low memory | 71.3 |  | 215.5 | 28.6 |  |
| Write file, open() | PyArrow, low memory | 680.0 |  | 680.0 | 59.6 |  |
| Write file, Python file | disco-parquet | 69.7 |  | 214.2 | 30.8 | yes |
| Write file, Python file | PyArrow | 734.6 |  | 734.4 | 73.6 |  |
| Write file, Python file | arro3 | 554.5 |  | 554.4 | 27.1 | yes |
| Write file, Python file | disco-parquet, low memory | 66.4 |  | 213.7 | 30.7 |  |
| Write file, Python file | PyArrow, low memory | 714.5 |  | 714.4 | 59.7 |  |
| Write file, Python file +1 ms | disco-parquet | 98.9 |  | 216.6 | 32.4 | yes |
| Write file, Python file +1 ms | PyArrow | 3,018.6 |  | 927.4 | 73.5 |  |
| Write file, Python file +1 ms | arro3 | 13,560.6 |  | 712.8 | 26.2 | yes |
| Write file, Python file +1 ms | disco-parquet, low memory | 98.5 |  | 217.7 | 30.2 |  |
| Write file, Python file +1 ms | PyArrow, low memory | 2,998.6 |  | 907.6 | 58.5 |  |
| Write file, S3 | disco-parquet | 132.8 |  | 259.8 | 73.0 | yes |
| Write file, S3 | PyArrow | 770.2 |  | 758.5 | 114.2 |  |
| Write file, S3 | arro3 | 683.8 |  | 644.1 | 123.5 |  |
| Write file, S3 | DuckDB | 276.3 |  | 592.1 | 338.5 |  |
| Write file, S3 | disco-parquet, low memory | 206.7 |  | 253.0 | 43.7 |  |
| Write file, S3 | PyArrow, low memory | 726.9 |  | 715.2 | 100.5 |  |
| Write file, S3 +20 ms | disco-parquet | 200.2 |  | 267.7 | 76.1 | yes |
| Write file, S3 +20 ms | PyArrow | 872.0 |  | 744.2 | 116.3 |  |
| Write file, S3 +20 ms | arro3 | 799.3 |  | 660.2 | 122.9 |  |
| Write file, S3 +20 ms | DuckDB | 351.1 |  | 592.2 | 343.1 |  |
| Write file, S3 +20 ms | disco-parquet, low memory | 362.6 |  | 263.5 | 42.6 |  |
| Write file, S3 +20 ms | PyArrow, low memory | 863.0 |  | 738.9 | 92.5 |  |
| Write dataset, Local file | disco-parquet | 59.1 |  | 212.6 | 42.5 | yes |
| Write dataset, Local file | PyArrow | 201.9 |  | 741.0 | 290.2 |  |
| Write dataset, Local file | arro3 | 559.0 |  | 558.9 | 32.8 | yes |
| Write dataset, Local file | DuckDB | 131.0 |  | 435.4 | 126.3 |  |
| Write dataset, Local file | disco-parquet, low memory | 76.8 |  | 212.2 | 28.0 |  |
| Write dataset, Local file | PyArrow, low memory | 197.6 |  | 757.6 | 288.0 |  |
| Write dataset, S3 | disco-parquet | 115.6 |  | 260.9 | 64.6 | yes |
| Write dataset, S3 | PyArrow | 272.7 |  | 797.7 | 392.9 |  |
| Write dataset, S3 | arro3 | 762.3 |  | 667.2 | 54.8 | yes |
| Write dataset, S3 | DuckDB | 231.2 |  | 574.5 | 238.7 |  |
| Write dataset, S3 | disco-parquet, low memory | 207.8 |  | 251.3 | 40.5 |  |
| Write dataset, S3 | PyArrow, low memory | 285.7 |  | 848.2 | 386.6 |  |
| Write dataset, S3 +20 ms | disco-parquet | 154.0 |  | 262.4 | 69.9 | yes |
| Write dataset, S3 +20 ms | PyArrow | 569.6 |  | 816.1 | 410.7 |  |
| Write dataset, S3 +20 ms | arro3 | 1,337.8 |  | 698.2 | 56.3 | yes |
| Write dataset, S3 +20 ms | DuckDB | 313.1 |  | 552.0 | 248.1 |  |
| Write dataset, S3 +20 ms | disco-parquet, low memory | 387.9 |  | 260.5 | 41.0 |  |
| Write dataset, S3 +20 ms | PyArrow, low memory | 559.9 |  | 797.1 | 405.8 |  |
| Read file, Local file, 100 columns | disco-parquet | 42.0 |  | 152.3 | 329.5 | yes |
| Read file, Local file, 100 columns | PyArrow | 45.7 |  | 174.4 | 576.8 |  |
| Read file, Local file, 100 columns | arro3 | 148.1 |  | 148.1 | 208.1 | yes |
| Read file, Local file, 100 columns | DuckDB | 76.4 |  | 274.6 | 748.3 |  |
| Read file, Local file, 100 columns | disco-parquet, low memory | 153.6 |  | 153.4 | 244.7 |  |
| Read file, S3, 100 columns | disco-parquet | 75.6 |  | 186.8 | 512.7 | yes |
| Read file, S3, 100 columns | PyArrow | 77.1 |  | 203.9 | 584.3 |  |
| Read file, S3, 100 columns | arro3 | 223.2 |  | 239.6 | 519.6 |  |
| Read file, S3, 100 columns | DuckDB | 146.3 |  | 350.7 | 611.7 |  |
| Read file, S3, 100 columns | disco-parquet, low memory | 75.3 |  | 192.7 | 518.6 |  |
| Read file, S3 +20 ms, 100 columns | disco-parquet | 184.5 |  | 194.0 | 503.6 | yes |
| Read file, S3 +20 ms, 100 columns | PyArrow | 265.0 |  | 209.2 | 524.0 |  |
| Read file, S3 +20 ms, 100 columns | arro3 | 405.3 |  | 231.1 | 521.9 |  |
| Read file, S3 +20 ms, 100 columns | DuckDB | 350.4 |  | 347.9 | 607.9 |  |
| Read file, S3 +20 ms, 100 columns | disco-parquet, low memory | 187.1 |  | 197.7 | 512.5 |  |
| Stream file, Local file, 100 columns | disco-parquet | 47.1 | 18.1 | 154.5 | 175.2 | yes |
| Stream file, Local file, 100 columns | PyArrow | 73.3 | 33.4 | 186.0 | 513.9 |  |
| Stream file, Local file, 100 columns | arro3 | 146.7 | 60.4 | 146.7 | 156.0 | yes |
| Stream file, Local file, 100 columns | DuckDB | 80.7 | 75.8 | 277.7 | 722.5 |  |
| Stream file, Local file, 100 columns | disco-parquet, low memory | 147.0 | 60.2 | 147.0 | 154.4 |  |
| Stream file, S3, 100 columns | disco-parquet | 81.6 | 32.0 | 198.2 | 276.1 | yes |
| Stream file, S3, 100 columns | PyArrow | 106.1 | 55.9 | 209.4 | 550.7 |  |
| Stream file, S3, 100 columns | DuckDB | 151.7 | 136.1 | 360.7 | 611.1 |  |
| Stream file, S3, 100 columns | disco-parquet, low memory | 77.6 | 29.6 | 196.4 | 280.3 |  |
| Stream file, S3 +20 ms, 100 columns | disco-parquet | 200.9 | 107.0 | 196.0 | 262.9 | yes |
| Stream file, S3 +20 ms, 100 columns | PyArrow | 298.3 | 191.3 | 220.0 | 542.6 |  |
| Stream file, S3 +20 ms, 100 columns | DuckDB | 349.5 | 317.9 | 356.4 | 601.8 |  |
| Stream file, S3 +20 ms, 100 columns | disco-parquet, low memory | 205.1 | 105.9 | 197.9 | 276.8 |  |
| Metadata, Local file, 100 columns | disco-parquet | 0.3 |  | 0.3 | 3.7 | yes |
| Metadata, Local file, 100 columns | PyArrow | 0.6 |  | 0.6 | 3.1 | yes |
| Metadata, Local file, 100 columns | arro3 | 0.4 |  | 0.4 | 5.6 |  |
| Metadata, Local file, 100 columns | DuckDB | 3.8 |  | 3.9 | 3.7 |  |
| Metadata, Local file, 100 columns | disco-parquet, low memory | 0.3 |  | 0.3 | 3.7 |  |
| Metadata, S3, 100 columns | disco-parquet | 0.9 |  | 0.7 | 8.5 | yes |
| Metadata, S3, 100 columns | PyArrow | 1.9 |  | 1.2 | 11.9 |  |
| Metadata, S3, 100 columns | arro3 | 6.5 |  | 5.9 | 9.6 |  |
| Metadata, S3, 100 columns | DuckDB | 20.5 |  | 20.2 | 51.9 |  |
| Metadata, S3, 100 columns | disco-parquet, low memory | 0.9 |  | 0.6 | 8.6 |  |
| Metadata, S3 +20 ms, 100 columns | disco-parquet | 21.4 |  | 0.7 | 8.6 | yes |
| Metadata, S3 +20 ms, 100 columns | PyArrow | 63.9 |  | 1.6 | 11.9 |  |
| Metadata, S3 +20 ms, 100 columns | arro3 | 89.2 |  | 6.5 | 9.6 |  |
| Metadata, S3 +20 ms, 100 columns | DuckDB | 124.7 |  | 23.0 | 51.7 |  |
| Metadata, S3 +20 ms, 100 columns | disco-parquet, low memory | 21.4 |  | 0.7 | 8.6 |  |
| 2 columns, Local file, 100 columns | disco-parquet | 1.5 |  | 2.6 | 15.5 | yes |
| 2 columns, Local file, 100 columns | PyArrow | 2.7 |  | 5.3 | 74.6 |  |
| 2 columns, Local file, 100 columns | arro3 | 154.3 |  | 154.3 | 204.6 |  |
| 2 columns, Local file, 100 columns | DuckDB | 5.6 |  | 9.6 | 22.7 |  |
| 2 columns, Local file, 100 columns | disco-parquet, low memory | 2.8 |  | 2.8 | 11.5 |  |
| 2 columns, S3, 100 columns | disco-parquet | 4.5 |  | 4.9 | 21.9 | yes |
| 2 columns, S3, 100 columns | PyArrow | 6.3 |  | 8.4 | 96.0 |  |
| 2 columns, S3, 100 columns | arro3 | 218.8 |  | 231.0 | 481.8 |  |
| 2 columns, S3, 100 columns | DuckDB | 26.0 |  | 28.5 | 70.2 |  |
| 2 columns, S3, 100 columns | disco-parquet, low memory | 4.0 |  | 4.9 | 21.7 |  |
| 2 columns, S3 +20 ms, 100 columns | disco-parquet | 46.1 |  | 5.2 | 22.9 | yes |
| 2 columns, S3 +20 ms, 100 columns | PyArrow | 153.0 |  | 10.8 | 92.1 |  |
| 2 columns, S3 +20 ms, 100 columns | arro3 | 394.8 |  | 223.2 | 445.4 |  |
| 2 columns, S3 +20 ms, 100 columns | DuckDB | 171.8 |  | 32.0 | 68.7 |  |
| 2 columns, S3 +20 ms, 100 columns | disco-parquet, low memory | 45.6 |  | 5.2 | 22.5 |  |
| Row group, Local file, 100 columns | disco-parquet | 12.9 |  | 42.8 | 89.7 | yes |
| Row group, Local file, 100 columns | PyArrow | 16.6 |  | 40.7 | 155.7 | yes |
| Row group, Local file, 100 columns | DuckDB | 81.5 |  | 83.0 | 303.1 |  |
| Row group, Local file, 100 columns | disco-parquet, low memory | 37.2 |  | 37.2 | 87.2 |  |
| Row group, S3, 100 columns | disco-parquet | 26.2 |  | 55.9 | 132.6 | yes |
| Row group, S3, 100 columns | PyArrow | 26.2 |  | 48.0 | 174.5 | yes |
| Row group, S3, 100 columns | DuckDB | 107.9 |  | 113.3 | 198.2 |  |
| Row group, S3, 100 columns | disco-parquet, low memory | 26.5 |  | 56.0 | 137.8 |  |
| Row group, S3 +20 ms, 100 columns | disco-parquet | 81.5 |  | 58.0 | 133.7 | yes |
| Row group, S3 +20 ms, 100 columns | PyArrow | 132.6 |  | 49.2 | 164.4 | yes |
| Row group, S3 +20 ms, 100 columns | DuckDB | 309.0 |  | 112.3 | 197.6 |  |
| Row group, S3 +20 ms, 100 columns | disco-parquet, low memory | 77.2 |  | 55.2 | 133.6 |  |
| Read dataset, Local file, 100 columns | disco-parquet | 43.0 |  | 158.2 | 247.4 | yes |
| Read dataset, Local file, 100 columns | PyArrow | 48.5 |  | 180.3 | 439.7 |  |
| Read dataset, Local file, 100 columns | arro3 | 163.4 |  | 164.0 | 251.6 |  |
| Read dataset, Local file, 100 columns | DuckDB | 78.1 |  | 278.0 | 823.5 |  |
| Read dataset, Local file, 100 columns | disco-parquet, low memory | 42.6 |  | 159.7 | 243.6 |  |
| Read dataset, S3, 100 columns | disco-parquet | 72.8 |  | 180.6 | 284.6 | yes |
| Read dataset, S3, 100 columns | PyArrow | 82.2 |  | 217.8 | 443.5 |  |
| Read dataset, S3, 100 columns | arro3 | 142.3 |  | 278.8 | 443.5 |  |
| Read dataset, S3, 100 columns | DuckDB | 157.2 |  | 364.5 | 624.3 |  |
| Read dataset, S3, 100 columns | disco-parquet, low memory | 70.3 |  | 181.0 | 288.9 |  |
| Read dataset, S3 +20 ms, 100 columns | disco-parquet | 194.5 |  | 186.7 | 304.4 | yes |
| Read dataset, S3 +20 ms, 100 columns | PyArrow | 341.5 |  | 210.6 | 392.9 |  |
| Read dataset, S3 +20 ms, 100 columns | arro3 | 323.4 |  | 280.8 | 464.5 |  |
| Read dataset, S3 +20 ms, 100 columns | DuckDB | 366.6 |  | 359.5 | 612.1 |  |
| Read dataset, S3 +20 ms, 100 columns | disco-parquet, low memory | 208.0 |  | 191.4 | 293.4 |  |
| Small files, Local file, 100 columns | disco-parquet | 86.3 |  | 205.8 | 109.3 | yes |
| Small files, Local file, 100 columns | PyArrow | 129.0 |  | 439.9 | 203.7 |  |
| Small files, Local file, 100 columns | arro3 | 211.9 |  | 213.3 | 140.3 |  |
| Small files, Local file, 100 columns | DuckDB | 65.0 |  | 204.0 | 226.0 | yes |
| Small files, Local file, 100 columns | disco-parquet, low memory | 80.4 |  | 206.4 | 109.2 |  |
| Small files, S3, 100 columns | disco-parquet | 107.9 |  | 186.8 | 209.3 | yes |
| Small files, S3, 100 columns | PyArrow | 186.4 |  | 455.6 | 184.4 |  |
| Small files, S3, 100 columns | arro3 | 130.6 |  | 225.3 | 155.0 | yes |
| Small files, S3, 100 columns | DuckDB | 176.3 |  | 325.0 | 260.2 |  |
| Small files, S3, 100 columns | disco-parquet, low memory | 116.5 |  | 196.1 | 146.8 |  |
| Small files, S3 +20 ms, 100 columns | disco-parquet | 169.3 |  | 182.1 | 208.1 | yes |
| Small files, S3 +20 ms, 100 columns | PyArrow | 1,373.8 |  | 566.3 | 168.3 | yes |
| Small files, S3 +20 ms, 100 columns | arro3 | 246.2 |  | 228.1 | 173.8 | yes |
| Small files, S3 +20 ms, 100 columns | DuckDB | 659.3 |  | 330.9 | 230.4 |  |
| Small files, S3 +20 ms, 100 columns | disco-parquet, low memory | 203.6 |  | 199.9 | 148.6 |  |
| Stream dataset, Local file, 100 columns | disco-parquet | 50.4 | 10.5 | 150.0 | 114.0 | yes |
| Stream dataset, Local file, 100 columns | PyArrow | 50.7 | 25.9 | 182.5 | 368.9 |  |
| Stream dataset, Local file, 100 columns | arro3 | 143.0 | 17.7 | 143.0 | 68.2 | yes |
| Stream dataset, Local file, 100 columns | DuckDB | 86.7 | 70.5 | 273.9 | 754.2 |  |
| Stream dataset, Local file, 100 columns | disco-parquet, low memory | 129.5 | 15.9 | 129.5 | 67.1 |  |
| Stream dataset, S3, 100 columns | disco-parquet | 77.3 | 41.7 | 184.6 | 315.8 | yes |
| Stream dataset, S3, 100 columns | PyArrow | 86.9 | 41.0 | 216.3 | 354.1 |  |
| Stream dataset, S3, 100 columns | DuckDB | 157.5 | 129.2 | 365.6 | 578.2 |  |
| Stream dataset, S3, 100 columns | disco-parquet, low memory | 100.6 | 12.3 | 179.5 | 136.4 |  |
| Stream dataset, S3 +20 ms, 100 columns | disco-parquet | 244.6 | 145.8 | 195.3 | 322.5 | yes |
| Stream dataset, S3 +20 ms, 100 columns | PyArrow | 299.9 | 165.6 | 219.9 | 352.8 |  |
| Stream dataset, S3 +20 ms, 100 columns | DuckDB | 377.8 | 332.3 | 367.4 | 579.6 |  |
| Stream dataset, S3 +20 ms, 100 columns | disco-parquet, low memory | 474.9 | 78.5 | 194.9 | 124.7 |  |
| Write file, Local file, 100 columns | disco-parquet | 51.7 |  | 167.2 | 81.1 | yes |
| Write file, Local file, 100 columns | PyArrow | 1,088.6 |  | 1,088.2 | 28.9 | yes |
| Write file, Local file, 100 columns | arro3 | 681.6 |  | 681.5 | 151.7 |  |
| Write file, Local file, 100 columns | DuckDB | 132.5 |  | 423.7 | 440.5 |  |
| Write file, Local file, 100 columns | disco-parquet, low memory | 50.8 |  | 164.5 | 74.9 |  |
| Write file, S3, 100 columns | disco-parquet | 152.4 |  | 249.4 | 155.0 | yes |
| Write file, S3, 100 columns | PyArrow | 1,026.0 |  | 1,017.4 | 64.2 | yes |
| Write file, S3, 100 columns | arro3 | 881.6 |  | 824.3 | 308.4 |  |
| Write file, S3, 100 columns | DuckDB | 310.5 |  | 602.6 | 580.1 |  |
| Write file, S3, 100 columns | disco-parquet, low memory | 298.0 |  | 228.3 | 105.3 |  |
| Write file, S3 +20 ms, 100 columns | disco-parquet | 216.7 |  | 257.6 | 147.9 | yes |
| Write file, S3 +20 ms, 100 columns | PyArrow | 1,153.4 |  | 1,018.5 | 86.5 | yes |
| Write file, S3 +20 ms, 100 columns | arro3 | 1,005.7 |  | 835.3 | 308.9 |  |
| Write file, S3 +20 ms, 100 columns | DuckDB | 420.1 |  | 589.0 | 579.6 |  |
| Write file, S3 +20 ms, 100 columns | disco-parquet, low memory | 523.0 |  | 243.2 | 103.6 |  |
| Write dataset, Local file, 100 columns | disco-parquet | 53.6 |  | 191.2 | 74.0 | yes |
| Write dataset, Local file, 100 columns | PyArrow | 226.2 |  | 845.5 | 145.1 |  |
| Write dataset, Local file, 100 columns | arro3 | 623.6 |  | 623.3 | 82.9 |  |
| Write dataset, Local file, 100 columns | DuckDB | 127.0 |  | 363.0 | 247.5 |  |
| Write dataset, Local file, 100 columns | disco-parquet, low memory | 72.0 |  | 198.4 | 34.9 |  |
| Write dataset, S3, 100 columns | disco-parquet | 139.2 |  | 262.4 | 91.3 | yes |
| Write dataset, S3, 100 columns | PyArrow | 351.2 |  | 920.0 | 373.7 |  |
| Write dataset, S3, 100 columns | arro3 | 861.3 |  | 769.4 | 127.3 |  |
| Write dataset, S3, 100 columns | DuckDB | 283.0 |  | 546.3 | 399.5 |  |
| Write dataset, S3, 100 columns | disco-parquet, low memory | 301.4 |  | 270.0 | 43.6 |  |
| Write dataset, S3 +20 ms, 100 columns | disco-parquet | 183.1 |  | 264.6 | 98.3 | yes |
| Write dataset, S3 +20 ms, 100 columns | PyArrow | 611.4 |  | 915.4 | 384.2 |  |
| Write dataset, S3 +20 ms, 100 columns | arro3 | 1,428.8 |  | 773.5 | 109.4 |  |
| Write dataset, S3 +20 ms, 100 columns | DuckDB | 370.1 |  | 537.2 | 407.9 |  |
| Write dataset, S3 +20 ms, 100 columns | disco-parquet, low memory | 475.5 |  | 270.6 | 43.8 |  |
| Read file, Local file, Long text | disco-parquet | 27.7 |  | 95.3 | 190.8 | yes |
| Read file, Local file, Long text | PyArrow | 30.4 |  | 94.7 | 357.9 | yes |
| Read file, Local file, Long text | arro3 | 88.0 |  | 88.0 | 146.7 | yes |
| Read file, Local file, Long text | DuckDB | 32.8 |  | 112.3 | 286.3 |  |
| Read file, Local file, Long text | disco-parquet, low memory | 83.0 |  | 83.0 | 155.7 |  |
| Read file, S3, Long text | disco-parquet | 37.1 |  | 101.2 | 256.4 | yes |
| Read file, S3, Long text | PyArrow | 39.0 |  | 101.3 | 351.0 |  |
| Read file, S3, Long text | arro3 | 97.9 |  | 94.4 | 274.5 | yes |
| Read file, S3, Long text | DuckDB | 71.6 |  | 161.1 | 347.6 |  |
| Read file, S3, Long text | disco-parquet, low memory | 40.1 |  | 106.4 | 263.3 |  |
| Read file, S3 +20 ms, Long text | disco-parquet | 88.7 |  | 109.5 | 237.6 | yes |
| Read file, S3 +20 ms, Long text | PyArrow | 166.8 |  | 99.0 | 361.0 | yes |
| Read file, S3 +20 ms, Long text | arro3 | 244.4 |  | 92.7 | 276.0 | yes |
| Read file, S3 +20 ms, Long text | DuckDB | 205.2 |  | 161.0 | 340.8 |  |
| Read file, S3 +20 ms, Long text | disco-parquet, low memory | 88.0 |  | 101.1 | 250.6 |  |
| Stream file, Local file, Long text | disco-parquet | 37.4 | 5.2 | 80.2 | 100.5 | yes |
| Stream file, Local file, Long text | PyArrow | 37.1 | 9.1 | 84.4 | 180.7 | yes |
| Stream file, Local file, Long text | arro3 | 70.6 | 10.4 | 70.6 | 65.4 | yes |
| Stream file, Local file, Long text | DuckDB | 48.5 | 26.7 | 114.2 | 239.4 |  |
| Stream file, Local file, Long text | disco-parquet, low memory | 72.6 | 11.6 | 72.5 | 66.9 |  |
| Stream file, S3, Long text | disco-parquet | 46.6 | 15.5 | 94.2 | 123.2 | yes |
| Stream file, S3, Long text | PyArrow | 47.8 | 16.6 | 95.0 | 191.8 |  |
| Stream file, S3, Long text | DuckDB | 83.1 | 50.0 | 154.2 | 261.2 |  |
| Stream file, S3, Long text | disco-parquet, low memory | 48.6 | 11.0 | 106.1 | 123.4 |  |
| Stream file, S3 +20 ms, Long text | disco-parquet | 100.2 | 68.3 | 100.0 | 132.3 | yes |
| Stream file, S3 +20 ms, Long text | PyArrow | 135.3 | 102.7 | 92.4 | 191.7 | yes |
| Stream file, S3 +20 ms, Long text | DuckDB | 220.3 | 188.2 | 151.6 | 267.2 |  |
| Stream file, S3 +20 ms, Long text | disco-parquet, low memory | 105.0 | 54.8 | 97.5 | 117.1 |  |
| Metadata, Local file, Long text | disco-parquet | 0.1 |  | 0.1 | 3.4 | yes |
| Metadata, Local file, Long text | PyArrow | 0.2 |  | 0.2 | 2.6 | yes |
| Metadata, Local file, Long text | arro3 | 0.1 |  | 0.1 | 5.1 |  |
| Metadata, Local file, Long text | DuckDB | 1.7 |  | 1.7 | 3.6 |  |
| Metadata, Local file, Long text | disco-parquet, low memory | 0.1 |  | 0.1 | 3.4 |  |
| Metadata, S3, Long text | disco-parquet | 0.9 |  | 0.6 | 8.4 | yes |
| Metadata, S3, Long text | PyArrow | 1.4 |  | 0.8 | 11.6 |  |
| Metadata, S3, Long text | arro3 | 4.3 |  | 3.6 | 9.2 |  |
| Metadata, S3, Long text | DuckDB | 17.2 |  | 17.3 | 51.4 |  |
| Metadata, S3, Long text | disco-parquet, low memory | 0.9 |  | 0.5 | 8.4 |  |
| Metadata, S3 +20 ms, Long text | disco-parquet | 21.3 |  | 0.5 | 8.4 | yes |
| Metadata, S3 +20 ms, Long text | PyArrow | 63.1 |  | 1.2 | 11.6 |  |
| Metadata, S3 +20 ms, Long text | arro3 | 86.5 |  | 4.3 | 9.2 |  |
| Metadata, S3 +20 ms, Long text | DuckDB | 123.2 |  | 21.2 | 50.8 |  |
| Metadata, S3 +20 ms, Long text | disco-parquet, low memory | 21.4 |  | 0.5 | 8.4 |  |
| 2 columns, Local file, Long text | disco-parquet | 2.0 |  | 5.0 | 24.6 | yes |
| 2 columns, Local file, Long text | PyArrow | 3.8 |  | 7.6 | 73.9 |  |
| 2 columns, Local file, Long text | arro3 | 85.6 |  | 85.6 | 153.2 |  |
| 2 columns, Local file, Long text | DuckDB | 5.6 |  | 15.4 | 47.7 |  |
| 2 columns, Local file, Long text | disco-parquet, low memory | 5.9 |  | 5.9 | 19.5 |  |
| 2 columns, S3, Long text | disco-parquet | 6.3 |  | 8.6 | 40.9 | yes |
| 2 columns, S3, Long text | PyArrow | 8.7 |  | 11.7 | 91.5 |  |
| 2 columns, S3, Long text | arro3 | 96.5 |  | 95.7 | 331.6 |  |
| 2 columns, S3, Long text | DuckDB | 26.7 |  | 36.0 | 88.0 |  |
| 2 columns, S3, Long text | disco-parquet, low memory | 5.9 |  | 9.0 | 41.3 |  |
| 2 columns, S3 +20 ms, Long text | disco-parquet | 47.3 |  | 9.8 | 42.4 | yes |
| 2 columns, S3 +20 ms, Long text | PyArrow | 155.1 |  | 13.7 | 85.4 |  |
| 2 columns, S3 +20 ms, Long text | arro3 | 245.0 |  | 96.4 | 296.4 |  |
| 2 columns, S3 +20 ms, Long text | DuckDB | 174.1 |  | 38.5 | 87.4 |  |
| 2 columns, S3 +20 ms, Long text | disco-parquet, low memory | 48.2 |  | 9.9 | 40.4 |  |
| Row group, Local file, Long text | disco-parquet | 7.6 |  | 17.0 | 58.9 | yes |
| Row group, Local file, Long text | PyArrow | 9.8 |  | 21.5 | 166.7 |  |
| Row group, Local file, Long text | DuckDB | 29.0 |  | 29.7 | 115.0 |  |
| Row group, Local file, Long text | disco-parquet, low memory | 19.8 |  | 19.8 | 41.4 |  |
| Row group, S3, Long text | disco-parquet | 13.0 |  | 22.8 | 92.1 | yes |
| Row group, S3, Long text | PyArrow | 14.1 |  | 24.6 | 173.8 |  |
| Row group, S3, Long text | DuckDB | 53.7 |  | 52.5 | 141.3 |  |
| Row group, S3, Long text | disco-parquet, low memory | 13.4 |  | 22.8 | 87.8 |  |
| Row group, S3 +20 ms, Long text | disco-parquet | 55.0 |  | 23.4 | 88.0 | yes |
| Row group, S3 +20 ms, Long text | PyArrow | 98.0 |  | 25.9 | 181.8 |  |
| Row group, S3 +20 ms, Long text | DuckDB | 240.2 |  | 55.4 | 138.1 |  |
| Row group, S3 +20 ms, Long text | disco-parquet, low memory | 55.1 |  | 22.8 | 89.8 |  |
| Read dataset, Local file, Long text | disco-parquet | 28.0 |  | 94.9 | 153.6 | yes |
| Read dataset, Local file, Long text | PyArrow | 27.8 |  | 95.6 | 354.5 | yes |
| Read dataset, Local file, Long text | arro3 | 92.0 |  | 92.3 | 154.9 | yes |
| Read dataset, Local file, Long text | DuckDB | 32.2 |  | 115.2 | 255.1 |  |
| Read dataset, Local file, Long text | disco-parquet, low memory | 28.1 |  | 94.6 | 158.2 |  |
| Read dataset, S3, Long text | disco-parquet | 38.8 |  | 104.1 | 189.4 | yes |
| Read dataset, S3, Long text | PyArrow | 44.6 |  | 111.8 | 370.0 |  |
| Read dataset, S3, Long text | arro3 | 51.4 |  | 108.4 | 209.3 |  |
| Read dataset, S3, Long text | DuckDB | 71.4 |  | 159.2 | 292.6 |  |
| Read dataset, S3, Long text | disco-parquet, low memory | 37.5 |  | 108.5 | 191.9 |  |
| Read dataset, S3 +20 ms, Long text | disco-parquet | 104.9 |  | 106.3 | 199.1 | yes |
| Read dataset, S3 +20 ms, Long text | PyArrow | 282.9 |  | 115.3 | 354.2 |  |
| Read dataset, S3 +20 ms, Long text | arro3 | 183.2 |  | 110.9 | 209.0 |  |
| Read dataset, S3 +20 ms, Long text | DuckDB | 242.0 |  | 157.4 | 288.3 |  |
| Read dataset, S3 +20 ms, Long text | disco-parquet, low memory | 103.4 |  | 106.4 | 184.5 |  |
| Small files, Local file, Long text | disco-parquet | 11.5 |  | 28.3 | 44.7 | yes |
| Small files, Local file, Long text | PyArrow | 19.4 |  | 61.2 | 116.7 |  |
| Small files, Local file, Long text | arro3 | 29.5 |  | 30.0 | 51.7 |  |
| Small files, Local file, Long text | DuckDB | 11.5 |  | 35.1 | 51.5 | yes |
| Small files, Local file, Long text | disco-parquet, low memory | 11.5 |  | 27.3 | 44.7 |  |
| Small files, S3, Long text | disco-parquet | 15.3 |  | 30.6 | 54.8 | yes |
| Small files, S3, Long text | PyArrow | 73.4 |  | 128.7 | 107.0 |  |
| Small files, S3, Long text | arro3 | 72.9 |  | 74.9 | 48.7 | yes |
| Small files, S3, Long text | DuckDB | 85.1 |  | 106.0 | 97.1 |  |
| Small files, S3, Long text | disco-parquet, low memory | 14.4 |  | 32.6 | 43.3 |  |
| Small files, S3 +20 ms, Long text | disco-parquet | 56.8 |  | 31.7 | 51.6 | yes |
| Small files, S3 +20 ms, Long text | PyArrow | 1,293.7 |  | 158.1 | 96.9 |  |
| Small files, S3 +20 ms, Long text | arro3 | 171.8 |  | 75.3 | 50.1 | yes |
| Small files, S3 +20 ms, Long text | DuckDB | 446.8 |  | 115.7 | 103.0 |  |
| Small files, S3 +20 ms, Long text | disco-parquet, low memory | 113.8 |  | 35.9 | 41.9 |  |
| Stream dataset, Local file, Long text | disco-parquet | 25.3 | 5.5 | 73.6 | 102.2 | yes |
| Stream dataset, Local file, Long text | PyArrow | 28.7 | 12.9 | 97.2 | 290.6 |  |
| Stream dataset, Local file, Long text | arro3 | 72.1 | 9.8 | 72.1 | 54.7 | yes |
| Stream dataset, Local file, Long text | DuckDB | 39.2 | 24.6 | 117.2 | 213.0 |  |
| Stream dataset, Local file, Long text | disco-parquet, low memory | 70.6 | 8.7 | 70.6 | 52.8 |  |
| Stream dataset, S3, Long text | disco-parquet | 43.9 | 19.4 | 100.9 | 143.9 | yes |
| Stream dataset, S3, Long text | PyArrow | 41.7 | 19.7 | 110.7 | 302.1 | yes |
| Stream dataset, S3, Long text | DuckDB | 71.1 | 49.5 | 154.2 | 264.1 |  |
| Stream dataset, S3, Long text | disco-parquet, low memory | 58.6 | 7.2 | 92.1 | 102.0 |  |
| Stream dataset, S3 +20 ms, Long text | disco-parquet | 155.9 | 91.3 | 109.8 | 136.0 | yes |
| Stream dataset, S3 +20 ms, Long text | PyArrow | 244.1 | 160.7 | 115.1 | 278.1 |  |
| Stream dataset, S3 +20 ms, Long text | DuckDB | 249.6 | 226.8 | 159.1 | 278.2 |  |
| Stream dataset, S3 +20 ms, Long text | disco-parquet, low memory | 416.9 | 70.3 | 105.5 | 106.0 |  |
| Write file, Local file, Long text | disco-parquet | 51.2 |  | 164.7 | 72.3 | yes |
| Write file, Local file, Long text | PyArrow | 180.0 |  | 180.0 | 72.7 |  |
| Write file, Local file, Long text | arro3 | 197.6 |  | 197.6 | 26.6 | yes |
| Write file, Local file, Long text | DuckDB | 71.3 |  | 252.0 | 345.1 |  |
| Write file, Local file, Long text | disco-parquet, low memory | 53.0 |  | 159.2 | 71.9 |  |
| Write file, S3, Long text | disco-parquet | 96.4 |  | 187.1 | 89.2 | yes |
| Write file, S3, Long text | PyArrow | 205.2 |  | 191.6 | 112.3 |  |
| Write file, S3, Long text | arro3 | 230.6 |  | 217.5 | 79.2 | yes |
| Write file, S3, Long text | DuckDB | 163.5 |  | 345.4 | 359.0 |  |
| Write file, S3, Long text | disco-parquet, low memory | 125.5 |  | 186.9 | 85.9 |  |
| Write file, S3 +20 ms, Long text | disco-parquet | 149.7 |  | 184.8 | 92.4 | yes |
| Write file, S3 +20 ms, Long text | PyArrow | 332.6 |  | 193.9 | 112.1 |  |
| Write file, S3 +20 ms, Long text | arro3 | 330.3 |  | 213.2 | 112.0 |  |
| Write file, S3 +20 ms, Long text | DuckDB | 281.0 |  | 353.4 | 359.9 |  |
| Write file, S3 +20 ms, Long text | disco-parquet, low memory | 229.4 |  | 183.3 | 89.1 |  |
| Write dataset, Local file, Long text | disco-parquet | 44.7 |  | 164.8 | 67.2 | yes |
| Write dataset, Local file, Long text | PyArrow | 60.1 |  | 213.1 | 253.1 |  |
| Write dataset, Local file, Long text | arro3 | 208.5 |  | 208.4 | 26.4 | yes |
| Write dataset, Local file, Long text | DuckDB | 84.4 |  | 239.5 | 182.6 |  |
| Write dataset, Local file, Long text | disco-parquet, low memory | 67.2 |  | 171.8 | 44.5 |  |
| Write dataset, S3, Long text | disco-parquet | 74.4 |  | 184.0 | 88.6 | yes |
| Write dataset, S3, Long text | PyArrow | 90.4 |  | 237.2 | 316.1 |  |
| Write dataset, S3, Long text | arro3 | 285.2 |  | 222.9 | 33.6 | yes |
| Write dataset, S3, Long text | DuckDB | 132.4 |  | 317.2 | 240.3 |  |
| Write dataset, S3, Long text | disco-parquet, low memory | 133.6 |  | 183.1 | 56.5 |  |
| Write dataset, S3 +20 ms, Long text | disco-parquet | 115.6 |  | 195.1 | 85.3 | yes |
| Write dataset, S3 +20 ms, Long text | PyArrow | 352.5 |  | 253.0 | 327.9 |  |
| Write dataset, S3 +20 ms, Long text | arro3 | 497.5 |  | 241.6 | 33.8 | yes |
| Write dataset, S3 +20 ms, Long text | DuckDB | 213.6 |  | 319.5 | 249.8 |  |
| Write dataset, S3 +20 ms, Long text | disco-parquet, low memory | 309.5 |  | 193.5 | 46.5 |  |
| Read file, Local file, Nested | disco-parquet | 22.1 |  | 74.4 | 160.8 | yes |
| Read file, Local file, Nested | PyArrow | 26.4 |  | 79.8 | 284.3 |  |
| Read file, Local file, Nested | arro3 | 74.5 |  | 74.5 | 109.8 | yes |
| Read file, Local file, Nested | DuckDB | 35.5 |  | 119.7 | 259.0 |  |
| Read file, Local file, Nested | disco-parquet, low memory | 70.9 |  | 70.9 | 117.8 |  |
| Read file, S3, Nested | disco-parquet | 35.7 |  | 95.1 | 214.9 | yes |
| Read file, S3, Nested | PyArrow | 41.8 |  | 94.5 | 287.4 | yes |
| Read file, S3, Nested | arro3 | 104.1 |  | 104.2 | 229.7 |  |
| Read file, S3, Nested | DuckDB | 76.9 |  | 168.7 | 273.1 |  |
| Read file, S3, Nested | disco-parquet, low memory | 36.0 |  | 87.0 | 222.5 |  |
| Read file, S3 +20 ms, Nested | disco-parquet | 95.1 |  | 91.5 | 217.0 | yes |
| Read file, S3 +20 ms, Nested | PyArrow | 179.6 |  | 93.3 | 289.3 |  |
| Read file, S3 +20 ms, Nested | arro3 | 245.4 |  | 102.0 | 249.1 |  |
| Read file, S3 +20 ms, Nested | DuckDB | 224.7 |  | 165.4 | 269.5 |  |
| Read file, S3 +20 ms, Nested | disco-parquet, low memory | 99.6 |  | 91.4 | 228.2 |  |
| Stream file, Local file, Nested | disco-parquet | 34.7 | 5.4 | 71.3 | 68.8 | yes |
| Stream file, Local file, Nested | PyArrow | 42.1 | 10.5 | 77.0 | 234.8 |  |
| Stream file, Local file, Nested | arro3 | 71.9 | 12.0 | 71.9 | 51.4 | yes |
| Stream file, Local file, Nested | DuckDB | 51.4 | 26.9 | 119.2 | 223.1 |  |
| Stream file, Local file, Nested | disco-parquet, low memory | 63.7 | 11.1 | 63.7 | 49.2 |  |
| Stream file, S3, Nested | disco-parquet | 45.0 | 19.2 | 85.8 | 116.8 | yes |
| Stream file, S3, Nested | PyArrow | 56.7 | 17.8 | 90.6 | 227.8 |  |
| Stream file, S3, Nested | DuckDB | 92.0 | 59.7 | 167.5 | 250.1 |  |
| Stream file, S3, Nested | disco-parquet, low memory | 42.7 | 14.5 | 81.7 | 109.4 |  |
| Stream file, S3 +20 ms, Nested | disco-parquet | 106.5 | 79.3 | 84.6 | 128.6 | yes |
| Stream file, S3 +20 ms, Nested | PyArrow | 162.8 | 103.1 | 88.9 | 223.8 |  |
| Stream file, S3 +20 ms, Nested | DuckDB | 240.6 | 205.6 | 170.2 | 242.0 |  |
| Stream file, S3 +20 ms, Nested | disco-parquet, low memory | 114.6 | 63.8 | 87.3 | 120.1 |  |
| Metadata, Local file, Nested | disco-parquet | 0.1 |  | 0.1 | 3.4 | yes |
| Metadata, Local file, Nested | PyArrow | 0.2 |  | 0.2 | 2.6 | yes |
| Metadata, Local file, Nested | arro3 | 0.1 |  | 0.1 | 5.2 |  |
| Metadata, Local file, Nested | DuckDB | 1.8 |  | 1.8 | 3.6 |  |
| Metadata, Local file, Nested | disco-parquet, low memory | 0.1 |  | 0.1 | 3.4 |  |
| Metadata, S3, Nested | disco-parquet | 0.8 |  | 0.5 | 8.4 | yes |
| Metadata, S3, Nested | PyArrow | 1.5 |  | 0.9 | 11.6 |  |
| Metadata, S3, Nested | arro3 | 4.4 |  | 3.8 | 9.3 |  |
| Metadata, S3, Nested | DuckDB | 16.9 |  | 17.0 | 51.6 |  |
| Metadata, S3, Nested | disco-parquet, low memory | 0.8 |  | 0.5 | 8.4 |  |
| Metadata, S3 +20 ms, Nested | disco-parquet | 21.2 |  | 0.6 | 8.4 | yes |
| Metadata, S3 +20 ms, Nested | PyArrow | 63.1 |  | 1.2 | 11.6 |  |
| Metadata, S3 +20 ms, Nested | arro3 | 86.2 |  | 4.1 | 9.3 |  |
| Metadata, S3 +20 ms, Nested | DuckDB | 119.7 |  | 18.4 | 50.7 |  |
| Metadata, S3 +20 ms, Nested | disco-parquet, low memory | 21.1 |  | 0.4 | 8.4 |  |
| 2 columns, Local file, Nested | disco-parquet | 2.0 |  | 4.8 | 26.7 | yes |
| 2 columns, Local file, Nested | PyArrow | 3.5 |  | 7.8 | 76.0 |  |
| 2 columns, Local file, Nested | arro3 | 78.6 |  | 78.6 | 107.6 |  |
| 2 columns, Local file, Nested | DuckDB | 6.0 |  | 15.0 | 47.5 |  |
| 2 columns, Local file, Nested | disco-parquet, low memory | 5.7 |  | 5.7 | 19.4 |  |
| 2 columns, S3, Nested | disco-parquet | 6.3 |  | 9.2 | 39.0 | yes |
| 2 columns, S3, Nested | PyArrow | 8.0 |  | 11.6 | 83.5 |  |
| 2 columns, S3, Nested | arro3 | 103.6 |  | 105.1 | 233.6 |  |
| 2 columns, S3, Nested | DuckDB | 28.0 |  | 34.4 | 87.9 |  |
| 2 columns, S3, Nested | disco-parquet, low memory | 5.6 |  | 9.2 | 40.4 |  |
| 2 columns, S3 +20 ms, Nested | disco-parquet | 47.9 |  | 9.8 | 39.8 | yes |
| 2 columns, S3 +20 ms, Nested | PyArrow | 154.1 |  | 14.6 | 97.5 |  |
| 2 columns, S3 +20 ms, Nested | arro3 | 247.2 |  | 103.3 | 200.6 |  |
| 2 columns, S3 +20 ms, Nested | DuckDB | 172.5 |  | 37.7 | 85.4 |  |
| 2 columns, S3 +20 ms, Nested | disco-parquet, low memory | 46.9 |  | 8.7 | 39.6 |  |
| Row group, Local file, Nested | disco-parquet | 8.6 |  | 17.3 | 50.6 | yes |
| Row group, Local file, Nested | PyArrow | 10.8 |  | 19.9 | 140.8 |  |
| Row group, Local file, Nested | DuckDB | 29.5 |  | 30.4 | 93.2 |  |
| Row group, Local file, Nested | disco-parquet, low memory | 15.2 |  | 15.2 | 40.1 |  |
| Row group, S3, Nested | disco-parquet | 14.1 |  | 22.7 | 87.3 | yes |
| Row group, S3, Nested | PyArrow | 14.1 |  | 21.7 | 147.7 | yes |
| Row group, S3, Nested | DuckDB | 50.5 |  | 52.6 | 106.2 |  |
| Row group, S3, Nested | disco-parquet, low memory | 13.8 |  | 21.1 | 70.7 |  |
| Row group, S3 +20 ms, Nested | disco-parquet | 55.8 |  | 20.9 | 68.7 | yes |
| Row group, S3 +20 ms, Nested | PyArrow | 98.4 |  | 23.9 | 143.8 |  |
| Row group, S3 +20 ms, Nested | DuckDB | 244.2 |  | 58.5 | 104.6 |  |
| Row group, S3 +20 ms, Nested | disco-parquet, low memory | 55.5 |  | 21.1 | 80.6 |  |
| Read dataset, Local file, Nested | disco-parquet | 21.8 |  | 76.5 | 127.3 | yes |
| Read dataset, Local file, Nested | PyArrow | 26.7 |  | 88.7 | 267.0 |  |
| Read dataset, Local file, Nested | arro3 | 85.6 |  | 86.1 | 177.9 |  |
| Read dataset, Local file, Nested | DuckDB | 36.1 |  | 126.3 | 265.7 |  |
| Read dataset, Local file, Nested | disco-parquet, low memory | 23.5 |  | 78.5 | 128.2 |  |
| Read dataset, S3, Nested | disco-parquet | 35.2 |  | 89.8 | 166.1 | yes |
| Read dataset, S3, Nested | PyArrow | 45.4 |  | 109.1 | 264.7 |  |
| Read dataset, S3, Nested | arro3 | 70.0 |  | 135.7 | 188.5 |  |
| Read dataset, S3, Nested | DuckDB | 83.9 |  | 183.2 | 280.0 |  |
| Read dataset, S3, Nested | disco-parquet, low memory | 35.2 |  | 93.2 | 177.3 |  |
| Read dataset, S3 +20 ms, Nested | disco-parquet | 115.0 |  | 95.0 | 172.9 | yes |
| Read dataset, S3 +20 ms, Nested | PyArrow | 286.6 |  | 104.8 | 240.4 |  |
| Read dataset, S3 +20 ms, Nested | arro3 | 209.5 |  | 132.0 | 207.6 |  |
| Read dataset, S3 +20 ms, Nested | DuckDB | 266.9 |  | 180.5 | 269.4 |  |
| Read dataset, S3 +20 ms, Nested | disco-parquet, low memory | 116.1 |  | 94.1 | 166.8 |  |
| Small files, Local file, Nested | disco-parquet | 14.5 |  | 32.0 | 34.1 | yes |
| Small files, Local file, Nested | PyArrow | 23.4 |  | 74.9 | 80.2 |  |
| Small files, Local file, Nested | arro3 | 39.6 |  | 40.1 | 44.5 |  |
| Small files, Local file, Nested | DuckDB | 15.4 |  | 46.2 | 51.1 |  |
| Small files, Local file, Nested | disco-parquet, low memory | 13.9 |  | 32.0 | 33.0 |  |
| Small files, S3, Nested | disco-parquet | 47.7 |  | 54.0 | 50.5 | yes |
| Small files, S3, Nested | PyArrow | 87.6 |  | 141.6 | 90.1 |  |
| Small files, S3, Nested | arro3 | 72.5 |  | 80.5 | 41.2 | yes |
| Small files, S3, Nested | DuckDB | 85.5 |  | 123.8 | 93.3 |  |
| Small files, S3, Nested | disco-parquet, low memory | 53.1 |  | 57.8 | 42.0 |  |
| Small files, S3 +20 ms, Nested | disco-parquet | 113.1 |  | 52.4 | 54.8 | yes |
| Small files, S3 +20 ms, Nested | PyArrow | 1,295.9 |  | 156.0 | 81.7 |  |
| Small files, S3 +20 ms, Nested | arro3 | 181.7 |  | 81.5 | 41.8 | yes |
| Small files, S3 +20 ms, Nested | DuckDB | 449.1 |  | 132.4 | 96.8 |  |
| Small files, S3 +20 ms, Nested | disco-parquet, low memory | 160.5 |  | 60.9 | 42.3 |  |
| Stream dataset, Local file, Nested | disco-parquet | 26.2 | 5.4 | 71.2 | 74.1 | yes |
| Stream dataset, Local file, Nested | PyArrow | 25.3 | 9.4 | 84.4 | 233.0 | yes |
| Stream dataset, Local file, Nested | arro3 | 78.8 | 10.0 | 78.8 | 45.7 | yes |
| Stream dataset, Local file, Nested | DuckDB | 40.1 | 26.0 | 126.4 | 239.6 |  |
| Stream dataset, Local file, Nested | disco-parquet, low memory | 64.2 | 7.9 | 64.2 | 41.5 |  |
| Stream dataset, S3, Nested | disco-parquet | 46.2 | 22.1 | 95.8 | 155.1 | yes |
| Stream dataset, S3, Nested | PyArrow | 46.4 | 22.0 | 103.7 | 224.7 |  |
| Stream dataset, S3, Nested | DuckDB | 86.9 | 65.0 | 180.9 | 260.7 |  |
| Stream dataset, S3, Nested | disco-parquet, low memory | 66.7 | 9.2 | 92.3 | 80.3 |  |
| Stream dataset, S3 +20 ms, Nested | disco-parquet | 159.0 | 95.5 | 97.9 | 163.4 | yes |
| Stream dataset, S3 +20 ms, Nested | PyArrow | 260.9 | 190.6 | 114.3 | 232.6 |  |
| Stream dataset, S3 +20 ms, Nested | DuckDB | 272.2 | 246.6 | 178.0 | 253.1 |  |
| Stream dataset, S3 +20 ms, Nested | disco-parquet, low memory | 420.1 | 70.9 | 101.0 | 85.1 |  |
| Write file, Local file, Nested | disco-parquet | 29.7 |  | 90.4 | 52.2 | yes |
| Write file, Local file, Nested | PyArrow | 314.0 |  | 313.9 | 82.7 |  |
| Write file, Local file, Nested | arro3 | 235.3 |  | 235.2 | 40.9 | yes |
| Write file, Local file, Nested | DuckDB | 79.1 |  | 231.9 | 276.9 |  |
| Write file, Local file, Nested | disco-parquet, low memory | 27.9 |  | 93.0 | 51.1 |  |
| Write file, S3, Nested | disco-parquet | 82.7 |  | 129.0 | 78.8 | yes |
| Write file, S3, Nested | PyArrow | 330.8 |  | 313.3 | 94.1 |  |
| Write file, S3, Nested | arro3 | 311.4 |  | 287.6 | 95.0 |  |
| Write file, S3, Nested | DuckDB | 184.7 |  | 333.7 | 304.8 |  |
| Write file, S3, Nested | disco-parquet, low memory | 136.0 |  | 123.1 | 75.1 |  |
| Write file, S3 +20 ms, Nested | disco-parquet | 147.2 |  | 134.7 | 78.4 | yes |
| Write file, S3 +20 ms, Nested | PyArrow | 489.3 |  | 350.7 | 122.5 |  |
| Write file, S3 +20 ms, Nested | arro3 | 409.6 |  | 289.4 | 96.3 |  |
| Write file, S3 +20 ms, Nested | DuckDB | 357.2 |  | 345.3 | 305.4 |  |
| Write file, S3 +20 ms, Nested | disco-parquet, low memory | 264.7 |  | 132.7 | 73.3 |  |
| Write dataset, Local file, Nested | disco-parquet | 27.5 |  | 94.3 | 37.7 | yes |
| Write dataset, Local file, Nested | PyArrow | 116.4 |  | 436.2 | 287.6 |  |
| Write dataset, Local file, Nested | arro3 | 281.5 |  | 281.4 | 32.8 | yes |
| Write dataset, Local file, Nested | DuckDB | 74.6 |  | 209.7 | 146.2 |  |
| Write dataset, Local file, Nested | disco-parquet, low memory | 40.1 |  | 99.4 | 26.2 |  |
| Write dataset, S3, Nested | disco-parquet | 69.1 |  | 130.5 | 51.9 | yes |
| Write dataset, S3, Nested | PyArrow | 169.7 |  | 469.1 | 396.4 |  |
| Write dataset, S3, Nested | arro3 | 470.9 |  | 351.7 | 50.9 | yes |
| Write dataset, S3, Nested | DuckDB | 149.2 |  | 295.4 | 217.1 |  |
| Write dataset, S3, Nested | disco-parquet, low memory | 141.8 |  | 135.2 | 31.9 |  |
| Write dataset, S3 +20 ms, Nested | disco-parquet | 115.7 |  | 135.3 | 54.9 | yes |
| Write dataset, S3 +20 ms, Nested | PyArrow | 416.7 |  | 443.6 | 364.0 |  |
| Write dataset, S3 +20 ms, Nested | arro3 | 1,021.1 |  | 369.2 | 47.6 | yes |
| Write dataset, S3 +20 ms, Nested | DuckDB | 249.6 |  | 307.6 | 227.5 |  |
| Write dataset, S3 +20 ms, Nested | disco-parquet, low memory | 319.6 |  | 142.8 | 34.4 |  |
| Read file, Local file, 16k-row groups | disco-parquet | 39.5 |  | 130.3 | 180.5 | yes |
| Read file, Local file, 16k-row groups | PyArrow | 57.8 |  | 210.9 | 515.0 |  |
| Read file, Local file, 16k-row groups | arro3 | 133.8 |  | 133.8 | 171.2 | yes |
| Read file, Local file, 16k-row groups | DuckDB | 58.0 |  | 210.7 | 237.5 |  |
| Read file, Local file, 16k-row groups | disco-parquet, low memory | 124.2 |  | 124.0 | 175.1 |  |
| Read file, S3 +20 ms, 16k-row groups | disco-parquet | 159.7 |  | 157.6 | 240.4 | yes |
| Read file, S3 +20 ms, 16k-row groups | PyArrow | 245.8 |  | 233.1 | 525.8 |  |
| Read file, S3 +20 ms, 16k-row groups | arro3 | 2,902.0 |  | 200.8 | 222.8 | yes |
| Read file, S3 +20 ms, 16k-row groups | DuckDB | 344.8 |  | 276.0 | 294.6 |  |
| Read file, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 307.3 |  | 169.0 | 206.7 |  |
| Stream file, Local file, 16k-row groups | disco-parquet | 59.4 | 2.2 | 121.4 | 32.5 | yes |
| Stream file, Local file, 16k-row groups | PyArrow | 75.0 | 7.7 | 168.1 | 211.6 |  |
| Stream file, Local file, 16k-row groups | arro3 | 120.7 | 4.3 | 120.6 | 22.5 | yes |
| Stream file, Local file, 16k-row groups | DuckDB | 58.0 | 10.6 | 200.7 | 74.9 | yes |
| Stream file, Local file, 16k-row groups | disco-parquet, low memory | 110.3 | 4.0 | 110.2 | 20.8 |  |
| Stream file, S3 +20 ms, 16k-row groups | disco-parquet | 163.9 | 77.9 | 156.4 | 68.2 | yes |
| Stream file, S3 +20 ms, 16k-row groups | PyArrow | 250.0 | 126.6 | 181.9 | 214.5 |  |
| Stream file, S3 +20 ms, 16k-row groups | DuckDB | 368.0 | 159.8 | 271.4 | 126.8 |  |
| Stream file, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 460.8 | 67.6 | 180.3 | 41.0 |  |
| Metadata, Local file, 16k-row groups | disco-parquet | 0.4 |  | 0.4 | 4.0 | yes |
| Metadata, Local file, 16k-row groups | PyArrow | 0.7 |  | 0.7 | 3.4 | yes |
| Metadata, Local file, 16k-row groups | arro3 | 0.4 |  | 0.4 | 5.7 | yes |
| Metadata, Local file, 16k-row groups | DuckDB | 5.4 |  | 5.4 | 3.9 |  |
| Metadata, Local file, 16k-row groups | disco-parquet, low memory | 0.4 |  | 0.4 | 4.0 |  |
| Metadata, S3 +20 ms, 16k-row groups | disco-parquet | 42.7 |  | 1.2 | 8.9 | yes |
| Metadata, S3 +20 ms, 16k-row groups | PyArrow | 84.7 |  | 2.0 | 12.2 |  |
| Metadata, S3 +20 ms, 16k-row groups | arro3 | 89.9 |  | 7.8 | 9.8 |  |
| Metadata, S3 +20 ms, 16k-row groups | DuckDB | 123.4 |  | 21.7 | 51.7 |  |
| Metadata, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 42.2 |  | 1.0 | 8.8 |  |
| 2 columns, Local file, 16k-row groups | disco-parquet | 9.4 |  | 24.3 | 63.6 | yes |
| 2 columns, Local file, 16k-row groups | PyArrow | 14.4 |  | 44.5 | 170.6 |  |
| 2 columns, Local file, 16k-row groups | arro3 | 134.7 |  | 134.7 | 167.1 |  |
| 2 columns, Local file, 16k-row groups | DuckDB | 17.5 |  | 51.1 | 76.1 |  |
| 2 columns, Local file, 16k-row groups | disco-parquet, low memory | 19.5 |  | 19.4 | 68.4 |  |
| 2 columns, S3 +20 ms, 16k-row groups | disco-parquet | 120.6 |  | 44.2 | 105.3 | yes |
| 2 columns, S3 +20 ms, 16k-row groups | PyArrow | 849.7 |  | 124.9 | 153.2 |  |
| 2 columns, S3 +20 ms, 16k-row groups | arro3 | 2,936.7 |  | 205.8 | 244.2 |  |
| 2 columns, S3 +20 ms, 16k-row groups | DuckDB | 360.2 |  | 101.4 | 136.0 |  |
| 2 columns, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 153.4 |  | 48.4 | 90.4 |  |
| Row group, Local file, 16k-row groups | disco-parquet | 0.6 |  | 0.6 | 6.8 | yes |
| Row group, Local file, 16k-row groups | PyArrow | 1.3 |  | 1.5 | 17.6 |  |
| Row group, Local file, 16k-row groups | DuckDB | 15.6 |  | 17.8 | 12.2 |  |
| Row group, Local file, 16k-row groups | disco-parquet, low memory | 0.6 |  | 0.6 | 6.8 |  |
| Row group, S3 +20 ms, 16k-row groups | disco-parquet | 63.9 |  | 1.8 | 12.0 | yes |
| Row group, S3 +20 ms, 16k-row groups | PyArrow | 105.6 |  | 3.2 | 26.5 |  |
| Row group, S3 +20 ms, 16k-row groups | DuckDB | 197.3 |  | 37.0 | 57.1 |  |
| Row group, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 64.6 |  | 2.0 | 12.3 |  |
| Read dataset, Local file, 16k-row groups | disco-parquet | 35.3 |  | 131.3 | 173.0 | yes |
| Read dataset, Local file, 16k-row groups | PyArrow | 55.3 |  | 206.3 | 358.7 |  |
| Read dataset, Local file, 16k-row groups | arro3 | 141.5 |  | 141.9 | 168.5 | yes |
| Read dataset, Local file, 16k-row groups | DuckDB | 56.3 |  | 211.7 | 243.6 |  |
| Read dataset, Local file, 16k-row groups | disco-parquet, low memory | 36.4 |  | 132.1 | 172.8 |  |
| Read dataset, S3 +20 ms, 16k-row groups | disco-parquet | 288.5 |  | 172.5 | 194.9 | yes |
| Read dataset, S3 +20 ms, 16k-row groups | PyArrow | 322.0 |  | 240.4 | 395.1 |  |
| Read dataset, S3 +20 ms, 16k-row groups | arro3 | 550.0 |  | 239.9 | 211.2 |  |
| Read dataset, S3 +20 ms, 16k-row groups | DuckDB | 388.3 |  | 281.4 | 302.1 |  |
| Read dataset, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 268.3 |  | 170.9 | 197.1 |  |
| Small files, Local file, 16k-row groups | disco-parquet | 9.3 |  | 20.2 | 22.4 | yes |
| Small files, Local file, 16k-row groups | PyArrow | 19.2 |  | 58.4 | 30.0 |  |
| Small files, Local file, 16k-row groups | arro3 | 23.6 |  | 24.1 | 27.4 |  |
| Small files, Local file, 16k-row groups | DuckDB | 10.9 |  | 30.2 | 28.1 |  |
| Small files, Local file, 16k-row groups | disco-parquet, low memory | 9.3 |  | 20.5 | 21.3 |  |
| Small files, S3 +20 ms, 16k-row groups | disco-parquet | 54.1 |  | 25.2 | 34.5 | yes |
| Small files, S3 +20 ms, 16k-row groups | PyArrow | 1,272.0 |  | 138.1 | 38.1 |  |
| Small files, S3 +20 ms, 16k-row groups | arro3 | 175.1 |  | 62.9 | 29.5 | yes |
| Small files, S3 +20 ms, 16k-row groups | DuckDB | 444.3 |  | 100.0 | 77.1 |  |
| Small files, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 115.8 |  | 26.9 | 25.1 |  |
| Stream dataset, Local file, 16k-row groups | disco-parquet | 55.0 | 2.2 | 121.0 | 41.5 | yes |
| Stream dataset, Local file, 16k-row groups | PyArrow | 54.6 | 25.5 | 205.6 | 314.6 | yes |
| Stream dataset, Local file, 16k-row groups | arro3 | 121.3 | 4.3 | 121.3 | 21.7 | yes |
| Stream dataset, Local file, 16k-row groups | DuckDB | 55.8 | 8.8 | 201.9 | 77.5 |  |
| Stream dataset, Local file, 16k-row groups | disco-parquet, low memory | 110.6 | 3.7 | 110.4 | 20.3 |  |
| Stream dataset, S3 +20 ms, 16k-row groups | disco-parquet | 342.6 | 73.0 | 186.9 | 95.2 | yes |
| Stream dataset, S3 +20 ms, 16k-row groups | PyArrow | 273.1 | 161.5 | 231.5 | 260.8 | yes |
| Stream dataset, S3 +20 ms, 16k-row groups | DuckDB | 388.0 | 193.1 | 272.1 | 126.3 |  |
| Stream dataset, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 670.2 | 67.0 | 193.3 | 36.0 |  |
| Write file, Local file, 16k-row groups | disco-parquet | 94.5 |  | 272.5 | 13.9 | yes |
| Write file, Local file, 16k-row groups | PyArrow | 589.2 |  | 589.2 | 23.5 |  |
| Write file, Local file, 16k-row groups | arro3 | 514.6 |  | 514.3 | 11.0 | yes |
| Write file, Local file, 16k-row groups | DuckDB | 128.7 |  | 434.2 | 111.9 |  |
| Write file, Local file, 16k-row groups | disco-parquet, low memory | 93.5 |  | 273.8 | 14.1 |  |
| Write file, S3 +20 ms, 16k-row groups | disco-parquet | 218.8 |  | 311.2 | 50.2 | yes |
| Write file, S3 +20 ms, 16k-row groups | PyArrow | 720.4 |  | 600.1 | 86.6 |  |
| Write file, S3 +20 ms, 16k-row groups | arro3 | 756.3 |  | 622.2 | 110.9 |  |
| Write file, S3 +20 ms, 16k-row groups | DuckDB | 310.0 |  | 522.8 | 252.2 |  |
| Write file, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 387.9 |  | 319.0 | 27.8 |  |
| Write dataset, Local file, 16k-row groups | disco-parquet | 80.6 |  | 273.8 | 15.0 | yes |
| Write dataset, Local file, 16k-row groups | PyArrow | 166.1 |  | 617.2 | 211.2 |  |
| Write dataset, Local file, 16k-row groups | arro3 | 549.5 |  | 549.4 | 10.0 | yes |
| Write dataset, Local file, 16k-row groups | DuckDB | 110.2 |  | 421.6 | 38.4 |  |
| Write dataset, Local file, 16k-row groups | disco-parquet, low memory | 92.7 |  | 278.4 | 14.0 |  |
| Write dataset, S3 +20 ms, 16k-row groups | disco-parquet | 162.5 |  | 313.0 | 47.4 | yes |
| Write dataset, S3 +20 ms, 16k-row groups | PyArrow | 532.9 |  | 679.0 | 421.3 |  |
| Write dataset, S3 +20 ms, 16k-row groups | arro3 | 1,231.9 |  | 594.2 | 43.2 | yes |
| Write dataset, S3 +20 ms, 16k-row groups | DuckDB | 318.6 |  | 499.3 | 172.7 |  |
| Write dataset, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 399.1 |  | 321.8 | 26.9 |  |
| Read file, Local file, 1M-row groups | disco-parquet | 31.1 |  | 114.9 | 211.7 | yes |
| Read file, Local file, 1M-row groups | PyArrow | 49.9 |  | 149.8 | 408.1 |  |
| Read file, Local file, 1M-row groups | arro3 | 119.5 |  | 119.5 | 179.2 | yes |
| Read file, Local file, 1M-row groups | DuckDB | 98.4 |  | 192.4 | 324.6 |  |
| Read file, Local file, 1M-row groups | disco-parquet, low memory | 104.2 |  | 104.2 | 168.5 |  |
| Read file, S3 +20 ms, 1M-row groups | disco-parquet | 124.0 |  | 147.0 | 297.6 | yes |
| Read file, S3 +20 ms, 1M-row groups | PyArrow | 228.1 |  | 166.5 | 439.6 |  |
| Read file, S3 +20 ms, 1M-row groups | arro3 | 282.0 |  | 163.6 | 412.7 |  |
| Read file, S3 +20 ms, 1M-row groups | DuckDB | 301.6 |  | 240.5 | 334.5 |  |
| Read file, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 120.5 |  | 144.9 | 325.7 |  |
| Stream file, Local file, 1M-row groups | disco-parquet | 51.1 | 2.4 | 102.3 | 42.7 | yes |
| Stream file, Local file, 1M-row groups | PyArrow | 64.5 | 12.9 | 141.4 | 232.8 |  |
| Stream file, Local file, 1M-row groups | arro3 | 103.8 | 5.7 | 103.8 | 30.1 | yes |
| Stream file, Local file, 1M-row groups | DuckDB | 171.7 | 19.2 | 194.6 | 198.9 |  |
| Stream file, Local file, 1M-row groups | disco-parquet, low memory | 94.6 | 5.9 | 94.6 | 29.1 |  |
| Stream file, S3 +20 ms, 1M-row groups | disco-parquet | 139.3 | 92.4 | 124.9 | 130.9 | yes |
| Stream file, S3 +20 ms, 1M-row groups | PyArrow | 211.0 | 133.0 | 156.7 | 253.9 |  |
| Stream file, S3 +20 ms, 1M-row groups | DuckDB | 370.4 | 216.1 | 240.7 | 205.5 |  |
| Stream file, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 141.6 | 94.9 | 125.1 | 144.8 |  |
| Metadata, Local file, 1M-row groups | disco-parquet | 0.1 |  | 0.1 | 3.4 | yes |
| Metadata, Local file, 1M-row groups | PyArrow | 0.2 |  | 0.2 | 2.6 | yes |
| Metadata, Local file, 1M-row groups | arro3 | 0.1 |  | 0.1 | 5.2 |  |
| Metadata, Local file, 1M-row groups | DuckDB | 1.7 |  | 1.8 | 3.6 |  |
| Metadata, Local file, 1M-row groups | disco-parquet, low memory | 0.1 |  | 0.1 | 3.4 |  |
| Metadata, S3 +20 ms, 1M-row groups | disco-parquet | 21.2 |  | 0.6 | 8.4 | yes |
| Metadata, S3 +20 ms, 1M-row groups | PyArrow | 63.3 |  | 1.0 | 11.6 |  |
| Metadata, S3 +20 ms, 1M-row groups | arro3 | 86.1 |  | 4.0 | 9.3 |  |
| Metadata, S3 +20 ms, 1M-row groups | DuckDB | 120.1 |  | 18.5 | 51.0 |  |
| Metadata, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 21.2 |  | 0.5 | 8.4 |  |
| 2 columns, Local file, 1M-row groups | disco-parquet | 8.9 |  | 17.5 | 54.4 | yes |
| 2 columns, Local file, 1M-row groups | PyArrow | 12.9 |  | 24.8 | 188.1 |  |
| 2 columns, Local file, 1M-row groups | arro3 | 118.5 |  | 118.5 | 187.9 |  |
| 2 columns, Local file, 1M-row groups | DuckDB | 21.6 |  | 39.3 | 107.7 |  |
| 2 columns, Local file, 1M-row groups | disco-parquet, low memory | 17.0 |  | 17.0 | 55.9 |  |
| 2 columns, S3 +20 ms, 1M-row groups | disco-parquet | 59.8 |  | 24.0 | 110.7 | yes |
| 2 columns, S3 +20 ms, 1M-row groups | PyArrow | 162.8 |  | 30.6 | 193.7 |  |
| 2 columns, S3 +20 ms, 1M-row groups | arro3 | 292.9 |  | 175.4 | 407.4 |  |
| 2 columns, S3 +20 ms, 1M-row groups | DuckDB | 193.5 |  | 65.0 | 130.7 |  |
| 2 columns, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 59.0 |  | 24.0 | 115.7 |  |
| Row group, Local file, 1M-row groups | disco-parquet | 26.9 |  | 53.9 | 108.3 | yes |
| Row group, Local file, 1M-row groups | PyArrow | 33.3 |  | 73.8 | 258.9 |  |
| Row group, Local file, 1M-row groups | DuckDB | 101.4 |  | 101.8 | 254.0 |  |
| Row group, Local file, 1M-row groups | disco-parquet, low memory | 55.1 |  | 55.1 | 88.6 |  |
| Row group, S3 +20 ms, 1M-row groups | disco-parquet | 91.4 |  | 66.1 | 176.0 | yes |
| Row group, S3 +20 ms, 1M-row groups | PyArrow | 154.3 |  | 81.9 | 285.9 |  |
| Row group, S3 +20 ms, 1M-row groups | DuckDB | 340.8 |  | 139.1 | 194.4 |  |
| Row group, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 91.9 |  | 64.2 | 173.5 |  |
| Read dataset, Local file, 1M-row groups | disco-parquet | 33.9 |  | 121.9 | 188.4 | yes |
| Read dataset, Local file, 1M-row groups | PyArrow | 43.2 |  | 156.4 | 316.9 |  |
| Read dataset, Local file, 1M-row groups | arro3 | 140.0 |  | 140.4 | 221.8 |  |
| Read dataset, Local file, 1M-row groups | DuckDB | 60.4 |  | 221.4 | 380.4 |  |
| Read dataset, Local file, 1M-row groups | disco-parquet, low memory | 34.1 |  | 120.8 | 184.1 |  |
| Read dataset, S3 +20 ms, 1M-row groups | disco-parquet | 138.4 |  | 145.0 | 246.3 | yes |
| Read dataset, S3 +20 ms, 1M-row groups | PyArrow | 308.1 |  | 184.6 | 330.0 |  |
| Read dataset, S3 +20 ms, 1M-row groups | arro3 | 261.2 |  | 218.4 | 334.1 |  |
| Read dataset, S3 +20 ms, 1M-row groups | DuckDB | 304.8 |  | 278.6 | 389.4 |  |
| Read dataset, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 141.8 |  | 149.4 | 243.6 |  |
| Small files, Local file, 1M-row groups | disco-parquet | 8.9 |  | 20.5 | 21.3 | yes |
| Small files, Local file, 1M-row groups | PyArrow | 19.1 |  | 60.1 | 30.1 |  |
| Small files, Local file, 1M-row groups | arro3 | 23.9 |  | 24.2 | 29.6 |  |
| Small files, Local file, 1M-row groups | DuckDB | 10.4 |  | 29.8 | 27.7 |  |
| Small files, Local file, 1M-row groups | disco-parquet, low memory | 9.3 |  | 20.4 | 20.6 |  |
| Small files, S3 +20 ms, 1M-row groups | disco-parquet | 54.1 |  | 25.5 | 34.8 | yes |
| Small files, S3 +20 ms, 1M-row groups | PyArrow | 1,279.0 |  | 142.1 | 38.4 |  |
| Small files, S3 +20 ms, 1M-row groups | arro3 | 173.5 |  | 64.5 | 29.1 | yes |
| Small files, S3 +20 ms, 1M-row groups | DuckDB | 442.4 |  | 99.8 | 75.6 |  |
| Small files, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 116.8 |  | 28.0 | 24.9 |  |
| Stream dataset, Local file, 1M-row groups | disco-parquet | 48.8 | 3.7 | 116.9 | 56.5 | yes |
| Stream dataset, Local file, 1M-row groups | PyArrow | 44.1 | 19.6 | 159.4 | 283.0 | yes |
| Stream dataset, Local file, 1M-row groups | arro3 | 117.2 | 6.1 | 117.2 | 28.7 | yes |
| Stream dataset, Local file, 1M-row groups | DuckDB | 124.9 | 17.4 | 210.3 | 276.5 |  |
| Stream dataset, Local file, 1M-row groups | disco-parquet, low memory | 102.5 | 5.5 | 102.5 | 27.8 |  |
| Stream dataset, S3 +20 ms, 1M-row groups | disco-parquet | 189.4 | 98.9 | 141.2 | 171.9 | yes |
| Stream dataset, S3 +20 ms, 1M-row groups | PyArrow | 277.9 | 161.8 | 181.0 | 232.4 |  |
| Stream dataset, S3 +20 ms, 1M-row groups | DuckDB | 372.8 | 252.7 | 273.4 | 286.1 |  |
| Stream dataset, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 444.6 | 70.0 | 145.9 | 77.9 |  |
| Write file, Local file, 1M-row groups | disco-parquet | 76.2 |  | 223.7 | 143.5 | yes |
| Write file, Local file, 1M-row groups | PyArrow | 291.3 |  | 291.3 | 58.5 | yes |
| Write file, Local file, 1M-row groups | arro3 | 278.0 |  | 278.0 | 61.0 | yes |
| Write file, Local file, 1M-row groups | DuckDB | 505.9 |  | 566.2 | 747.4 |  |
| Write file, Local file, 1M-row groups | disco-parquet, low memory | 77.8 |  | 230.1 | 136.9 |  |
| Write file, S3 +20 ms, 1M-row groups | disco-parquet | 195.6 |  | 268.9 | 172.9 | yes |
| Write file, S3 +20 ms, 1M-row groups | PyArrow | 458.2 |  | 339.1 | 124.7 | yes |
| Write file, S3 +20 ms, 1M-row groups | arro3 | 504.2 |  | 352.2 | 144.6 |  |
| Write file, S3 +20 ms, 1M-row groups | DuckDB | 694.2 |  | 687.5 | 575.1 |  |
| Write file, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 365.4 |  | 265.7 | 144.1 |  |
| Write dataset, Local file, 1M-row groups | disco-parquet | 57.5 |  | 204.7 | 52.1 | yes |
| Write dataset, Local file, 1M-row groups | PyArrow | 190.3 |  | 711.6 | 286.2 |  |
| Write dataset, Local file, 1M-row groups | arro3 | 430.4 |  | 430.3 | 32.3 | yes |
| Write dataset, Local file, 1M-row groups | DuckDB | 164.3 |  | 456.8 | 229.1 |  |
| Write dataset, Local file, 1M-row groups | disco-parquet, low memory | 112.3 |  | 203.8 | 32.3 |  |
| Write dataset, S3 +20 ms, 1M-row groups | disco-parquet | 146.4 |  | 249.4 | 80.6 | yes |
| Write dataset, S3 +20 ms, 1M-row groups | PyArrow | 552.5 |  | 772.0 | 410.7 |  |
| Write dataset, S3 +20 ms, 1M-row groups | arro3 | 1,214.8 |  | 511.5 | 59.3 | yes |
| Write dataset, S3 +20 ms, 1M-row groups | DuckDB | 363.1 |  | 604.6 | 337.3 |  |
| Write dataset, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 419.4 |  | 265.9 | 49.3 |  |
| Read file, Local file, 1 CPU | disco-parquet | 127.0 |  | 127.0 | 203.7 | yes |
| Read file, Local file, 1 CPU | PyArrow | 169.3 |  | 169.2 | 346.2 |  |
| Read file, Local file, 1 CPU | arro3 | 136.2 |  | 136.2 | 199.6 | yes |
| Read file, Local file, 1 CPU | DuckDB | 233.0 |  | 233.0 | 425.5 |  |
| Read file, Local file, 1 CPU | disco-parquet, low memory | 125.2 |  | 125.2 | 202.6 |  |
| Read file, S3 +20 ms, 1 CPU | disco-parquet | 201.6 |  | 138.0 | 222.3 | yes |
| Read file, S3 +20 ms, 1 CPU | PyArrow | 325.4 |  | 193.5 | 359.6 |  |
| Read file, S3 +20 ms, 1 CPU | arro3 | 593.9 |  | 163.3 | 189.8 | yes |
| Read file, S3 +20 ms, 1 CPU | DuckDB | 435.9 |  | 300.3 | 412.4 |  |
| Read file, S3 +20 ms, 1 CPU | disco-parquet, low memory | 210.2 |  | 141.5 | 224.6 |  |
| Stream file, Local file, 1 CPU | disco-parquet | 109.6 | 7.7 | 109.6 | 36.0 | yes |
| Stream file, Local file, 1 CPU | PyArrow | 158.1 | 12.0 | 158.1 | 216.8 |  |
| Stream file, Local file, 1 CPU | arro3 | 122.8 | 5.8 | 122.8 | 30.6 | yes |
| Stream file, Local file, 1 CPU | DuckDB | 220.5 | 56.7 | 220.5 | 318.7 |  |
| Stream file, Local file, 1 CPU | disco-parquet, low memory | 111.9 | 5.4 | 111.9 | 28.8 |  |
| Stream file, S3 +20 ms, 1 CPU | disco-parquet | 191.1 | 78.0 | 135.1 | 85.6 | yes |
| Stream file, S3 +20 ms, 1 CPU | PyArrow | 324.6 | 111.3 | 176.8 | 225.7 |  |
| Stream file, S3 +20 ms, 1 CPU | DuckDB | 419.6 | 239.2 | 286.9 | 296.1 |  |
| Stream file, S3 +20 ms, 1 CPU | disco-parquet, low memory | 292.6 | 55.0 | 122.7 | 46.3 |  |
| Metadata, Local file, 1 CPU | disco-parquet | 0.1 |  | 0.1 | 3.5 | yes |
| Metadata, Local file, 1 CPU | PyArrow | 0.3 |  | 0.3 | 2.7 | yes |
| Metadata, Local file, 1 CPU | arro3 | 0.1 |  | 0.1 | 5.2 |  |
| Metadata, Local file, 1 CPU | DuckDB | 2.1 |  | 2.1 | 3.7 |  |
| Metadata, Local file, 1 CPU | disco-parquet, low memory | 0.2 |  | 0.2 | 3.5 |  |
| Metadata, S3 +20 ms, 1 CPU | disco-parquet | 21.1 |  | 0.4 | 8.3 | yes |
| Metadata, S3 +20 ms, 1 CPU | PyArrow | 63.2 |  | 1.3 | 11.6 |  |
| Metadata, S3 +20 ms, 1 CPU | arro3 | 86.2 |  | 3.9 | 9.3 |  |
| Metadata, S3 +20 ms, 1 CPU | DuckDB | 120.3 |  | 16.6 | 51.1 |  |
| Metadata, S3 +20 ms, 1 CPU | disco-parquet, low memory | 21.1 |  | 0.4 | 8.3 |  |
| 2 columns, Local file, 1 CPU | disco-parquet | 21.5 |  | 21.5 | 59.5 | yes |
| 2 columns, Local file, 1 CPU | PyArrow | 25.8 |  | 25.8 | 98.1 |  |
| 2 columns, Local file, 1 CPU | arro3 | 136.9 |  | 136.8 | 198.9 |  |
| 2 columns, Local file, 1 CPU | DuckDB | 56.8 |  | 56.8 | 126.5 |  |
| 2 columns, Local file, 1 CPU | disco-parquet, low memory | 22.1 |  | 22.1 | 60.0 |  |
| 2 columns, S3 +20 ms, 1 CPU | disco-parquet | 93.9 |  | 28.1 | 84.2 | yes |
| 2 columns, S3 +20 ms, 1 CPU | PyArrow | 224.0 |  | 41.9 | 134.0 |  |
| 2 columns, S3 +20 ms, 1 CPU | arro3 | 587.7 |  | 164.9 | 193.8 |  |
| 2 columns, S3 +20 ms, 1 CPU | DuckDB | 222.2 |  | 77.2 | 154.1 |  |
| 2 columns, S3 +20 ms, 1 CPU | disco-parquet, low memory | 91.5 |  | 26.9 | 83.6 |  |
| Row group, Local file, 1 CPU | disco-parquet | 2.6 |  | 2.5 | 11.4 | yes |
| Row group, Local file, 1 CPU | PyArrow | 3.2 |  | 3.2 | 22.8 |  |
| Row group, Local file, 1 CPU | DuckDB | 9.1 |  | 9.1 | 25.2 |  |
| Row group, Local file, 1 CPU | disco-parquet, low memory | 2.7 |  | 2.6 | 11.4 |  |
| Row group, S3 +20 ms, 1 CPU | disco-parquet | 45.8 |  | 3.6 | 17.9 | yes |
| Row group, S3 +20 ms, 1 CPU | PyArrow | 89.2 |  | 5.2 | 31.7 |  |
| Row group, S3 +20 ms, 1 CPU | DuckDB | 196.4 |  | 29.3 | 65.3 |  |
| Row group, S3 +20 ms, 1 CPU | disco-parquet, low memory | 45.6 |  | 3.5 | 17.9 |  |
| Read dataset, Local file, 1 CPU | disco-parquet | 129.4 |  | 129.3 | 190.6 | yes |
| Read dataset, Local file, 1 CPU | PyArrow | 167.9 |  | 167.9 | 264.7 |  |
| Read dataset, Local file, 1 CPU | arro3 | 148.9 |  | 148.8 | 208.1 |  |
| Read dataset, Local file, 1 CPU | DuckDB | 242.2 |  | 242.1 | 419.7 |  |
| Read dataset, Local file, 1 CPU | disco-parquet, low memory | 128.1 |  | 128.1 | 245.7 |  |
| Read dataset, S3 +20 ms, 1 CPU | disco-parquet | 229.3 |  | 140.3 | 208.5 | yes |
| Read dataset, S3 +20 ms, 1 CPU | PyArrow | 387.6 |  | 196.9 | 273.9 |  |
| Read dataset, S3 +20 ms, 1 CPU | arro3 | 351.8 |  | 212.3 | 233.1 |  |
| Read dataset, S3 +20 ms, 1 CPU | DuckDB | 441.1 |  | 293.9 | 410.7 |  |
| Read dataset, S3 +20 ms, 1 CPU | disco-parquet, low memory | 227.3 |  | 138.9 | 216.9 |  |
| Small files, Local file, 1 CPU | disco-parquet | 14.2 |  | 14.2 | 18.4 | yes |
| Small files, Local file, 1 CPU | PyArrow | 34.5 |  | 34.4 | 23.7 |  |
| Small files, Local file, 1 CPU | arro3 | 22.6 |  | 22.6 | 30.1 |  |
| Small files, Local file, 1 CPU | DuckDB | 24.1 |  | 24.1 | 30.2 |  |
| Small files, Local file, 1 CPU | disco-parquet, low memory | 14.8 |  | 14.8 | 19.1 |  |
| Small files, S3 +20 ms, 1 CPU | disco-parquet | 58.5 |  | 18.3 | 28.8 | yes |
| Small files, S3 +20 ms, 1 CPU | PyArrow | 1,324.2 |  | 106.3 | 33.9 |  |
| Small files, S3 +20 ms, 1 CPU | arro3 | 168.5 |  | 41.5 | 28.2 | yes |
| Small files, S3 +20 ms, 1 CPU | DuckDB | 441.1 |  | 85.7 | 74.8 |  |
| Small files, S3 +20 ms, 1 CPU | disco-parquet, low memory | 114.2 |  | 19.7 | 22.3 |  |
| Stream dataset, Local file, 1 CPU | disco-parquet | 120.7 | 13.2 | 120.6 | 58.9 | yes |
| Stream dataset, Local file, 1 CPU | PyArrow | 167.2 | 18.3 | 167.2 | 200.7 |  |
| Stream dataset, Local file, 1 CPU | arro3 | 121.9 | 5.8 | 121.8 | 29.0 | yes |
| Stream dataset, Local file, 1 CPU | DuckDB | 224.6 | 58.9 | 224.6 | 321.6 |  |
| Stream dataset, Local file, 1 CPU | disco-parquet, low memory | 111.5 | 5.2 | 111.5 | 27.5 |  |
| Stream dataset, S3 +20 ms, 1 CPU | disco-parquet | 256.1 | 112.4 | 137.1 | 125.2 | yes |
| Stream dataset, S3 +20 ms, 1 CPU | PyArrow | 342.7 | 168.6 | 185.0 | 192.0 |  |
| Stream dataset, S3 +20 ms, 1 CPU | DuckDB | 448.7 | 240.6 | 291.2 | 302.3 |  |
| Stream dataset, S3 +20 ms, 1 CPU | disco-parquet, low memory | 512.8 | 73.5 | 139.5 | 47.1 |  |
| Write file, Local file, 1 CPU | disco-parquet | 207.2 |  | 207.2 | 15.9 | yes |
| Write file, Local file, 1 CPU | PyArrow | 641.1 |  | 641.1 | 72.8 |  |
| Write file, Local file, 1 CPU | arro3 | 540.9 |  | 540.8 | 27.3 |  |
| Write file, Local file, 1 CPU | DuckDB | 478.8 |  | 467.8 | 227.6 |  |
| Write file, Local file, 1 CPU | disco-parquet, low memory | 207.1 |  | 207.1 | 16.3 |  |
| Write file, S3 +20 ms, 1 CPU | disco-parquet | 341.2 |  | 256.3 | 63.2 | yes |
| Write file, S3 +20 ms, 1 CPU | PyArrow | 866.6 |  | 707.8 | 116.4 |  |
| Write file, S3 +20 ms, 1 CPU | arro3 | 799.2 |  | 632.3 | 123.5 |  |
| Write file, S3 +20 ms, 1 CPU | DuckDB | 704.6 |  | 576.9 | 337.5 |  |
| Write file, S3 +20 ms, 1 CPU | disco-parquet, low memory | 488.5 |  | 247.9 | 32.0 |  |
| Write dataset, Local file, 1 CPU | disco-parquet | 207.2 |  | 207.1 | 23.8 | yes |
| Write dataset, Local file, 1 CPU | PyArrow | 770.2 |  | 769.9 | 267.5 |  |
| Write dataset, Local file, 1 CPU | arro3 | 556.5 |  | 556.3 | 31.5 |  |
| Write dataset, Local file, 1 CPU | DuckDB | 434.9 |  | 434.9 | 131.5 |  |
| Write dataset, Local file, 1 CPU | disco-parquet, low memory | 207.3 |  | 207.3 | 17.2 |  |
| Write dataset, S3 +20 ms, 1 CPU | disco-parquet | 289.6 |  | 249.9 | 52.4 | yes |
| Write dataset, S3 +20 ms, 1 CPU | PyArrow | 1,106.3 |  | 832.6 | 388.5 |  |
| Write dataset, S3 +20 ms, 1 CPU | arro3 | 1,384.6 |  | 680.6 | 60.0 |  |
| Write dataset, S3 +20 ms, 1 CPU | DuckDB | 694.0 |  | 561.3 | 222.8 |  |
| Write dataset, S3 +20 ms, 1 CPU | disco-parquet, low memory | 516.7 |  | 250.2 | 30.3 |  |
| Read file, Local file, 2 CPUs | disco-parquet | 67.8 |  | 126.0 | 230.4 | yes |
| Read file, Local file, 2 CPUs | PyArrow | 85.8 |  | 169.8 | 386.7 |  |
| Read file, Local file, 2 CPUs | arro3 | 135.6 |  | 135.6 | 203.3 | yes |
| Read file, Local file, 2 CPUs | DuckDB | 121.4 |  | 232.4 | 439.9 |  |
| Read file, Local file, 2 CPUs | disco-parquet, low memory | 122.6 |  | 122.6 | 203.9 |  |
| Read file, S3 +20 ms, 2 CPUs | disco-parquet | 171.1 |  | 153.2 | 228.9 | yes |
| Read file, S3 +20 ms, 2 CPUs | PyArrow | 238.1 |  | 192.2 | 413.8 |  |
| Read file, S3 +20 ms, 2 CPUs | arro3 | 587.7 |  | 168.8 | 228.5 | yes |
| Read file, S3 +20 ms, 2 CPUs | DuckDB | 308.9 |  | 292.9 | 407.8 |  |
| Read file, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 162.8 |  | 146.6 | 238.0 |  |
| Stream file, Local file, 2 CPUs | disco-parquet | 70.6 | 3.2 | 116.9 | 37.7 | yes |
| Stream file, Local file, 2 CPUs | PyArrow | 123.7 | 9.7 | 163.3 | 230.9 |  |
| Stream file, Local file, 2 CPUs | arro3 | 122.3 | 5.7 | 122.3 | 29.7 | yes |
| Stream file, Local file, 2 CPUs | DuckDB | 138.4 | 30.6 | 223.5 | 307.4 |  |
| Stream file, Local file, 2 CPUs | disco-parquet, low memory | 111.1 | 5.6 | 111.1 | 28.8 |  |
| Stream file, S3 +20 ms, 2 CPUs | disco-parquet | 142.1 | 76.8 | 139.4 | 89.8 | yes |
| Stream file, S3 +20 ms, 2 CPUs | PyArrow | 283.8 | 105.9 | 181.9 | 249.8 |  |
| Stream file, S3 +20 ms, 2 CPUs | DuckDB | 334.4 | 221.0 | 287.3 | 293.2 |  |
| Stream file, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 257.3 | 50.5 | 141.6 | 58.8 |  |
| Metadata, Local file, 2 CPUs | disco-parquet | 0.1 |  | 0.1 | 3.5 | yes |
| Metadata, Local file, 2 CPUs | PyArrow | 0.3 |  | 0.3 | 2.7 | yes |
| Metadata, Local file, 2 CPUs | arro3 | 0.2 |  | 0.2 | 5.3 |  |
| Metadata, Local file, 2 CPUs | DuckDB | 2.1 |  | 2.1 | 3.7 |  |
| Metadata, Local file, 2 CPUs | disco-parquet, low memory | 0.1 |  | 0.1 | 3.5 |  |
| Metadata, S3 +20 ms, 2 CPUs | disco-parquet | 21.1 |  | 0.5 | 8.4 | yes |
| Metadata, S3 +20 ms, 2 CPUs | PyArrow | 63.3 |  | 1.1 | 11.6 |  |
| Metadata, S3 +20 ms, 2 CPUs | arro3 | 86.0 |  | 4.3 | 9.3 |  |
| Metadata, S3 +20 ms, 2 CPUs | DuckDB | 120.5 |  | 17.8 | 51.1 |  |
| Metadata, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 21.3 |  | 0.5 | 8.4 |  |
| 2 columns, Local file, 2 CPUs | disco-parquet | 12.6 |  | 23.3 | 60.9 | yes |
| 2 columns, Local file, 2 CPUs | PyArrow | 16.0 |  | 27.4 | 130.2 |  |
| 2 columns, Local file, 2 CPUs | arro3 | 137.9 |  | 137.9 | 198.4 |  |
| 2 columns, Local file, 2 CPUs | DuckDB | 24.1 |  | 43.8 | 122.6 |  |
| 2 columns, Local file, 2 CPUs | disco-parquet, low memory | 21.5 |  | 21.5 | 59.1 |  |
| 2 columns, S3 +20 ms, 2 CPUs | disco-parquet | 83.0 |  | 28.5 | 86.8 | yes |
| 2 columns, S3 +20 ms, 2 CPUs | PyArrow | 224.0 |  | 43.9 | 132.1 |  |
| 2 columns, S3 +20 ms, 2 CPUs | arro3 | 595.0 |  | 178.3 | 227.9 |  |
| 2 columns, S3 +20 ms, 2 CPUs | DuckDB | 211.8 |  | 80.7 | 152.7 |  |
| 2 columns, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 84.1 |  | 31.7 | 82.9 |  |
| Row group, Local file, 2 CPUs | disco-parquet | 1.6 |  | 2.7 | 12.9 | yes |
| Row group, Local file, 2 CPUs | PyArrow | 3.3 |  | 4.3 | 38.8 |  |
| Row group, Local file, 2 CPUs | DuckDB | 9.8 |  | 10.2 | 27.1 |  |
| Row group, Local file, 2 CPUs | disco-parquet, low memory | 2.5 |  | 2.5 | 11.3 |  |
| Row group, S3 +20 ms, 2 CPUs | disco-parquet | 45.2 |  | 4.2 | 19.4 | yes |
| Row group, S3 +20 ms, 2 CPUs | PyArrow | 88.3 |  | 5.8 | 47.7 |  |
| Row group, S3 +20 ms, 2 CPUs | DuckDB | 195.2 |  | 30.3 | 64.6 |  |
| Row group, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 44.4 |  | 3.8 | 20.4 |  |
| Read dataset, Local file, 2 CPUs | disco-parquet | 66.7 |  | 129.4 | 192.3 | yes |
| Read dataset, Local file, 2 CPUs | PyArrow | 86.2 |  | 171.2 | 291.1 |  |
| Read dataset, Local file, 2 CPUs | arro3 | 150.8 |  | 151.2 | 229.9 |  |
| Read dataset, Local file, 2 CPUs | DuckDB | 120.8 |  | 232.9 | 398.5 |  |
| Read dataset, Local file, 2 CPUs | disco-parquet, low memory | 66.9 |  | 131.8 | 193.2 |  |
| Read dataset, S3 +20 ms, 2 CPUs | disco-parquet | 169.5 |  | 148.3 | 236.7 | yes |
| Read dataset, S3 +20 ms, 2 CPUs | PyArrow | 325.1 |  | 194.7 | 306.1 |  |
| Read dataset, S3 +20 ms, 2 CPUs | arro3 | 281.0 |  | 217.2 | 261.3 |  |
| Read dataset, S3 +20 ms, 2 CPUs | DuckDB | 342.1 |  | 295.9 | 413.1 |  |
| Read dataset, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 177.7 |  | 154.9 | 242.7 |  |
| Small files, Local file, 2 CPUs | disco-parquet | 15.0 |  | 20.5 | 19.4 | yes |
| Small files, Local file, 2 CPUs | PyArrow | 28.7 |  | 52.3 | 25.8 |  |
| Small files, Local file, 2 CPUs | arro3 | 23.6 |  | 23.8 | 26.2 |  |
| Small files, Local file, 2 CPUs | DuckDB | 15.0 |  | 26.6 | 29.2 | yes |
| Small files, Local file, 2 CPUs | disco-parquet, low memory | 14.2 |  | 20.6 | 20.4 |  |
| Small files, S3 +20 ms, 2 CPUs | disco-parquet | 56.9 |  | 24.1 | 32.0 | yes |
| Small files, S3 +20 ms, 2 CPUs | PyArrow | 1,295.5 |  | 121.1 | 34.5 |  |
| Small files, S3 +20 ms, 2 CPUs | arro3 | 168.2 |  | 56.9 | 27.7 | yes |
| Small files, S3 +20 ms, 2 CPUs | DuckDB | 441.4 |  | 94.4 | 75.7 |  |
| Small files, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 114.2 |  | 26.9 | 23.6 |  |
| Stream dataset, Local file, 2 CPUs | disco-parquet | 81.4 | 6.4 | 119.9 | 49.7 | yes |
| Stream dataset, Local file, 2 CPUs | PyArrow | 85.4 | 42.4 | 169.7 | 221.0 |  |
| Stream dataset, Local file, 2 CPUs | arro3 | 119.0 | 5.7 | 119.0 | 29.0 | yes |
| Stream dataset, Local file, 2 CPUs | DuckDB | 130.2 | 30.3 | 222.5 | 309.7 |  |
| Stream dataset, Local file, 2 CPUs | disco-parquet, low memory | 108.5 | 5.2 | 108.5 | 27.3 |  |
| Stream dataset, S3 +20 ms, 2 CPUs | disco-parquet | 208.0 | 112.3 | 151.5 | 146.9 | yes |
| Stream dataset, S3 +20 ms, 2 CPUs | PyArrow | 295.2 | 191.0 | 191.0 | 204.0 |  |
| Stream dataset, S3 +20 ms, 2 CPUs | DuckDB | 358.4 | 226.4 | 286.5 | 303.0 |  |
| Stream dataset, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 460.1 | 71.0 | 148.8 | 57.6 |  |
| Write file, Local file, 2 CPUs | disco-parquet | 105.9 |  | 206.3 | 21.2 | yes |
| Write file, Local file, 2 CPUs | PyArrow | 653.0 |  | 652.9 | 72.7 |  |
| Write file, Local file, 2 CPUs | arro3 | 548.4 |  | 548.3 | 27.2 |  |
| Write file, Local file, 2 CPUs | DuckDB | 253.7 |  | 454.1 | 283.8 |  |
| Write file, Local file, 2 CPUs | disco-parquet, low memory | 106.1 |  | 206.2 | 21.6 |  |
| Write file, S3 +20 ms, 2 CPUs | disco-parquet | 237.0 |  | 253.2 | 63.6 | yes |
| Write file, S3 +20 ms, 2 CPUs | PyArrow | 835.6 |  | 713.0 | 116.3 |  |
| Write file, S3 +20 ms, 2 CPUs | arro3 | 790.0 |  | 644.9 | 123.3 |  |
| Write file, S3 +20 ms, 2 CPUs | DuckDB | 455.3 |  | 578.1 | 361.5 |  |
| Write file, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 393.3 |  | 250.9 | 36.9 |  |
| Write dataset, Local file, 2 CPUs | disco-parquet | 106.2 |  | 208.8 | 32.2 | yes |
| Write dataset, Local file, 2 CPUs | PyArrow | 384.4 |  | 757.9 | 273.7 |  |
| Write dataset, Local file, 2 CPUs | arro3 | 551.0 |  | 551.0 | 30.8 | yes |
| Write dataset, Local file, 2 CPUs | DuckDB | 228.3 |  | 433.7 | 127.7 |  |
| Write dataset, Local file, 2 CPUs | disco-parquet, low memory | 113.6 |  | 208.2 | 23.1 |  |
| Write dataset, S3 +20 ms, 2 CPUs | disco-parquet | 196.1 |  | 257.3 | 63.1 | yes |
| Write dataset, S3 +20 ms, 2 CPUs | PyArrow | 718.6 |  | 810.5 | 392.9 |  |
| Write dataset, S3 +20 ms, 2 CPUs | arro3 | 1,357.0 |  | 651.2 | 61.8 | yes |
| Write dataset, S3 +20 ms, 2 CPUs | DuckDB | 419.9 |  | 554.4 | 245.6 |  |
| Write dataset, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 445.3 |  | 258.0 | 35.9 |  |
| Read file, S3 +100 ms | disco-parquet | 371.9 |  | 155.6 | 259.8 | yes |
| Read file, S3 +100 ms | PyArrow | 768.1 |  | 196.3 | 413.6 |  |
| Read file, S3 +100 ms | arro3 | 2,120.6 |  | 196.1 | 314.2 |  |
| Read file, S3 +100 ms | DuckDB | 895.6 |  | 295.9 | 409.7 |  |
| Read file, S3 +100 ms | disco-parquet, low memory | 378.5 |  | 156.0 | 275.1 |  |
| Stream file, S3 +100 ms | disco-parquet | 366.0 | 229.5 | 158.0 | 96.0 | yes |
| Stream file, S3 +100 ms | PyArrow | 717.1 | 421.5 | 196.6 | 275.8 |  |
| Stream file, S3 +100 ms | DuckDB | 934.0 | 742.0 | 290.5 | 295.6 |  |
| Stream file, S3 +100 ms | disco-parquet, low memory | 972.5 | 209.9 | 164.5 | 73.8 |  |
| Metadata, S3 +100 ms | disco-parquet | 102.1 |  | 0.8 | 8.4 | yes |
| Metadata, S3 +100 ms | PyArrow | 305.0 |  | 1.6 | 11.6 |  |
| Metadata, S3 +100 ms | arro3 | 407.0 |  | 4.5 | 9.4 |  |
| Metadata, S3 +100 ms | DuckDB | 525.7 |  | 22.3 | 51.5 |  |
| Metadata, S3 +100 ms | disco-parquet, low memory | 101.8 |  | 0.8 | 8.4 |  |
| 2 columns, S3 +100 ms | disco-parquet | 323.1 |  | 36.1 | 93.9 | yes |
| 2 columns, S3 +100 ms | PyArrow | 1,028.0 |  | 60.4 | 125.8 |  |
| 2 columns, S3 +100 ms | arro3 | 2,121.8 |  | 199.3 | 299.6 |  |
| 2 columns, S3 +100 ms | DuckDB | 846.0 |  | 86.3 | 152.9 |  |
| 2 columns, S3 +100 ms | disco-parquet, low memory | 321.6 |  | 34.8 | 89.5 |  |
| Row group, S3 +100 ms | disco-parquet | 205.9 |  | 5.0 | 21.3 | yes |
| Row group, S3 +100 ms | PyArrow | 409.9 |  | 8.2 | 59.7 |  |
| Row group, S3 +100 ms | DuckDB | 840.3 |  | 34.6 | 63.8 |  |
| Row group, S3 +100 ms | disco-parquet, low memory | 206.5 |  | 5.1 | 20.7 |  |
| Read dataset, S3 +100 ms | disco-parquet | 380.8 |  | 164.0 | 243.1 | yes |
| Read dataset, S3 +100 ms | PyArrow | 1,275.1 |  | 230.8 | 321.8 |  |
| Read dataset, S3 +100 ms | arro3 | 825.7 |  | 230.9 | 312.2 |  |
| Read dataset, S3 +100 ms | DuckDB | 1,109.9 |  | 302.4 | 401.7 |  |
| Read dataset, S3 +100 ms | disco-parquet, low memory | 385.5 |  | 163.8 | 249.4 |  |
| Small files, S3 +100 ms | disco-parquet | 214.6 |  | 25.6 | 35.2 | yes |
| Small files, S3 +100 ms | PyArrow | 5,953.5 |  | 190.1 | 37.9 |  |
| Small files, S3 +100 ms | arro3 | 651.6 |  | 69.2 | 28.5 | yes |
| Small files, S3 +100 ms | DuckDB | 1,970.4 |  | 118.4 | 74.9 |  |
| Small files, S3 +100 ms | disco-parquet, low memory | 516.4 |  | 31.9 | 25.4 |  |
| Stream dataset, S3 +100 ms | disco-parquet | 597.2 | 342.0 | 165.0 | 152.5 | yes |
| Stream dataset, S3 +100 ms | PyArrow | 1,102.9 | 840.7 | 225.4 | 246.8 |  |
| Stream dataset, S3 +100 ms | DuckDB | 1,139.2 | 1,056.0 | 294.9 | 291.6 |  |
| Stream dataset, S3 +100 ms | disco-parquet, low memory | 1,821.1 | 310.3 | 180.0 | 72.6 |  |
| Write file, S3 +100 ms | disco-parquet | 428.4 |  | 260.5 | 75.7 | yes |
| Write file, S3 +100 ms | PyArrow | 1,239.5 |  | 719.0 | 153.4 |  |
| Write file, S3 +100 ms | arro3 | 1,251.9 |  | 639.1 | 123.2 |  |
| Write file, S3 +100 ms | DuckDB | 782.7 |  | 597.7 | 341.5 |  |
| Write file, S3 +100 ms | disco-parquet, low memory | 923.1 |  | 263.7 | 44.4 |  |
| Write dataset, S3 +100 ms | disco-parquet | 306.7 |  | 260.2 | 64.6 | yes |
| Write dataset, S3 +100 ms | PyArrow | 1,776.6 |  | 786.9 | 453.5 |  |
| Write dataset, S3 +100 ms | arro3 | 3,420.9 |  | 690.6 | 55.6 | yes |
| Write dataset, S3 +100 ms | DuckDB | 778.1 |  | 556.1 | 245.3 |  |
| Write dataset, S3 +100 ms | disco-parquet, low memory | 1,037.6 |  | 271.1 | 40.0 |  |
| Read file, Python file +5 ms | disco-parquet | 69.6 |  | 152.1 | 292.1 | yes |
| Read file, Python file +5 ms | PyArrow | 72.2 |  | 184.8 | 485.1 |  |
| Read file, Python file +5 ms | disco-parquet, low memory | 210.1 |  | 123.8 | 213.0 |  |
| Read file, Python file +20 ms | disco-parquet | 115.9 |  | 149.4 | 255.8 | yes |
| Read file, Python file +20 ms | PyArrow | 122.2 |  | 183.3 | 494.8 |  |
| Read file, Python file +20 ms | disco-parquet, low memory | 467.7 |  | 126.5 | 211.8 |  |
| Stream file, Python file +5 ms | disco-parquet | 97.6 | 15.6 | 133.2 | 140.2 | yes |
| Stream file, Python file +5 ms | PyArrow | 116.0 | 24.7 | 182.3 | 258.4 |  |
| Stream file, Python file +5 ms | disco-parquet, low memory | 199.9 | 16.2 | 113.6 | 38.7 |  |
| Stream file, Python file +20 ms | disco-parquet | 170.8 | 44.6 | 132.5 | 135.2 | yes |
| Stream file, Python file +20 ms | PyArrow | 178.5 | 55.5 | 187.0 | 264.2 |  |
| Stream file, Python file +20 ms | disco-parquet, low memory | 463.1 | 46.7 | 121.8 | 38.8 |  |
| Metadata, Python file +5 ms | disco-parquet | 5.2 |  | 0.2 | 3.4 | yes |
| Metadata, Python file +5 ms | PyArrow | 5.4 |  | 0.3 | 2.5 | yes |
| Metadata, Python file +5 ms | disco-parquet, low memory | 5.2 |  | 0.2 | 3.4 |  |
| Metadata, Python file +20 ms | disco-parquet | 20.3 |  | 0.2 | 3.4 | yes |
| Metadata, Python file +20 ms | PyArrow | 20.4 |  | 0.3 | 2.5 | yes |
| Metadata, Python file +20 ms | disco-parquet, low memory | 20.3 |  | 0.2 | 3.4 |  |
| 2 columns, Python file +5 ms | disco-parquet | 169.5 |  | 24.4 | 69.8 | yes |
| 2 columns, Python file +5 ms | PyArrow | 179.9 |  | 39.7 | 149.4 |  |
| 2 columns, Python file +5 ms | disco-parquet, low memory | 185.7 |  | 23.5 | 61.0 |  |
| 2 columns, Python file +20 ms | disco-parquet | 654.3 |  | 28.3 | 67.5 | yes |
| 2 columns, Python file +20 ms | PyArrow | 677.0 |  | 46.5 | 141.7 |  |
| 2 columns, Python file +20 ms | disco-parquet, low memory | 666.9 |  | 24.5 | 61.0 |  |
| Row group, Python file +5 ms | disco-parquet | 12.3 |  | 3.4 | 15.4 | yes |
| Row group, Python file +5 ms | PyArrow | 12.8 |  | 4.9 | 55.9 |  |
| Row group, Python file +5 ms | disco-parquet, low memory | 13.1 |  | 3.0 | 12.8 |  |
| Row group, Python file +20 ms | disco-parquet | 42.2 |  | 3.2 | 15.7 | yes |
| Row group, Python file +20 ms | PyArrow | 43.0 |  | 5.1 | 51.9 |  |
| Row group, Python file +20 ms | disco-parquet, low memory | 43.4 |  | 3.3 | 12.7 |  |
| Write file, Python file +5 ms | disco-parquet | 258.1 |  | 213.3 | 32.2 | yes |
| Write file, Python file +5 ms | PyArrow | 10,845.6 |  | 881.1 | 73.6 |  |
| Write file, Python file +5 ms | disco-parquet, low memory | 258.6 |  | 217.9 | 32.5 |  |
| Write file, Python file +20 ms | disco-parquet | 949.3 |  | 218.7 | 33.5 | yes |
| Write file, Python file +20 ms | PyArrow | 40,556.2 |  | 1,053.1 | 72.6 |  |
| Write file, Python file +20 ms | disco-parquet, low memory | 949.6 |  | 225.3 | 32.5 |  |
| Read file, BytesIO, 16k-row groups | disco-parquet | 38.9 |  | 126.0 | 207.6 | yes |
| Read file, BytesIO, 16k-row groups | PyArrow | 59.7 |  | 203.3 | 446.0 |  |
| Read file, BytesIO, 16k-row groups | arro3 | 132.0 |  | 132.0 | 169.0 | yes |
| Read file, BytesIO, 16k-row groups | DuckDB | 83.9 |  | 239.8 | 339.7 |  |
| Read file, BytesIO, 16k-row groups | disco-parquet, low memory | 117.9 |  | 117.8 | 180.0 |  |
| Read file, open(), 16k-row groups | disco-parquet | 40.3 |  | 129.5 | 202.6 | yes |
| Read file, open(), 16k-row groups | PyArrow | 59.8 |  | 206.3 | 444.0 |  |
| Read file, open(), 16k-row groups | arro3 | 144.1 |  | 144.1 | 166.9 | yes |
| Read file, open(), 16k-row groups | DuckDB | 85.0 |  | 237.2 | 342.9 |  |
| Read file, open(), 16k-row groups | disco-parquet, low memory | 130.2 |  | 130.2 | 188.8 |  |
| Read file, Python file, 16k-row groups | disco-parquet | 42.6 |  | 136.8 | 201.5 | yes |
| Read file, Python file, 16k-row groups | PyArrow | 66.7 |  | 220.4 | 535.7 |  |
| Read file, Python file, 16k-row groups | arro3 | 146.0 |  | 146.0 | 171.7 | yes |
| Read file, Python file, 16k-row groups | DuckDB | 113.5 |  | 264.6 | 350.3 |  |
| Read file, Python file, 16k-row groups | disco-parquet, low memory | 133.2 |  | 133.2 | 188.4 |  |
| Read file, Python file +20 ms, 16k-row groups | disco-parquet | 143.8 |  | 157.3 | 256.4 | yes |
| Read file, Python file +20 ms, 16k-row groups | PyArrow | 143.8 |  | 220.7 | 530.8 |  |
| Read file, Python file +20 ms, 16k-row groups | disco-parquet, low memory | 677.0 |  | 134.8 | 188.5 |  |
| Stream file, BytesIO, 16k-row groups | disco-parquet | 63.1 | 1.5 | 122.5 | 22.2 | yes |
| Stream file, BytesIO, 16k-row groups | PyArrow | 78.3 | 7.7 | 172.3 | 195.1 |  |
| Stream file, BytesIO, 16k-row groups | arro3 | 118.8 | 4.2 | 118.8 | 22.4 | yes |
| Stream file, BytesIO, 16k-row groups | DuckDB | 83.2 | 33.9 | 227.9 | 177.5 |  |
| Stream file, BytesIO, 16k-row groups | disco-parquet, low memory | 109.7 | 1.3 | 109.7 | 15.0 |  |
| Stream file, open(), 16k-row groups | disco-parquet | 62.2 | 2.3 | 130.2 | 45.9 | yes |
| Stream file, open(), 16k-row groups | PyArrow | 80.1 | 8.0 | 174.5 | 195.0 |  |
| Stream file, open(), 16k-row groups | arro3 | 130.5 | 4.7 | 130.5 | 22.0 | yes |
| Stream file, open(), 16k-row groups | DuckDB | 84.0 | 35.7 | 227.2 | 179.6 |  |
| Stream file, open(), 16k-row groups | disco-parquet, low memory | 116.7 | 1.9 | 116.7 | 22.3 |  |
| Stream file, Python file, 16k-row groups | disco-parquet | 62.1 | 2.3 | 132.9 | 43.9 | yes |
| Stream file, Python file, 16k-row groups | PyArrow | 94.2 | 14.6 | 186.3 | 227.1 |  |
| Stream file, Python file, 16k-row groups | arro3 | 134.5 | 4.8 | 134.5 | 22.1 | yes |
| Stream file, Python file, 16k-row groups | DuckDB | 122.0 | 72.9 | 267.5 | 254.2 |  |
| Stream file, Python file, 16k-row groups | disco-parquet, low memory | 121.1 | 1.9 | 121.1 | 22.4 |  |
| Stream file, Python file +20 ms, 16k-row groups | disco-parquet | 181.2 | 65.4 | 139.6 | 114.7 | yes |
| Stream file, Python file +20 ms, 16k-row groups | PyArrow | 196.5 | 75.9 | 189.6 | 238.7 |  |
| Stream file, Python file +20 ms, 16k-row groups | disco-parquet, low memory | 662.8 | 62.3 | 120.8 | 22.4 |  |
| 2 columns, BytesIO, 16k-row groups | disco-parquet | 8.2 |  | 19.8 | 74.8 | yes |
| 2 columns, BytesIO, 16k-row groups | PyArrow | 16.8 |  | 46.3 | 155.8 |  |
| 2 columns, BytesIO, 16k-row groups | arro3 | 131.6 |  | 131.6 | 165.5 |  |
| 2 columns, BytesIO, 16k-row groups | DuckDB | 41.4 |  | 74.3 | 177.6 |  |
| 2 columns, BytesIO, 16k-row groups | disco-parquet, low memory | 16.4 |  | 16.4 | 57.8 |  |
| 2 columns, open(), 16k-row groups | disco-parquet | 15.5 |  | 29.9 | 80.9 | yes |
| 2 columns, open(), 16k-row groups | PyArrow | 16.7 |  | 46.1 | 180.9 |  |
| 2 columns, open(), 16k-row groups | arro3 | 144.9 |  | 144.9 | 166.2 |  |
| 2 columns, open(), 16k-row groups | DuckDB | 44.0 |  | 79.4 | 177.9 |  |
| 2 columns, open(), 16k-row groups | disco-parquet, low memory | 28.3 |  | 28.3 | 70.3 |  |
| 2 columns, Python file, 16k-row groups | disco-parquet | 18.9 |  | 35.1 | 81.7 | yes |
| 2 columns, Python file, 16k-row groups | PyArrow | 20.5 |  | 55.0 | 146.4 |  |
| 2 columns, Python file, 16k-row groups | arro3 | 150.0 |  | 150.0 | 162.5 |  |
| 2 columns, Python file, 16k-row groups | DuckDB | 81.0 |  | 114.4 | 235.9 |  |
| 2 columns, Python file, 16k-row groups | disco-parquet, low memory | 31.6 |  | 31.6 | 70.4 |  |
| 2 columns, Python file +20 ms, 16k-row groups | disco-parquet | 120.5 |  | 55.5 | 151.7 | yes |
| 2 columns, Python file +20 ms, 16k-row groups | PyArrow | 5,003.9 |  | 90.3 | 111.8 | yes |
| 2 columns, Python file +20 ms, 16k-row groups | disco-parquet, low memory | 516.4 |  | 34.6 | 70.4 |  |
| Row group, BytesIO, 16k-row groups | disco-parquet | 0.6 |  | 0.6 | 7.0 | yes |
| Row group, BytesIO, 16k-row groups | PyArrow | 1.1 |  | 1.3 | 11.6 |  |
| Row group, BytesIO, 16k-row groups | disco-parquet, low memory | 0.6 |  | 0.6 | 7.0 |  |
| Row group, open(), 16k-row groups | disco-parquet | 0.7 |  | 0.7 | 7.1 | yes |
| Row group, open(), 16k-row groups | PyArrow | 1.2 |  | 1.4 | 11.6 |  |
| Row group, open(), 16k-row groups | disco-parquet, low memory | 0.6 |  | 0.6 | 7.0 |  |
| Row group, Python file, 16k-row groups | disco-parquet | 0.7 |  | 0.7 | 7.1 | yes |
| Row group, Python file, 16k-row groups | PyArrow | 1.2 |  | 1.4 | 13.6 |  |
| Row group, Python file, 16k-row groups | disco-parquet, low memory | 0.7 |  | 0.7 | 7.1 |  |
| Row group, Python file +20 ms, 16k-row groups | disco-parquet | 60.9 |  | 0.7 | 7.1 | yes |
| Row group, Python file +20 ms, 16k-row groups | PyArrow | 61.7 |  | 1.7 | 11.6 |  |
| Row group, Python file +20 ms, 16k-row groups | disco-parquet, low memory | 61.0 |  | 0.8 | 7.0 |  |
| Read file, BytesIO, 100 columns | disco-parquet | 36.1 |  | 134.9 | 308.3 | yes |
| Read file, BytesIO, 100 columns | PyArrow | 54.6 |  | 167.4 | 487.3 |  |
| Read file, BytesIO, 100 columns | arro3 | 148.4 |  | 148.4 | 207.9 | yes |
| Read file, BytesIO, 100 columns | DuckDB | 175.7 |  | 348.8 | 871.0 |  |
| Read file, BytesIO, 100 columns | disco-parquet, low memory | 122.9 |  | 122.7 | 202.3 |  |
| Read file, open(), 100 columns | disco-parquet | 53.1 |  | 164.3 | 396.9 | yes |
| Read file, open(), 100 columns | PyArrow | 55.6 |  | 173.9 | 546.6 |  |
| Read file, open(), 100 columns | arro3 | 163.5 |  | 163.5 | 207.8 | yes |
| Read file, open(), 100 columns | DuckDB | 173.5 |  | 336.9 | 850.1 |  |
| Read file, open(), 100 columns | disco-parquet, low memory | 150.4 |  | 150.3 | 245.8 |  |
| Read file, Python file, 100 columns | disco-parquet | 59.2 |  | 180.8 | 376.1 | yes |
| Read file, Python file, 100 columns | PyArrow | 69.7 |  | 190.1 | 620.3 |  |
| Read file, Python file, 100 columns | arro3 | 171.4 |  | 171.4 | 207.7 | yes |
| Read file, Python file, 100 columns | DuckDB | 248.7 |  | 425.7 | 835.1 |  |
| Read file, Python file, 100 columns | disco-parquet, low memory | 152.0 |  | 152.0 | 245.6 |  |
| Read file, Python file +20 ms, 100 columns | disco-parquet | 177.0 |  | 201.3 | 286.1 | yes |
| Read file, Python file +20 ms, 100 columns | PyArrow | 180.9 |  | 196.9 | 635.9 | yes |
| Read file, Python file +20 ms, 100 columns | disco-parquet, low memory | 345.5 |  | 164.8 | 265.5 |  |
| Stream file, BytesIO, 100 columns | disco-parquet | 46.2 | 13.3 | 139.2 | 145.6 | yes |
| Stream file, BytesIO, 100 columns | PyArrow | 74.5 | 33.3 | 190.7 | 446.2 |  |
| Stream file, BytesIO, 100 columns | arro3 | 143.5 | 59.1 | 143.6 | 155.4 |  |
| Stream file, BytesIO, 100 columns | DuckDB | 172.9 | 155.9 | 350.1 | 904.9 |  |
| Stream file, BytesIO, 100 columns | disco-parquet, low memory | 129.8 | 34.7 | 129.8 | 147.1 |  |
| Stream file, open(), 100 columns | disco-parquet | 59.9 | 15.7 | 146.3 | 224.7 | yes |
| Stream file, open(), 100 columns | PyArrow | 77.6 | 34.3 | 191.2 | 438.2 |  |
| Stream file, open(), 100 columns | arro3 | 155.9 | 62.9 | 155.8 | 155.7 | yes |
| Stream file, open(), 100 columns | DuckDB | 178.2 | 154.9 | 357.1 | 914.6 |  |
| Stream file, open(), 100 columns | disco-parquet, low memory | 151.1 | 36.7 | 151.0 | 186.4 |  |
| Stream file, Python file, 100 columns | disco-parquet | 60.6 | 15.2 | 142.3 | 227.1 | yes |
| Stream file, Python file, 100 columns | PyArrow | 105.5 | 56.5 | 217.0 | 475.9 |  |
| Stream file, Python file, 100 columns | arro3 | 165.4 | 66.8 | 165.4 | 157.0 | yes |
| Stream file, Python file, 100 columns | DuckDB | 239.9 | 218.0 | 416.6 | 832.0 |  |
| Stream file, Python file, 100 columns | disco-parquet, low memory | 151.5 | 38.3 | 151.4 | 179.0 |  |
| Stream file, Python file +20 ms, 100 columns | disco-parquet | 185.4 | 64.6 | 197.8 | 267.7 | yes |
| Stream file, Python file +20 ms, 100 columns | PyArrow | 227.3 | 136.8 | 218.7 | 477.8 |  |
| Stream file, Python file +20 ms, 100 columns | disco-parquet, low memory | 348.7 | 100.3 | 168.0 | 186.2 |  |
| 2 columns, BytesIO, 100 columns | disco-parquet | 1.2 |  | 3.1 | 17.6 | yes |
| 2 columns, BytesIO, 100 columns | PyArrow | 3.5 |  | 5.3 | 68.5 |  |
| 2 columns, BytesIO, 100 columns | arro3 | 149.5 |  | 149.4 | 204.8 |  |
| 2 columns, BytesIO, 100 columns | DuckDB | 45.9 |  | 50.1 | 183.5 |  |
| 2 columns, BytesIO, 100 columns | disco-parquet, low memory | 2.7 |  | 2.7 | 12.0 |  |
| 2 columns, open(), 100 columns | disco-parquet | 1.8 |  | 3.7 | 18.0 | yes |
| 2 columns, open(), 100 columns | PyArrow | 2.7 |  | 5.2 | 72.4 |  |
| 2 columns, open(), 100 columns | arro3 | 163.6 |  | 163.1 | 204.6 |  |
| 2 columns, open(), 100 columns | DuckDB | 50.2 |  | 54.8 | 184.6 |  |
| 2 columns, open(), 100 columns | disco-parquet, low memory | 3.1 |  | 3.1 | 12.7 |  |
| 2 columns, Python file, 100 columns | disco-parquet | 1.9 |  | 3.9 | 18.9 | yes |
| 2 columns, Python file, 100 columns | PyArrow | 3.2 |  | 5.8 | 68.4 |  |
| 2 columns, Python file, 100 columns | arro3 | 171.1 |  | 171.1 | 205.0 |  |
| 2 columns, Python file, 100 columns | DuckDB | 113.9 |  | 117.8 | 342.0 |  |
| 2 columns, Python file, 100 columns | disco-parquet, low memory | 3.1 |  | 3.0 | 12.4 |  |
| 2 columns, Python file +20 ms, 100 columns | disco-parquet | 102.9 |  | 4.6 | 15.9 | yes |
| 2 columns, Python file +20 ms, 100 columns | PyArrow | 103.8 |  | 6.8 | 62.4 |  |
| 2 columns, Python file +20 ms, 100 columns | disco-parquet, low memory | 104.1 |  | 3.7 | 12.5 |  |
| Row group, BytesIO, 100 columns | disco-parquet | 12.2 |  | 39.8 | 86.4 | yes |
| Row group, BytesIO, 100 columns | PyArrow | 17.5 |  | 45.1 | 160.9 |  |
| Row group, BytesIO, 100 columns | disco-parquet, low memory | 30.9 |  | 30.9 | 85.5 |  |
| Row group, open(), 100 columns | disco-parquet | 16.2 |  | 38.1 | 136.3 | yes |
| Row group, open(), 100 columns | PyArrow | 18.3 |  | 45.6 | 162.9 |  |
| Row group, open(), 100 columns | disco-parquet, low memory | 39.9 |  | 39.9 | 125.1 |  |
| Row group, Python file, 100 columns | disco-parquet | 17.3 |  | 38.9 | 135.5 | yes |
| Row group, Python file, 100 columns | PyArrow | 29.1 |  | 54.1 | 187.1 |  |
| Row group, Python file, 100 columns | disco-parquet, low memory | 40.6 |  | 40.5 | 125.0 |  |
| Row group, Python file +20 ms, 100 columns | disco-parquet | 64.6 |  | 51.1 | 126.3 | yes |
| Row group, Python file +20 ms, 100 columns | PyArrow | 91.2 |  | 57.2 | 189.3 |  |
| Row group, Python file +20 ms, 100 columns | disco-parquet, low memory | 106.0 |  | 45.7 | 124.9 |  |
| Read file, Local file, 8M rows | disco-parquet | 139.1 |  | 503.6 | 875.9 | yes |
| Read file, Local file, 8M rows | PyArrow | 176.3 |  | 681.7 | 1,036.2 |  |
| Read file, Local file, 8M rows | arro3 | 552.6 |  | 552.4 | 784.4 | yes |
| Read file, Local file, 8M rows | DuckDB | 230.2 |  | 881.6 | 965.7 |  |
| Read file, Local file, 8M rows | disco-parquet, low memory | 499.5 |  | 499.4 | 965.9 |  |
| Read file, open(), 8M rows | disco-parquet | 149.1 |  | 520.9 | 961.8 | yes |
| Read file, open(), 8M rows | PyArrow | 185.6 |  | 707.6 | 1,266.0 |  |
| Read file, open(), 8M rows | arro3 | 566.0 |  | 565.9 | 800.7 | yes |
| Read file, open(), 8M rows | DuckDB | 342.9 |  | 999.9 | 1,437.1 |  |
| Read file, open(), 8M rows | disco-parquet, low memory | 499.2 |  | 499.1 | 842.4 |  |
| Read file, S3 +20 ms, 8M rows | disco-parquet | 395.4 |  | 616.2 | 898.9 | yes |
| Read file, S3 +20 ms, 8M rows | PyArrow | 462.7 |  | 769.0 | 1,034.0 |  |
| Read file, S3 +20 ms, 8M rows | arro3 | 2,152.8 |  | 721.4 | 866.5 | yes |
| Read file, S3 +20 ms, 8M rows | DuckDB | 589.8 |  | 1,026.0 | 1,029.3 |  |
| Read file, S3 +20 ms, 8M rows | disco-parquet, low memory | 398.4 |  | 627.0 | 895.5 |  |
| Stream file, Local file, 8M rows | disco-parquet | 231.5 | 2.3 | 505.9 | 43.6 | yes |
| Stream file, Local file, 8M rows | PyArrow | 316.7 | 8.3 | 663.8 | 695.1 |  |
| Stream file, Local file, 8M rows | arro3 | 492.6 | 5.8 | 492.2 | 30.4 | yes |
| Stream file, Local file, 8M rows | DuckDB | 413.4 | 19.1 | 852.1 | 343.3 |  |
| Stream file, Local file, 8M rows | disco-parquet, low memory | 441.9 | 5.5 | 441.9 | 30.1 |  |
| Stream file, open(), 8M rows | disco-parquet | 213.8 | 3.9 | 490.7 | 86.2 | yes |
| Stream file, open(), 8M rows | PyArrow | 308.7 | 8.3 | 661.2 | 531.6 |  |
| Stream file, open(), 8M rows | arro3 | 515.5 | 6.2 | 515.3 | 30.6 | yes |
| Stream file, open(), 8M rows | DuckDB | 526.7 | 127.6 | 986.0 | 828.0 |  |
| Stream file, open(), 8M rows | disco-parquet, low memory | 433.0 | 5.6 | 432.8 | 39.6 |  |
| Stream file, S3 +20 ms, 8M rows | disco-parquet | 368.4 | 73.1 | 585.7 | 113.4 | yes |
| Stream file, S3 +20 ms, 8M rows | PyArrow | 715.3 | 103.1 | 712.6 | 523.9 |  |
| Stream file, S3 +20 ms, 8M rows | DuckDB | 678.6 | 190.6 | 1,006.8 | 389.7 |  |
| Stream file, S3 +20 ms, 8M rows | disco-parquet, low memory | 898.2 | 48.4 | 593.6 | 83.1 |  |
| 2 columns, Local file, 8M rows | disco-parquet | 29.1 |  | 98.4 | 214.6 | yes |
| 2 columns, Local file, 8M rows | PyArrow | 36.1 |  | 115.1 | 342.9 |  |
| 2 columns, Local file, 8M rows | arro3 | 546.5 |  | 546.4 | 799.2 |  |
| 2 columns, Local file, 8M rows | DuckDB | 51.2 |  | 183.6 | 294.1 |  |
| 2 columns, Local file, 8M rows | disco-parquet, low memory | 96.4 |  | 96.4 | 220.8 |  |
| 2 columns, open(), 8M rows | disco-parquet | 27.5 |  | 84.7 | 237.8 | yes |
| 2 columns, open(), 8M rows | PyArrow | 38.0 |  | 126.1 | 345.9 |  |
| 2 columns, open(), 8M rows | arro3 | 574.0 |  | 573.9 | 799.2 |  |
| 2 columns, open(), 8M rows | DuckDB | 157.2 |  | 285.0 | 752.1 |  |
| 2 columns, open(), 8M rows | disco-parquet, low memory | 85.2 |  | 85.0 | 223.9 |  |
| 2 columns, S3 +20 ms, 8M rows | disco-parquet | 133.1 |  | 122.9 | 293.8 | yes |
| 2 columns, S3 +20 ms, 8M rows | PyArrow | 491.6 |  | 174.5 | 324.3 |  |
| 2 columns, S3 +20 ms, 8M rows | arro3 | 2,239.4 |  | 786.2 | 1,048.4 |  |
| 2 columns, S3 +20 ms, 8M rows | DuckDB | 360.0 |  | 254.1 | 365.6 |  |
| 2 columns, S3 +20 ms, 8M rows | disco-parquet, low memory | 155.9 |  | 117.2 | 280.6 |  |
| Row group, Local file, 8M rows | disco-parquet | 0.7 |  | 0.7 | 7.2 | yes |
| Row group, Local file, 8M rows | PyArrow | 1.5 |  | 1.9 | 33.2 |  |
| Row group, Local file, 8M rows | DuckDB | 10.7 |  | 12.2 | 13.0 |  |
| Row group, Local file, 8M rows | disco-parquet, low memory | 0.7 |  | 0.7 | 7.2 |  |
| Row group, open(), 8M rows | disco-parquet | 0.7 |  | 0.7 | 7.6 | yes |
| Row group, open(), 8M rows | PyArrow | 1.7 |  | 2.1 | 33.4 |  |
| Row group, open(), 8M rows | disco-parquet, low memory | 0.7 |  | 0.7 | 7.6 |  |
| Row group, S3 +20 ms, 8M rows | disco-parquet | 43.8 |  | 2.0 | 13.5 | yes |
| Row group, S3 +20 ms, 8M rows | PyArrow | 86.2 |  | 3.9 | 42.1 |  |
| Row group, S3 +20 ms, 8M rows | DuckDB | 195.8 |  | 33.2 | 58.0 |  |
| Row group, S3 +20 ms, 8M rows | disco-parquet, low memory | 43.6 |  | 2.0 | 13.4 |  |
| Write file, Local file, 8M rows | disco-parquet | 256.3 |  | 833.0 | 34.0 | yes |
| Write file, Local file, 8M rows | PyArrow | 2,596.8 |  | 2,595.7 | 72.6 |  |
| Write file, Local file, 8M rows | arro3 | 2,226.6 |  | 2,226.0 | 27.2 | yes |
| Write file, Local file, 8M rows | DuckDB | 521.2 |  | 1,842.7 | 453.9 |  |
| Write file, Local file, 8M rows | disco-parquet, low memory | 260.7 |  | 844.1 | 32.4 |  |
| Write file, open(), 8M rows | disco-parquet | 273.2 |  | 856.1 | 35.0 | yes |
| Write file, open(), 8M rows | PyArrow | 2,651.3 |  | 2,651.0 | 73.6 |  |
| Write file, open(), 8M rows | arro3 | 2,230.4 |  | 2,227.3 | 27.9 | yes |
| Write file, open(), 8M rows | disco-parquet, low memory | 275.3 |  | 858.0 | 34.6 |  |
| Write file, S3 +20 ms, 8M rows | disco-parquet | 551.0 |  | 1,031.2 | 93.7 | yes |
| Write file, S3 +20 ms, 8M rows | PyArrow | 2,979.2 |  | 2,847.5 | 114.0 |  |
| Write file, S3 +20 ms, 8M rows | arro3 | 2,806.5 |  | 2,533.3 | 401.2 |  |
| Write file, S3 +20 ms, 8M rows | DuckDB | 970.6 |  | 2,234.9 | 669.1 |  |
| Write file, S3 +20 ms, 8M rows | disco-parquet, low memory | 1,240.5 |  | 1,018.6 | 46.6 |  |
| Read file, Local file, busy thread | disco-parquet | 236.7 |  | 136.4 | 219.6 | yes |
| Read file, Local file, busy thread | PyArrow | 91.3 |  | 173.5 | 413.0 | yes |
| Read file, Local file, busy thread | arro3 | 144.5 |  | 139.1 | 196.0 | yes |
| Read file, Local file, busy thread | DuckDB | 197.3 |  | 242.0 | 396.2 |  |
| Read file, Local file, busy thread | disco-parquet, low memory | 318.9 |  | 127.8 | 206.9 |  |
| Read file, BytesIO, busy thread | disco-parquet | 255.2 |  | 124.9 | 234.8 | yes |
| Read file, BytesIO, busy thread | PyArrow | 106.2 |  | 175.5 | 412.8 | yes |
| Read file, BytesIO, busy thread | arro3 | 142.7 |  | 137.6 | 204.2 | yes |
| Read file, BytesIO, busy thread | DuckDB | 310.2 |  | 269.1 | 577.6 |  |
| Read file, BytesIO, busy thread | disco-parquet, low memory | 325.0 |  | 117.6 | 197.2 |  |
| Read file, open(), busy thread | disco-parquet | 327.2 |  | 158.3 | 291.1 | yes |
| Read file, open(), busy thread | PyArrow | 141.0 |  | 175.5 | 400.7 | yes |
| Read file, open(), busy thread | disco-parquet, low memory | 556.1 |  | 129.3 | 211.8 |  |
| Read file, Python file, busy thread | disco-parquet | 302.2 |  | 154.6 | 277.8 | yes |
| Read file, Python file, busy thread | PyArrow | 145.9 |  | 187.9 | 499.4 | yes |
| Read file, Python file, busy thread | disco-parquet, low memory | 516.3 |  | 130.9 | 214.9 |  |
| Stream file, Local file, busy thread | disco-parquet | 506.8 | 25.7 | 136.1 | 51.6 |  |
| Stream file, Local file, busy thread | PyArrow | 302.0 | 51.1 | 172.2 | 260.7 |  |
| Stream file, Local file, busy thread | arro3 | 205.0 | 6.0 | 128.6 | 29.7 | yes |
| Stream file, Local file, busy thread | DuckDB | 209.4 | 43.6 | 225.1 | 296.8 |  |
| Stream file, Local file, busy thread | disco-parquet, low memory | 645.7 | 26.0 | 121.9 | 28.0 |  |
| Stream file, BytesIO, busy thread | disco-parquet | 590.6 | 24.7 | 132.1 | 41.7 |  |
| Stream file, BytesIO, busy thread | PyArrow | 308.4 | 42.7 | 182.2 | 214.9 |  |
| Stream file, BytesIO, busy thread | arro3 | 201.7 | 5.8 | 125.2 | 30.1 | yes |
| Stream file, BytesIO, busy thread | DuckDB | 361.7 | 191.0 | 267.9 | 473.4 |  |
| Stream file, BytesIO, busy thread | disco-parquet, low memory | 610.9 | 25.8 | 107.8 | 28.0 |  |
| Stream file, open(), busy thread | disco-parquet | 664.4 | 60.2 | 150.8 | 144.1 | yes |
| Stream file, open(), busy thread | PyArrow | 349.0 | 65.3 | 182.3 | 227.1 | yes |
| Stream file, open(), busy thread | disco-parquet, low memory | 875.2 | 58.1 | 134.0 | 37.6 |  |
| Stream file, Python file, busy thread | disco-parquet | 681.2 | 46.9 | 158.9 | 149.0 | yes |
| Stream file, Python file, busy thread | PyArrow | 355.6 | 58.7 | 196.7 | 262.4 | yes |
| Stream file, Python file, busy thread | disco-parquet, low memory | 840.7 | 52.9 | 141.0 | 37.2 |  |
| Write file, Local file, busy thread | disco-parquet | 99.6 |  | 210.4 | 30.2 | yes |
| Write file, Local file, busy thread | PyArrow | 699.5 |  | 662.6 | 72.7 |  |
| Write file, Local file, busy thread | arro3 | 552.1 |  | 547.0 | 26.8 | yes |
| Write file, Local file, busy thread | DuckDB | 238.1 |  | 458.9 | 279.3 |  |
| Write file, Local file, busy thread | disco-parquet, low memory | 100.1 |  | 210.1 | 28.3 |  |
| Write file, BytesIO, busy thread | disco-parquet | 284.1 |  | 222.1 | 73.8 | yes |
| Write file, BytesIO, busy thread | PyArrow | 3,346.1 |  | 857.9 | 145.6 |  |
| Write file, BytesIO, busy thread | arro3 | 542.5 |  | 537.4 | 114.9 |  |
| Write file, BytesIO, busy thread | DuckDB | 236.7 |  | 490.1 | 588.0 | yes |
| Write file, BytesIO, busy thread | disco-parquet, low memory | 288.4 |  | 226.6 | 74.2 |  |
| Write file, open(), busy thread | disco-parquet | 529.5 |  | 223.1 | 31.1 | yes |
| Write file, open(), busy thread | PyArrow | 10,349.9 |  | 1,007.4 | 73.6 |  |
| Write file, open(), busy thread | disco-parquet, low memory | 536.0 |  | 227.1 | 32.7 |  |
| Write file, Python file, busy thread | disco-parquet | 521.4 |  | 220.2 | 32.9 | yes |
| Write file, Python file, busy thread | PyArrow | 11,915.3 |  | 1,036.4 | 73.5 |  |
| Write file, Python file, busy thread | disco-parquet, low memory | 524.8 |  | 227.9 | 32.5 |  |
