# Every number

**Frontier**: no other library is at least as good in wall time, CPU time and memory, and better in one. **Clear**: against each other library, even the worst process beats that library's best by more than 5% in at least one of the three.

| Library | Workloads | Fastest | Least CPU | Least memory | Frontier | Clear |
|---|---:|---:|---:|---:|---:|---:|
| disco-parquet | 325 | 309 | 294 | 179 | 322 | 301 |
| PyArrow | 325 | 11 | 7 | 24 | 56 | 30 |
| arro3 | 238 | 2 | 24 | 121 | 138 | 106 |
| DuckDB | 283 | 3 | 0 | 1 | 4 | 2 |

disco-parquet is ahead of every rival in all three at once in 165 of 325 workloads. Counting only two of the three, it is on the wall time/CPU time frontier in 322 and on the wall time/memory frontier in 322.

## Where disco-parquet is not on the frontier (3)

- Metadata, Local file, Nested: arro3
- Metadata, Local file, 16k-row groups: arro3
- Stream dataset, Local file, busy thread: arro3

## All workloads

The frontier is that of the defaults, without the configurations for less memory.

| Workload | Library | Wall ms | First batch ms | CPU ms | Peak MiB | Frontier |
|---|---|---:|---:|---:|---:|---|
| Read file, Local file | disco-parquet | 38.2 |  | 133.3 | 226.7 | yes |
| Read file, Local file | PyArrow | 48.2 |  | 177.7 | 431.0 |  |
| Read file, Local file | arro3 | 137.0 |  | 137.0 | 199.6 | yes |
| Read file, Local file | DuckDB | 68.4 |  | 238.4 | 408.4 |  |
| Read file, Local file | disco-parquet, low memory | 129.0 |  | 129.0 | 206.1 |  |
| Read file, Local file | PyArrow, low memory | 179.2 |  | 189.3 | 249.6 |  |
| Read file, Buffer | disco-parquet | 34.2 |  | 123.7 | 229.0 | yes |
| Read file, Buffer | PyArrow | 41.8 |  | 159.0 | 310.4 |  |
| Read file, Buffer | arro3 | 129.0 |  | 128.9 | 204.4 | yes |
| Read file, Buffer | DuckDB | 102.7 |  | 264.5 | 571.1 |  |
| Read file, Buffer | disco-parquet, low memory | 114.6 |  | 114.6 | 204.7 |  |
| Read file, Buffer | PyArrow, low memory | 161.8 |  | 161.9 | 156.0 |  |
| Read file, BytesIO | disco-parquet | 35.6 |  | 126.8 | 241.9 | yes |
| Read file, BytesIO | PyArrow | 49.0 |  | 174.8 | 409.1 |  |
| Read file, BytesIO | arro3 | 135.3 |  | 135.3 | 204.3 | yes |
| Read file, BytesIO | DuckDB | 99.8 |  | 266.1 | 564.3 |  |
| Read file, BytesIO | disco-parquet, low memory | 115.0 |  | 115.0 | 200.0 |  |
| Read file, BytesIO | PyArrow, low memory | 175.1 |  | 188.7 | 264.4 |  |
| Read file, open() | disco-parquet | 42.8 |  | 138.8 | 286.3 | yes |
| Read file, open() | PyArrow | 53.3 |  | 179.3 | 399.2 |  |
| Read file, open() | arro3 | 144.7 |  | 144.7 | 205.0 | yes |
| Read file, open() | DuckDB | 103.0 |  | 273.6 | 564.5 |  |
| Read file, open() | disco-parquet, low memory | 127.0 |  | 127.0 | 213.0 |  |
| Read file, open() | PyArrow, low memory | 165.7 |  | 174.6 | 247.5 |  |
| Read file, Pipe | disco-parquet | 74.7 |  | 163.4 | 346.4 | yes |
| Read file, Pipe | PyArrow | 114.8 |  | 223.3 | 555.0 |  |
| Read file, Pipe | arro3 | 212.2 |  | 194.9 | 296.7 | yes |
| Read file, Pipe | DuckDB | 157.9 |  | 308.3 | 657.4 |  |
| Read file, Pipe | disco-parquet, low memory | 156.1 |  | 154.8 | 299.4 |  |
| Read file, Pipe | PyArrow, low memory | 239.9 |  | 232.9 | 386.9 |  |
| Read file, Python file | disco-parquet | 44.0 |  | 141.4 | 256.5 | yes |
| Read file, Python file | PyArrow | 60.2 |  | 187.9 | 499.1 |  |
| Read file, Python file | arro3 | 150.0 |  | 149.9 | 203.4 | yes |
| Read file, Python file | DuckDB | 140.6 |  | 309.9 | 570.2 |  |
| Read file, Python file | disco-parquet, low memory | 126.2 |  | 126.1 | 214.1 |  |
| Read file, Python file | PyArrow, low memory | 176.5 |  | 193.5 | 336.5 |  |
| Read file, Python file +1 ms | disco-parquet | 53.4 |  | 143.0 | 273.6 | yes |
| Read file, Python file +1 ms | PyArrow | 62.7 |  | 189.3 | 495.1 |  |
| Read file, Python file +1 ms | arro3 | 4,303.2 |  | 209.8 | 186.4 | yes |
| Read file, Python file +1 ms | DuckDB | 12,472.9 |  | 412.8 | 545.0 |  |
| Read file, Python file +1 ms | disco-parquet, low memory | 144.3 |  | 126.1 | 215.1 |  |
| Read file, Python file +1 ms | PyArrow, low memory | 175.4 |  | 190.7 | 336.8 |  |
| Read file, HTTP | disco-parquet | 56.9 |  | 162.7 | 258.3 | yes |
| Read file, HTTP | PyArrow | 126.8 |  | 256.3 | 505.8 |  |
| Read file, HTTP | arro3 | 181.7 |  | 187.5 | 312.7 |  |
| Read file, HTTP | DuckDB | 121.2 |  | 314.6 | 413.1 |  |
| Read file, HTTP | disco-parquet, low memory | 54.4 |  | 166.4 | 255.0 |  |
| Read file, HTTP | PyArrow, low memory | 203.5 |  | 254.4 | 347.4 |  |
| Read file, HTTP +20 ms | disco-parquet | 166.3 |  | 162.3 | 269.4 | yes |
| Read file, HTTP +20 ms | PyArrow | 261.1 |  | 234.6 | 506.8 |  |
| Read file, HTTP +20 ms | arro3 | 610.4 |  | 191.5 | 316.5 |  |
| Read file, HTTP +20 ms | DuckDB | 286.2 |  | 295.3 | 420.9 |  |
| Read file, HTTP +20 ms | disco-parquet, low memory | 162.4 |  | 167.6 | 263.7 |  |
| Read file, HTTP +20 ms | PyArrow, low memory | 296.4 |  | 230.2 | 347.0 |  |
| Read file, S3 | disco-parquet | 60.6 |  | 155.7 | 269.2 | yes |
| Read file, S3 | PyArrow | 69.5 |  | 194.4 | 450.0 |  |
| Read file, S3 | arro3 | 187.0 |  | 182.5 | 335.2 |  |
| Read file, S3 | DuckDB | 118.6 |  | 301.5 | 406.7 |  |
| Read file, S3 | disco-parquet, low memory | 60.4 |  | 156.2 | 253.1 |  |
| Read file, S3 | PyArrow, low memory | 179.6 |  | 194.6 | 259.6 |  |
| Read file, S3 +20 ms | disco-parquet | 144.7 |  | 157.8 | 284.7 | yes |
| Read file, S3 +20 ms | PyArrow | 220.1 |  | 196.9 | 446.0 |  |
| Read file, S3 +20 ms | arro3 | 602.9 |  | 190.0 | 300.2 |  |
| Read file, S3 +20 ms | DuckDB | 277.3 |  | 299.1 | 404.5 |  |
| Read file, S3 +20 ms | disco-parquet, low memory | 148.2 |  | 165.1 | 254.7 |  |
| Read file, S3 +20 ms | PyArrow, low memory | 309.5 |  | 196.9 | 256.3 |  |
| Stream file, Local file | disco-parquet | 58.5 | 2.3 | 129.5 | 42.4 | yes |
| Stream file, Local file | PyArrow | 75.8 | 7.6 | 164.6 | 256.9 |  |
| Stream file, Local file | arro3 | 126.5 | 6.0 | 126.4 | 30.3 | yes |
| Stream file, Local file | DuckDB | 115.4 | 16.5 | 228.2 | 297.4 |  |
| Stream file, Local file | disco-parquet, low memory | 115.2 | 5.8 | 115.2 | 30.8 |  |
| Stream file, Local file | PyArrow, low memory | 172.8 | 12.4 | 173.3 | 198.9 |  |
| Stream file, Buffer | disco-parquet | 58.0 | 2.6 | 122.6 | 48.7 | yes |
| Stream file, Buffer | PyArrow | 63.4 | 3.3 | 151.9 | 140.7 |  |
| Stream file, Buffer | arro3 | 115.9 | 5.5 | 115.8 | 30.1 | yes |
| Stream file, Buffer | DuckDB | 149.7 | 58.7 | 255.9 | 467.8 |  |
| Stream file, Buffer | disco-parquet, low memory | 100.7 | 4.8 | 100.7 | 30.2 |  |
| Stream file, Buffer | PyArrow, low memory | 157.5 | 7.5 | 158.1 | 42.1 |  |
| Stream file, BytesIO | disco-parquet | 58.3 | 2.2 | 123.4 | 46.6 | yes |
| Stream file, BytesIO | PyArrow | 81.7 | 8.1 | 172.1 | 235.1 |  |
| Stream file, BytesIO | arro3 | 124.4 | 6.1 | 124.4 | 30.0 | yes |
| Stream file, BytesIO | DuckDB | 152.0 | 57.1 | 260.9 | 469.5 |  |
| Stream file, BytesIO | disco-parquet, low memory | 103.0 | 5.0 | 103.0 | 29.7 |  |
| Stream file, BytesIO | PyArrow, low memory | 171.2 | 12.2 | 171.9 | 136.4 |  |
| Stream file, open() | disco-parquet | 56.3 | 3.7 | 126.2 | 77.9 | yes |
| Stream file, open() | PyArrow | 82.7 | 8.5 | 170.1 | 231.2 |  |
| Stream file, open() | arro3 | 130.6 | 6.1 | 130.6 | 30.5 | yes |
| Stream file, open() | DuckDB | 157.3 | 58.7 | 262.8 | 464.8 |  |
| Stream file, open() | disco-parquet, low memory | 110.5 | 5.8 | 110.5 | 41.6 |  |
| Stream file, open() | PyArrow, low memory | 178.6 | 13.0 | 179.0 | 137.9 |  |
| Stream file, Pipe | disco-parquet | 100.8 | 42.3 | 167.6 | 137.1 | yes |
| Stream file, Pipe | PyArrow | 145.4 | 72.0 | 220.8 | 376.1 |  |
| Stream file, Pipe | arro3 | 185.2 | 63.5 | 167.9 | 119.7 | yes |
| Stream file, Pipe | DuckDB | 205.3 | 113.8 | 296.2 | 564.2 |  |
| Stream file, Pipe | disco-parquet, low memory | 147.9 | 45.4 | 146.6 | 119.7 |  |
| Stream file, Pipe | PyArrow, low memory | 244.0 | 79.3 | 226.6 | 279.7 |  |
| Stream file, Python file | disco-parquet | 56.3 | 3.8 | 126.8 | 80.4 | yes |
| Stream file, Python file | PyArrow | 100.9 | 15.9 | 193.2 | 260.4 |  |
| Stream file, Python file | arro3 | 136.8 | 6.4 | 136.8 | 30.5 | yes |
| Stream file, Python file | DuckDB | 189.9 | 99.1 | 302.8 | 508.9 |  |
| Stream file, Python file | disco-parquet, low memory | 114.7 | 5.9 | 114.6 | 41.8 |  |
| Stream file, Python file | PyArrow, low memory | 191.8 | 20.3 | 192.6 | 168.2 |  |
| Stream file, Python file +1 ms | disco-parquet | 69.4 | 6.0 | 126.1 | 77.2 | yes |
| Stream file, Python file +1 ms | PyArrow | 102.9 | 17.6 | 188.5 | 260.4 |  |
| Stream file, Python file +1 ms | arro3 | 4,291.0 | 185.3 | 195.2 | 29.8 | yes |
| Stream file, Python file +1 ms | DuckDB | 12,521.1 | 12,413.4 | 383.1 | 440.9 |  |
| Stream file, Python file +1 ms | disco-parquet, low memory | 133.0 | 8.4 | 114.8 | 41.0 |  |
| Stream file, Python file +1 ms | PyArrow, low memory | 193.1 | 22.2 | 189.5 | 169.0 |  |
| Stream file, HTTP | disco-parquet | 66.3 | 12.3 | 156.3 | 122.8 | yes |
| Stream file, HTTP | PyArrow | 165.7 | 38.8 | 257.8 | 298.8 |  |
| Stream file, HTTP | arro3 | 4,698.2 | 240.2 | 4,680.0 | 45.6 | yes |
| Stream file, HTTP | DuckDB | 170.6 | 68.0 | 303.7 | 293.2 |  |
| Stream file, HTTP | disco-parquet, low memory | 69.4 | 5.9 | 151.8 | 77.6 |  |
| Stream file, HTTP | PyArrow, low memory | 258.4 | 42.7 | 257.2 | 200.7 |  |
| Stream file, HTTP +20 ms | disco-parquet | 150.1 | 82.6 | 159.0 | 101.8 | yes |
| Stream file, HTTP +20 ms | PyArrow | 312.1 | 129.5 | 241.8 | 302.4 |  |
| Stream file, HTTP +20 ms | arro3 | 45,814.8 | 1,961.9 | 4,664.6 | 45.5 | yes |
| Stream file, HTTP +20 ms | DuckDB | 318.1 | 209.0 | 286.2 | 292.2 |  |
| Stream file, HTTP +20 ms | disco-parquet, low memory | 257.7 | 52.2 | 162.1 | 71.2 |  |
| Stream file, HTTP +20 ms | PyArrow, low memory | 405.9 | 134.9 | 235.0 | 202.9 |  |
| Stream file, S3 | disco-parquet | 73.0 | 15.1 | 150.8 | 126.7 | yes |
| Stream file, S3 | PyArrow | 97.6 | 15.4 | 183.4 | 275.8 |  |
| Stream file, S3 | arro3 | 5,578.8 | 271.5 | 4,815.0 | 45.4 | yes |
| Stream file, S3 | DuckDB | 160.2 | 58.4 | 296.0 | 291.6 |  |
| Stream file, S3 | disco-parquet, low memory | 71.5 | 6.1 | 146.0 | 76.8 |  |
| Stream file, S3 | PyArrow, low memory | 190.4 | 20.1 | 184.5 | 206.4 |  |
| Stream file, S3 +20 ms | disco-parquet | 139.7 | 75.7 | 157.4 | 103.5 | yes |
| Stream file, S3 +20 ms | PyArrow | 234.6 | 104.2 | 184.3 | 277.8 |  |
| Stream file, S3 +20 ms | arro3 | 47,338.2 | 2,001.5 | 4,810.9 | 46.5 | yes |
| Stream file, S3 +20 ms | DuckDB | 311.4 | 193.4 | 292.2 | 298.0 |  |
| Stream file, S3 +20 ms | disco-parquet, low memory | 256.8 | 49.4 | 155.2 | 75.9 |  |
| Stream file, S3 +20 ms | PyArrow, low memory | 331.4 | 108.1 | 193.1 | 207.6 |  |
| Metadata, Local file | disco-parquet | 0.2 |  | 0.2 | 6.5 | yes |
| Metadata, Local file | PyArrow | 0.3 |  | 0.3 | 2.7 | yes |
| Metadata, Local file | arro3 | 0.2 |  | 0.2 | 5.2 | yes |
| Metadata, Local file | DuckDB | 2.3 |  | 2.3 | 3.8 |  |
| Metadata, Local file | disco-parquet, low memory | 0.1 |  | 0.1 | 6.5 |  |
| Metadata, Local file | PyArrow, low memory | 0.3 |  | 0.3 | 2.6 |  |
| Metadata, Buffer | disco-parquet | 0.1 |  | 0.1 | 6.8 | yes |
| Metadata, Buffer | PyArrow | 0.2 |  | 0.2 | 2.5 | yes |
| Metadata, Buffer | arro3 | 0.2 |  | 0.2 | 5.2 | yes |
| Metadata, Buffer | DuckDB | 25.2 |  | 25.2 | 93.4 |  |
| Metadata, Buffer | disco-parquet, low memory | 0.2 |  | 0.1 | 6.8 |  |
| Metadata, Buffer | PyArrow, low memory | 0.3 |  | 0.3 | 2.4 |  |
| Metadata, BytesIO | disco-parquet | 0.1 |  | 0.1 | 6.8 | yes |
| Metadata, BytesIO | PyArrow | 0.3 |  | 0.3 | 2.4 | yes |
| Metadata, BytesIO | arro3 | 0.2 |  | 0.1 | 5.2 | yes |
| Metadata, BytesIO | DuckDB | 26.1 |  | 26.2 | 93.4 |  |
| Metadata, BytesIO | disco-parquet, low memory | 0.1 |  | 0.1 | 6.7 |  |
| Metadata, BytesIO | PyArrow, low memory | 0.3 |  | 0.3 | 2.3 |  |
| Metadata, open() | disco-parquet | 0.2 |  | 0.2 | 6.8 | yes |
| Metadata, open() | PyArrow | 0.3 |  | 0.3 | 2.4 | yes |
| Metadata, open() | arro3 | 0.2 |  | 0.2 | 5.2 | yes |
| Metadata, open() | DuckDB | 27.4 |  | 27.5 | 93.6 |  |
| Metadata, open() | disco-parquet, low memory | 0.2 |  | 0.2 | 6.8 |  |
| Metadata, open() | PyArrow, low memory | 0.3 |  | 0.3 | 2.4 |  |
| Metadata, Python file | disco-parquet | 0.2 |  | 0.2 | 6.8 | yes |
| Metadata, Python file | PyArrow | 0.3 |  | 0.3 | 2.6 | yes |
| Metadata, Python file | arro3 | 0.2 |  | 0.2 | 5.2 | yes |
| Metadata, Python file | DuckDB | 66.2 |  | 66.3 | 184.9 |  |
| Metadata, Python file | disco-parquet, low memory | 0.2 |  | 0.2 | 6.8 |  |
| Metadata, Python file | PyArrow, low memory | 0.3 |  | 0.3 | 2.4 |  |
| Metadata, Python file +1 ms | disco-parquet | 1.3 |  | 0.2 | 6.8 | yes |
| Metadata, Python file +1 ms | PyArrow | 1.4 |  | 0.3 | 2.6 | yes |
| Metadata, Python file +1 ms | arro3 | 3.4 |  | 0.2 | 5.2 | yes |
| Metadata, Python file +1 ms | DuckDB | 12,394.1 |  | 151.3 | 185.5 |  |
| Metadata, Python file +1 ms | disco-parquet, low memory | 1.3 |  | 0.2 | 6.8 |  |
| Metadata, Python file +1 ms | PyArrow, low memory | 1.4 |  | 0.3 | 2.4 |  |
| Metadata, HTTP | disco-parquet | 0.5 |  | 0.4 | 11.6 | yes |
| Metadata, HTTP | PyArrow | 1.9 |  | 1.5 | 2.8 | yes |
| Metadata, HTTP | arro3 | 4.7 |  | 4.1 | 8.6 |  |
| Metadata, HTTP | DuckDB | 16.9 |  | 17.4 | 51.4 |  |
| Metadata, HTTP | disco-parquet, low memory | 0.7 |  | 0.5 | 11.6 |  |
| Metadata, HTTP | PyArrow, low memory | 1.6 |  | 1.3 | 2.7 |  |
| Metadata, HTTP +20 ms | disco-parquet | 21.2 |  | 0.6 | 11.6 | yes |
| Metadata, HTTP +20 ms | PyArrow | 63.5 |  | 1.9 | 2.8 | yes |
| Metadata, HTTP +20 ms | arro3 | 86.7 |  | 4.4 | 8.6 |  |
| Metadata, HTTP +20 ms | DuckDB | 123.9 |  | 21.8 | 50.7 |  |
| Metadata, HTTP +20 ms | disco-parquet, low memory | 21.1 |  | 0.5 | 11.6 |  |
| Metadata, HTTP +20 ms | PyArrow, low memory | 64.0 |  | 2.1 | 2.7 |  |
| Metadata, S3 | disco-parquet | 0.7 |  | 0.5 | 12.2 | yes |
| Metadata, S3 | PyArrow | 1.4 |  | 0.9 | 11.6 | yes |
| Metadata, S3 | arro3 | 4.9 |  | 4.1 | 9.3 | yes |
| Metadata, S3 | DuckDB | 17.0 |  | 17.4 | 51.6 |  |
| Metadata, S3 | disco-parquet, low memory | 0.8 |  | 0.5 | 12.2 |  |
| Metadata, S3 | PyArrow, low memory | 1.6 |  | 1.0 | 11.4 |  |
| Metadata, S3 +20 ms | disco-parquet | 21.5 |  | 0.6 | 12.3 | yes |
| Metadata, S3 +20 ms | PyArrow | 63.6 |  | 1.4 | 11.6 | yes |
| Metadata, S3 +20 ms | arro3 | 87.3 |  | 4.7 | 9.3 | yes |
| Metadata, S3 +20 ms | DuckDB | 125.8 |  | 23.4 | 50.9 |  |
| Metadata, S3 +20 ms | disco-parquet, low memory | 21.5 |  | 0.5 | 12.3 |  |
| Metadata, S3 +20 ms | PyArrow, low memory | 63.5 |  | 1.5 | 11.4 |  |
| 2 columns, Local file | disco-parquet | 8.6 |  | 23.9 | 63.8 | yes |
| 2 columns, Local file | PyArrow | 11.6 |  | 30.1 | 152.3 |  |
| 2 columns, Local file | arro3 | 139.7 |  | 139.7 | 196.7 |  |
| 2 columns, Local file | DuckDB | 15.0 |  | 48.0 | 117.2 |  |
| 2 columns, Local file | disco-parquet, low memory | 21.8 |  | 21.8 | 60.5 |  |
| 2 columns, Local file | PyArrow, low memory | 28.9 |  | 31.4 | 83.5 |  |
| 2 columns, Buffer | disco-parquet | 7.7 |  | 22.9 | 67.7 | yes |
| 2 columns, Buffer | PyArrow | 8.5 |  | 26.8 | 110.2 |  |
| 2 columns, Buffer | arro3 | 128.9 |  | 128.9 | 200.8 |  |
| 2 columns, Buffer | DuckDB | 44.1 |  | 76.8 | 225.1 |  |
| 2 columns, Buffer | disco-parquet, low memory | 20.3 |  | 20.3 | 57.0 |  |
| 2 columns, Buffer | PyArrow, low memory | 28.5 |  | 27.1 | 51.6 |  |
| 2 columns, BytesIO | disco-parquet | 8.0 |  | 23.1 | 71.1 | yes |
| 2 columns, BytesIO | PyArrow | 11.9 |  | 32.4 | 144.6 |  |
| 2 columns, BytesIO | arro3 | 140.9 |  | 140.8 | 199.0 |  |
| 2 columns, BytesIO | DuckDB | 42.7 |  | 75.2 | 225.4 |  |
| 2 columns, BytesIO | disco-parquet, low memory | 20.6 |  | 20.5 | 57.0 |  |
| 2 columns, BytesIO | PyArrow, low memory | 30.2 |  | 34.2 | 79.3 |  |
| 2 columns, open() | disco-parquet | 9.3 |  | 26.3 | 71.7 | yes |
| 2 columns, open() | PyArrow | 12.3 |  | 33.3 | 143.6 |  |
| 2 columns, open() | arro3 | 143.0 |  | 143.0 | 195.5 |  |
| 2 columns, open() | DuckDB | 45.2 |  | 78.0 | 226.0 |  |
| 2 columns, open() | disco-parquet, low memory | 18.8 |  | 18.7 | 58.6 |  |
| 2 columns, open() | PyArrow, low memory | 30.0 |  | 34.9 | 83.7 |  |
| 2 columns, Python file | disco-parquet | 9.3 |  | 26.1 | 73.3 | yes |
| 2 columns, Python file | PyArrow | 14.1 |  | 36.7 | 148.2 |  |
| 2 columns, Python file | arro3 | 151.2 |  | 151.1 | 201.8 |  |
| 2 columns, Python file | DuckDB | 82.8 |  | 116.3 | 263.1 |  |
| 2 columns, Python file | disco-parquet, low memory | 22.0 |  | 21.9 | 62.8 |  |
| 2 columns, Python file | PyArrow, low memory | 29.2 |  | 36.5 | 84.6 |  |
| 2 columns, Python file +1 ms | disco-parquet | 40.3 |  | 27.9 | 71.2 | yes |
| 2 columns, Python file +1 ms | PyArrow | 48.0 |  | 39.2 | 142.8 |  |
| 2 columns, Python file +1 ms | arro3 | 4,295.4 |  | 202.0 | 185.9 |  |
| 2 columns, Python file +1 ms | DuckDB | 12,409.9 |  | 199.2 | 236.7 |  |
| 2 columns, Python file +1 ms | disco-parquet, low memory | 54.6 |  | 20.5 | 62.8 |  |
| 2 columns, Python file +1 ms | PyArrow, low memory | 49.7 |  | 38.6 | 83.7 |  |
| 2 columns, HTTP | disco-parquet | 24.6 |  | 34.7 | 88.6 | yes |
| 2 columns, HTTP | PyArrow | 100.4 |  | 119.9 | 289.4 |  |
| 2 columns, HTTP | arro3 | 197.3 |  | 204.8 | 343.4 |  |
| 2 columns, HTTP | DuckDB | 49.4 |  | 77.9 | 154.1 |  |
| 2 columns, HTTP | disco-parquet, low memory | 21.5 |  | 31.4 | 90.4 |  |
| 2 columns, HTTP | PyArrow, low memory | 99.5 |  | 119.0 | 257.2 |  |
| 2 columns, HTTP +20 ms | disco-parquet | 88.0 |  | 35.4 | 93.4 | yes |
| 2 columns, HTTP +20 ms | PyArrow | 886.7 |  | 151.6 | 287.9 |  |
| 2 columns, HTTP +20 ms | arro3 | 610.3 |  | 204.8 | 310.3 |  |
| 2 columns, HTTP +20 ms | DuckDB | 208.9 |  | 81.7 | 154.4 |  |
| 2 columns, HTTP +20 ms | disco-parquet, low memory | 88.8 |  | 35.0 | 91.6 |  |
| 2 columns, HTTP +20 ms | PyArrow, low memory | 889.4 |  | 148.8 | 227.8 |  |
| 2 columns, S3 | disco-parquet | 20.8 |  | 31.7 | 93.4 | yes |
| 2 columns, S3 | PyArrow | 24.0 |  | 42.2 | 154.2 |  |
| 2 columns, S3 | arro3 | 205.1 |  | 200.8 | 338.6 |  |
| 2 columns, S3 | DuckDB | 48.8 |  | 82.3 | 153.3 |  |
| 2 columns, S3 | disco-parquet, low memory | 19.3 |  | 33.1 | 94.0 |  |
| 2 columns, S3 | PyArrow, low memory | 37.8 |  | 47.1 | 89.6 |  |
| 2 columns, S3 +20 ms | disco-parquet | 82.1 |  | 35.7 | 91.8 | yes |
| 2 columns, S3 +20 ms | PyArrow | 224.9 |  | 46.5 | 150.1 |  |
| 2 columns, S3 +20 ms | arro3 | 606.4 |  | 195.9 | 311.8 |  |
| 2 columns, S3 +20 ms | DuckDB | 208.3 |  | 85.5 | 153.1 |  |
| 2 columns, S3 +20 ms | disco-parquet, low memory | 81.0 |  | 35.1 | 96.5 |  |
| 2 columns, S3 +20 ms | PyArrow, low memory | 225.3 |  | 46.0 | 87.2 |  |
| Row group, Local file | disco-parquet | 1.8 |  | 3.1 | 16.5 | yes |
| Row group, Local file | PyArrow | 2.3 |  | 4.3 | 49.0 |  |
| Row group, Local file | DuckDB | 10.0 |  | 10.9 | 26.6 |  |
| Row group, Local file | disco-parquet, low memory | 2.7 |  | 2.7 | 13.7 |  |
| Row group, Local file | PyArrow, low memory | 3.7 |  | 3.7 | 21.1 |  |
| Row group, Buffer | disco-parquet | 1.7 |  | 2.8 | 17.9 | yes |
| Row group, Buffer | PyArrow | 1.8 |  | 4.1 | 50.7 |  |
| Row group, Buffer | disco-parquet, low memory | 2.5 |  | 2.5 | 13.5 |  |
| Row group, Buffer | PyArrow, low memory | 3.6 |  | 3.6 | 15.1 |  |
| Row group, BytesIO | disco-parquet | 1.6 |  | 2.7 | 16.8 | yes |
| Row group, BytesIO | PyArrow | 2.0 |  | 3.8 | 47.9 |  |
| Row group, BytesIO | disco-parquet, low memory | 2.5 |  | 2.5 | 13.5 |  |
| Row group, BytesIO | PyArrow, low memory | 3.8 |  | 3.8 | 18.4 |  |
| Row group, open() | disco-parquet | 2.1 |  | 3.2 | 17.9 | yes |
| Row group, open() | PyArrow | 2.4 |  | 4.3 | 53.9 |  |
| Row group, open() | disco-parquet, low memory | 2.9 |  | 2.9 | 14.8 |  |
| Row group, open() | PyArrow, low memory | 3.8 |  | 3.8 | 18.6 |  |
| Row group, Python file | disco-parquet | 2.2 |  | 3.2 | 17.8 | yes |
| Row group, Python file | PyArrow | 2.8 |  | 5.1 | 57.9 |  |
| Row group, Python file | disco-parquet, low memory | 3.0 |  | 3.0 | 14.8 |  |
| Row group, Python file | PyArrow, low memory | 4.3 |  | 4.3 | 18.8 |  |
| Row group, Python file +1 ms | disco-parquet | 4.2 |  | 3.2 | 18.3 | yes |
| Row group, Python file +1 ms | PyArrow | 4.9 |  | 5.0 | 51.9 |  |
| Row group, Python file +1 ms | disco-parquet, low memory | 5.0 |  | 2.9 | 14.8 |  |
| Row group, Python file +1 ms | PyArrow, low memory | 6.9 |  | 4.7 | 18.6 |  |
| Row group, HTTP | disco-parquet | 3.3 |  | 4.4 | 25.1 | yes |
| Row group, HTTP | PyArrow | 6.2 |  | 7.3 | 58.7 |  |
| Row group, HTTP | DuckDB | 26.6 |  | 27.8 | 64.9 |  |
| Row group, HTTP | disco-parquet, low memory | 3.7 |  | 5.0 | 24.5 |  |
| Row group, HTTP | PyArrow, low memory | 7.8 |  | 7.0 | 23.1 |  |
| Row group, HTTP +20 ms | disco-parquet | 45.3 |  | 4.8 | 24.9 | yes |
| Row group, HTTP +20 ms | PyArrow | 89.5 |  | 8.8 | 61.2 |  |
| Row group, HTTP +20 ms | DuckDB | 195.4 |  | 32.4 | 64.0 |  |
| Row group, HTTP +20 ms | disco-parquet, low memory | 45.2 |  | 4.7 | 25.7 |  |
| Row group, HTTP +20 ms | PyArrow, low memory | 91.8 |  | 8.4 | 23.0 |  |
| Row group, S3 | disco-parquet | 3.7 |  | 4.3 | 23.6 | yes |
| Row group, S3 | PyArrow | 4.8 |  | 5.5 | 63.8 |  |
| Row group, S3 | DuckDB | 29.2 |  | 28.8 | 64.7 |  |
| Row group, S3 | disco-parquet, low memory | 3.7 |  | 4.2 | 24.2 |  |
| Row group, S3 | PyArrow, low memory | 6.4 |  | 5.4 | 30.3 |  |
| Row group, S3 +20 ms | disco-parquet | 45.8 |  | 4.7 | 24.7 | yes |
| Row group, S3 +20 ms | PyArrow | 88.0 |  | 6.8 | 65.8 |  |
| Row group, S3 +20 ms | DuckDB | 197.5 |  | 33.9 | 63.9 |  |
| Row group, S3 +20 ms | disco-parquet, low memory | 45.9 |  | 4.7 | 25.5 |  |
| Row group, S3 +20 ms | PyArrow, low memory | 89.1 |  | 5.5 | 30.3 |  |
| Read dataset, Local file | disco-parquet | 39.3 |  | 140.2 | 209.1 | yes |
| Read dataset, Local file | PyArrow | 46.9 |  | 176.9 | 345.4 |  |
| Read dataset, Local file | arro3 | 152.0 |  | 152.5 | 215.0 |  |
| Read dataset, Local file | DuckDB | 65.1 |  | 242.6 | 397.8 |  |
| Read dataset, Local file | disco-parquet, low memory | 37.9 |  | 137.0 | 209.1 |  |
| Read dataset, Local file | PyArrow, low memory | 170.9 |  | 184.8 | 238.4 |  |
| Read dataset, S3 | disco-parquet | 58.7 |  | 157.1 | 242.6 | yes |
| Read dataset, S3 | PyArrow | 69.3 |  | 199.1 | 328.6 |  |
| Read dataset, S3 | arro3 | 117.2 |  | 229.9 | 299.1 |  |
| Read dataset, S3 | DuckDB | 122.2 |  | 308.9 | 416.8 |  |
| Read dataset, S3 | disco-parquet, low memory | 60.1 |  | 158.9 | 250.5 |  |
| Read dataset, S3 | PyArrow, low memory | 181.4 |  | 205.7 | 249.3 |  |
| Read dataset, S3 +20 ms | disco-parquet | 152.2 |  | 160.4 | 240.4 | yes |
| Read dataset, S3 +20 ms | PyArrow | 316.1 |  | 200.9 | 343.9 |  |
| Read dataset, S3 +20 ms | arro3 | 272.8 |  | 228.6 | 297.8 |  |
| Read dataset, S3 +20 ms | DuckDB | 308.4 |  | 305.1 | 407.5 |  |
| Read dataset, S3 +20 ms | disco-parquet, low memory | 151.3 |  | 161.2 | 253.6 |  |
| Read dataset, S3 +20 ms | PyArrow, low memory | 367.3 |  | 207.4 | 248.6 |  |
| Small files, Local file | disco-parquet | 8.8 |  | 20.6 | 24.1 | yes |
| Small files, Local file | PyArrow | 19.2 |  | 58.4 | 30.0 |  |
| Small files, Local file | arro3 | 22.9 |  | 23.2 | 27.3 |  |
| Small files, Local file | DuckDB | 11.1 |  | 30.2 | 27.3 |  |
| Small files, Local file | disco-parquet, low memory | 8.6 |  | 20.2 | 23.0 |  |
| Small files, Local file | PyArrow, low memory | 30.5 |  | 40.8 | 19.0 |  |
| Small files, S3 | disco-parquet | 12.0 |  | 24.3 | 37.9 | yes |
| Small files, S3 | PyArrow | 73.2 |  | 126.1 | 39.8 |  |
| Small files, S3 | arro3 | 66.8 |  | 64.9 | 29.7 | yes |
| Small files, S3 | DuckDB | 83.6 |  | 101.6 | 77.5 |  |
| Small files, S3 | disco-parquet, low memory | 13.1 |  | 25.8 | 28.4 |  |
| Small files, S3 | PyArrow, low memory | 69.7 |  | 108.3 | 30.5 |  |
| Small files, S3 +20 ms | disco-parquet | 55.0 |  | 26.0 | 35.9 | yes |
| Small files, S3 +20 ms | PyArrow | 1,286.2 |  | 147.8 | 38.1 |  |
| Small files, S3 +20 ms | arro3 | 175.1 |  | 66.4 | 29.8 | yes |
| Small files, S3 +20 ms | DuckDB | 443.8 |  | 103.5 | 75.5 |  |
| Small files, S3 +20 ms | disco-parquet, low memory | 115.0 |  | 28.6 | 27.2 |  |
| Small files, S3 +20 ms | PyArrow, low memory | 1,286.6 |  | 121.3 | 30.2 |  |
| Stream dataset, Local file | disco-parquet | 61.2 | 3.5 | 133.2 | 60.7 | yes |
| Stream dataset, Local file | PyArrow | 49.7 | 21.9 | 175.5 | 291.2 | yes |
| Stream dataset, Local file | arro3 | 123.8 | 5.8 | 123.8 | 28.7 | yes |
| Stream dataset, Local file | DuckDB | 85.2 | 17.3 | 237.3 | 280.1 |  |
| Stream dataset, Local file | disco-parquet, low memory | 110.5 | 5.3 | 110.5 | 29.0 |  |
| Stream dataset, Local file | PyArrow, low memory | 165.7 | 85.0 | 180.7 | 171.7 |  |
| Stream dataset, S3 | disco-parquet | 103.5 | 20.7 | 163.9 | 190.4 | yes |
| Stream dataset, S3 | PyArrow | 73.0 | 34.9 | 201.8 | 280.7 | yes |
| Stream dataset, S3 | arro3 | 5,453.8 | 274.7 | 4,684.8 | 48.7 | yes |
| Stream dataset, S3 | DuckDB | 139.9 | 61.5 | 301.5 | 289.2 |  |
| Stream dataset, S3 | disco-parquet, low memory | 91.6 | 8.0 | 148.3 | 75.7 |  |
| Stream dataset, S3 | PyArrow, low memory | 182.0 | 91.6 | 206.5 | 170.9 |  |
| Stream dataset, S3 +20 ms | disco-parquet | 199.6 | 105.9 | 164.7 | 163.8 | yes |
| Stream dataset, S3 +20 ms | PyArrow | 282.9 | 160.9 | 198.0 | 260.1 |  |
| Stream dataset, S3 +20 ms | DuckDB | 333.3 | 235.3 | 300.8 | 288.8 |  |
| Stream dataset, S3 +20 ms | disco-parquet, low memory | 456.5 | 70.1 | 172.3 | 78.2 |  |
| Stream dataset, S3 +20 ms | PyArrow, low memory | 362.1 | 180.1 | 209.3 | 151.4 |  |
| Write file, Local file | disco-parquet | 67.8 |  | 215.7 | 32.7 | yes |
| Write file, Local file | PyArrow | 680.0 |  | 679.9 | 72.7 |  |
| Write file, Local file | arro3 | 560.3 |  | 560.1 | 26.2 | yes |
| Write file, Local file | DuckDB | 145.3 |  | 461.9 | 227.5 |  |
| Write file, Local file | disco-parquet, low memory | 69.5 |  | 213.6 | 32.7 |  |
| Write file, Local file | PyArrow, low memory | 672.3 |  | 672.2 | 59.1 |  |
| Write file, BytesIO | disco-parquet | 74.7 |  | 225.2 | 74.9 | yes |
| Write file, BytesIO | PyArrow | 720.4 |  | 720.3 | 163.6 |  |
| Write file, BytesIO | arro3 | 546.7 |  | 546.7 | 115.1 |  |
| Write file, BytesIO | DuckDB | 141.1 |  | 486.6 | 477.6 |  |
| Write file, BytesIO | disco-parquet, low memory | 76.2 |  | 229.7 | 75.4 |  |
| Write file, BytesIO | PyArrow, low memory | 665.1 |  | 665.1 | 149.6 |  |
| Write file, open() | disco-parquet | 70.7 |  | 222.8 | 33.9 | yes |
| Write file, open() | PyArrow | 676.1 |  | 676.0 | 73.7 |  |
| Write file, open() | arro3 | 568.3 |  | 568.1 | 29.1 | yes |
| Write file, open() | disco-parquet, low memory | 72.5 |  | 221.2 | 34.9 |  |
| Write file, open() | PyArrow, low memory | 680.7 |  | 680.5 | 59.7 |  |
| Write file, Python file | disco-parquet | 70.4 |  | 220.0 | 32.9 | yes |
| Write file, Python file | PyArrow | 702.9 |  | 702.7 | 73.6 |  |
| Write file, Python file | arro3 | 569.6 |  | 569.4 | 27.1 | yes |
| Write file, Python file | disco-parquet, low memory | 71.1 |  | 220.4 | 35.0 |  |
| Write file, Python file | PyArrow, low memory | 685.3 |  | 685.2 | 59.7 |  |
| Write file, Python file +1 ms | disco-parquet | 102.1 |  | 218.8 | 33.8 | yes |
| Write file, Python file +1 ms | PyArrow | 2,983.0 |  | 893.2 | 73.7 |  |
| Write file, Python file +1 ms | arro3 | 13,523.2 |  | 689.5 | 26.3 | yes |
| Write file, Python file +1 ms | disco-parquet, low memory | 100.5 |  | 221.5 | 34.0 |  |
| Write file, Python file +1 ms | PyArrow, low memory | 2,984.6 |  | 897.3 | 58.7 |  |
| Write file, S3 | disco-parquet | 133.2 |  | 257.5 | 72.1 | yes |
| Write file, S3 | PyArrow | 763.5 |  | 751.8 | 114.1 |  |
| Write file, S3 | arro3 | 687.9 |  | 655.8 | 122.9 |  |
| Write file, S3 | DuckDB | 273.2 |  | 599.0 | 342.3 |  |
| Write file, S3 | disco-parquet, low memory | 207.6 |  | 254.0 | 46.4 |  |
| Write file, S3 | PyArrow, low memory | 755.6 |  | 747.1 | 99.3 |  |
| Write file, S3 +20 ms | disco-parquet | 198.2 |  | 262.7 | 78.2 | yes |
| Write file, S3 +20 ms | PyArrow | 891.1 |  | 763.2 | 116.3 |  |
| Write file, S3 +20 ms | arro3 | 810.0 |  | 659.8 | 123.1 |  |
| Write file, S3 +20 ms | DuckDB | 359.9 |  | 601.8 | 342.5 |  |
| Write file, S3 +20 ms | disco-parquet, low memory | 359.7 |  | 260.0 | 47.5 |  |
| Write file, S3 +20 ms | PyArrow, low memory | 861.8 |  | 738.2 | 92.4 |  |
| Write dataset, Local file | disco-parquet | 59.3 |  | 214.4 | 42.5 | yes |
| Write dataset, Local file | PyArrow | 197.0 |  | 754.4 | 286.2 |  |
| Write dataset, Local file | arro3 | 591.6 |  | 591.5 | 30.5 | yes |
| Write dataset, Local file | DuckDB | 129.5 |  | 430.3 | 120.3 |  |
| Write dataset, Local file | disco-parquet, low memory | 75.6 |  | 215.3 | 32.3 |  |
| Write dataset, Local file | PyArrow, low memory | 196.5 |  | 767.4 | 288.0 |  |
| Write dataset, S3 | disco-parquet | 113.4 |  | 263.7 | 71.1 | yes |
| Write dataset, S3 | PyArrow | 277.3 |  | 815.3 | 402.4 |  |
| Write dataset, S3 | arro3 | 750.7 |  | 659.0 | 59.0 | yes |
| Write dataset, S3 | DuckDB | 238.3 |  | 575.7 | 241.4 |  |
| Write dataset, S3 | disco-parquet, low memory | 219.3 |  | 268.3 | 45.4 |  |
| Write dataset, S3 | PyArrow, low memory | 279.1 |  | 799.3 | 380.3 |  |
| Write dataset, S3 +20 ms | disco-parquet | 153.4 |  | 265.3 | 70.3 | yes |
| Write dataset, S3 +20 ms | PyArrow | 568.8 |  | 810.4 | 410.5 |  |
| Write dataset, S3 +20 ms | arro3 | 1,343.1 |  | 691.4 | 54.7 | yes |
| Write dataset, S3 +20 ms | DuckDB | 325.2 |  | 570.6 | 248.3 |  |
| Write dataset, S3 +20 ms | disco-parquet, low memory | 391.9 |  | 269.4 | 43.6 |  |
| Write dataset, S3 +20 ms | PyArrow, low memory | 557.9 |  | 794.2 | 409.3 |  |
| Read file, Local file, 100 columns | disco-parquet | 40.9 |  | 153.2 | 331.5 | yes |
| Read file, Local file, 100 columns | PyArrow | 47.1 |  | 177.2 | 578.5 |  |
| Read file, Local file, 100 columns | arro3 | 153.2 |  | 153.2 | 207.9 | yes |
| Read file, Local file, 100 columns | DuckDB | 78.8 |  | 273.1 | 750.3 |  |
| Read file, Local file, 100 columns | disco-parquet, low memory | 152.6 |  | 152.6 | 246.2 |  |
| Read file, S3, 100 columns | disco-parquet | 74.0 |  | 191.1 | 512.4 | yes |
| Read file, S3, 100 columns | PyArrow | 71.5 |  | 201.8 | 522.2 | yes |
| Read file, S3, 100 columns | arro3 | 223.0 |  | 239.3 | 482.0 | yes |
| Read file, S3, 100 columns | DuckDB | 152.4 |  | 358.2 | 612.3 |  |
| Read file, S3, 100 columns | disco-parquet, low memory | 76.4 |  | 190.5 | 501.2 |  |
| Read file, S3 +20 ms, 100 columns | disco-parquet | 187.1 |  | 198.6 | 496.9 | yes |
| Read file, S3 +20 ms, 100 columns | PyArrow | 267.5 |  | 201.8 | 556.2 |  |
| Read file, S3 +20 ms, 100 columns | arro3 | 390.1 |  | 226.3 | 403.1 | yes |
| Read file, S3 +20 ms, 100 columns | DuckDB | 355.3 |  | 357.0 | 611.3 |  |
| Read file, S3 +20 ms, 100 columns | disco-parquet, low memory | 190.2 |  | 197.6 | 500.3 |  |
| Stream file, Local file, 100 columns | disco-parquet | 47.8 | 18.4 | 155.7 | 175.1 | yes |
| Stream file, Local file, 100 columns | PyArrow | 71.4 | 34.8 | 184.8 | 505.9 |  |
| Stream file, Local file, 100 columns | arro3 | 152.0 | 60.9 | 152.0 | 155.6 | yes |
| Stream file, Local file, 100 columns | DuckDB | 80.9 | 76.4 | 273.0 | 708.6 |  |
| Stream file, Local file, 100 columns | disco-parquet, low memory | 147.7 | 59.6 | 147.7 | 157.7 |  |
| Stream file, S3, 100 columns | disco-parquet | 81.5 | 31.2 | 189.7 | 291.6 | yes |
| Stream file, S3, 100 columns | PyArrow | 110.0 | 56.6 | 214.2 | 530.7 |  |
| Stream file, S3, 100 columns | DuckDB | 154.3 | 130.6 | 362.3 | 609.6 |  |
| Stream file, S3, 100 columns | disco-parquet, low memory | 80.4 | 31.1 | 193.3 | 281.9 |  |
| Stream file, S3 +20 ms, 100 columns | disco-parquet | 201.1 | 105.0 | 193.8 | 262.2 | yes |
| Stream file, S3 +20 ms, 100 columns | PyArrow | 280.9 | 180.1 | 225.6 | 550.4 |  |
| Stream file, S3 +20 ms, 100 columns | DuckDB | 352.3 | 332.1 | 355.4 | 608.5 |  |
| Stream file, S3 +20 ms, 100 columns | disco-parquet, low memory | 199.5 | 103.6 | 196.1 | 278.2 |  |
| Metadata, Local file, 100 columns | disco-parquet | 0.3 |  | 0.3 | 6.7 | yes |
| Metadata, Local file, 100 columns | PyArrow | 0.6 |  | 0.6 | 3.1 | yes |
| Metadata, Local file, 100 columns | arro3 | 0.3 |  | 0.3 | 5.6 | yes |
| Metadata, Local file, 100 columns | DuckDB | 3.9 |  | 4.0 | 3.7 |  |
| Metadata, Local file, 100 columns | disco-parquet, low memory | 0.3 |  | 0.3 | 6.7 |  |
| Metadata, S3, 100 columns | disco-parquet | 1.0 |  | 0.7 | 12.4 | yes |
| Metadata, S3, 100 columns | PyArrow | 1.7 |  | 1.2 | 11.9 | yes |
| Metadata, S3, 100 columns | arro3 | 6.5 |  | 5.8 | 9.6 | yes |
| Metadata, S3, 100 columns | DuckDB | 19.5 |  | 19.2 | 51.7 |  |
| Metadata, S3, 100 columns | disco-parquet, low memory | 1.2 |  | 0.8 | 12.4 |  |
| Metadata, S3 +20 ms, 100 columns | disco-parquet | 21.5 |  | 0.8 | 12.4 | yes |
| Metadata, S3 +20 ms, 100 columns | PyArrow | 63.6 |  | 1.6 | 11.8 | yes |
| Metadata, S3 +20 ms, 100 columns | arro3 | 89.0 |  | 6.5 | 9.5 | yes |
| Metadata, S3 +20 ms, 100 columns | DuckDB | 125.3 |  | 22.7 | 51.9 |  |
| Metadata, S3 +20 ms, 100 columns | disco-parquet, low memory | 21.5 |  | 0.7 | 12.5 |  |
| 2 columns, Local file, 100 columns | disco-parquet | 1.5 |  | 2.8 | 17.4 | yes |
| 2 columns, Local file, 100 columns | PyArrow | 3.3 |  | 5.6 | 86.6 |  |
| 2 columns, Local file, 100 columns | arro3 | 151.5 |  | 151.5 | 204.3 |  |
| 2 columns, Local file, 100 columns | DuckDB | 5.8 |  | 9.8 | 21.8 |  |
| 2 columns, Local file, 100 columns | disco-parquet, low memory | 2.6 |  | 2.5 | 13.5 |  |
| 2 columns, S3, 100 columns | disco-parquet | 4.7 |  | 4.7 | 25.0 | yes |
| 2 columns, S3, 100 columns | PyArrow | 7.2 |  | 8.9 | 91.9 |  |
| 2 columns, S3, 100 columns | arro3 | 227.5 |  | 245.6 | 484.1 |  |
| 2 columns, S3, 100 columns | DuckDB | 24.4 |  | 28.4 | 70.3 |  |
| 2 columns, S3, 100 columns | disco-parquet, low memory | 3.5 |  | 4.7 | 24.9 |  |
| 2 columns, S3 +20 ms, 100 columns | disco-parquet | 45.0 |  | 5.0 | 25.2 | yes |
| 2 columns, S3 +20 ms, 100 columns | PyArrow | 152.9 |  | 10.4 | 85.9 |  |
| 2 columns, S3 +20 ms, 100 columns | arro3 | 394.3 |  | 226.7 | 443.2 |  |
| 2 columns, S3 +20 ms, 100 columns | DuckDB | 170.8 |  | 31.3 | 69.0 |  |
| 2 columns, S3 +20 ms, 100 columns | disco-parquet, low memory | 45.7 |  | 5.0 | 25.3 |  |
| Row group, Local file, 100 columns | disco-parquet | 12.8 |  | 42.4 | 91.7 | yes |
| Row group, Local file, 100 columns | PyArrow | 17.7 |  | 47.2 | 189.7 |  |
| Row group, Local file, 100 columns | DuckDB | 80.6 |  | 82.8 | 279.3 |  |
| Row group, Local file, 100 columns | disco-parquet, low memory | 37.0 |  | 36.8 | 89.4 |  |
| Row group, S3, 100 columns | disco-parquet | 27.6 |  | 55.5 | 137.1 | yes |
| Row group, S3, 100 columns | PyArrow | 27.8 |  | 50.7 | 180.4 | yes |
| Row group, S3, 100 columns | DuckDB | 105.5 |  | 113.2 | 198.2 |  |
| Row group, S3, 100 columns | disco-parquet, low memory | 24.8 |  | 55.5 | 140.5 |  |
| Row group, S3 +20 ms, 100 columns | disco-parquet | 81.4 |  | 59.0 | 136.0 | yes |
| Row group, S3 +20 ms, 100 columns | PyArrow | 131.4 |  | 50.3 | 164.5 | yes |
| Row group, S3 +20 ms, 100 columns | DuckDB | 314.8 |  | 116.8 | 199.2 |  |
| Row group, S3 +20 ms, 100 columns | disco-parquet, low memory | 77.4 |  | 54.4 | 136.6 |  |
| Read dataset, Local file, 100 columns | disco-parquet | 42.6 |  | 161.7 | 239.4 | yes |
| Read dataset, Local file, 100 columns | PyArrow | 48.3 |  | 178.8 | 409.8 |  |
| Read dataset, Local file, 100 columns | arro3 | 165.6 |  | 166.2 | 261.5 |  |
| Read dataset, Local file, 100 columns | DuckDB | 81.2 |  | 275.0 | 805.6 |  |
| Read dataset, Local file, 100 columns | disco-parquet, low memory | 41.6 |  | 159.5 | 233.8 |  |
| Read dataset, S3, 100 columns | disco-parquet | 73.8 |  | 192.5 | 276.7 | yes |
| Read dataset, S3, 100 columns | PyArrow | 83.7 |  | 214.8 | 417.1 |  |
| Read dataset, S3, 100 columns | arro3 | 134.9 |  | 271.0 | 463.2 |  |
| Read dataset, S3, 100 columns | DuckDB | 157.0 |  | 375.3 | 627.4 |  |
| Read dataset, S3, 100 columns | disco-parquet, low memory | 70.8 |  | 187.4 | 275.7 |  |
| Read dataset, S3 +20 ms, 100 columns | disco-parquet | 193.5 |  | 192.3 | 311.9 | yes |
| Read dataset, S3 +20 ms, 100 columns | PyArrow | 339.2 |  | 218.7 | 392.5 |  |
| Read dataset, S3 +20 ms, 100 columns | arro3 | 322.9 |  | 287.4 | 503.6 |  |
| Read dataset, S3 +20 ms, 100 columns | DuckDB | 367.4 |  | 367.0 | 609.1 |  |
| Read dataset, S3 +20 ms, 100 columns | disco-parquet, low memory | 195.8 |  | 193.8 | 292.0 |  |
| Small files, Local file, 100 columns | disco-parquet | 72.3 |  | 199.5 | 109.0 | yes |
| Small files, Local file, 100 columns | PyArrow | 131.0 |  | 448.7 | 202.3 |  |
| Small files, Local file, 100 columns | arro3 | 214.6 |  | 215.9 | 140.2 |  |
| Small files, Local file, 100 columns | DuckDB | 63.8 |  | 205.1 | 234.1 | yes |
| Small files, Local file, 100 columns | disco-parquet, low memory | 74.8 |  | 196.7 | 110.6 |  |
| Small files, S3, 100 columns | disco-parquet | 99.1 |  | 178.5 | 194.7 | yes |
| Small files, S3, 100 columns | PyArrow | 188.2 |  | 458.9 | 189.2 |  |
| Small files, S3, 100 columns | arro3 | 140.3 |  | 229.9 | 150.4 | yes |
| Small files, S3, 100 columns | DuckDB | 176.1 |  | 324.9 | 257.1 |  |
| Small files, S3, 100 columns | disco-parquet, low memory | 106.1 |  | 186.8 | 146.4 |  |
| Small files, S3 +20 ms, 100 columns | disco-parquet | 161.0 |  | 180.8 | 222.8 | yes |
| Small files, S3 +20 ms, 100 columns | PyArrow | 1,360.5 |  | 557.5 | 169.2 | yes |
| Small files, S3 +20 ms, 100 columns | arro3 | 254.8 |  | 232.8 | 175.5 | yes |
| Small files, S3 +20 ms, 100 columns | DuckDB | 653.9 |  | 327.6 | 233.5 |  |
| Small files, S3 +20 ms, 100 columns | disco-parquet, low memory | 198.4 |  | 190.3 | 149.4 |  |
| Stream dataset, Local file, 100 columns | disco-parquet | 46.5 | 9.9 | 149.9 | 116.0 | yes |
| Stream dataset, Local file, 100 columns | PyArrow | 52.6 | 26.9 | 183.8 | 373.1 |  |
| Stream dataset, Local file, 100 columns | arro3 | 142.1 | 18.1 | 142.1 | 68.2 | yes |
| Stream dataset, Local file, 100 columns | DuckDB | 94.3 | 70.8 | 274.5 | 750.5 |  |
| Stream dataset, Local file, 100 columns | disco-parquet, low memory | 136.7 | 16.9 | 136.7 | 69.1 |  |
| Stream dataset, S3, 100 columns | disco-parquet | 87.0 | 43.1 | 187.6 | 348.3 | yes |
| Stream dataset, S3, 100 columns | PyArrow | 85.5 | 43.8 | 219.8 | 396.2 | yes |
| Stream dataset, S3, 100 columns | DuckDB | 162.6 | 131.0 | 369.2 | 596.5 |  |
| Stream dataset, S3, 100 columns | disco-parquet, low memory | 100.5 | 13.7 | 180.8 | 138.0 |  |
| Stream dataset, S3 +20 ms, 100 columns | disco-parquet | 248.6 | 148.8 | 193.7 | 326.8 | yes |
| Stream dataset, S3 +20 ms, 100 columns | PyArrow | 311.0 | 172.4 | 220.6 | 376.7 |  |
| Stream dataset, S3 +20 ms, 100 columns | DuckDB | 381.8 | 350.1 | 370.7 | 580.7 |  |
| Stream dataset, S3 +20 ms, 100 columns | disco-parquet, low memory | 466.2 | 78.7 | 189.6 | 130.5 |  |
| Write file, Local file, 100 columns | disco-parquet | 53.3 |  | 167.4 | 81.8 | yes |
| Write file, Local file, 100 columns | PyArrow | 970.8 |  | 970.7 | 28.9 | yes |
| Write file, Local file, 100 columns | arro3 | 682.4 |  | 682.1 | 151.3 |  |
| Write file, Local file, 100 columns | DuckDB | 152.3 |  | 438.2 | 439.6 |  |
| Write file, Local file, 100 columns | disco-parquet, low memory | 52.3 |  | 167.9 | 83.2 |  |
| Write file, S3, 100 columns | disco-parquet | 159.7 |  | 252.4 | 157.8 | yes |
| Write file, S3, 100 columns | PyArrow | 1,040.8 |  | 1,033.1 | 64.1 | yes |
| Write file, S3, 100 columns | arro3 | 901.5 |  | 837.6 | 309.0 |  |
| Write file, S3, 100 columns | DuckDB | 310.4 |  | 597.3 | 579.5 |  |
| Write file, S3, 100 columns | disco-parquet, low memory | 313.1 |  | 238.6 | 105.3 |  |
| Write file, S3 +20 ms, 100 columns | disco-parquet | 223.1 |  | 254.9 | 152.8 | yes |
| Write file, S3 +20 ms, 100 columns | PyArrow | 1,159.8 |  | 1,023.9 | 86.4 | yes |
| Write file, S3 +20 ms, 100 columns | arro3 | 1,018.0 |  | 848.4 | 308.9 |  |
| Write file, S3 +20 ms, 100 columns | DuckDB | 431.4 |  | 610.9 | 580.1 |  |
| Write file, S3 +20 ms, 100 columns | disco-parquet, low memory | 530.2 |  | 252.0 | 105.6 |  |
| Write dataset, Local file, 100 columns | disco-parquet | 58.0 |  | 195.3 | 79.1 | yes |
| Write dataset, Local file, 100 columns | PyArrow | 229.6 |  | 864.9 | 163.8 |  |
| Write dataset, Local file, 100 columns | arro3 | 637.5 |  | 637.0 | 83.0 |  |
| Write dataset, Local file, 100 columns | DuckDB | 133.9 |  | 371.7 | 246.6 |  |
| Write dataset, Local file, 100 columns | disco-parquet, low memory | 72.4 |  | 194.2 | 39.2 |  |
| Write dataset, S3, 100 columns | disco-parquet | 142.1 |  | 267.6 | 96.0 | yes |
| Write dataset, S3, 100 columns | PyArrow | 342.4 |  | 922.5 | 373.6 |  |
| Write dataset, S3, 100 columns | arro3 | 877.1 |  | 781.7 | 120.6 |  |
| Write dataset, S3, 100 columns | DuckDB | 279.2 |  | 545.2 | 394.7 |  |
| Write dataset, S3, 100 columns | disco-parquet, low memory | 303.6 |  | 269.2 | 50.2 |  |
| Write dataset, S3 +20 ms, 100 columns | disco-parquet | 175.7 |  | 268.4 | 98.5 | yes |
| Write dataset, S3 +20 ms, 100 columns | PyArrow | 619.2 |  | 933.4 | 382.0 |  |
| Write dataset, S3 +20 ms, 100 columns | arro3 | 1,438.6 |  | 781.2 | 108.9 |  |
| Write dataset, S3 +20 ms, 100 columns | DuckDB | 378.5 |  | 551.7 | 413.5 |  |
| Write dataset, S3 +20 ms, 100 columns | disco-parquet, low memory | 473.1 |  | 276.3 | 47.0 |  |
| Read file, Local file, Long text | disco-parquet | 26.3 |  | 91.4 | 189.3 | yes |
| Read file, Local file, Long text | PyArrow | 30.8 |  | 94.0 | 339.9 |  |
| Read file, Local file, Long text | arro3 | 83.6 |  | 83.6 | 154.1 | yes |
| Read file, Local file, Long text | DuckDB | 34.3 |  | 111.9 | 287.6 |  |
| Read file, Local file, Long text | disco-parquet, low memory | 80.8 |  | 80.8 | 156.2 |  |
| Read file, S3, Long text | disco-parquet | 37.1 |  | 99.9 | 256.2 | yes |
| Read file, S3, Long text | PyArrow | 40.8 |  | 100.0 | 343.0 |  |
| Read file, S3, Long text | arro3 | 96.2 |  | 94.5 | 297.4 | yes |
| Read file, S3, Long text | DuckDB | 69.8 |  | 157.7 | 335.9 |  |
| Read file, S3, Long text | disco-parquet, low memory | 38.5 |  | 102.2 | 248.0 |  |
| Read file, S3 +20 ms, Long text | disco-parquet | 90.7 |  | 103.1 | 240.6 | yes |
| Read file, S3 +20 ms, Long text | PyArrow | 167.9 |  | 101.5 | 355.1 | yes |
| Read file, S3 +20 ms, Long text | arro3 | 241.9 |  | 93.6 | 245.8 | yes |
| Read file, S3 +20 ms, Long text | DuckDB | 200.9 |  | 158.4 | 343.4 |  |
| Read file, S3 +20 ms, Long text | disco-parquet, low memory | 90.6 |  | 100.0 | 247.7 |  |
| Stream file, Local file, Long text | disco-parquet | 35.8 | 5.6 | 81.0 | 97.8 | yes |
| Stream file, Local file, Long text | PyArrow | 37.3 | 9.2 | 84.4 | 178.7 |  |
| Stream file, Local file, Long text | arro3 | 75.9 | 10.6 | 75.9 | 67.8 | yes |
| Stream file, Local file, Long text | DuckDB | 46.6 | 27.3 | 111.3 | 235.4 |  |
| Stream file, Local file, Long text | disco-parquet, low memory | 76.2 | 11.2 | 76.2 | 67.4 |  |
| Stream file, S3, Long text | disco-parquet | 45.8 | 14.2 | 91.7 | 127.6 | yes |
| Stream file, S3, Long text | PyArrow | 47.2 | 17.0 | 90.4 | 191.7 | yes |
| Stream file, S3, Long text | DuckDB | 78.6 | 52.0 | 150.7 | 265.8 |  |
| Stream file, S3, Long text | disco-parquet, low memory | 40.9 | 9.5 | 87.2 | 127.1 |  |
| Stream file, S3 +20 ms, Long text | disco-parquet | 97.4 | 65.1 | 96.0 | 128.3 | yes |
| Stream file, S3 +20 ms, Long text | PyArrow | 134.0 | 102.7 | 93.8 | 187.7 | yes |
| Stream file, S3 +20 ms, Long text | DuckDB | 221.0 | 185.6 | 153.7 | 280.5 |  |
| Stream file, S3 +20 ms, Long text | disco-parquet, low memory | 105.1 | 55.1 | 97.6 | 124.1 |  |
| Metadata, Local file, Long text | disco-parquet | 0.1 |  | 0.1 | 6.4 | yes |
| Metadata, Local file, Long text | PyArrow | 0.2 |  | 0.2 | 2.6 | yes |
| Metadata, Local file, Long text | arro3 | 0.1 |  | 0.1 | 5.1 | yes |
| Metadata, Local file, Long text | DuckDB | 1.7 |  | 1.7 | 3.5 |  |
| Metadata, Local file, Long text | disco-parquet, low memory | 0.1 |  | 0.1 | 6.4 |  |
| Metadata, S3, Long text | disco-parquet | 0.8 |  | 0.5 | 12.2 | yes |
| Metadata, S3, Long text | PyArrow | 1.3 |  | 0.8 | 11.5 | yes |
| Metadata, S3, Long text | arro3 | 4.6 |  | 3.7 | 9.2 | yes |
| Metadata, S3, Long text | DuckDB | 16.6 |  | 17.0 | 51.4 |  |
| Metadata, S3, Long text | disco-parquet, low memory | 0.9 |  | 0.5 | 12.3 |  |
| Metadata, S3 +20 ms, Long text | disco-parquet | 21.1 |  | 0.4 | 12.3 | yes |
| Metadata, S3 +20 ms, Long text | PyArrow | 63.2 |  | 1.2 | 11.5 | yes |
| Metadata, S3 +20 ms, Long text | arro3 | 86.0 |  | 3.9 | 9.2 | yes |
| Metadata, S3 +20 ms, Long text | DuckDB | 122.2 |  | 20.2 | 50.7 |  |
| Metadata, S3 +20 ms, Long text | disco-parquet, low memory | 21.2 |  | 0.5 | 12.3 |  |
| 2 columns, Local file, Long text | disco-parquet | 2.2 |  | 4.9 | 27.2 | yes |
| 2 columns, Local file, Long text | PyArrow | 3.4 |  | 7.6 | 71.9 |  |
| 2 columns, Local file, Long text | arro3 | 83.8 |  | 83.8 | 150.9 |  |
| 2 columns, Local file, Long text | DuckDB | 5.4 |  | 14.7 | 46.9 |  |
| 2 columns, Local file, Long text | disco-parquet, low memory | 5.0 |  | 5.0 | 21.4 |  |
| 2 columns, S3, Long text | disco-parquet | 5.9 |  | 8.9 | 40.6 | yes |
| 2 columns, S3, Long text | PyArrow | 9.0 |  | 12.8 | 97.4 |  |
| 2 columns, S3, Long text | arro3 | 96.0 |  | 94.7 | 291.3 |  |
| 2 columns, S3, Long text | DuckDB | 25.6 |  | 33.2 | 88.0 |  |
| 2 columns, S3, Long text | disco-parquet, low memory | 5.8 |  | 8.3 | 41.9 |  |
| 2 columns, S3 +20 ms, Long text | disco-parquet | 47.6 |  | 9.1 | 45.3 | yes |
| 2 columns, S3 +20 ms, Long text | PyArrow | 154.4 |  | 14.9 | 93.4 |  |
| 2 columns, S3 +20 ms, Long text | arro3 | 244.6 |  | 96.4 | 293.0 |  |
| 2 columns, S3 +20 ms, Long text | DuckDB | 173.6 |  | 38.7 | 86.4 |  |
| 2 columns, S3 +20 ms, Long text | disco-parquet, low memory | 48.3 |  | 9.6 | 42.2 |  |
| Row group, Local file, Long text | disco-parquet | 7.4 |  | 15.7 | 60.1 | yes |
| Row group, Local file, Long text | PyArrow | 9.6 |  | 22.1 | 160.7 |  |
| Row group, Local file, Long text | DuckDB | 27.6 |  | 28.2 | 100.2 |  |
| Row group, Local file, Long text | disco-parquet, low memory | 19.0 |  | 19.0 | 43.7 |  |
| Row group, S3, Long text | disco-parquet | 13.2 |  | 21.3 | 85.3 | yes |
| Row group, S3, Long text | PyArrow | 14.3 |  | 23.9 | 185.7 |  |
| Row group, S3, Long text | DuckDB | 52.4 |  | 53.1 | 139.0 |  |
| Row group, S3, Long text | disco-parquet, low memory | 11.3 |  | 20.6 | 78.3 |  |
| Row group, S3 +20 ms, Long text | disco-parquet | 54.8 |  | 23.2 | 91.6 | yes |
| Row group, S3 +20 ms, Long text | PyArrow | 97.4 |  | 24.7 | 179.7 |  |
| Row group, S3 +20 ms, Long text | DuckDB | 239.5 |  | 53.8 | 137.1 |  |
| Row group, S3 +20 ms, Long text | disco-parquet, low memory | 54.7 |  | 22.7 | 84.6 |  |
| Read dataset, Local file, Long text | disco-parquet | 26.3 |  | 91.4 | 157.7 | yes |
| Read dataset, Local file, Long text | PyArrow | 27.6 |  | 94.7 | 362.6 |  |
| Read dataset, Local file, Long text | arro3 | 91.8 |  | 92.1 | 155.1 | yes |
| Read dataset, Local file, Long text | DuckDB | 33.4 |  | 115.3 | 256.4 |  |
| Read dataset, Local file, Long text | disco-parquet, low memory | 25.6 |  | 94.2 | 157.6 |  |
| Read dataset, S3, Long text | disco-parquet | 36.1 |  | 103.3 | 191.5 | yes |
| Read dataset, S3, Long text | PyArrow | 44.2 |  | 114.5 | 377.9 |  |
| Read dataset, S3, Long text | arro3 | 49.4 |  | 107.2 | 204.2 |  |
| Read dataset, S3, Long text | DuckDB | 70.7 |  | 157.9 | 295.7 |  |
| Read dataset, S3, Long text | disco-parquet, low memory | 37.2 |  | 101.9 | 192.7 |  |
| Read dataset, S3 +20 ms, Long text | disco-parquet | 103.3 |  | 105.8 | 191.6 | yes |
| Read dataset, S3 +20 ms, Long text | PyArrow | 284.8 |  | 112.2 | 364.0 |  |
| Read dataset, S3 +20 ms, Long text | arro3 | 184.1 |  | 109.6 | 209.1 |  |
| Read dataset, S3 +20 ms, Long text | DuckDB | 240.8 |  | 157.9 | 289.2 |  |
| Read dataset, S3 +20 ms, Long text | disco-parquet, low memory | 104.0 |  | 106.3 | 181.9 |  |
| Small files, Local file, Long text | disco-parquet | 10.9 |  | 27.4 | 50.6 | yes |
| Small files, Local file, Long text | PyArrow | 20.3 |  | 61.8 | 110.8 |  |
| Small files, Local file, Long text | arro3 | 29.5 |  | 29.9 | 58.0 |  |
| Small files, Local file, Long text | DuckDB | 11.2 |  | 34.0 | 50.4 | yes |
| Small files, Local file, Long text | disco-parquet, low memory | 11.8 |  | 28.1 | 47.7 |  |
| Small files, S3, Long text | disco-parquet | 13.2 |  | 29.2 | 55.5 | yes |
| Small files, S3, Long text | PyArrow | 72.8 |  | 129.7 | 104.6 |  |
| Small files, S3, Long text | arro3 | 68.9 |  | 74.0 | 50.4 | yes |
| Small files, S3, Long text | DuckDB | 81.1 |  | 105.8 | 98.3 |  |
| Small files, S3, Long text | disco-parquet, low memory | 14.3 |  | 33.2 | 45.8 |  |
| Small files, S3 +20 ms, Long text | disco-parquet | 55.4 |  | 30.6 | 54.5 | yes |
| Small files, S3 +20 ms, Long text | PyArrow | 1,278.4 |  | 146.4 | 91.7 |  |
| Small files, S3 +20 ms, Long text | arro3 | 172.0 |  | 73.0 | 51.5 | yes |
| Small files, S3 +20 ms, Long text | DuckDB | 446.8 |  | 110.6 | 99.6 |  |
| Small files, S3 +20 ms, Long text | disco-parquet, low memory | 116.7 |  | 35.2 | 42.8 |  |
| Stream dataset, Local file, Long text | disco-parquet | 27.0 | 5.8 | 73.2 | 101.7 | yes |
| Stream dataset, Local file, Long text | PyArrow | 27.6 | 12.3 | 96.0 | 268.5 |  |
| Stream dataset, Local file, Long text | arro3 | 72.1 | 9.4 | 72.1 | 54.5 | yes |
| Stream dataset, Local file, Long text | DuckDB | 37.8 | 23.8 | 112.3 | 227.0 |  |
| Stream dataset, Local file, Long text | disco-parquet, low memory | 75.1 | 10.3 | 75.0 | 57.2 |  |
| Stream dataset, S3, Long text | disco-parquet | 39.8 | 18.8 | 97.9 | 141.6 | yes |
| Stream dataset, S3, Long text | PyArrow | 43.6 | 22.5 | 109.5 | 304.1 |  |
| Stream dataset, S3, Long text | DuckDB | 72.2 | 46.9 | 153.6 | 265.7 |  |
| Stream dataset, S3, Long text | disco-parquet, low memory | 54.5 | 7.0 | 88.1 | 110.3 |  |
| Stream dataset, S3 +20 ms, Long text | disco-parquet | 153.7 | 91.2 | 103.6 | 151.5 | yes |
| Stream dataset, S3 +20 ms, Long text | PyArrow | 249.0 | 157.2 | 111.7 | 270.0 |  |
| Stream dataset, S3 +20 ms, Long text | DuckDB | 252.1 | 223.8 | 158.4 | 250.1 |  |
| Stream dataset, S3 +20 ms, Long text | disco-parquet, low memory | 416.0 | 69.9 | 102.5 | 106.3 |  |
| Write file, Local file, Long text | disco-parquet | 52.5 |  | 167.1 | 72.5 | yes |
| Write file, Local file, Long text | PyArrow | 177.3 |  | 177.3 | 72.8 |  |
| Write file, Local file, Long text | arro3 | 196.2 |  | 196.2 | 27.0 | yes |
| Write file, Local file, Long text | DuckDB | 71.3 |  | 254.3 | 364.5 |  |
| Write file, Local file, Long text | disco-parquet, low memory | 54.5 |  | 163.9 | 70.9 |  |
| Write file, S3, Long text | disco-parquet | 99.2 |  | 193.6 | 90.6 | yes |
| Write file, S3, Long text | PyArrow | 200.3 |  | 186.7 | 112.2 | yes |
| Write file, S3, Long text | arro3 | 231.5 |  | 215.8 | 87.6 | yes |
| Write file, S3, Long text | DuckDB | 163.8 |  | 349.6 | 359.3 |  |
| Write file, S3, Long text | disco-parquet, low memory | 127.1 |  | 192.3 | 90.3 |  |
| Write file, S3 +20 ms, Long text | disco-parquet | 151.8 |  | 190.1 | 100.0 | yes |
| Write file, S3 +20 ms, Long text | PyArrow | 327.7 |  | 189.6 | 112.1 | yes |
| Write file, S3 +20 ms, Long text | arro3 | 327.8 |  | 215.4 | 94.1 | yes |
| Write file, S3 +20 ms, Long text | DuckDB | 289.7 |  | 350.6 | 359.5 |  |
| Write file, S3 +20 ms, Long text | disco-parquet, low memory | 226.3 |  | 188.5 | 92.2 |  |
| Write dataset, Local file, Long text | disco-parquet | 46.1 |  | 165.0 | 73.1 | yes |
| Write dataset, Local file, Long text | PyArrow | 58.7 |  | 215.0 | 249.1 |  |
| Write dataset, Local file, Long text | arro3 | 210.1 |  | 210.0 | 26.1 | yes |
| Write dataset, Local file, Long text | DuckDB | 85.2 |  | 240.5 | 191.7 |  |
| Write dataset, Local file, Long text | disco-parquet, low memory | 67.7 |  | 170.2 | 50.5 |  |
| Write dataset, S3, Long text | disco-parquet | 75.1 |  | 187.0 | 92.8 | yes |
| Write dataset, S3, Long text | PyArrow | 90.1 |  | 237.4 | 330.0 |  |
| Write dataset, S3, Long text | arro3 | 292.1 |  | 230.3 | 32.3 | yes |
| Write dataset, S3, Long text | DuckDB | 136.2 |  | 309.9 | 249.3 |  |
| Write dataset, S3, Long text | disco-parquet, low memory | 135.8 |  | 192.6 | 51.5 |  |
| Write dataset, S3 +20 ms, Long text | disco-parquet | 115.7 |  | 192.4 | 90.2 | yes |
| Write dataset, S3 +20 ms, Long text | PyArrow | 348.5 |  | 242.2 | 307.7 |  |
| Write dataset, S3 +20 ms, Long text | arro3 | 486.9 |  | 231.1 | 33.6 | yes |
| Write dataset, S3 +20 ms, Long text | DuckDB | 265.1 |  | 319.8 | 241.6 |  |
| Write dataset, S3 +20 ms, Long text | disco-parquet, low memory | 311.3 |  | 203.1 | 53.9 |  |
| Read file, Local file, Nested | disco-parquet | 20.4 |  | 73.3 | 171.0 | yes |
| Read file, Local file, Nested | PyArrow | 25.6 |  | 80.3 | 274.2 |  |
| Read file, Local file, Nested | arro3 | 75.2 |  | 75.2 | 109.1 | yes |
| Read file, Local file, Nested | DuckDB | 36.5 |  | 122.1 | 259.4 |  |
| Read file, Local file, Nested | disco-parquet, low memory | 67.9 |  | 67.9 | 119.8 |  |
| Read file, S3, Nested | disco-parquet | 33.8 |  | 89.5 | 225.4 | yes |
| Read file, S3, Nested | PyArrow | 41.8 |  | 91.5 | 283.3 |  |
| Read file, S3, Nested | arro3 | 98.8 |  | 99.8 | 252.6 |  |
| Read file, S3, Nested | DuckDB | 74.6 |  | 166.2 | 276.0 |  |
| Read file, S3, Nested | disco-parquet, low memory | 35.9 |  | 89.8 | 229.8 |  |
| Read file, S3 +20 ms, Nested | disco-parquet | 96.9 |  | 94.6 | 223.0 | yes |
| Read file, S3 +20 ms, Nested | PyArrow | 179.8 |  | 95.0 | 285.2 |  |
| Read file, S3 +20 ms, Nested | arro3 | 246.0 |  | 99.3 | 225.3 |  |
| Read file, S3 +20 ms, Nested | DuckDB | 225.0 |  | 167.5 | 269.9 |  |
| Read file, S3 +20 ms, Nested | disco-parquet, low memory | 97.9 |  | 91.8 | 229.3 |  |
| Stream file, Local file, Nested | disco-parquet | 35.7 | 5.2 | 68.8 | 71.2 | yes |
| Stream file, Local file, Nested | PyArrow | 42.5 | 10.8 | 79.4 | 234.8 |  |
| Stream file, Local file, Nested | arro3 | 68.1 | 11.4 | 68.1 | 51.3 | yes |
| Stream file, Local file, Nested | DuckDB | 53.6 | 25.8 | 116.3 | 234.8 |  |
| Stream file, Local file, Nested | disco-parquet, low memory | 61.4 | 10.6 | 61.4 | 51.5 |  |
| Stream file, S3, Nested | disco-parquet | 44.6 | 18.0 | 82.4 | 127.4 | yes |
| Stream file, S3, Nested | PyArrow | 54.1 | 17.7 | 87.0 | 233.7 |  |
| Stream file, S3, Nested | DuckDB | 83.0 | 60.0 | 169.3 | 246.3 |  |
| Stream file, S3, Nested | disco-parquet, low memory | 43.4 | 14.3 | 85.2 | 116.8 |  |
| Stream file, S3 +20 ms, Nested | disco-parquet | 109.1 | 82.8 | 88.1 | 124.2 | yes |
| Stream file, S3 +20 ms, Nested | PyArrow | 163.9 | 106.6 | 88.5 | 247.8 |  |
| Stream file, S3 +20 ms, Nested | DuckDB | 237.9 | 205.1 | 166.4 | 242.3 |  |
| Stream file, S3 +20 ms, Nested | disco-parquet, low memory | 110.3 | 63.9 | 81.4 | 111.2 |  |
| Metadata, Local file, Nested | disco-parquet | 0.1 |  | 0.1 | 6.4 |  |
| Metadata, Local file, Nested | PyArrow | 0.2 |  | 0.2 | 2.7 | yes |
| Metadata, Local file, Nested | arro3 | 0.1 |  | 0.1 | 5.2 | yes |
| Metadata, Local file, Nested | DuckDB | 1.8 |  | 1.9 | 3.6 |  |
| Metadata, Local file, Nested | disco-parquet, low memory | 0.1 |  | 0.1 | 6.4 |  |
| Metadata, S3, Nested | disco-parquet | 0.8 |  | 0.5 | 12.2 | yes |
| Metadata, S3, Nested | PyArrow | 1.3 |  | 0.9 | 11.5 | yes |
| Metadata, S3, Nested | arro3 | 4.4 |  | 3.8 | 9.2 | yes |
| Metadata, S3, Nested | DuckDB | 16.3 |  | 16.4 | 51.5 |  |
| Metadata, S3, Nested | disco-parquet, low memory | 0.9 |  | 0.5 | 12.2 |  |
| Metadata, S3 +20 ms, Nested | disco-parquet | 21.0 |  | 0.5 | 12.3 | yes |
| Metadata, S3 +20 ms, Nested | PyArrow | 62.5 |  | 1.0 | 11.5 | yes |
| Metadata, S3 +20 ms, Nested | arro3 | 86.0 |  | 4.1 | 9.2 | yes |
| Metadata, S3 +20 ms, Nested | DuckDB | 122.2 |  | 20.9 | 50.9 |  |
| Metadata, S3 +20 ms, Nested | disco-parquet, low memory | 21.3 |  | 0.5 | 12.3 |  |
| 2 columns, Local file, Nested | disco-parquet | 2.4 |  | 5.0 | 26.9 | yes |
| 2 columns, Local file, Nested | PyArrow | 3.6 |  | 8.2 | 72.0 |  |
| 2 columns, Local file, Nested | arro3 | 75.8 |  | 75.8 | 106.4 |  |
| 2 columns, Local file, Nested | DuckDB | 5.5 |  | 15.3 | 48.4 |  |
| 2 columns, Local file, Nested | disco-parquet, low memory | 4.8 |  | 4.7 | 21.5 |  |
| 2 columns, S3, Nested | disco-parquet | 6.1 |  | 8.5 | 39.9 | yes |
| 2 columns, S3, Nested | PyArrow | 8.5 |  | 10.7 | 87.5 |  |
| 2 columns, S3, Nested | arro3 | 105.6 |  | 105.9 | 245.8 |  |
| 2 columns, S3, Nested | DuckDB | 26.0 |  | 34.3 | 88.2 |  |
| 2 columns, S3, Nested | disco-parquet, low memory | 5.3 |  | 8.8 | 41.1 |  |
| 2 columns, S3 +20 ms, Nested | disco-parquet | 48.4 |  | 8.8 | 42.7 | yes |
| 2 columns, S3 +20 ms, Nested | PyArrow | 155.0 |  | 14.1 | 89.5 |  |
| 2 columns, S3 +20 ms, Nested | arro3 | 252.6 |  | 107.8 | 245.7 |  |
| 2 columns, S3 +20 ms, Nested | DuckDB | 172.3 |  | 38.2 | 86.8 |  |
| 2 columns, S3 +20 ms, Nested | disco-parquet, low memory | 47.4 |  | 9.2 | 42.7 |  |
| Row group, Local file, Nested | disco-parquet | 8.4 |  | 17.2 | 53.1 | yes |
| Row group, Local file, Nested | PyArrow | 10.1 |  | 18.2 | 124.8 |  |
| Row group, Local file, Nested | DuckDB | 29.2 |  | 30.0 | 89.0 |  |
| Row group, Local file, Nested | disco-parquet, low memory | 16.0 |  | 16.0 | 42.0 |  |
| Row group, S3, Nested | disco-parquet | 13.3 |  | 20.2 | 73.3 | yes |
| Row group, S3, Nested | PyArrow | 14.9 |  | 20.2 | 141.7 |  |
| Row group, S3, Nested | DuckDB | 50.6 |  | 51.5 | 106.4 |  |
| Row group, S3, Nested | disco-parquet, low memory | 14.1 |  | 20.5 | 74.3 |  |
| Row group, S3 +20 ms, Nested | disco-parquet | 55.4 |  | 21.4 | 71.1 | yes |
| Row group, S3 +20 ms, Nested | PyArrow | 98.2 |  | 23.4 | 139.7 |  |
| Row group, S3 +20 ms, Nested | DuckDB | 238.6 |  | 54.4 | 105.2 |  |
| Row group, S3 +20 ms, Nested | disco-parquet, low memory | 55.7 |  | 21.4 | 80.4 |  |
| Read dataset, Local file, Nested | disco-parquet | 22.6 |  | 76.1 | 131.8 | yes |
| Read dataset, Local file, Nested | PyArrow | 24.8 |  | 84.9 | 261.1 |  |
| Read dataset, Local file, Nested | arro3 | 86.0 |  | 86.4 | 146.4 |  |
| Read dataset, Local file, Nested | DuckDB | 34.2 |  | 123.9 | 251.5 |  |
| Read dataset, Local file, Nested | disco-parquet, low memory | 21.1 |  | 75.2 | 132.4 |  |
| Read dataset, S3, Nested | disco-parquet | 36.2 |  | 88.7 | 162.6 | yes |
| Read dataset, S3, Nested | PyArrow | 42.9 |  | 101.3 | 264.4 |  |
| Read dataset, S3, Nested | arro3 | 69.2 |  | 128.5 | 201.6 |  |
| Read dataset, S3, Nested | DuckDB | 82.2 |  | 175.7 | 274.6 |  |
| Read dataset, S3, Nested | disco-parquet, low memory | 35.3 |  | 89.6 | 172.8 |  |
| Read dataset, S3 +20 ms, Nested | disco-parquet | 117.5 |  | 97.7 | 167.1 | yes |
| Read dataset, S3 +20 ms, Nested | PyArrow | 287.9 |  | 107.7 | 252.4 |  |
| Read dataset, S3 +20 ms, Nested | arro3 | 209.8 |  | 134.4 | 204.6 |  |
| Read dataset, S3 +20 ms, Nested | DuckDB | 263.5 |  | 177.6 | 268.1 |  |
| Read dataset, S3 +20 ms, Nested | disco-parquet, low memory | 116.6 |  | 91.9 | 176.1 |  |
| Small files, Local file, Nested | disco-parquet | 13.3 |  | 31.8 | 35.0 | yes |
| Small files, Local file, Nested | PyArrow | 23.3 |  | 73.6 | 82.2 |  |
| Small files, Local file, Nested | arro3 | 39.7 |  | 40.2 | 37.2 |  |
| Small files, Local file, Nested | DuckDB | 15.1 |  | 45.4 | 50.5 |  |
| Small files, Local file, Nested | disco-parquet, low memory | 12.6 |  | 31.1 | 36.1 |  |
| Small files, S3, Nested | disco-parquet | 48.0 |  | 53.1 | 54.4 | yes |
| Small files, S3, Nested | PyArrow | 88.8 |  | 140.0 | 89.8 |  |
| Small files, S3, Nested | arro3 | 70.0 |  | 81.0 | 41.8 | yes |
| Small files, S3, Nested | DuckDB | 90.5 |  | 122.9 | 98.6 |  |
| Small files, S3, Nested | disco-parquet, low memory | 52.8 |  | 56.3 | 42.7 |  |
| Small files, S3 +20 ms, Nested | disco-parquet | 107.9 |  | 51.3 | 55.1 | yes |
| Small files, S3 +20 ms, Nested | PyArrow | 1,306.3 |  | 169.7 | 72.9 |  |
| Small files, S3 +20 ms, Nested | arro3 | 179.9 |  | 82.2 | 42.5 | yes |
| Small files, S3 +20 ms, Nested | DuckDB | 442.8 |  | 125.5 | 96.8 |  |
| Small files, S3 +20 ms, Nested | disco-parquet, low memory | 148.9 |  | 54.8 | 43.6 |  |
| Stream dataset, Local file, Nested | disco-parquet | 24.9 | 5.5 | 71.8 | 75.6 | yes |
| Stream dataset, Local file, Nested | PyArrow | 28.5 | 15.3 | 90.9 | 231.0 |  |
| Stream dataset, Local file, Nested | arro3 | 71.5 | 8.8 | 71.5 | 45.3 | yes |
| Stream dataset, Local file, Nested | DuckDB | 37.3 | 26.6 | 123.5 | 222.8 |  |
| Stream dataset, Local file, Nested | disco-parquet, low memory | 63.5 | 7.9 | 63.5 | 43.3 |  |
| Stream dataset, S3, Nested | disco-parquet | 41.6 | 20.4 | 93.8 | 166.7 | yes |
| Stream dataset, S3, Nested | PyArrow | 41.4 | 19.8 | 99.7 | 230.5 | yes |
| Stream dataset, S3, Nested | DuckDB | 86.7 | 65.6 | 180.5 | 261.9 |  |
| Stream dataset, S3, Nested | disco-parquet, low memory | 61.8 | 8.3 | 88.4 | 88.0 |  |
| Stream dataset, S3 +20 ms, Nested | disco-parquet | 153.7 | 93.7 | 94.8 | 161.5 | yes |
| Stream dataset, S3 +20 ms, Nested | PyArrow | 253.9 | 158.5 | 109.1 | 204.4 |  |
| Stream dataset, S3 +20 ms, Nested | DuckDB | 273.9 | 251.0 | 181.5 | 258.2 |  |
| Stream dataset, S3 +20 ms, Nested | disco-parquet, low memory | 418.8 | 70.5 | 99.4 | 83.4 |  |
| Write file, Local file, Nested | disco-parquet | 29.8 |  | 90.9 | 52.3 | yes |
| Write file, Local file, Nested | PyArrow | 304.6 |  | 304.6 | 82.7 |  |
| Write file, Local file, Nested | arro3 | 227.0 |  | 226.8 | 39.0 | yes |
| Write file, Local file, Nested | DuckDB | 76.2 |  | 235.3 | 277.0 |  |
| Write file, Local file, Nested | disco-parquet, low memory | 30.2 |  | 91.8 | 55.7 |  |
| Write file, S3, Nested | disco-parquet | 84.5 |  | 132.2 | 81.3 | yes |
| Write file, S3, Nested | PyArrow | 333.7 |  | 319.1 | 94.1 |  |
| Write file, S3, Nested | arro3 | 302.9 |  | 279.9 | 95.2 |  |
| Write file, S3, Nested | DuckDB | 178.3 |  | 332.8 | 306.8 |  |
| Write file, S3, Nested | disco-parquet, low memory | 138.4 |  | 128.3 | 79.9 |  |
| Write file, S3 +20 ms, Nested | disco-parquet | 144.9 |  | 135.5 | 85.5 | yes |
| Write file, S3 +20 ms, Nested | PyArrow | 476.8 |  | 336.0 | 122.5 |  |
| Write file, S3 +20 ms, Nested | arro3 | 404.6 |  | 289.0 | 95.6 |  |
| Write file, S3 +20 ms, Nested | DuckDB | 356.9 |  | 326.0 | 305.0 |  |
| Write file, S3 +20 ms, Nested | disco-parquet, low memory | 261.0 |  | 130.2 | 75.5 |  |
| Write dataset, Local file, Nested | disco-parquet | 26.8 |  | 97.9 | 42.3 | yes |
| Write dataset, Local file, Nested | PyArrow | 111.3 |  | 416.6 | 317.7 |  |
| Write dataset, Local file, Nested | arro3 | 286.1 |  | 285.9 | 33.5 | yes |
| Write dataset, Local file, Nested | DuckDB | 74.4 |  | 207.3 | 149.0 |  |
| Write dataset, Local file, Nested | disco-parquet, low memory | 39.2 |  | 100.8 | 28.8 |  |
| Write dataset, S3, Nested | disco-parquet | 67.6 |  | 131.0 | 58.4 | yes |
| Write dataset, S3, Nested | PyArrow | 164.2 |  | 452.2 | 390.4 |  |
| Write dataset, S3, Nested | arro3 | 450.0 |  | 328.8 | 48.9 | yes |
| Write dataset, S3, Nested | DuckDB | 149.4 |  | 298.8 | 212.9 |  |
| Write dataset, S3, Nested | disco-parquet, low memory | 139.9 |  | 129.9 | 38.7 |  |
| Write dataset, S3 +20 ms, Nested | disco-parquet | 110.4 |  | 128.8 | 55.9 | yes |
| Write dataset, S3 +20 ms, Nested | PyArrow | 414.6 |  | 451.5 | 388.0 |  |
| Write dataset, S3 +20 ms, Nested | arro3 | 1,002.8 |  | 351.4 | 48.9 | yes |
| Write dataset, S3 +20 ms, Nested | DuckDB | 233.4 |  | 304.3 | 227.6 |  |
| Write dataset, S3 +20 ms, Nested | disco-parquet, low memory | 315.8 |  | 140.5 | 37.3 |  |
| Read file, Local file, 16k-row groups | disco-parquet | 36.3 |  | 126.4 | 198.2 | yes |
| Read file, Local file, 16k-row groups | PyArrow | 56.6 |  | 211.2 | 508.9 |  |
| Read file, Local file, 16k-row groups | arro3 | 135.2 |  | 135.1 | 166.3 | yes |
| Read file, Local file, 16k-row groups | DuckDB | 58.1 |  | 210.6 | 233.9 |  |
| Read file, Local file, 16k-row groups | disco-parquet, low memory | 120.1 |  | 120.0 | 179.2 |  |
| Read file, S3 +20 ms, 16k-row groups | disco-parquet | 161.5 |  | 157.8 | 232.3 | yes |
| Read file, S3 +20 ms, 16k-row groups | PyArrow | 243.8 |  | 228.9 | 525.5 |  |
| Read file, S3 +20 ms, 16k-row groups | arro3 | 2,882.1 |  | 197.5 | 206.7 | yes |
| Read file, S3 +20 ms, 16k-row groups | DuckDB | 339.7 |  | 275.3 | 294.1 |  |
| Read file, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 256.8 |  | 166.7 | 201.2 |  |
| Stream file, Local file, 16k-row groups | disco-parquet | 58.7 | 2.4 | 119.3 | 33.7 | yes |
| Stream file, Local file, 16k-row groups | PyArrow | 73.6 | 7.1 | 165.3 | 219.7 |  |
| Stream file, Local file, 16k-row groups | arro3 | 120.6 | 4.2 | 120.6 | 22.6 | yes |
| Stream file, Local file, 16k-row groups | DuckDB | 57.1 | 10.3 | 198.1 | 73.9 | yes |
| Stream file, Local file, 16k-row groups | disco-parquet, low memory | 108.1 | 3.8 | 108.1 | 22.4 |  |
| Stream file, S3 +20 ms, 16k-row groups | disco-parquet | 163.0 | 76.8 | 155.6 | 66.8 | yes |
| Stream file, S3 +20 ms, 16k-row groups | PyArrow | 241.1 | 120.2 | 181.9 | 218.4 |  |
| Stream file, S3 +20 ms, 16k-row groups | DuckDB | 375.7 | 158.1 | 272.1 | 126.1 |  |
| Stream file, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 495.8 | 67.4 | 177.0 | 42.4 |  |
| Metadata, Local file, 16k-row groups | disco-parquet | 0.4 |  | 0.4 | 6.9 |  |
| Metadata, Local file, 16k-row groups | PyArrow | 0.7 |  | 0.7 | 3.4 | yes |
| Metadata, Local file, 16k-row groups | arro3 | 0.4 |  | 0.4 | 5.7 | yes |
| Metadata, Local file, 16k-row groups | DuckDB | 5.4 |  | 5.4 | 4.0 |  |
| Metadata, Local file, 16k-row groups | disco-parquet, low memory | 0.4 |  | 0.4 | 6.9 |  |
| Metadata, S3 +20 ms, 16k-row groups | disco-parquet | 42.1 |  | 0.9 | 12.6 | yes |
| Metadata, S3 +20 ms, 16k-row groups | PyArrow | 84.5 |  | 1.8 | 12.1 | yes |
| Metadata, S3 +20 ms, 16k-row groups | arro3 | 89.8 |  | 7.7 | 9.7 | yes |
| Metadata, S3 +20 ms, 16k-row groups | DuckDB | 122.2 |  | 21.1 | 51.9 |  |
| Metadata, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 42.2 |  | 1.0 | 12.6 |  |
| 2 columns, Local file, 16k-row groups | disco-parquet | 8.7 |  | 23.2 | 59.9 | yes |
| 2 columns, Local file, 16k-row groups | PyArrow | 17.6 |  | 44.9 | 168.9 |  |
| 2 columns, Local file, 16k-row groups | arro3 | 137.6 |  | 137.6 | 166.7 |  |
| 2 columns, Local file, 16k-row groups | DuckDB | 17.6 |  | 52.2 | 75.3 |  |
| 2 columns, Local file, 16k-row groups | disco-parquet, low memory | 19.8 |  | 19.8 | 65.9 |  |
| 2 columns, S3 +20 ms, 16k-row groups | disco-parquet | 117.9 |  | 42.4 | 105.7 | yes |
| 2 columns, S3 +20 ms, 16k-row groups | PyArrow | 857.5 |  | 114.9 | 147.5 |  |
| 2 columns, S3 +20 ms, 16k-row groups | arro3 | 2,879.3 |  | 201.8 | 225.0 |  |
| 2 columns, S3 +20 ms, 16k-row groups | DuckDB | 357.9 |  | 97.8 | 130.5 |  |
| 2 columns, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 152.0 |  | 47.0 | 96.5 |  |
| Row group, Local file, 16k-row groups | disco-parquet | 0.6 |  | 0.6 | 9.2 | yes |
| Row group, Local file, 16k-row groups | PyArrow | 1.2 |  | 1.4 | 17.6 |  |
| Row group, Local file, 16k-row groups | DuckDB | 15.5 |  | 17.6 | 12.3 |  |
| Row group, Local file, 16k-row groups | disco-parquet, low memory | 0.6 |  | 0.6 | 9.1 |  |
| Row group, S3 +20 ms, 16k-row groups | disco-parquet | 63.5 |  | 1.7 | 14.7 | yes |
| Row group, S3 +20 ms, 16k-row groups | PyArrow | 105.6 |  | 2.8 | 24.4 |  |
| Row group, S3 +20 ms, 16k-row groups | DuckDB | 196.7 |  | 35.6 | 56.8 |  |
| Row group, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 63.7 |  | 1.6 | 14.7 |  |
| Read dataset, Local file, 16k-row groups | disco-parquet | 34.4 |  | 128.4 | 174.0 | yes |
| Read dataset, Local file, 16k-row groups | PyArrow | 55.7 |  | 208.1 | 354.9 |  |
| Read dataset, Local file, 16k-row groups | arro3 | 138.9 |  | 139.5 | 164.5 | yes |
| Read dataset, Local file, 16k-row groups | DuckDB | 54.1 |  | 205.1 | 244.8 |  |
| Read dataset, Local file, 16k-row groups | disco-parquet, low memory | 34.5 |  | 130.2 | 174.3 |  |
| Read dataset, S3 +20 ms, 16k-row groups | disco-parquet | 246.2 |  | 168.1 | 197.6 | yes |
| Read dataset, S3 +20 ms, 16k-row groups | PyArrow | 318.3 |  | 235.8 | 392.9 |  |
| Read dataset, S3 +20 ms, 16k-row groups | arro3 | 553.6 |  | 228.1 | 213.3 |  |
| Read dataset, S3 +20 ms, 16k-row groups | DuckDB | 394.1 |  | 276.5 | 300.8 |  |
| Read dataset, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 284.4 |  | 168.7 | 197.0 |  |
| Small files, Local file, 16k-row groups | disco-parquet | 9.0 |  | 20.2 | 23.8 | yes |
| Small files, Local file, 16k-row groups | PyArrow | 19.2 |  | 59.1 | 30.0 |  |
| Small files, Local file, 16k-row groups | arro3 | 23.1 |  | 23.5 | 25.3 |  |
| Small files, Local file, 16k-row groups | DuckDB | 10.2 |  | 29.5 | 26.6 |  |
| Small files, Local file, 16k-row groups | disco-parquet, low memory | 8.2 |  | 19.7 | 22.6 |  |
| Small files, S3 +20 ms, 16k-row groups | disco-parquet | 52.4 |  | 22.0 | 36.8 | yes |
| Small files, S3 +20 ms, 16k-row groups | PyArrow | 1,268.0 |  | 136.7 | 38.5 |  |
| Small files, S3 +20 ms, 16k-row groups | arro3 | 171.7 |  | 63.2 | 28.8 | yes |
| Small files, S3 +20 ms, 16k-row groups | DuckDB | 436.3 |  | 94.6 | 75.4 |  |
| Small files, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 114.9 |  | 26.8 | 26.9 |  |
| Stream dataset, Local file, 16k-row groups | disco-parquet | 53.4 | 2.2 | 118.7 | 46.3 | yes |
| Stream dataset, Local file, 16k-row groups | PyArrow | 55.9 | 18.1 | 205.7 | 294.3 |  |
| Stream dataset, Local file, 16k-row groups | arro3 | 121.4 | 4.2 | 121.4 | 21.2 | yes |
| Stream dataset, Local file, 16k-row groups | DuckDB | 54.6 | 8.4 | 199.5 | 76.5 |  |
| Stream dataset, Local file, 16k-row groups | disco-parquet, low memory | 107.9 | 3.6 | 107.9 | 22.6 |  |
| Stream dataset, S3 +20 ms, 16k-row groups | disco-parquet | 331.0 | 73.6 | 175.6 | 97.4 | yes |
| Stream dataset, S3 +20 ms, 16k-row groups | PyArrow | 271.4 | 161.2 | 227.7 | 284.7 | yes |
| Stream dataset, S3 +20 ms, 16k-row groups | DuckDB | 387.8 | 193.6 | 266.9 | 132.6 |  |
| Stream dataset, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 669.4 | 66.0 | 180.7 | 39.0 |  |
| Write file, Local file, 16k-row groups | disco-parquet | 92.9 |  | 275.4 | 16.5 | yes |
| Write file, Local file, 16k-row groups | PyArrow | 589.1 |  | 589.0 | 23.4 |  |
| Write file, Local file, 16k-row groups | arro3 | 508.2 |  | 508.2 | 11.2 | yes |
| Write file, Local file, 16k-row groups | DuckDB | 127.3 |  | 431.2 | 114.2 |  |
| Write file, Local file, 16k-row groups | disco-parquet, low memory | 92.6 |  | 274.8 | 16.5 |  |
| Write file, S3 +20 ms, 16k-row groups | disco-parquet | 218.8 |  | 309.5 | 53.6 | yes |
| Write file, S3 +20 ms, 16k-row groups | PyArrow | 724.3 |  | 603.1 | 86.5 |  |
| Write file, S3 +20 ms, 16k-row groups | arro3 | 752.1 |  | 610.2 | 110.6 |  |
| Write file, S3 +20 ms, 16k-row groups | DuckDB | 302.3 |  | 517.1 | 254.2 |  |
| Write file, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 375.4 |  | 307.5 | 30.7 |  |
| Write dataset, Local file, 16k-row groups | disco-parquet | 82.3 |  | 275.4 | 18.4 | yes |
| Write dataset, Local file, 16k-row groups | PyArrow | 169.6 |  | 619.3 | 221.4 |  |
| Write dataset, Local file, 16k-row groups | arro3 | 548.2 |  | 548.2 | 9.8 | yes |
| Write dataset, Local file, 16k-row groups | DuckDB | 108.5 |  | 418.7 | 39.8 |  |
| Write dataset, Local file, 16k-row groups | disco-parquet, low memory | 97.1 |  | 278.2 | 17.1 |  |
| Write dataset, S3 +20 ms, 16k-row groups | disco-parquet | 157.9 |  | 312.7 | 50.7 | yes |
| Write dataset, S3 +20 ms, 16k-row groups | PyArrow | 521.2 |  | 677.4 | 415.1 |  |
| Write dataset, S3 +20 ms, 16k-row groups | arro3 | 1,219.6 |  | 580.8 | 44.0 | yes |
| Write dataset, S3 +20 ms, 16k-row groups | DuckDB | 320.3 |  | 500.1 | 173.7 |  |
| Write dataset, S3 +20 ms, 16k-row groups | disco-parquet, low memory | 388.3 |  | 314.7 | 31.0 |  |
| Read file, Local file, 1M-row groups | disco-parquet | 31.9 |  | 116.9 | 202.5 | yes |
| Read file, Local file, 1M-row groups | PyArrow | 50.5 |  | 153.6 | 402.2 |  |
| Read file, Local file, 1M-row groups | arro3 | 116.2 |  | 116.2 | 191.4 | yes |
| Read file, Local file, 1M-row groups | DuckDB | 99.5 |  | 191.4 | 313.1 |  |
| Read file, Local file, 1M-row groups | disco-parquet, low memory | 105.6 |  | 105.6 | 189.6 |  |
| Read file, S3 +20 ms, 1M-row groups | disco-parquet | 128.9 |  | 149.3 | 307.1 | yes |
| Read file, S3 +20 ms, 1M-row groups | PyArrow | 231.5 |  | 168.1 | 437.5 |  |
| Read file, S3 +20 ms, 1M-row groups | arro3 | 285.2 |  | 169.1 | 488.8 |  |
| Read file, S3 +20 ms, 1M-row groups | DuckDB | 301.9 |  | 242.8 | 341.5 |  |
| Read file, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 125.0 |  | 145.5 | 308.0 |  |
| Stream file, Local file, 1M-row groups | disco-parquet | 52.4 | 2.5 | 106.9 | 48.0 | yes |
| Stream file, Local file, 1M-row groups | PyArrow | 65.9 | 12.3 | 143.8 | 242.8 |  |
| Stream file, Local file, 1M-row groups | arro3 | 107.3 | 6.3 | 107.3 | 30.7 | yes |
| Stream file, Local file, 1M-row groups | DuckDB | 176.1 | 20.6 | 200.6 | 196.2 |  |
| Stream file, Local file, 1M-row groups | disco-parquet, low memory | 94.8 | 5.8 | 94.8 | 31.0 |  |
| Stream file, S3 +20 ms, 1M-row groups | disco-parquet | 143.3 | 94.7 | 127.4 | 135.6 | yes |
| Stream file, S3 +20 ms, 1M-row groups | PyArrow | 215.2 | 136.4 | 159.7 | 247.8 |  |
| Stream file, S3 +20 ms, 1M-row groups | DuckDB | 372.0 | 214.6 | 246.1 | 206.0 |  |
| Stream file, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 143.2 | 94.6 | 130.3 | 135.9 |  |
| Metadata, Local file, 1M-row groups | disco-parquet | 0.1 |  | 0.1 | 6.4 | yes |
| Metadata, Local file, 1M-row groups | PyArrow | 0.2 |  | 0.2 | 2.6 | yes |
| Metadata, Local file, 1M-row groups | arro3 | 0.1 |  | 0.1 | 5.2 | yes |
| Metadata, Local file, 1M-row groups | DuckDB | 1.7 |  | 1.7 | 3.7 |  |
| Metadata, Local file, 1M-row groups | disco-parquet, low memory | 0.1 |  | 0.1 | 6.4 |  |
| Metadata, S3 +20 ms, 1M-row groups | disco-parquet | 21.2 |  | 0.5 | 12.3 | yes |
| Metadata, S3 +20 ms, 1M-row groups | PyArrow | 63.3 |  | 1.1 | 11.6 | yes |
| Metadata, S3 +20 ms, 1M-row groups | arro3 | 86.4 |  | 4.0 | 9.2 | yes |
| Metadata, S3 +20 ms, 1M-row groups | DuckDB | 122.9 |  | 21.2 | 51.1 |  |
| Metadata, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 21.1 |  | 0.5 | 12.3 |  |
| 2 columns, Local file, 1M-row groups | disco-parquet | 9.5 |  | 18.3 | 60.2 | yes |
| 2 columns, Local file, 1M-row groups | PyArrow | 12.3 |  | 25.5 | 178.1 |  |
| 2 columns, Local file, 1M-row groups | arro3 | 116.2 |  | 116.2 | 189.3 |  |
| 2 columns, Local file, 1M-row groups | DuckDB | 21.0 |  | 39.2 | 104.3 |  |
| 2 columns, Local file, 1M-row groups | disco-parquet, low memory | 16.7 |  | 16.7 | 61.6 |  |
| 2 columns, S3 +20 ms, 1M-row groups | disco-parquet | 60.2 |  | 24.9 | 113.6 | yes |
| 2 columns, S3 +20 ms, 1M-row groups | PyArrow | 163.6 |  | 34.2 | 187.6 |  |
| 2 columns, S3 +20 ms, 1M-row groups | arro3 | 296.4 |  | 180.7 | 499.4 |  |
| 2 columns, S3 +20 ms, 1M-row groups | DuckDB | 194.4 |  | 67.5 | 129.5 |  |
| 2 columns, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 60.5 |  | 25.6 | 99.0 |  |
| Row group, Local file, 1M-row groups | disco-parquet | 26.5 |  | 54.7 | 106.8 | yes |
| Row group, Local file, 1M-row groups | PyArrow | 33.0 |  | 75.9 | 248.9 |  |
| Row group, Local file, 1M-row groups | DuckDB | 105.8 |  | 106.1 | 214.8 |  |
| Row group, Local file, 1M-row groups | disco-parquet, low memory | 56.3 |  | 56.3 | 91.1 |  |
| Row group, S3 +20 ms, 1M-row groups | disco-parquet | 92.9 |  | 66.6 | 174.1 | yes |
| Row group, S3 +20 ms, 1M-row groups | PyArrow | 150.6 |  | 82.1 | 267.9 |  |
| Row group, S3 +20 ms, 1M-row groups | DuckDB | 338.9 |  | 141.1 | 196.2 |  |
| Row group, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 94.6 |  | 69.7 | 162.2 |  |
| Read dataset, Local file, 1M-row groups | disco-parquet | 33.8 |  | 119.7 | 192.3 | yes |
| Read dataset, Local file, 1M-row groups | PyArrow | 43.8 |  | 159.3 | 342.9 |  |
| Read dataset, Local file, 1M-row groups | arro3 | 145.9 |  | 146.4 | 210.6 |  |
| Read dataset, Local file, 1M-row groups | DuckDB | 61.3 |  | 229.4 | 400.5 |  |
| Read dataset, Local file, 1M-row groups | disco-parquet, low memory | 34.8 |  | 124.3 | 188.2 |  |
| Read dataset, S3 +20 ms, 1M-row groups | disco-parquet | 149.8 |  | 150.3 | 241.8 | yes |
| Read dataset, S3 +20 ms, 1M-row groups | PyArrow | 311.9 |  | 186.6 | 324.0 |  |
| Read dataset, S3 +20 ms, 1M-row groups | arro3 | 264.1 |  | 218.2 | 329.1 |  |
| Read dataset, S3 +20 ms, 1M-row groups | DuckDB | 318.7 |  | 288.5 | 383.1 |  |
| Read dataset, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 144.4 |  | 150.4 | 251.3 |  |
| Small files, Local file, 1M-row groups | disco-parquet | 9.4 |  | 19.8 | 26.6 | yes |
| Small files, Local file, 1M-row groups | PyArrow | 19.7 |  | 59.9 | 30.1 |  |
| Small files, Local file, 1M-row groups | arro3 | 23.3 |  | 23.7 | 28.5 |  |
| Small files, Local file, 1M-row groups | DuckDB | 10.7 |  | 30.1 | 27.4 |  |
| Small files, Local file, 1M-row groups | disco-parquet, low memory | 8.7 |  | 20.2 | 24.2 |  |
| Small files, S3 +20 ms, 1M-row groups | disco-parquet | 53.3 |  | 24.5 | 36.4 | yes |
| Small files, S3 +20 ms, 1M-row groups | PyArrow | 1,286.5 |  | 155.1 | 38.0 |  |
| Small files, S3 +20 ms, 1M-row groups | arro3 | 174.8 |  | 64.3 | 29.1 | yes |
| Small files, S3 +20 ms, 1M-row groups | DuckDB | 441.6 |  | 99.5 | 76.2 |  |
| Small files, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 115.9 |  | 26.7 | 27.2 |  |
| Stream dataset, Local file, 1M-row groups | disco-parquet | 49.9 | 3.7 | 118.4 | 61.5 | yes |
| Stream dataset, Local file, 1M-row groups | PyArrow | 45.2 | 21.5 | 160.9 | 275.0 | yes |
| Stream dataset, Local file, 1M-row groups | arro3 | 115.0 | 6.0 | 115.0 | 29.5 | yes |
| Stream dataset, Local file, 1M-row groups | DuckDB | 136.8 | 19.3 | 217.2 | 276.7 |  |
| Stream dataset, Local file, 1M-row groups | disco-parquet, low memory | 105.2 | 5.5 | 105.2 | 30.1 |  |
| Stream dataset, S3 +20 ms, 1M-row groups | disco-parquet | 191.2 | 102.4 | 149.4 | 154.8 | yes |
| Stream dataset, S3 +20 ms, 1M-row groups | PyArrow | 280.4 | 162.3 | 186.5 | 253.8 |  |
| Stream dataset, S3 +20 ms, 1M-row groups | DuckDB | 375.5 | 254.3 | 283.9 | 277.9 |  |
| Stream dataset, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 447.7 | 70.2 | 148.8 | 77.4 |  |
| Write file, Local file, 1M-row groups | disco-parquet | 79.2 |  | 228.7 | 130.3 | yes |
| Write file, Local file, 1M-row groups | PyArrow | 300.7 |  | 300.6 | 58.6 | yes |
| Write file, Local file, 1M-row groups | arro3 | 284.1 |  | 284.0 | 62.1 | yes |
| Write file, Local file, 1M-row groups | DuckDB | 490.9 |  | 552.9 | 706.9 |  |
| Write file, Local file, 1M-row groups | disco-parquet, low memory | 81.0 |  | 228.5 | 150.0 |  |
| Write file, S3 +20 ms, 1M-row groups | disco-parquet | 207.1 |  | 274.0 | 183.0 | yes |
| Write file, S3 +20 ms, 1M-row groups | PyArrow | 457.9 |  | 337.7 | 124.7 | yes |
| Write file, S3 +20 ms, 1M-row groups | arro3 | 516.2 |  | 365.4 | 144.5 |  |
| Write file, S3 +20 ms, 1M-row groups | DuckDB | 710.7 |  | 703.6 | 580.5 |  |
| Write file, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 375.4 |  | 273.8 | 162.4 |  |
| Write dataset, Local file, 1M-row groups | disco-parquet | 58.1 |  | 209.3 | 52.9 | yes |
| Write dataset, Local file, 1M-row groups | PyArrow | 203.3 |  | 761.6 | 288.3 |  |
| Write dataset, Local file, 1M-row groups | arro3 | 440.6 |  | 440.1 | 32.2 | yes |
| Write dataset, Local file, 1M-row groups | DuckDB | 171.3 |  | 478.0 | 229.6 |  |
| Write dataset, Local file, 1M-row groups | disco-parquet, low memory | 113.5 |  | 209.6 | 39.3 |  |
| Write dataset, S3 +20 ms, 1M-row groups | disco-parquet | 148.7 |  | 254.9 | 81.0 | yes |
| Write dataset, S3 +20 ms, 1M-row groups | PyArrow | 562.7 |  | 802.1 | 403.9 |  |
| Write dataset, S3 +20 ms, 1M-row groups | arro3 | 1,239.0 |  | 540.6 | 57.4 | yes |
| Write dataset, S3 +20 ms, 1M-row groups | DuckDB | 363.6 |  | 604.0 | 326.1 |  |
| Write dataset, S3 +20 ms, 1M-row groups | disco-parquet, low memory | 427.1 |  | 262.6 | 53.7 |  |
| Read file, Local file, 1 CPU | disco-parquet | 124.9 |  | 124.9 | 198.9 | yes |
| Read file, Local file, 1 CPU | PyArrow | 170.6 |  | 170.6 | 350.4 |  |
| Read file, Local file, 1 CPU | arro3 | 137.8 |  | 137.8 | 204.0 |  |
| Read file, Local file, 1 CPU | DuckDB | 237.5 |  | 237.5 | 416.4 |  |
| Read file, Local file, 1 CPU | disco-parquet, low memory | 125.7 |  | 125.7 | 202.8 |  |
| Read file, S3 +20 ms, 1 CPU | disco-parquet | 208.7 |  | 143.5 | 224.6 | yes |
| Read file, S3 +20 ms, 1 CPU | PyArrow | 317.5 |  | 189.5 | 333.6 |  |
| Read file, S3 +20 ms, 1 CPU | arro3 | 580.6 |  | 154.9 | 189.9 | yes |
| Read file, S3 +20 ms, 1 CPU | DuckDB | 420.7 |  | 289.6 | 408.8 |  |
| Read file, S3 +20 ms, 1 CPU | disco-parquet, low memory | 199.9 |  | 139.6 | 227.7 |  |
| Stream file, Local file, 1 CPU | disco-parquet | 111.4 | 7.6 | 111.4 | 37.1 | yes |
| Stream file, Local file, 1 CPU | PyArrow | 157.6 | 12.1 | 157.6 | 216.8 |  |
| Stream file, Local file, 1 CPU | arro3 | 122.4 | 5.7 | 122.4 | 31.0 | yes |
| Stream file, Local file, 1 CPU | DuckDB | 224.4 | 58.7 | 224.4 | 306.0 |  |
| Stream file, Local file, 1 CPU | disco-parquet, low memory | 110.8 | 5.4 | 110.8 | 30.2 |  |
| Stream file, S3 +20 ms, 1 CPU | disco-parquet | 217.4 | 76.6 | 130.5 | 87.8 | yes |
| Stream file, S3 +20 ms, 1 CPU | PyArrow | 318.5 | 109.2 | 180.4 | 225.7 |  |
| Stream file, S3 +20 ms, 1 CPU | DuckDB | 417.2 | 235.0 | 282.5 | 291.2 |  |
| Stream file, S3 +20 ms, 1 CPU | disco-parquet, low memory | 289.3 | 53.0 | 116.9 | 49.7 |  |
| Metadata, Local file, 1 CPU | disco-parquet | 0.1 |  | 0.1 | 6.5 | yes |
| Metadata, Local file, 1 CPU | PyArrow | 0.3 |  | 0.3 | 2.7 | yes |
| Metadata, Local file, 1 CPU | arro3 | 0.2 |  | 0.2 | 5.2 | yes |
| Metadata, Local file, 1 CPU | DuckDB | 2.1 |  | 2.1 | 3.8 |  |
| Metadata, Local file, 1 CPU | disco-parquet, low memory | 0.1 |  | 0.1 | 6.4 |  |
| Metadata, S3 +20 ms, 1 CPU | disco-parquet | 21.1 |  | 0.5 | 12.2 | yes |
| Metadata, S3 +20 ms, 1 CPU | PyArrow | 62.9 |  | 1.1 | 11.5 | yes |
| Metadata, S3 +20 ms, 1 CPU | arro3 | 86.3 |  | 4.2 | 9.2 | yes |
| Metadata, S3 +20 ms, 1 CPU | DuckDB | 121.1 |  | 17.6 | 51.2 |  |
| Metadata, S3 +20 ms, 1 CPU | disco-parquet, low memory | 21.2 |  | 0.4 | 12.2 |  |
| 2 columns, Local file, 1 CPU | disco-parquet | 21.2 |  | 21.2 | 62.0 | yes |
| 2 columns, Local file, 1 CPU | PyArrow | 26.2 |  | 26.2 | 100.1 |  |
| 2 columns, Local file, 1 CPU | arro3 | 137.0 |  | 137.0 | 199.3 |  |
| 2 columns, Local file, 1 CPU | DuckDB | 52.9 |  | 52.9 | 136.1 |  |
| 2 columns, Local file, 1 CPU | disco-parquet, low memory | 22.3 |  | 22.3 | 62.0 |  |
| 2 columns, S3 +20 ms, 1 CPU | disco-parquet | 90.3 |  | 26.9 | 84.9 | yes |
| 2 columns, S3 +20 ms, 1 CPU | PyArrow | 224.9 |  | 41.9 | 134.0 |  |
| 2 columns, S3 +20 ms, 1 CPU | arro3 | 594.8 |  | 159.4 | 193.8 |  |
| 2 columns, S3 +20 ms, 1 CPU | DuckDB | 225.1 |  | 77.6 | 155.3 |  |
| 2 columns, S3 +20 ms, 1 CPU | disco-parquet, low memory | 92.2 |  | 27.0 | 88.8 |  |
| Row group, Local file, 1 CPU | disco-parquet | 2.4 |  | 2.4 | 13.7 | yes |
| Row group, Local file, 1 CPU | PyArrow | 3.3 |  | 3.3 | 22.8 |  |
| Row group, Local file, 1 CPU | DuckDB | 9.3 |  | 9.3 | 23.4 |  |
| Row group, Local file, 1 CPU | disco-parquet, low memory | 2.6 |  | 2.6 | 13.7 |  |
| Row group, S3 +20 ms, 1 CPU | disco-parquet | 45.1 |  | 3.2 | 20.4 | yes |
| Row group, S3 +20 ms, 1 CPU | PyArrow | 88.1 |  | 4.9 | 31.6 |  |
| Row group, S3 +20 ms, 1 CPU | DuckDB | 193.3 |  | 27.6 | 64.7 |  |
| Row group, S3 +20 ms, 1 CPU | disco-parquet, low memory | 45.7 |  | 3.5 | 20.8 |  |
| Read dataset, Local file, 1 CPU | disco-parquet | 127.2 |  | 127.2 | 187.3 | yes |
| Read dataset, Local file, 1 CPU | PyArrow | 170.8 |  | 170.8 | 262.9 |  |
| Read dataset, Local file, 1 CPU | arro3 | 152.3 |  | 152.2 | 200.3 |  |
| Read dataset, Local file, 1 CPU | DuckDB | 238.3 |  | 238.3 | 398.4 |  |
| Read dataset, Local file, 1 CPU | disco-parquet, low memory | 130.2 |  | 130.2 | 238.2 |  |
| Read dataset, S3 +20 ms, 1 CPU | disco-parquet | 220.4 |  | 141.9 | 214.7 | yes |
| Read dataset, S3 +20 ms, 1 CPU | PyArrow | 381.6 |  | 192.7 | 270.0 |  |
| Read dataset, S3 +20 ms, 1 CPU | arro3 | 347.9 |  | 207.7 | 233.7 |  |
| Read dataset, S3 +20 ms, 1 CPU | DuckDB | 441.1 |  | 295.4 | 410.3 |  |
| Read dataset, S3 +20 ms, 1 CPU | disco-parquet, low memory | 219.0 |  | 137.7 | 211.3 |  |
| Small files, Local file, 1 CPU | disco-parquet | 14.2 |  | 14.2 | 19.1 | yes |
| Small files, Local file, 1 CPU | PyArrow | 34.6 |  | 34.6 | 25.5 |  |
| Small files, Local file, 1 CPU | arro3 | 22.6 |  | 22.6 | 29.3 |  |
| Small files, Local file, 1 CPU | DuckDB | 23.7 |  | 23.7 | 30.8 |  |
| Small files, Local file, 1 CPU | disco-parquet, low memory | 14.1 |  | 14.1 | 20.5 |  |
| Small files, S3 +20 ms, 1 CPU | disco-parquet | 58.7 |  | 17.4 | 31.6 | yes |
| Small files, S3 +20 ms, 1 CPU | PyArrow | 1,320.8 |  | 106.2 | 33.8 |  |
| Small files, S3 +20 ms, 1 CPU | arro3 | 169.4 |  | 43.1 | 28.0 | yes |
| Small files, S3 +20 ms, 1 CPU | DuckDB | 444.4 |  | 83.8 | 75.1 |  |
| Small files, S3 +20 ms, 1 CPU | disco-parquet, low memory | 112.4 |  | 20.1 | 24.3 |  |
| Stream dataset, Local file, 1 CPU | disco-parquet | 122.3 | 13.1 | 122.3 | 63.2 | yes |
| Stream dataset, Local file, 1 CPU | PyArrow | 169.1 | 19.5 | 169.1 | 228.8 |  |
| Stream dataset, Local file, 1 CPU | arro3 | 122.3 | 5.8 | 122.3 | 28.4 | yes |
| Stream dataset, Local file, 1 CPU | DuckDB | 234.2 | 61.6 | 234.2 | 325.9 |  |
| Stream dataset, Local file, 1 CPU | disco-parquet, low memory | 110.5 | 5.3 | 110.5 | 29.8 |  |
| Stream dataset, S3 +20 ms, 1 CPU | disco-parquet | 253.4 | 118.2 | 143.0 | 136.7 | yes |
| Stream dataset, S3 +20 ms, 1 CPU | PyArrow | 342.2 | 168.1 | 193.2 | 205.9 |  |
| Stream dataset, S3 +20 ms, 1 CPU | DuckDB | 437.6 | 248.2 | 279.8 | 309.1 |  |
| Stream dataset, S3 +20 ms, 1 CPU | disco-parquet, low memory | 510.0 | 73.7 | 133.5 | 50.5 |  |
| Write file, Local file, 1 CPU | disco-parquet | 209.4 |  | 209.4 | 18.7 | yes |
| Write file, Local file, 1 CPU | PyArrow | 656.1 |  | 656.0 | 72.9 |  |
| Write file, Local file, 1 CPU | arro3 | 544.8 |  | 544.8 | 27.2 |  |
| Write file, Local file, 1 CPU | DuckDB | 485.5 |  | 473.5 | 226.8 |  |
| Write file, Local file, 1 CPU | disco-parquet, low memory | 208.1 |  | 208.1 | 18.6 |  |
| Write file, S3 +20 ms, 1 CPU | disco-parquet | 341.7 |  | 259.6 | 66.1 | yes |
| Write file, S3 +20 ms, 1 CPU | PyArrow | 884.1 |  | 718.7 | 116.3 |  |
| Write file, S3 +20 ms, 1 CPU | arro3 | 811.5 |  | 642.4 | 123.0 |  |
| Write file, S3 +20 ms, 1 CPU | DuckDB | 723.6 |  | 589.2 | 333.8 |  |
| Write file, S3 +20 ms, 1 CPU | disco-parquet, low memory | 496.5 |  | 253.4 | 35.2 |  |
| Write dataset, Local file, 1 CPU | disco-parquet | 210.0 |  | 210.0 | 28.3 | yes |
| Write dataset, Local file, 1 CPU | PyArrow | 786.8 |  | 786.7 | 273.8 |  |
| Write dataset, Local file, 1 CPU | arro3 | 560.4 |  | 560.3 | 30.7 |  |
| Write dataset, Local file, 1 CPU | DuckDB | 451.9 |  | 451.9 | 128.1 |  |
| Write dataset, Local file, 1 CPU | disco-parquet, low memory | 208.4 |  | 208.4 | 20.3 |  |
| Write dataset, S3 +20 ms, 1 CPU | disco-parquet | 299.3 |  | 258.4 | 59.0 | yes |
| Write dataset, S3 +20 ms, 1 CPU | PyArrow | 1,129.7 |  | 854.2 | 401.3 |  |
| Write dataset, S3 +20 ms, 1 CPU | arro3 | 1,366.0 |  | 667.1 | 61.2 |  |
| Write dataset, S3 +20 ms, 1 CPU | DuckDB | 675.5 |  | 551.5 | 227.5 |  |
| Write dataset, S3 +20 ms, 1 CPU | disco-parquet, low memory | 504.0 |  | 241.1 | 29.7 |  |
| Read file, Local file, 2 CPUs | disco-parquet | 67.4 |  | 127.3 | 228.1 | yes |
| Read file, Local file, 2 CPUs | PyArrow | 88.5 |  | 175.4 | 390.6 |  |
| Read file, Local file, 2 CPUs | arro3 | 139.1 |  | 139.1 | 197.0 | yes |
| Read file, Local file, 2 CPUs | DuckDB | 125.6 |  | 239.9 | 397.0 |  |
| Read file, Local file, 2 CPUs | disco-parquet, low memory | 126.2 |  | 126.1 | 191.7 |  |
| Read file, S3 +20 ms, 2 CPUs | disco-parquet | 157.8 |  | 150.7 | 238.3 | yes |
| Read file, S3 +20 ms, 2 CPUs | PyArrow | 243.0 |  | 195.8 | 421.8 |  |
| Read file, S3 +20 ms, 2 CPUs | arro3 | 604.3 |  | 184.2 | 229.3 | yes |
| Read file, S3 +20 ms, 2 CPUs | DuckDB | 319.8 |  | 305.4 | 413.6 |  |
| Read file, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 175.8 |  | 158.1 | 238.9 |  |
| Stream file, Local file, 2 CPUs | disco-parquet | 74.7 | 3.5 | 123.8 | 38.8 | yes |
| Stream file, Local file, 2 CPUs | PyArrow | 123.1 | 10.1 | 167.5 | 208.9 |  |
| Stream file, Local file, 2 CPUs | arro3 | 125.1 | 5.9 | 125.1 | 30.7 | yes |
| Stream file, Local file, 2 CPUs | DuckDB | 140.6 | 32.1 | 227.4 | 300.6 |  |
| Stream file, Local file, 2 CPUs | disco-parquet, low memory | 110.3 | 5.4 | 110.3 | 31.0 |  |
| Stream file, S3 +20 ms, 2 CPUs | disco-parquet | 138.8 | 72.6 | 142.7 | 89.3 | yes |
| Stream file, S3 +20 ms, 2 CPUs | PyArrow | 272.5 | 103.1 | 180.8 | 249.7 |  |
| Stream file, S3 +20 ms, 2 CPUs | DuckDB | 351.4 | 228.9 | 300.4 | 293.4 |  |
| Stream file, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 256.2 | 51.0 | 149.0 | 59.8 |  |
| Metadata, Local file, 2 CPUs | disco-parquet | 0.1 |  | 0.1 | 6.4 | yes |
| Metadata, Local file, 2 CPUs | PyArrow | 0.3 |  | 0.3 | 2.7 | yes |
| Metadata, Local file, 2 CPUs | arro3 | 0.2 |  | 0.2 | 5.2 | yes |
| Metadata, Local file, 2 CPUs | DuckDB | 2.2 |  | 2.2 | 3.8 |  |
| Metadata, Local file, 2 CPUs | disco-parquet, low memory | 0.2 |  | 0.2 | 6.4 |  |
| Metadata, S3 +20 ms, 2 CPUs | disco-parquet | 21.4 |  | 0.6 | 12.2 | yes |
| Metadata, S3 +20 ms, 2 CPUs | PyArrow | 63.7 |  | 1.6 | 11.6 | yes |
| Metadata, S3 +20 ms, 2 CPUs | arro3 | 86.9 |  | 4.5 | 9.2 | yes |
| Metadata, S3 +20 ms, 2 CPUs | DuckDB | 123.0 |  | 20.7 | 51.1 |  |
| Metadata, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 21.8 |  | 0.6 | 12.2 |  |
| 2 columns, Local file, 2 CPUs | disco-parquet | 13.0 |  | 21.9 | 61.9 | yes |
| 2 columns, Local file, 2 CPUs | PyArrow | 16.3 |  | 27.8 | 130.2 |  |
| 2 columns, Local file, 2 CPUs | arro3 | 140.2 |  | 140.2 | 196.4 |  |
| 2 columns, Local file, 2 CPUs | DuckDB | 26.6 |  | 49.3 | 125.2 |  |
| 2 columns, Local file, 2 CPUs | disco-parquet, low memory | 23.2 |  | 23.2 | 60.4 |  |
| 2 columns, S3 +20 ms, 2 CPUs | disco-parquet | 85.0 |  | 30.6 | 87.8 | yes |
| 2 columns, S3 +20 ms, 2 CPUs | PyArrow | 225.3 |  | 46.8 | 134.0 |  |
| 2 columns, S3 +20 ms, 2 CPUs | arro3 | 604.2 |  | 187.4 | 237.9 |  |
| 2 columns, S3 +20 ms, 2 CPUs | DuckDB | 212.9 |  | 84.4 | 153.5 |  |
| 2 columns, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 86.6 |  | 30.0 | 92.7 |  |
| Row group, Local file, 2 CPUs | disco-parquet | 1.7 |  | 2.8 | 14.7 | yes |
| Row group, Local file, 2 CPUs | PyArrow | 3.6 |  | 4.2 | 44.8 |  |
| Row group, Local file, 2 CPUs | DuckDB | 10.1 |  | 10.9 | 28.6 |  |
| Row group, Local file, 2 CPUs | disco-parquet, low memory | 2.5 |  | 2.5 | 13.8 |  |
| Row group, S3 +20 ms, 2 CPUs | disco-parquet | 46.2 |  | 4.7 | 21.4 | yes |
| Row group, S3 +20 ms, 2 CPUs | PyArrow | 89.2 |  | 5.8 | 45.8 |  |
| Row group, S3 +20 ms, 2 CPUs | DuckDB | 200.4 |  | 34.0 | 64.5 |  |
| Row group, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 45.7 |  | 4.2 | 23.5 |  |
| Read dataset, Local file, 2 CPUs | disco-parquet | 67.9 |  | 130.7 | 194.6 | yes |
| Read dataset, Local file, 2 CPUs | PyArrow | 88.5 |  | 175.3 | 298.9 |  |
| Read dataset, Local file, 2 CPUs | arro3 | 153.5 |  | 154.1 | 223.4 |  |
| Read dataset, Local file, 2 CPUs | DuckDB | 126.3 |  | 235.0 | 411.8 |  |
| Read dataset, Local file, 2 CPUs | disco-parquet, low memory | 69.8 |  | 136.7 | 192.0 |  |
| Read dataset, S3 +20 ms, 2 CPUs | disco-parquet | 169.8 |  | 150.3 | 241.3 | yes |
| Read dataset, S3 +20 ms, 2 CPUs | PyArrow | 323.9 |  | 204.7 | 307.9 |  |
| Read dataset, S3 +20 ms, 2 CPUs | arro3 | 288.2 |  | 227.6 | 260.5 |  |
| Read dataset, S3 +20 ms, 2 CPUs | DuckDB | 344.7 |  | 300.7 | 404.5 |  |
| Read dataset, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 181.5 |  | 157.1 | 254.9 |  |
| Small files, Local file, 2 CPUs | disco-parquet | 13.7 |  | 19.5 | 21.4 | yes |
| Small files, Local file, 2 CPUs | PyArrow | 28.4 |  | 52.4 | 26.1 |  |
| Small files, Local file, 2 CPUs | arro3 | 23.7 |  | 23.9 | 26.5 |  |
| Small files, Local file, 2 CPUs | DuckDB | 16.1 |  | 27.4 | 30.7 |  |
| Small files, Local file, 2 CPUs | disco-parquet, low memory | 13.9 |  | 20.8 | 21.2 |  |
| Small files, S3 +20 ms, 2 CPUs | disco-parquet | 58.3 |  | 24.9 | 34.3 | yes |
| Small files, S3 +20 ms, 2 CPUs | PyArrow | 1,293.6 |  | 123.6 | 35.3 |  |
| Small files, S3 +20 ms, 2 CPUs | arro3 | 171.2 |  | 59.4 | 28.9 | yes |
| Small files, S3 +20 ms, 2 CPUs | DuckDB | 443.6 |  | 100.9 | 75.0 |  |
| Small files, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 114.9 |  | 27.2 | 25.3 |  |
| Stream dataset, Local file, 2 CPUs | disco-parquet | 82.3 | 6.8 | 119.4 | 52.2 | yes |
| Stream dataset, Local file, 2 CPUs | PyArrow | 86.8 | 42.4 | 172.2 | 235.1 |  |
| Stream dataset, Local file, 2 CPUs | arro3 | 123.1 | 6.0 | 123.1 | 28.7 | yes |
| Stream dataset, Local file, 2 CPUs | DuckDB | 136.7 | 31.1 | 230.2 | 297.3 |  |
| Stream dataset, Local file, 2 CPUs | disco-parquet, low memory | 114.3 | 5.7 | 114.3 | 30.5 |  |
| Stream dataset, S3 +20 ms, 2 CPUs | disco-parquet | 212.3 | 114.1 | 158.9 | 144.9 | yes |
| Stream dataset, S3 +20 ms, 2 CPUs | PyArrow | 304.4 | 167.7 | 202.8 | 202.0 |  |
| Stream dataset, S3 +20 ms, 2 CPUs | DuckDB | 358.0 | 238.0 | 291.9 | 300.8 |  |
| Stream dataset, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 462.6 | 71.1 | 150.5 | 63.0 |  |
| Write file, Local file, 2 CPUs | disco-parquet | 107.7 |  | 208.9 | 24.4 | yes |
| Write file, Local file, 2 CPUs | PyArrow | 704.2 |  | 704.1 | 72.7 |  |
| Write file, Local file, 2 CPUs | arro3 | 559.4 |  | 559.1 | 26.3 |  |
| Write file, Local file, 2 CPUs | DuckDB | 276.1 |  | 490.5 | 275.4 |  |
| Write file, Local file, 2 CPUs | disco-parquet, low memory | 107.3 |  | 210.5 | 25.1 |  |
| Write file, S3 +20 ms, 2 CPUs | disco-parquet | 244.2 |  | 261.3 | 68.3 | yes |
| Write file, S3 +20 ms, 2 CPUs | PyArrow | 883.1 |  | 758.2 | 116.3 |  |
| Write file, S3 +20 ms, 2 CPUs | arro3 | 775.6 |  | 631.2 | 123.0 |  |
| Write file, S3 +20 ms, 2 CPUs | DuckDB | 464.2 |  | 598.8 | 345.0 |  |
| Write file, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 389.3 |  | 249.8 | 39.5 |  |
| Write dataset, Local file, 2 CPUs | disco-parquet | 108.4 |  | 214.6 | 35.8 | yes |
| Write dataset, Local file, 2 CPUs | PyArrow | 391.6 |  | 774.3 | 274.5 |  |
| Write dataset, Local file, 2 CPUs | arro3 | 563.5 |  | 563.4 | 30.7 | yes |
| Write dataset, Local file, 2 CPUs | DuckDB | 236.0 |  | 435.2 | 125.6 |  |
| Write dataset, Local file, 2 CPUs | disco-parquet, low memory | 115.2 |  | 211.0 | 25.9 |  |
| Write dataset, S3 +20 ms, 2 CPUs | disco-parquet | 184.7 |  | 262.0 | 61.2 | yes |
| Write dataset, S3 +20 ms, 2 CPUs | PyArrow | 758.5 |  | 887.5 | 402.2 |  |
| Write dataset, S3 +20 ms, 2 CPUs | arro3 | 1,385.5 |  | 670.3 | 57.9 | yes |
| Write dataset, S3 +20 ms, 2 CPUs | DuckDB | 434.0 |  | 603.1 | 245.3 |  |
| Write dataset, S3 +20 ms, 2 CPUs | disco-parquet, low memory | 443.8 |  | 274.7 | 39.4 |  |
| Read file, S3 +100 ms | disco-parquet | 383.5 |  | 166.4 | 264.4 | yes |
| Read file, S3 +100 ms | PyArrow | 765.1 |  | 205.0 | 414.8 |  |
| Read file, S3 +100 ms | arro3 | 2,124.8 |  | 197.5 | 290.7 |  |
| Read file, S3 +100 ms | DuckDB | 898.1 |  | 299.9 | 411.1 |  |
| Read file, S3 +100 ms | disco-parquet, low memory | 383.6 |  | 167.6 | 271.2 |  |
| Stream file, S3 +100 ms | disco-parquet | 366.8 | 229.8 | 161.4 | 105.2 | yes |
| Stream file, S3 +100 ms | PyArrow | 714.5 | 421.7 | 199.9 | 265.7 |  |
| Stream file, S3 +100 ms | DuckDB | 941.0 | 749.9 | 294.2 | 292.7 |  |
| Stream file, S3 +100 ms | disco-parquet, low memory | 984.5 | 210.0 | 178.3 | 72.7 |  |
| Metadata, S3 +100 ms | disco-parquet | 101.9 |  | 0.8 | 12.3 | yes |
| Metadata, S3 +100 ms | PyArrow | 305.0 |  | 1.8 | 11.6 | yes |
| Metadata, S3 +100 ms | arro3 | 409.1 |  | 5.3 | 9.3 | yes |
| Metadata, S3 +100 ms | DuckDB | 525.2 |  | 22.1 | 51.3 |  |
| Metadata, S3 +100 ms | disco-parquet, low memory | 101.8 |  | 0.8 | 12.3 |  |
| 2 columns, S3 +100 ms | disco-parquet | 322.6 |  | 35.4 | 92.1 | yes |
| 2 columns, S3 +100 ms | PyArrow | 1,029.1 |  | 62.2 | 121.8 |  |
| 2 columns, S3 +100 ms | arro3 | 2,127.1 |  | 204.0 | 272.4 |  |
| 2 columns, S3 +100 ms | DuckDB | 849.3 |  | 89.5 | 152.3 |  |
| 2 columns, S3 +100 ms | disco-parquet, low memory | 324.0 |  | 37.1 | 91.9 |  |
| Row group, S3 +100 ms | disco-parquet | 206.4 |  | 5.2 | 24.4 | yes |
| Row group, S3 +100 ms | PyArrow | 410.2 |  | 7.5 | 61.6 |  |
| Row group, S3 +100 ms | DuckDB | 842.3 |  | 35.9 | 64.4 |  |
| Row group, S3 +100 ms | disco-parquet, low memory | 206.6 |  | 5.3 | 23.6 |  |
| Read dataset, S3 +100 ms | disco-parquet | 379.9 |  | 161.1 | 245.9 | yes |
| Read dataset, S3 +100 ms | PyArrow | 1,280.8 |  | 235.5 | 317.7 |  |
| Read dataset, S3 +100 ms | arro3 | 827.7 |  | 238.4 | 299.2 |  |
| Read dataset, S3 +100 ms | DuckDB | 1,096.7 |  | 314.0 | 398.9 |  |
| Read dataset, S3 +100 ms | disco-parquet, low memory | 386.7 |  | 169.5 | 240.1 |  |
| Small files, S3 +100 ms | disco-parquet | 214.0 |  | 26.2 | 37.2 | yes |
| Small files, S3 +100 ms | PyArrow | 5,959.6 |  | 197.1 | 36.6 |  |
| Small files, S3 +100 ms | arro3 | 652.1 |  | 67.8 | 28.7 | yes |
| Small files, S3 +100 ms | DuckDB | 1,974.2 |  | 121.6 | 74.8 |  |
| Small files, S3 +100 ms | disco-parquet, low memory | 516.9 |  | 31.4 | 26.9 |  |
| Stream dataset, S3 +100 ms | disco-parquet | 596.0 | 338.6 | 166.9 | 167.2 | yes |
| Stream dataset, S3 +100 ms | PyArrow | 1,084.1 | 842.6 | 223.4 | 228.7 |  |
| Stream dataset, S3 +100 ms | DuckDB | 1,124.2 | 964.1 | 301.7 | 295.2 |  |
| Stream dataset, S3 +100 ms | disco-parquet, low memory | 1,822.2 | 312.9 | 183.1 | 73.2 |  |
| Write file, S3 +100 ms | disco-parquet | 431.8 |  | 268.1 | 78.2 | yes |
| Write file, S3 +100 ms | PyArrow | 1,347.4 |  | 731.8 | 153.6 |  |
| Write file, S3 +100 ms | arro3 | 1,268.2 |  | 651.1 | 122.7 |  |
| Write file, S3 +100 ms | DuckDB | 777.3 |  | 598.0 | 343.9 |  |
| Write file, S3 +100 ms | disco-parquet, low memory | 930.4 |  | 273.3 | 46.1 |  |
| Write dataset, S3 +100 ms | disco-parquet | 310.9 |  | 267.6 | 68.7 | yes |
| Write dataset, S3 +100 ms | PyArrow | 1,776.0 |  | 828.8 | 441.6 |  |
| Write dataset, S3 +100 ms | arro3 | 3,436.5 |  | 700.3 | 59.3 | yes |
| Write dataset, S3 +100 ms | DuckDB | 779.9 |  | 559.4 | 247.1 |  |
| Write dataset, S3 +100 ms | disco-parquet, low memory | 1,038.6 |  | 280.3 | 42.6 |  |
| Read file, Python file +5 ms | disco-parquet | 68.8 |  | 154.9 | 318.2 | yes |
| Read file, Python file +5 ms | PyArrow | 72.2 |  | 186.2 | 501.2 |  |
| Read file, Python file +5 ms | disco-parquet, low memory | 211.2 |  | 125.0 | 214.1 |  |
| Read file, Python file +20 ms | disco-parquet | 117.7 |  | 152.9 | 287.2 | yes |
| Read file, Python file +20 ms | PyArrow | 123.9 |  | 184.7 | 492.9 |  |
| Read file, Python file +20 ms | disco-parquet, low memory | 469.1 |  | 127.9 | 213.0 |  |
| Stream file, Python file +5 ms | disco-parquet | 99.4 | 16.0 | 135.6 | 140.5 | yes |
| Stream file, Python file +5 ms | PyArrow | 113.1 | 23.8 | 179.6 | 282.3 |  |
| Stream file, Python file +5 ms | disco-parquet, low memory | 198.3 | 15.7 | 112.0 | 38.6 |  |
| Stream file, Python file +20 ms | disco-parquet | 172.2 | 45.0 | 135.2 | 137.5 | yes |
| Stream file, Python file +20 ms | PyArrow | 175.2 | 54.8 | 181.1 | 266.4 |  |
| Stream file, Python file +20 ms | disco-parquet, low memory | 461.7 | 47.0 | 120.4 | 41.1 |  |
| Metadata, Python file +5 ms | disco-parquet | 5.3 |  | 0.2 | 6.8 | yes |
| Metadata, Python file +5 ms | PyArrow | 5.4 |  | 0.3 | 2.5 | yes |
| Metadata, Python file +5 ms | disco-parquet, low memory | 5.2 |  | 0.2 | 6.8 |  |
| Metadata, Python file +20 ms | disco-parquet | 20.3 |  | 0.2 | 6.8 | yes |
| Metadata, Python file +20 ms | PyArrow | 20.3 |  | 0.3 | 2.5 | yes |
| Metadata, Python file +20 ms | disco-parquet, low memory | 20.2 |  | 0.2 | 6.8 |  |
| 2 columns, Python file +5 ms | disco-parquet | 169.5 |  | 23.8 | 68.8 | yes |
| 2 columns, Python file +5 ms | PyArrow | 180.0 |  | 38.2 | 143.9 |  |
| 2 columns, Python file +5 ms | disco-parquet, low memory | 179.8 |  | 17.6 | 62.8 |  |
| 2 columns, Python file +20 ms | disco-parquet | 655.6 |  | 29.6 | 74.9 | yes |
| 2 columns, Python file +20 ms | PyArrow | 675.6 |  | 43.2 | 128.8 |  |
| 2 columns, Python file +20 ms | disco-parquet, low memory | 666.3 |  | 24.0 | 62.8 |  |
| Row group, Python file +5 ms | disco-parquet | 12.1 |  | 3.2 | 18.8 | yes |
| Row group, Python file +5 ms | PyArrow | 13.0 |  | 5.0 | 55.9 |  |
| Row group, Python file +5 ms | disco-parquet, low memory | 12.8 |  | 2.7 | 14.8 |  |
| Row group, Python file +20 ms | disco-parquet | 42.3 |  | 3.3 | 18.2 | yes |
| Row group, Python file +20 ms | PyArrow | 43.0 |  | 4.7 | 57.9 |  |
| Row group, Python file +20 ms | disco-parquet, low memory | 43.1 |  | 2.9 | 14.8 |  |
| Write file, Python file +5 ms | disco-parquet | 257.2 |  | 220.5 | 34.7 | yes |
| Write file, Python file +5 ms | PyArrow | 10,918.2 |  | 948.6 | 73.7 |  |
| Write file, Python file +5 ms | disco-parquet, low memory | 261.3 |  | 217.5 | 34.2 |  |
| Write file, Python file +20 ms | disco-parquet | 949.2 |  | 225.8 | 35.3 | yes |
| Write file, Python file +20 ms | PyArrow | 40,493.8 |  | 1,008.5 | 72.6 |  |
| Write file, Python file +20 ms | disco-parquet, low memory | 951.2 |  | 225.7 | 34.6 |  |
| Read file, BytesIO, 16k-row groups | disco-parquet | 37.7 |  | 121.9 | 214.0 | yes |
| Read file, BytesIO, 16k-row groups | PyArrow | 57.5 |  | 207.5 | 451.9 |  |
| Read file, BytesIO, 16k-row groups | arro3 | 130.2 |  | 130.2 | 172.2 | yes |
| Read file, BytesIO, 16k-row groups | DuckDB | 84.5 |  | 241.0 | 344.7 |  |
| Read file, BytesIO, 16k-row groups | disco-parquet, low memory | 119.5 |  | 119.4 | 181.4 |  |
| Read file, open(), 16k-row groups | disco-parquet | 43.2 |  | 130.4 | 222.1 | yes |
| Read file, open(), 16k-row groups | PyArrow | 61.1 |  | 212.2 | 478.5 |  |
| Read file, open(), 16k-row groups | arro3 | 143.9 |  | 143.9 | 169.1 | yes |
| Read file, open(), 16k-row groups | DuckDB | 85.9 |  | 238.5 | 339.8 |  |
| Read file, open(), 16k-row groups | disco-parquet, low memory | 130.8 |  | 130.8 | 190.9 |  |
| Read file, Python file, 16k-row groups | disco-parquet | 42.0 |  | 137.9 | 217.9 | yes |
| Read file, Python file, 16k-row groups | PyArrow | 66.1 |  | 224.0 | 538.0 |  |
| Read file, Python file, 16k-row groups | arro3 | 149.5 |  | 149.5 | 170.8 | yes |
| Read file, Python file, 16k-row groups | DuckDB | 116.1 |  | 271.4 | 345.3 |  |
| Read file, Python file, 16k-row groups | disco-parquet, low memory | 133.6 |  | 133.6 | 190.9 |  |
| Read file, Python file +20 ms, 16k-row groups | disco-parquet | 143.4 |  | 156.0 | 267.5 | yes |
| Read file, Python file +20 ms, 16k-row groups | PyArrow | 144.0 |  | 221.9 | 535.0 |  |
| Read file, Python file +20 ms, 16k-row groups | disco-parquet, low memory | 678.1 |  | 136.1 | 190.8 |  |
| Stream file, BytesIO, 16k-row groups | disco-parquet | 69.1 | 1.6 | 133.1 | 22.3 | yes |
| Stream file, BytesIO, 16k-row groups | PyArrow | 78.1 | 7.3 | 171.9 | 197.0 |  |
| Stream file, BytesIO, 16k-row groups | arro3 | 121.4 | 4.4 | 121.4 | 22.1 | yes |
| Stream file, BytesIO, 16k-row groups | DuckDB | 84.4 | 35.4 | 230.8 | 178.0 |  |
| Stream file, BytesIO, 16k-row groups | disco-parquet, low memory | 108.6 | 1.3 | 108.6 | 16.7 |  |
| Stream file, open(), 16k-row groups | disco-parquet | 64.0 | 2.4 | 132.5 | 44.0 | yes |
| Stream file, open(), 16k-row groups | PyArrow | 80.7 | 8.1 | 175.6 | 201.1 |  |
| Stream file, open(), 16k-row groups | arro3 | 130.5 | 4.6 | 130.5 | 22.0 | yes |
| Stream file, open(), 16k-row groups | DuckDB | 88.3 | 38.4 | 237.0 | 178.6 |  |
| Stream file, open(), 16k-row groups | disco-parquet, low memory | 115.7 | 1.8 | 115.7 | 26.8 |  |
| Stream file, Python file, 16k-row groups | disco-parquet | 62.3 | 2.2 | 132.1 | 45.6 | yes |
| Stream file, Python file, 16k-row groups | PyArrow | 96.2 | 15.5 | 189.6 | 222.8 |  |
| Stream file, Python file, 16k-row groups | arro3 | 135.8 | 4.8 | 135.8 | 21.4 | yes |
| Stream file, Python file, 16k-row groups | DuckDB | 119.4 | 71.2 | 262.4 | 258.0 |  |
| Stream file, Python file, 16k-row groups | disco-parquet, low memory | 121.7 | 2.0 | 121.7 | 24.4 |  |
| Stream file, Python file +20 ms, 16k-row groups | disco-parquet | 184.5 | 65.9 | 144.3 | 117.3 | yes |
| Stream file, Python file +20 ms, 16k-row groups | PyArrow | 198.9 | 76.2 | 195.3 | 233.0 |  |
| Stream file, Python file +20 ms, 16k-row groups | disco-parquet, low memory | 664.8 | 62.5 | 122.6 | 24.2 |  |
| 2 columns, BytesIO, 16k-row groups | disco-parquet | 7.0 |  | 20.4 | 73.7 | yes |
| 2 columns, BytesIO, 16k-row groups | PyArrow | 17.0 |  | 45.0 | 173.5 |  |
| 2 columns, BytesIO, 16k-row groups | arro3 | 133.5 |  | 133.5 | 165.4 |  |
| 2 columns, BytesIO, 16k-row groups | DuckDB | 42.9 |  | 76.5 | 178.6 |  |
| 2 columns, BytesIO, 16k-row groups | disco-parquet, low memory | 18.2 |  | 18.2 | 56.8 |  |
| 2 columns, open(), 16k-row groups | disco-parquet | 15.1 |  | 30.3 | 82.9 | yes |
| 2 columns, open(), 16k-row groups | PyArrow | 17.5 |  | 45.3 | 179.6 |  |
| 2 columns, open(), 16k-row groups | arro3 | 147.0 |  | 147.0 | 164.6 |  |
| 2 columns, open(), 16k-row groups | DuckDB | 45.0 |  | 78.8 | 174.7 |  |
| 2 columns, open(), 16k-row groups | disco-parquet, low memory | 27.8 |  | 27.7 | 72.1 |  |
| 2 columns, Python file, 16k-row groups | disco-parquet | 18.2 |  | 33.1 | 83.9 | yes |
| 2 columns, Python file, 16k-row groups | PyArrow | 20.4 |  | 56.6 | 146.4 |  |
| 2 columns, Python file, 16k-row groups | arro3 | 152.5 |  | 152.5 | 163.3 |  |
| 2 columns, Python file, 16k-row groups | DuckDB | 76.9 |  | 113.1 | 228.5 |  |
| 2 columns, Python file, 16k-row groups | disco-parquet, low memory | 29.4 |  | 29.4 | 73.2 |  |
| 2 columns, Python file +20 ms, 16k-row groups | disco-parquet | 119.8 |  | 53.5 | 181.9 | yes |
| 2 columns, Python file +20 ms, 16k-row groups | PyArrow | 5,002.4 |  | 92.3 | 106.4 | yes |
| 2 columns, Python file +20 ms, 16k-row groups | disco-parquet, low memory | 517.6 |  | 35.9 | 72.1 |  |
| Row group, BytesIO, 16k-row groups | disco-parquet | 0.6 |  | 0.6 | 9.1 | yes |
| Row group, BytesIO, 16k-row groups | PyArrow | 1.2 |  | 1.4 | 13.7 |  |
| Row group, BytesIO, 16k-row groups | disco-parquet, low memory | 0.6 |  | 0.6 | 9.1 |  |
| Row group, open(), 16k-row groups | disco-parquet | 0.7 |  | 0.7 | 9.2 | yes |
| Row group, open(), 16k-row groups | PyArrow | 1.2 |  | 1.5 | 13.7 |  |
| Row group, open(), 16k-row groups | disco-parquet, low memory | 0.6 |  | 0.6 | 9.2 |  |
| Row group, Python file, 16k-row groups | disco-parquet | 0.7 |  | 0.7 | 9.2 | yes |
| Row group, Python file, 16k-row groups | PyArrow | 1.4 |  | 1.5 | 13.7 |  |
| Row group, Python file, 16k-row groups | disco-parquet, low memory | 0.7 |  | 0.7 | 9.2 |  |
| Row group, Python file +20 ms, 16k-row groups | disco-parquet | 61.1 |  | 0.9 | 9.2 | yes |
| Row group, Python file +20 ms, 16k-row groups | PyArrow | 61.9 |  | 2.0 | 13.7 |  |
| Row group, Python file +20 ms, 16k-row groups | disco-parquet, low memory | 61.2 |  | 0.9 | 9.2 |  |
| Read file, BytesIO, 100 columns | disco-parquet | 34.7 |  | 132.0 | 314.9 | yes |
| Read file, BytesIO, 100 columns | PyArrow | 55.1 |  | 166.1 | 508.8 |  |
| Read file, BytesIO, 100 columns | arro3 | 153.6 |  | 153.6 | 207.7 | yes |
| Read file, BytesIO, 100 columns | DuckDB | 169.2 |  | 339.7 | 833.5 |  |
| Read file, BytesIO, 100 columns | disco-parquet, low memory | 120.7 |  | 120.5 | 204.5 |  |
| Read file, open(), 100 columns | disco-parquet | 53.7 |  | 169.6 | 395.0 | yes |
| Read file, open(), 100 columns | PyArrow | 53.0 |  | 170.0 | 490.9 | yes |
| Read file, open(), 100 columns | arro3 | 165.6 |  | 165.6 | 208.2 | yes |
| Read file, open(), 100 columns | DuckDB | 178.8 |  | 351.8 | 828.7 |  |
| Read file, open(), 100 columns | disco-parquet, low memory | 145.3 |  | 145.3 | 248.2 |  |
| Read file, Python file, 100 columns | disco-parquet | 59.0 |  | 177.6 | 394.8 | yes |
| Read file, Python file, 100 columns | PyArrow | 67.4 |  | 193.2 | 644.1 |  |
| Read file, Python file, 100 columns | arro3 | 169.9 |  | 169.9 | 207.3 | yes |
| Read file, Python file, 100 columns | DuckDB | 253.2 |  | 415.6 | 855.2 |  |
| Read file, Python file, 100 columns | disco-parquet, low memory | 153.4 |  | 153.4 | 247.9 |  |
| Read file, Python file +20 ms, 100 columns | disco-parquet | 174.0 |  | 195.1 | 287.5 | yes |
| Read file, Python file +20 ms, 100 columns | PyArrow | 179.1 |  | 188.8 | 636.1 | yes |
| Read file, Python file +20 ms, 100 columns | disco-parquet, low memory | 347.0 |  | 166.4 | 248.1 |  |
| Stream file, BytesIO, 100 columns | disco-parquet | 43.5 | 11.0 | 137.3 | 150.6 | yes |
| Stream file, BytesIO, 100 columns | PyArrow | 74.6 | 34.2 | 189.8 | 446.0 |  |
| Stream file, BytesIO, 100 columns | arro3 | 144.3 | 59.4 | 144.3 | 157.7 |  |
| Stream file, BytesIO, 100 columns | DuckDB | 172.1 | 149.7 | 345.2 | 881.1 |  |
| Stream file, BytesIO, 100 columns | disco-parquet, low memory | 128.9 | 34.4 | 128.9 | 149.1 |  |
| Stream file, open(), 100 columns | disco-parquet | 59.4 | 14.8 | 145.3 | 225.5 | yes |
| Stream file, open(), 100 columns | PyArrow | 74.1 | 33.5 | 191.1 | 444.2 |  |
| Stream file, open(), 100 columns | arro3 | 161.4 | 64.9 | 161.4 | 155.2 | yes |
| Stream file, open(), 100 columns | DuckDB | 179.9 | 154.4 | 360.4 | 911.1 |  |
| Stream file, open(), 100 columns | disco-parquet, low memory | 158.4 | 42.1 | 158.4 | 189.4 |  |
| Stream file, Python file, 100 columns | disco-parquet | 61.7 | 15.6 | 144.0 | 228.1 | yes |
| Stream file, Python file, 100 columns | PyArrow | 107.2 | 57.0 | 220.1 | 468.0 |  |
| Stream file, Python file, 100 columns | arro3 | 166.0 | 67.2 | 166.0 | 158.2 | yes |
| Stream file, Python file, 100 columns | DuckDB | 241.3 | 217.7 | 429.3 | 862.5 |  |
| Stream file, Python file, 100 columns | disco-parquet, low memory | 147.0 | 36.4 | 147.0 | 188.2 |  |
| Stream file, Python file +20 ms, 100 columns | disco-parquet | 185.7 | 64.1 | 198.0 | 268.3 | yes |
| Stream file, Python file +20 ms, 100 columns | PyArrow | 228.4 | 138.5 | 223.7 | 471.8 |  |
| Stream file, Python file +20 ms, 100 columns | disco-parquet, low memory | 346.3 | 105.8 | 165.7 | 181.0 |  |
| 2 columns, BytesIO, 100 columns | disco-parquet | 1.3 |  | 3.0 | 18.3 | yes |
| 2 columns, BytesIO, 100 columns | PyArrow | 2.7 |  | 5.4 | 68.4 |  |
| 2 columns, BytesIO, 100 columns | arro3 | 148.0 |  | 148.0 | 204.7 |  |
| 2 columns, BytesIO, 100 columns | DuckDB | 45.2 |  | 49.6 | 184.3 |  |
| 2 columns, BytesIO, 100 columns | disco-parquet, low memory | 2.3 |  | 2.3 | 14.1 |  |
| 2 columns, open(), 100 columns | disco-parquet | 1.7 |  | 3.7 | 20.4 | yes |
| 2 columns, open(), 100 columns | PyArrow | 3.0 |  | 5.4 | 71.4 |  |
| 2 columns, open(), 100 columns | arro3 | 164.1 |  | 164.1 | 204.8 |  |
| 2 columns, open(), 100 columns | DuckDB | 49.5 |  | 53.3 | 185.2 |  |
| 2 columns, open(), 100 columns | disco-parquet, low memory | 2.8 |  | 2.8 | 14.2 |  |
| 2 columns, Python file, 100 columns | disco-parquet | 1.9 |  | 3.8 | 20.5 | yes |
| 2 columns, Python file, 100 columns | PyArrow | 3.2 |  | 6.0 | 70.4 |  |
| 2 columns, Python file, 100 columns | arro3 | 172.8 |  | 172.8 | 204.9 |  |
| 2 columns, Python file, 100 columns | DuckDB | 118.5 |  | 121.9 | 342.1 |  |
| 2 columns, Python file, 100 columns | disco-parquet, low memory | 2.9 |  | 2.8 | 14.2 |  |
| 2 columns, Python file +20 ms, 100 columns | disco-parquet | 102.6 |  | 4.0 | 17.5 | yes |
| 2 columns, Python file +20 ms, 100 columns | PyArrow | 103.5 |  | 6.6 | 62.4 |  |
| 2 columns, Python file +20 ms, 100 columns | disco-parquet, low memory | 103.8 |  | 3.4 | 14.2 |  |
| Row group, BytesIO, 100 columns | disco-parquet | 12.0 |  | 38.7 | 88.5 | yes |
| Row group, BytesIO, 100 columns | PyArrow | 18.7 |  | 43.4 | 168.9 |  |
| Row group, BytesIO, 100 columns | disco-parquet, low memory | 32.9 |  | 32.9 | 87.9 |  |
| Row group, open(), 100 columns | disco-parquet | 16.2 |  | 38.4 | 138.6 | yes |
| Row group, open(), 100 columns | PyArrow | 17.9 |  | 42.7 | 166.9 |  |
| Row group, open(), 100 columns | disco-parquet, low memory | 36.9 |  | 36.9 | 127.5 |  |
| Row group, Python file, 100 columns | disco-parquet | 16.3 |  | 37.6 | 142.2 | yes |
| Row group, Python file, 100 columns | PyArrow | 30.7 |  | 55.6 | 177.1 |  |
| Row group, Python file, 100 columns | disco-parquet, low memory | 41.1 |  | 41.1 | 127.5 |  |
| Row group, Python file +20 ms, 100 columns | disco-parquet | 64.6 |  | 50.5 | 128.3 | yes |
| Row group, Python file +20 ms, 100 columns | PyArrow | 90.5 |  | 54.7 | 173.1 |  |
| Row group, Python file +20 ms, 100 columns | disco-parquet, low memory | 103.9 |  | 43.7 | 127.6 |  |
| Read file, Local file, 8M rows | disco-parquet | 145.1 |  | 522.1 | 876.2 | yes |
| Read file, Local file, 8M rows | PyArrow | 179.4 |  | 692.2 | 1,046.4 |  |
| Read file, Local file, 8M rows | arro3 | 538.6 |  | 538.6 | 789.9 | yes |
| Read file, Local file, 8M rows | DuckDB | 229.7 |  | 878.8 | 972.2 |  |
| Read file, Local file, 8M rows | disco-parquet, low memory | 500.8 |  | 500.5 | 895.7 |  |
| Read file, open(), 8M rows | disco-parquet | 152.5 |  | 525.2 | 1,006.7 | yes |
| Read file, open(), 8M rows | PyArrow | 184.6 |  | 711.6 | 1,251.2 |  |
| Read file, open(), 8M rows | arro3 | 576.2 |  | 575.9 | 792.0 | yes |
| Read file, open(), 8M rows | DuckDB | 350.6 |  | 997.6 | 1,445.8 |  |
| Read file, open(), 8M rows | disco-parquet, low memory | 500.4 |  | 500.1 | 838.9 |  |
| Read file, S3 +20 ms, 8M rows | disco-parquet | 390.1 |  | 611.3 | 905.9 | yes |
| Read file, S3 +20 ms, 8M rows | PyArrow | 493.1 |  | 777.7 | 1,030.2 |  |
| Read file, S3 +20 ms, 8M rows | arro3 | 2,173.8 |  | 720.2 | 1,005.4 |  |
| Read file, S3 +20 ms, 8M rows | DuckDB | 583.0 |  | 1,045.1 | 1,019.1 |  |
| Read file, S3 +20 ms, 8M rows | disco-parquet, low memory | 401.9 |  | 622.9 | 955.9 |  |
| Stream file, Local file, 8M rows | disco-parquet | 229.9 | 2.4 | 499.9 | 46.1 | yes |
| Stream file, Local file, 8M rows | PyArrow | 297.2 | 8.2 | 649.5 | 531.0 |  |
| Stream file, Local file, 8M rows | arro3 | 494.4 | 5.9 | 494.2 | 30.9 | yes |
| Stream file, Local file, 8M rows | DuckDB | 418.1 | 19.9 | 869.6 | 367.4 |  |
| Stream file, Local file, 8M rows | disco-parquet, low memory | 442.4 | 5.5 | 441.8 | 31.7 |  |
| Stream file, open(), 8M rows | disco-parquet | 211.0 | 4.0 | 486.3 | 86.4 | yes |
| Stream file, open(), 8M rows | PyArrow | 310.2 | 8.3 | 667.1 | 512.0 |  |
| Stream file, open(), 8M rows | arro3 | 523.5 | 6.3 | 523.3 | 31.4 | yes |
| Stream file, open(), 8M rows | DuckDB | 538.0 | 132.5 | 1,007.1 | 820.2 |  |
| Stream file, open(), 8M rows | disco-parquet, low memory | 434.0 | 5.6 | 434.0 | 41.8 |  |
| Stream file, S3 +20 ms, 8M rows | disco-parquet | 377.7 | 74.5 | 582.4 | 110.5 | yes |
| Stream file, S3 +20 ms, 8M rows | PyArrow | 736.9 | 101.1 | 745.1 | 618.0 |  |
| Stream file, S3 +20 ms, 8M rows | DuckDB | 658.5 | 193.4 | 991.2 | 385.7 |  |
| Stream file, S3 +20 ms, 8M rows | disco-parquet, low memory | 921.5 | 49.1 | 566.7 | 86.3 |  |
| 2 columns, Local file, 8M rows | disco-parquet | 27.1 |  | 95.9 | 213.5 | yes |
| 2 columns, Local file, 8M rows | PyArrow | 33.1 |  | 115.5 | 339.0 |  |
| 2 columns, Local file, 8M rows | arro3 | 553.3 |  | 553.3 | 789.9 |  |
| 2 columns, Local file, 8M rows | DuckDB | 50.8 |  | 181.7 | 296.4 |  |
| 2 columns, Local file, 8M rows | disco-parquet, low memory | 93.1 |  | 93.1 | 222.7 |  |
| 2 columns, open(), 8M rows | disco-parquet | 27.9 |  | 85.0 | 244.7 | yes |
| 2 columns, open(), 8M rows | PyArrow | 39.2 |  | 126.8 | 338.0 |  |
| 2 columns, open(), 8M rows | arro3 | 583.0 |  | 582.1 | 786.7 |  |
| 2 columns, open(), 8M rows | DuckDB | 159.2 |  | 288.0 | 744.2 |  |
| 2 columns, open(), 8M rows | disco-parquet, low memory | 84.1 |  | 84.0 | 233.2 |  |
| 2 columns, S3 +20 ms, 8M rows | disco-parquet | 133.3 |  | 118.2 | 296.8 | yes |
| 2 columns, S3 +20 ms, 8M rows | PyArrow | 491.5 |  | 168.5 | 324.2 |  |
| 2 columns, S3 +20 ms, 8M rows | arro3 | 2,228.8 |  | 767.8 | 986.5 |  |
| 2 columns, S3 +20 ms, 8M rows | DuckDB | 363.0 |  | 250.0 | 369.0 |  |
| 2 columns, S3 +20 ms, 8M rows | disco-parquet, low memory | 160.7 |  | 121.7 | 285.9 |  |
| Row group, Local file, 8M rows | disco-parquet | 0.7 |  | 0.7 | 9.5 | yes |
| Row group, Local file, 8M rows | PyArrow | 1.3 |  | 1.6 | 33.3 |  |
| Row group, Local file, 8M rows | DuckDB | 10.4 |  | 11.9 | 13.5 |  |
| Row group, Local file, 8M rows | disco-parquet, low memory | 0.7 |  | 0.7 | 9.5 |  |
| Row group, open(), 8M rows | disco-parquet | 0.7 |  | 0.7 | 9.7 | yes |
| Row group, open(), 8M rows | PyArrow | 0.9 |  | 1.2 | 25.5 |  |
| Row group, open(), 8M rows | disco-parquet, low memory | 0.7 |  | 0.7 | 9.7 |  |
| Row group, S3 +20 ms, 8M rows | disco-parquet | 43.4 |  | 1.8 | 15.9 | yes |
| Row group, S3 +20 ms, 8M rows | PyArrow | 85.3 |  | 2.9 | 36.0 |  |
| Row group, S3 +20 ms, 8M rows | DuckDB | 197.2 |  | 34.5 | 58.0 |  |
| Row group, S3 +20 ms, 8M rows | disco-parquet, low memory | 43.7 |  | 1.9 | 15.8 |  |
| Write file, Local file, 8M rows | disco-parquet | 266.4 |  | 849.5 | 36.7 | yes |
| Write file, Local file, 8M rows | PyArrow | 2,585.8 |  | 2,585.0 | 72.7 |  |
| Write file, Local file, 8M rows | arro3 | 2,201.9 |  | 2,201.7 | 26.9 | yes |
| Write file, Local file, 8M rows | DuckDB | 551.4 |  | 1,863.1 | 448.8 |  |
| Write file, Local file, 8M rows | disco-parquet, low memory | 274.2 |  | 858.2 | 37.2 |  |
| Write file, open(), 8M rows | disco-parquet | 282.5 |  | 867.7 | 36.6 | yes |
| Write file, open(), 8M rows | PyArrow | 2,624.9 |  | 2,623.4 | 73.6 |  |
| Write file, open(), 8M rows | arro3 | 2,255.7 |  | 2,255.4 | 27.1 | yes |
| Write file, open(), 8M rows | disco-parquet, low memory | 277.0 |  | 864.9 | 36.8 |  |
| Write file, S3 +20 ms, 8M rows | disco-parquet | 554.9 |  | 1,033.7 | 102.6 | yes |
| Write file, S3 +20 ms, 8M rows | PyArrow | 2,982.1 |  | 2,842.2 | 113.9 |  |
| Write file, S3 +20 ms, 8M rows | arro3 | 2,805.9 |  | 2,548.1 | 400.2 |  |
| Write file, S3 +20 ms, 8M rows | DuckDB | 1,005.1 |  | 2,272.6 | 638.7 |  |
| Write file, S3 +20 ms, 8M rows | disco-parquet, low memory | 1,264.1 |  | 1,032.1 | 50.8 |  |
| Read file, Local file, busy thread | disco-parquet | 70.5 |  | 136.0 | 210.6 | yes |
| Read file, Local file, busy thread | PyArrow | 91.1 |  | 176.9 | 404.9 |  |
| Read file, Local file, busy thread | arro3 | 146.1 |  | 141.0 | 203.4 | yes |
| Read file, Local file, busy thread | DuckDB | 187.4 |  | 236.2 | 405.9 |  |
| Read file, Local file, busy thread | disco-parquet, low memory | 144.7 |  | 128.7 | 206.1 |  |
| Read file, BytesIO, busy thread | disco-parquet | 70.8 |  | 121.1 | 247.9 | yes |
| Read file, BytesIO, busy thread | PyArrow | 103.6 |  | 173.7 | 407.1 |  |
| Read file, BytesIO, busy thread | arro3 | 142.7 |  | 137.6 | 197.0 | yes |
| Read file, BytesIO, busy thread | DuckDB | 331.4 |  | 268.2 | 598.1 |  |
| Read file, BytesIO, busy thread | disco-parquet, low memory | 134.9 |  | 114.6 | 204.7 |  |
| Read file, open(), busy thread | disco-parquet | 138.9 |  | 155.6 | 290.4 | yes |
| Read file, open(), busy thread | PyArrow | 161.5 |  | 179.0 | 409.1 |  |
| Read file, open(), busy thread | disco-parquet, low memory | 352.2 |  | 126.8 | 216.4 |  |
| Read file, Python file, busy thread | disco-parquet | 126.4 |  | 159.4 | 296.7 | yes |
| Read file, Python file, busy thread | PyArrow | 149.0 |  | 190.1 | 494.9 |  |
| Read file, Python file, busy thread | disco-parquet, low memory | 321.8 |  | 128.8 | 214.1 |  |
| Stream file, Local file, busy thread | disco-parquet | 188.6 | 10.5 | 133.5 | 53.8 | yes |
| Stream file, Local file, busy thread | PyArrow | 306.2 | 45.4 | 177.4 | 270.9 |  |
| Stream file, Local file, busy thread | arro3 | 202.8 | 5.9 | 126.3 | 30.5 | yes |
| Stream file, Local file, busy thread | DuckDB | 212.5 | 41.5 | 229.4 | 317.8 |  |
| Stream file, Local file, busy thread | disco-parquet, low memory | 464.4 | 21.4 | 121.3 | 31.0 |  |
| Stream file, BytesIO, busy thread | disco-parquet | 184.7 | 10.5 | 126.0 | 59.3 | yes |
| Stream file, BytesIO, busy thread | PyArrow | 301.9 | 39.3 | 178.5 | 217.3 |  |
| Stream file, BytesIO, busy thread | arro3 | 201.5 | 5.8 | 125.1 | 30.0 | yes |
| Stream file, BytesIO, busy thread | DuckDB | 345.8 | 173.2 | 264.7 | 493.7 |  |
| Stream file, BytesIO, busy thread | disco-parquet, low memory | 469.7 | 20.7 | 109.8 | 29.9 |  |
| Stream file, open(), busy thread | disco-parquet | 484.9 | 55.0 | 139.5 | 148.6 | yes |
| Stream file, open(), busy thread | PyArrow | 351.1 | 61.6 | 183.6 | 229.1 | yes |
| Stream file, open(), busy thread | disco-parquet, low memory | 685.2 | 53.7 | 128.8 | 36.3 |  |
| Stream file, Python file, busy thread | disco-parquet | 486.1 | 42.4 | 153.2 | 150.4 | yes |
| Stream file, Python file, busy thread | PyArrow | 356.7 | 63.3 | 196.5 | 255.9 | yes |
| Stream file, Python file, busy thread | disco-parquet, low memory | 649.1 | 47.0 | 130.6 | 40.8 |  |
| Read dataset, Local file, busy thread | disco-parquet | 68.2 |  | 136.4 | 215.2 | yes |
| Read dataset, Local file, busy thread | PyArrow | 95.9 |  | 174.4 | 345.3 |  |
| Read dataset, Local file, busy thread | arro3 | 254.3 |  | 153.8 | 210.6 | yes |
| Read dataset, Local file, busy thread | DuckDB | 204.0 |  | 242.2 | 385.6 |  |
| Read dataset, Local file, busy thread | disco-parquet, low memory | 67.9 |  | 140.2 | 210.6 |  |
| Small files, Local file, busy thread | disco-parquet | 30.2 |  | 20.6 | 23.5 | yes |
| Small files, Local file, busy thread | PyArrow | 57.7 |  | 56.0 | 30.2 |  |
| Small files, Local file, busy thread | arro3 | 275.0 |  | 27.5 | 23.7 |  |
| Small files, Local file, busy thread | DuckDB | 548.5 |  | 38.0 | 26.6 |  |
| Small files, Local file, busy thread | disco-parquet, low memory | 29.8 |  | 20.7 | 23.4 |  |
| Stream dataset, Local file, busy thread | disco-parquet | 238.8 | 19.1 | 133.9 | 73.0 |  |
| Stream dataset, Local file, busy thread | PyArrow | 187.3 | 53.6 | 178.9 | 327.2 | yes |
| Stream dataset, Local file, busy thread | arro3 | 228.5 | 26.4 | 127.1 | 28.8 | yes |
| Stream dataset, Local file, busy thread | DuckDB | 216.1 | 40.5 | 228.7 | 332.7 |  |
| Stream dataset, Local file, busy thread | disco-parquet, low memory | 468.6 | 21.0 | 115.1 | 29.9 |  |
| Write file, Local file, busy thread | disco-parquet | 98.7 |  | 213.5 | 31.3 | yes |
| Write file, Local file, busy thread | PyArrow | 729.3 |  | 693.8 | 72.7 |  |
| Write file, Local file, busy thread | arro3 | 550.6 |  | 545.4 | 27.0 | yes |
| Write file, Local file, busy thread | DuckDB | 249.3 |  | 469.6 | 270.6 |  |
| Write file, Local file, busy thread | disco-parquet, low memory | 99.0 |  | 213.5 | 32.0 |  |
| Write file, BytesIO, busy thread | disco-parquet | 285.8 |  | 225.5 | 74.9 | yes |
| Write file, BytesIO, busy thread | PyArrow | 3,385.4 |  | 854.8 | 146.0 |  |
| Write file, BytesIO, busy thread | arro3 | 552.4 |  | 546.9 | 115.5 |  |
| Write file, BytesIO, busy thread | DuckDB | 242.1 |  | 486.4 | 515.5 | yes |
| Write file, BytesIO, busy thread | disco-parquet, low memory | 281.0 |  | 225.9 | 77.2 |  |
| Write file, open(), busy thread | disco-parquet | 534.7 |  | 230.1 | 34.0 | yes |
| Write file, open(), busy thread | PyArrow | 10,392.4 |  | 1,018.4 | 73.6 |  |
| Write file, open(), busy thread | disco-parquet, low memory | 531.2 |  | 229.4 | 35.9 |  |
| Write file, Python file, busy thread | disco-parquet | 526.1 |  | 231.1 | 33.9 | yes |
| Write file, Python file, busy thread | PyArrow | 11,134.6 |  | 1,016.4 | 73.6 |  |
| Write file, Python file, busy thread | disco-parquet, low memory | 535.2 |  | 229.6 | 35.1 |  |
