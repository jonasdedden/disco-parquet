# Every number

**Frontier**: no other library is at least as good in wall time, CPU time and memory, and better in one. **Clear**: against each other library, even the worst process beats that library's best by more than 5% in at least one of the three.

| Library | Workloads | Fastest | Least CPU | Least memory | Frontier | Clear |
|---|---:|---:|---:|---:|---:|---:|
| disco-parquet | 216 | 189 | 161 | 157 | 216 | 203 |
| PyArrow | 216 | 20 | 36 | 20 | 64 | 32 |
| arro3 | 54 | 0 | 14 | 39 | 44 | 32 |
| DuckDB | 32 | 7 | 5 | 0 | 7 | 4 |

disco-parquet is ahead of every rival in all three at once in 116 of 216 workloads. Counting only two of the three, it is on the wall time/CPU time frontier in 197 and on the wall time/memory frontier in 216.

## Where disco-parquet is not on the frontier (0)


## All workloads

| Workload | Library | Wall ms | CPU ms | Peak MiB | Frontier |
|---|---|---:|---:|---:|---|
| Read file, Local file | disco-parquet | 44.1 | 144.5 | 210.2 | yes |
| Read file, Local file | PyArrow | 51.0 | 189.8 | 406.9 |  |
| Read file, Local file | arro3 | 145.7 | 142.1 | 199.2 | yes |
| Read file, Local file | DuckDB | 78.6 | 284.9 | 389.6 |  |
| Read file, Buffer | disco-parquet | 44.8 | 137.9 | 235.2 | yes |
| Read file, Buffer | PyArrow | 42.5 | 161.0 | 318.6 | yes |
| Read file, Buffer | arro3 | 138.3 | 138.0 | 205.0 | yes |
| Read file, BytesIO | disco-parquet | 53.8 | 151.7 | 263.3 | yes |
| Read file, BytesIO | PyArrow | 54.2 | 189.5 | 411.5 |  |
| Read file, BytesIO | arro3 | 159.7 | 159.6 | 195.0 | yes |
| Read file, Python file | disco-parquet | 48.1 | 155.3 | 268.4 | yes |
| Read file, Python file | PyArrow | 64.4 | 199.6 | 499.6 |  |
| Read file, Python file | arro3 | 171.8 | 171.3 | 196.9 | yes |
| Read file, Python file +1 ms | disco-parquet | 61.6 | 167.8 | 268.1 | yes |
| Read file, Python file +1 ms | PyArrow | 62.2 | 193.9 | 501.1 |  |
| Read file, Python file +1 ms | arro3 | 4,366.3 | 283.0 | 198.1 | yes |
| Read file, HTTP | disco-parquet | 62.8 | 188.6 | 263.2 | yes |
| Read file, HTTP | PyArrow | 142.9 | 302.2 | 497.3 |  |
| Read file, HTTP | arro3 | 190.7 | 198.5 | 295.4 |  |
| Read file, HTTP +20 ms | disco-parquet | 179.9 | 181.6 | 267.4 | yes |
| Read file, HTTP +20 ms | PyArrow | 315.8 | 297.6 | 506.4 |  |
| Read file, HTTP +20 ms | arro3 | 626.2 | 190.5 | 304.9 |  |
| Read file, S3 | disco-parquet | 69.9 | 177.8 | 258.8 | yes |
| Read file, S3 | PyArrow | 69.9 | 195.1 | 449.9 |  |
| Read file, S3 | arro3 | 207.4 | 197.7 | 296.9 |  |
| Read file, S3 +20 ms | disco-parquet | 161.9 | 173.9 | 257.9 | yes |
| Read file, S3 +20 ms | PyArrow | 246.4 | 217.3 | 420.0 |  |
| Read file, S3 +20 ms | arro3 | 606.4 | 194.6 | 323.8 |  |
| Stream file, Local file | disco-parquet | 74.7 | 158.6 | 43.1 | yes |
| Stream file, Local file | PyArrow | 84.1 | 180.8 | 278.9 |  |
| Stream file, Local file | arro3 | 124.9 | 123.9 | 29.8 | yes |
| Stream file, Local file | DuckDB | 126.5 | 265.6 | 297.1 |  |
| Stream file, Buffer | disco-parquet | 72.6 | 144.9 | 40.7 | yes |
| Stream file, Buffer | PyArrow | 75.7 | 175.4 | 140.7 |  |
| Stream file, Buffer | arro3 | 124.2 | 124.1 | 29.5 | yes |
| Stream file, BytesIO | disco-parquet | 70.0 | 123.1 | 60.9 | yes |
| Stream file, BytesIO | PyArrow | 94.3 | 188.0 | 239.0 |  |
| Stream file, BytesIO | arro3 | 133.4 | 133.3 | 30.1 | yes |
| Stream file, Python file | disco-parquet | 79.5 | 134.3 | 62.5 | yes |
| Stream file, Python file | PyArrow | 120.8 | 214.4 | 270.3 |  |
| Stream file, Python file | arro3 | 148.1 | 147.5 | 29.9 | yes |
| Stream file, Python file +1 ms | disco-parquet | 97.2 | 131.1 | 60.4 | yes |
| Stream file, Python file +1 ms | PyArrow | 115.1 | 200.1 | 272.2 |  |
| Stream file, Python file +1 ms | arro3 | 4,391.5 | 298.1 | 29.6 | yes |
| Stream file, HTTP | disco-parquet | 84.0 | 190.1 | 120.5 | yes |
| Stream file, HTTP | PyArrow | 180.7 | 273.0 | 308.5 |  |
| Stream file, HTTP | arro3 | 5,088.6 | 5,047.7 | 45.3 | yes |
| Stream file, HTTP +20 ms | disco-parquet | 175.1 | 188.3 | 111.2 | yes |
| Stream file, HTTP +20 ms | PyArrow | 367.0 | 283.8 | 309.1 |  |
| Stream file, HTTP +20 ms | arro3 | 47,007.6 | 5,066.4 | 46.6 | yes |
| Stream file, S3 | disco-parquet | 81.2 | 177.2 | 117.7 | yes |
| Stream file, S3 | PyArrow | 126.7 | 214.2 | 275.9 |  |
| Stream file, S3 | arro3 | 6,482.6 | 5,327.5 | 46.8 | yes |
| Stream file, S3 +20 ms | disco-parquet | 150.3 | 172.0 | 99.9 | yes |
| Stream file, S3 +20 ms | PyArrow | 265.2 | 199.4 | 273.6 |  |
| Stream file, S3 +20 ms | arro3 | 49,027.4 | 5,260.8 | 44.8 | yes |
| Metadata, Local file | disco-parquet | 0.2 | 0.2 | 4.4 | yes |
| Metadata, Local file | PyArrow | 0.3 | 0.3 | 2.7 | yes |
| Metadata, Python file | disco-parquet | 0.2 | 0.2 | 4.4 | yes |
| Metadata, Python file | PyArrow | 0.3 | 0.3 | 2.5 | yes |
| Metadata, Python file +1 ms | disco-parquet | 1.3 | 0.2 | 4.4 | yes |
| Metadata, Python file +1 ms | PyArrow | 1.5 | 0.4 | 2.5 | yes |
| Metadata, HTTP | disco-parquet | 0.9 | 0.6 | 8.8 | yes |
| Metadata, HTTP | PyArrow | 2.0 | 1.5 | 2.8 | yes |
| Metadata, HTTP +20 ms | disco-parquet | 21.9 | 0.7 | 8.8 | yes |
| Metadata, HTTP +20 ms | PyArrow | 64.0 | 2.0 | 2.8 | yes |
| Metadata, S3 | disco-parquet | 1.1 | 0.7 | 9.5 | yes |
| Metadata, S3 | PyArrow | 1.8 | 1.1 | 11.5 |  |
| Metadata, S3 +20 ms | disco-parquet | 21.7 | 0.7 | 9.5 | yes |
| Metadata, S3 +20 ms | PyArrow | 63.7 | 1.3 | 11.5 |  |
| 2 columns, Local file | disco-parquet | 13.4 | 35.6 | 61.1 | yes |
| 2 columns, Local file | PyArrow | 11.4 | 33.4 | 152.4 | yes |
| 2 columns, Local file | DuckDB | 17.9 | 59.7 | 116.4 |  |
| 2 columns, Python file | disco-parquet | 13.4 | 35.5 | 69.8 | yes |
| 2 columns, Python file | PyArrow | 22.2 | 47.2 | 139.1 |  |
| 2 columns, Python file +1 ms | disco-parquet | 44.5 | 35.2 | 69.0 | yes |
| 2 columns, Python file +1 ms | PyArrow | 56.6 | 52.7 | 153.4 |  |
| 2 columns, HTTP | disco-parquet | 26.3 | 40.1 | 87.5 | yes |
| 2 columns, HTTP | PyArrow | 142.5 | 162.3 | 268.3 |  |
| 2 columns, HTTP +20 ms | disco-parquet | 97.1 | 44.0 | 89.3 | yes |
| 2 columns, HTTP +20 ms | PyArrow | 921.9 | 161.5 | 292.8 |  |
| 2 columns, S3 | disco-parquet | 24.5 | 42.0 | 88.2 | yes |
| 2 columns, S3 | PyArrow | 24.0 | 45.4 | 146.2 | yes |
| 2 columns, S3 +20 ms | disco-parquet | 86.9 | 46.9 | 90.3 | yes |
| 2 columns, S3 +20 ms | PyArrow | 228.7 | 53.8 | 160.2 |  |
| Row group, Local file | disco-parquet | 2.3 | 3.9 | 14.7 | yes |
| Row group, Local file | PyArrow | 2.4 | 4.6 | 50.9 |  |
| Row group, Python file | disco-parquet | 3.0 | 4.1 | 16.0 | yes |
| Row group, Python file | PyArrow | 3.9 | 7.0 | 55.9 |  |
| Row group, Python file +1 ms | disco-parquet | 5.1 | 4.5 | 16.9 | yes |
| Row group, Python file +1 ms | PyArrow | 6.0 | 5.8 | 53.9 |  |
| Row group, HTTP | disco-parquet | 4.0 | 5.6 | 21.0 | yes |
| Row group, HTTP | PyArrow | 7.3 | 8.7 | 52.7 |  |
| Row group, HTTP +20 ms | disco-parquet | 46.2 | 4.9 | 20.6 | yes |
| Row group, HTTP +20 ms | PyArrow | 93.9 | 11.2 | 56.7 |  |
| Row group, S3 | disco-parquet | 4.5 | 5.1 | 21.4 | yes |
| Row group, S3 | PyArrow | 6.6 | 6.2 | 57.7 |  |
| Row group, S3 +20 ms | disco-parquet | 47.9 | 6.3 | 21.5 | yes |
| Row group, S3 +20 ms | PyArrow | 89.6 | 7.4 | 59.7 |  |
| Read dataset, Local file | disco-parquet | 42.0 | 152.7 | 201.0 | yes |
| Read dataset, Local file | PyArrow | 51.1 | 182.8 | 347.3 |  |
| Read dataset, S3 | disco-parquet | 72.4 | 193.5 | 242.5 | yes |
| Read dataset, S3 | PyArrow | 74.2 | 208.6 | 348.9 |  |
| Read dataset, S3 +20 ms | disco-parquet | 168.7 | 180.1 | 252.2 | yes |
| Read dataset, S3 +20 ms | PyArrow | 326.2 | 203.9 | 335.8 |  |
| Small files, Local file | disco-parquet | 10.1 | 22.7 | 20.3 | yes |
| Small files, Local file | PyArrow | 24.1 | 77.9 | 29.6 |  |
| Small files, S3 | disco-parquet | 15.0 | 28.2 | 34.4 | yes |
| Small files, S3 | PyArrow | 94.9 | 163.9 | 39.7 |  |
| Small files, S3 +20 ms | disco-parquet | 55.2 | 26.9 | 34.5 | yes |
| Small files, S3 +20 ms | PyArrow | 1,304.7 | 174.0 | 38.5 |  |
| Write file, Local file | disco-parquet | 218.4 | 617.6 | 42.4 | yes |
| Write file, Local file | PyArrow | 663.3 | 660.7 | 72.7 |  |
| Write file, Local file | arro3 | 569.1 | 562.5 | 26.8 | yes |
| Write file, Local file | DuckDB | 159.3 | 506.6 | 229.9 | yes |
| Write file, BytesIO | disco-parquet | 259.8 | 678.9 | 120.9 | yes |
| Write file, BytesIO | PyArrow | 680.7 | 680.3 | 163.5 |  |
| Write file, BytesIO | arro3 | 629.6 | 629.3 | 115.4 | yes |
| Write file, Python file | disco-parquet | 272.2 | 718.2 | 43.7 | yes |
| Write file, Python file | PyArrow | 718.8 | 706.3 | 73.7 |  |
| Write file, Python file | arro3 | 574.3 | 570.8 | 27.0 | yes |
| Write file, Python file +1 ms | disco-parquet | 340.8 | 680.6 | 43.2 | yes |
| Write file, Python file +1 ms | PyArrow | 2,902.5 | 808.4 | 73.7 |  |
| Write file, Python file +1 ms | arro3 | 13,853.3 | 1,002.3 | 26.2 | yes |
| Write file, S3 | disco-parquet | 315.5 | 673.2 | 71.7 | yes |
| Write file, S3 | PyArrow | 870.8 | 849.6 | 114.2 |  |
| Write file, S3 +20 ms | disco-parquet | 421.4 | 709.2 | 79.5 | yes |
| Write file, S3 +20 ms | PyArrow | 973.1 | 839.0 | 114.3 |  |
| Write dataset, Local file | disco-parquet | 153.7 | 543.3 | 77.0 | yes |
| Write dataset, Local file | PyArrow | 223.6 | 836.8 | 302.2 |  |
| Write dataset, S3 | disco-parquet | 277.3 | 644.9 | 124.7 | yes |
| Write dataset, S3 | PyArrow | 277.0 | 805.6 | 403.3 | yes |
| Write dataset, S3 +20 ms | disco-parquet | 441.3 | 753.9 | 132.7 | yes |
| Write dataset, S3 +20 ms | PyArrow | 594.7 | 880.4 | 402.4 |  |
| Read file, Local file, 100 columns | disco-parquet | 44.3 | 163.1 | 329.7 | yes |
| Read file, Local file, 100 columns | PyArrow | 49.9 | 186.9 | 554.5 |  |
| Read file, Local file, 100 columns | arro3 | 174.2 | 174.2 | 207.3 | yes |
| Read file, Local file, 100 columns | DuckDB | 103.5 | 333.2 | 715.1 |  |
| Read file, S3, 100 columns | disco-parquet | 95.6 | 245.9 | 464.4 | yes |
| Read file, S3, 100 columns | PyArrow | 89.0 | 229.5 | 590.2 | yes |
| Read file, S3, 100 columns | arro3 | 255.9 | 276.6 | 560.9 |  |
| Read file, S3 +20 ms, 100 columns | disco-parquet | 237.6 | 262.6 | 492.5 | yes |
| Read file, S3 +20 ms, 100 columns | PyArrow | 292.3 | 206.7 | 504.0 | yes |
| Read file, S3 +20 ms, 100 columns | arro3 | 427.6 | 273.6 | 482.5 | yes |
| Stream file, Local file, 100 columns | disco-parquet | 56.7 | 177.6 | 167.0 | yes |
| Stream file, Local file, 100 columns | PyArrow | 75.0 | 190.2 | 511.9 |  |
| Stream file, Local file, 100 columns | arro3 | 163.8 | 163.8 | 156.5 | yes |
| Stream file, Local file, 100 columns | DuckDB | 97.5 | 317.1 | 721.2 |  |
| Stream file, S3, 100 columns | disco-parquet | 119.8 | 277.1 | 230.0 | yes |
| Stream file, S3, 100 columns | PyArrow | 115.8 | 213.3 | 516.6 | yes |
| Stream file, S3 +20 ms, 100 columns | disco-parquet | 224.3 | 283.1 | 227.6 | yes |
| Stream file, S3 +20 ms, 100 columns | PyArrow | 331.7 | 238.2 | 516.6 | yes |
| Metadata, Local file, 100 columns | disco-parquet | 0.3 | 0.3 | 4.6 | yes |
| Metadata, Local file, 100 columns | PyArrow | 0.6 | 0.6 | 3.1 | yes |
| Metadata, S3, 100 columns | disco-parquet | 1.2 | 0.8 | 9.6 | yes |
| Metadata, S3, 100 columns | PyArrow | 1.8 | 1.2 | 11.8 |  |
| Metadata, S3 +20 ms, 100 columns | disco-parquet | 21.5 | 0.7 | 9.7 | yes |
| Metadata, S3 +20 ms, 100 columns | PyArrow | 64.2 | 1.4 | 11.8 |  |
| 2 columns, Local file, 100 columns | disco-parquet | 1.6 | 3.2 | 15.1 | yes |
| 2 columns, Local file, 100 columns | PyArrow | 2.6 | 5.5 | 74.6 |  |
| 2 columns, Local file, 100 columns | DuckDB | 4.5 | 9.7 | 22.1 |  |
| 2 columns, S3, 100 columns | disco-parquet | 4.8 | 6.2 | 22.8 | yes |
| 2 columns, S3, 100 columns | PyArrow | 8.4 | 9.4 | 85.9 |  |
| 2 columns, S3 +20 ms, 100 columns | disco-parquet | 46.7 | 6.4 | 22.6 | yes |
| 2 columns, S3 +20 ms, 100 columns | PyArrow | 156.9 | 13.0 | 89.9 |  |
| Row group, Local file, 100 columns | disco-parquet | 16.9 | 55.5 | 89.7 | yes |
| Row group, Local file, 100 columns | PyArrow | 16.4 | 42.9 | 155.6 | yes |
| Row group, S3, 100 columns | disco-parquet | 42.3 | 82.5 | 131.3 | yes |
| Row group, S3, 100 columns | PyArrow | 28.9 | 48.1 | 160.4 | yes |
| Row group, S3 +20 ms, 100 columns | disco-parquet | 85.8 | 78.9 | 131.1 | yes |
| Row group, S3 +20 ms, 100 columns | PyArrow | 144.2 | 51.5 | 164.4 | yes |
| Read dataset, Local file, 100 columns | disco-parquet | 52.0 | 194.7 | 244.3 | yes |
| Read dataset, Local file, 100 columns | PyArrow | 48.9 | 179.5 | 432.9 | yes |
| Read dataset, S3, 100 columns | disco-parquet | 77.7 | 204.9 | 287.8 | yes |
| Read dataset, S3, 100 columns | PyArrow | 93.8 | 237.6 | 393.6 |  |
| Read dataset, S3 +20 ms, 100 columns | disco-parquet | 227.7 | 247.6 | 307.2 | yes |
| Read dataset, S3 +20 ms, 100 columns | PyArrow | 362.5 | 221.0 | 388.5 | yes |
| Small files, Local file, 100 columns | disco-parquet | 97.2 | 247.7 | 111.7 | yes |
| Small files, Local file, 100 columns | PyArrow | 157.0 | 527.1 | 175.8 |  |
| Small files, S3, 100 columns | disco-parquet | 125.1 | 218.9 | 211.7 | yes |
| Small files, S3, 100 columns | PyArrow | 237.2 | 560.0 | 186.5 | yes |
| Small files, S3 +20 ms, 100 columns | disco-parquet | 181.6 | 198.0 | 221.4 | yes |
| Small files, S3 +20 ms, 100 columns | PyArrow | 1,377.9 | 585.6 | 163.8 | yes |
| Write file, Local file, 100 columns | disco-parquet | 195.1 | 602.1 | 102.3 | yes |
| Write file, Local file, 100 columns | PyArrow | 1,084.0 | 1,082.8 | 29.0 | yes |
| Write file, Local file, 100 columns | arro3 | 710.3 | 709.6 | 150.6 |  |
| Write file, Local file, 100 columns | DuckDB | 173.2 | 500.5 | 436.0 | yes |
| Write file, S3, 100 columns | disco-parquet | 354.6 | 704.7 | 198.0 | yes |
| Write file, S3, 100 columns | PyArrow | 1,036.4 | 1,017.0 | 64.4 | yes |
| Write file, S3 +20 ms, 100 columns | disco-parquet | 458.2 | 757.2 | 199.1 | yes |
| Write file, S3 +20 ms, 100 columns | PyArrow | 1,139.4 | 1,018.0 | 79.3 | yes |
| Write dataset, Local file, 100 columns | disco-parquet | 147.0 | 537.2 | 110.5 | yes |
| Write dataset, Local file, 100 columns | PyArrow | 241.6 | 878.5 | 179.3 |  |
| Write dataset, S3, 100 columns | disco-parquet | 325.7 | 706.4 | 190.2 | yes |
| Write dataset, S3, 100 columns | PyArrow | 380.3 | 1,002.6 | 377.4 |  |
| Write dataset, S3 +20 ms, 100 columns | disco-parquet | 455.4 | 738.1 | 190.8 | yes |
| Write dataset, S3 +20 ms, 100 columns | PyArrow | 627.9 | 959.3 | 385.6 |  |
| Read file, Local file, Long text | disco-parquet | 34.9 | 107.2 | 189.7 | yes |
| Read file, Local file, Long text | PyArrow | 31.2 | 95.5 | 347.8 | yes |
| Read file, Local file, Long text | arro3 | 107.1 | 107.0 | 142.5 | yes |
| Read file, Local file, Long text | DuckDB | 41.4 | 143.6 | 285.4 |  |
| Read file, S3, Long text | disco-parquet | 43.8 | 114.9 | 262.5 | yes |
| Read file, S3, Long text | PyArrow | 45.1 | 102.1 | 367.0 | yes |
| Read file, S3, Long text | arro3 | 109.8 | 109.4 | 289.6 | yes |
| Read file, S3 +20 ms, Long text | disco-parquet | 107.0 | 137.9 | 244.3 | yes |
| Read file, S3 +20 ms, Long text | PyArrow | 174.2 | 106.4 | 359.0 | yes |
| Read file, S3 +20 ms, Long text | arro3 | 255.6 | 103.3 | 270.5 | yes |
| Stream file, Local file, Long text | disco-parquet | 50.5 | 94.1 | 112.9 | yes |
| Stream file, Local file, Long text | PyArrow | 39.6 | 88.1 | 184.7 | yes |
| Stream file, Local file, Long text | arro3 | 83.0 | 83.0 | 63.9 | yes |
| Stream file, Local file, Long text | DuckDB | 69.7 | 142.2 | 234.3 |  |
| Stream file, S3, Long text | disco-parquet | 60.3 | 112.5 | 121.6 | yes |
| Stream file, S3, Long text | PyArrow | 50.2 | 94.1 | 187.7 | yes |
| Stream file, S3 +20 ms, Long text | disco-parquet | 113.7 | 116.1 | 123.4 | yes |
| Stream file, S3 +20 ms, Long text | PyArrow | 138.6 | 92.3 | 193.6 | yes |
| Metadata, Local file, Long text | disco-parquet | 0.1 | 0.1 | 4.2 | yes |
| Metadata, Local file, Long text | PyArrow | 0.2 | 0.2 | 2.6 | yes |
| Metadata, S3, Long text | disco-parquet | 1.0 | 0.6 | 9.4 | yes |
| Metadata, S3, Long text | PyArrow | 1.7 | 1.0 | 11.5 |  |
| Metadata, S3 +20 ms, Long text | disco-parquet | 21.2 | 0.5 | 9.4 | yes |
| Metadata, S3 +20 ms, Long text | PyArrow | 63.4 | 1.1 | 11.5 |  |
| 2 columns, Local file, Long text | disco-parquet | 2.8 | 5.8 | 24.8 | yes |
| 2 columns, Local file, Long text | PyArrow | 3.3 | 7.9 | 79.9 |  |
| 2 columns, Local file, Long text | DuckDB | 5.9 | 18.2 | 48.7 |  |
| 2 columns, S3, Long text | disco-parquet | 7.8 | 12.1 | 39.0 | yes |
| 2 columns, S3, Long text | PyArrow | 8.9 | 11.8 | 89.4 | yes |
| 2 columns, S3 +20 ms, Long text | disco-parquet | 49.5 | 11.2 | 40.4 | yes |
| 2 columns, S3 +20 ms, Long text | PyArrow | 154.9 | 13.9 | 87.3 |  |
| Row group, Local file, Long text | disco-parquet | 7.3 | 16.6 | 55.3 | yes |
| Row group, Local file, Long text | PyArrow | 10.2 | 22.8 | 162.7 |  |
| Row group, S3, Long text | disco-parquet | 16.4 | 27.1 | 82.1 | yes |
| Row group, S3, Long text | PyArrow | 14.6 | 24.1 | 167.7 | yes |
| Row group, S3 +20 ms, Long text | disco-parquet | 57.9 | 27.9 | 94.1 | yes |
| Row group, S3 +20 ms, Long text | PyArrow | 97.5 | 23.9 | 167.6 | yes |
| Read dataset, Local file, Long text | disco-parquet | 30.5 | 109.0 | 154.2 | yes |
| Read dataset, Local file, Long text | PyArrow | 27.2 | 98.6 | 340.5 | yes |
| Read dataset, S3, Long text | disco-parquet | 45.0 | 125.9 | 186.3 | yes |
| Read dataset, S3, Long text | PyArrow | 48.6 | 119.5 | 382.1 | yes |
| Read dataset, S3 +20 ms, Long text | disco-parquet | 114.1 | 121.8 | 189.5 | yes |
| Read dataset, S3 +20 ms, Long text | PyArrow | 287.3 | 122.7 | 367.8 |  |
| Small files, Local file, Long text | disco-parquet | 12.5 | 31.1 | 44.4 | yes |
| Small files, Local file, Long text | PyArrow | 23.0 | 73.8 | 120.9 |  |
| Small files, S3, Long text | disco-parquet | 14.7 | 33.5 | 54.1 | yes |
| Small files, S3, Long text | PyArrow | 86.2 | 150.8 | 114.5 |  |
| Small files, S3 +20 ms, Long text | disco-parquet | 56.8 | 33.6 | 51.4 | yes |
| Small files, S3 +20 ms, Long text | PyArrow | 1,297.9 | 177.0 | 88.6 |  |
| Write file, Local file, Long text | disco-parquet | 73.3 | 195.7 | 65.6 | yes |
| Write file, Local file, Long text | PyArrow | 171.0 | 170.8 | 72.7 | yes |
| Write file, Local file, Long text | arro3 | 236.6 | 236.1 | 26.4 | yes |
| Write file, Local file, Long text | DuckDB | 75.1 | 261.8 | 365.5 |  |
| Write file, S3, Long text | disco-parquet | 133.8 | 226.8 | 79.6 | yes |
| Write file, S3, Long text | PyArrow | 199.9 | 184.3 | 112.1 | yes |
| Write file, S3 +20 ms, Long text | disco-parquet | 197.7 | 234.6 | 80.4 | yes |
| Write file, S3 +20 ms, Long text | PyArrow | 320.8 | 189.2 | 112.1 | yes |
| Write dataset, Local file, Long text | disco-parquet | 64.5 | 212.9 | 57.5 | yes |
| Write dataset, Local file, Long text | PyArrow | 60.6 | 218.4 | 245.1 | yes |
| Write dataset, S3, Long text | disco-parquet | 97.6 | 230.8 | 76.5 | yes |
| Write dataset, S3, Long text | PyArrow | 95.4 | 252.4 | 330.0 | yes |
| Write dataset, S3 +20 ms, Long text | disco-parquet | 130.0 | 228.4 | 77.1 | yes |
| Write dataset, S3 +20 ms, Long text | PyArrow | 356.4 | 251.5 | 299.6 |  |
| Read file, Local file, Nested | disco-parquet | 24.4 | 81.3 | 164.8 | yes |
| Read file, Local file, Nested | PyArrow | 28.7 | 85.6 | 276.2 |  |
| Read file, Local file, Nested | arro3 | 81.1 | 81.0 | 109.7 | yes |
| Read file, Local file, Nested | DuckDB | 45.9 | 144.6 | 256.3 |  |
| Read file, S3, Nested | disco-parquet | 41.8 | 105.5 | 228.6 | yes |
| Read file, S3, Nested | PyArrow | 47.9 | 100.9 | 281.3 | yes |
| Read file, S3, Nested | arro3 | 117.1 | 121.2 | 266.4 |  |
| Read file, S3 +20 ms, Nested | disco-parquet | 114.4 | 115.7 | 231.1 | yes |
| Read file, S3 +20 ms, Nested | PyArrow | 190.5 | 102.6 | 289.3 | yes |
| Read file, S3 +20 ms, Nested | arro3 | 263.6 | 109.4 | 236.4 | yes |
| Stream file, Local file, Nested | disco-parquet | 42.9 | 81.4 | 72.7 | yes |
| Stream file, Local file, Nested | PyArrow | 44.8 | 85.2 | 234.7 |  |
| Stream file, Local file, Nested | arro3 | 71.3 | 71.1 | 50.9 | yes |
| Stream file, Local file, Nested | DuckDB | 61.3 | 146.8 | 236.2 |  |
| Stream file, S3, Nested | disco-parquet | 56.0 | 101.1 | 133.2 | yes |
| Stream file, S3, Nested | PyArrow | 63.7 | 94.2 | 221.7 | yes |
| Stream file, S3 +20 ms, Nested | disco-parquet | 121.5 | 102.3 | 134.0 | yes |
| Stream file, S3 +20 ms, Nested | PyArrow | 172.8 | 92.5 | 225.7 | yes |
| Metadata, Local file, Nested | disco-parquet | 0.1 | 0.1 | 4.3 | yes |
| Metadata, Local file, Nested | PyArrow | 0.2 | 0.2 | 2.6 | yes |
| Metadata, S3, Nested | disco-parquet | 1.0 | 0.6 | 9.5 | yes |
| Metadata, S3, Nested | PyArrow | 1.6 | 1.0 | 11.5 |  |
| Metadata, S3 +20 ms, Nested | disco-parquet | 21.5 | 0.6 | 9.5 | yes |
| Metadata, S3 +20 ms, Nested | PyArrow | 63.1 | 1.0 | 11.5 |  |
| 2 columns, Local file, Nested | disco-parquet | 3.0 | 6.9 | 24.3 | yes |
| 2 columns, Local file, Nested | PyArrow | 3.4 | 8.7 | 82.0 |  |
| 2 columns, Local file, Nested | DuckDB | 6.3 | 18.5 | 46.4 |  |
| 2 columns, S3, Nested | disco-parquet | 7.5 | 13.3 | 40.2 | yes |
| 2 columns, S3, Nested | PyArrow | 10.3 | 13.5 | 95.4 |  |
| 2 columns, S3 +20 ms, Nested | disco-parquet | 49.4 | 12.3 | 40.8 | yes |
| 2 columns, S3 +20 ms, Nested | PyArrow | 155.5 | 15.5 | 89.4 |  |
| Row group, Local file, Nested | disco-parquet | 11.9 | 23.3 | 47.8 | yes |
| Row group, Local file, Nested | PyArrow | 10.7 | 19.9 | 134.8 | yes |
| Row group, S3, Nested | disco-parquet | 16.2 | 24.3 | 78.0 | yes |
| Row group, S3, Nested | PyArrow | 17.3 | 22.8 | 141.6 | yes |
| Row group, S3 +20 ms, Nested | disco-parquet | 58.0 | 25.0 | 86.6 | yes |
| Row group, S3 +20 ms, Nested | PyArrow | 100.5 | 22.9 | 125.6 | yes |
| Read dataset, Local file, Nested | disco-parquet | 25.6 | 87.7 | 131.6 | yes |
| Read dataset, Local file, Nested | PyArrow | 26.0 | 90.0 | 263.0 |  |
| Read dataset, S3, Nested | disco-parquet | 46.1 | 118.8 | 170.0 | yes |
| Read dataset, S3, Nested | PyArrow | 51.5 | 114.7 | 260.2 | yes |
| Read dataset, S3 +20 ms, Nested | disco-parquet | 128.0 | 113.6 | 176.9 | yes |
| Read dataset, S3 +20 ms, Nested | PyArrow | 296.5 | 125.1 | 244.0 |  |
| Small files, Local file, Nested | disco-parquet | 16.0 | 37.6 | 32.8 | yes |
| Small files, Local file, Nested | PyArrow | 29.3 | 95.6 | 78.4 |  |
| Small files, S3, Nested | disco-parquet | 60.5 | 64.3 | 52.2 | yes |
| Small files, S3, Nested | PyArrow | 109.8 | 173.6 | 91.4 |  |
| Small files, S3 +20 ms, Nested | disco-parquet | 117.0 | 59.3 | 55.4 | yes |
| Small files, S3 +20 ms, Nested | PyArrow | 1,320.9 | 199.1 | 82.3 |  |
| Write file, Local file, Nested | disco-parquet | 89.2 | 239.6 | 62.5 | yes |
| Write file, Local file, Nested | PyArrow | 324.3 | 321.4 | 82.7 |  |
| Write file, Local file, Nested | arro3 | 267.0 | 264.5 | 39.7 | yes |
| Write file, Local file, Nested | DuckDB | 85.5 | 264.4 | 276.0 | yes |
| Write file, S3, Nested | disco-parquet | 158.9 | 285.1 | 97.7 | yes |
| Write file, S3, Nested | PyArrow | 380.8 | 365.1 | 94.3 | yes |
| Write file, S3 +20 ms, Nested | disco-parquet | 225.2 | 287.6 | 100.3 | yes |
| Write file, S3 +20 ms, Nested | PyArrow | 461.1 | 338.8 | 122.6 |  |
| Write dataset, Local file, Nested | disco-parquet | 96.7 | 307.4 | 66.3 | yes |
| Write dataset, Local file, Nested | PyArrow | 115.3 | 431.8 | 321.6 |  |
| Write dataset, S3, Nested | disco-parquet | 151.4 | 350.8 | 97.1 | yes |
| Write dataset, S3, Nested | PyArrow | 174.6 | 481.4 | 390.2 |  |
| Write dataset, S3 +20 ms, Nested | disco-parquet | 185.4 | 368.6 | 105.2 | yes |
| Write dataset, S3 +20 ms, Nested | PyArrow | 438.2 | 508.8 | 380.8 |  |
| Read file, Local file, 16k-row groups | disco-parquet | 42.2 | 137.3 | 187.9 | yes |
| Read file, Local file, 16k-row groups | PyArrow | 58.9 | 210.9 | 482.7 |  |
| Read file, Local file, 16k-row groups | arro3 | 144.2 | 144.1 | 170.3 | yes |
| Read file, Local file, 16k-row groups | DuckDB | 64.9 | 236.7 | 236.6 |  |
| Read file, S3 +20 ms, 16k-row groups | disco-parquet | 173.9 | 173.8 | 240.2 | yes |
| Read file, S3 +20 ms, 16k-row groups | PyArrow | 248.6 | 240.6 | 528.7 |  |
| Read file, S3 +20 ms, 16k-row groups | arro3 | 2,903.0 | 225.3 | 209.4 | yes |
| Stream file, Local file, 16k-row groups | disco-parquet | 66.9 | 129.3 | 34.7 | yes |
| Stream file, Local file, 16k-row groups | PyArrow | 84.6 | 181.4 | 219.7 |  |
| Stream file, Local file, 16k-row groups | arro3 | 123.6 | 122.6 | 22.1 | yes |
| Stream file, Local file, 16k-row groups | DuckDB | 58.5 | 211.2 | 76.3 | yes |
| Stream file, S3 +20 ms, 16k-row groups | disco-parquet | 185.5 | 190.0 | 68.9 | yes |
| Stream file, S3 +20 ms, 16k-row groups | PyArrow | 269.4 | 192.5 | 220.3 |  |
| Metadata, Local file, 16k-row groups | disco-parquet | 0.4 | 0.4 | 4.9 | yes |
| Metadata, Local file, 16k-row groups | PyArrow | 0.7 | 0.7 | 3.4 | yes |
| Metadata, S3 +20 ms, 16k-row groups | disco-parquet | 42.9 | 1.1 | 9.9 | yes |
| Metadata, S3 +20 ms, 16k-row groups | PyArrow | 85.9 | 2.3 | 12.1 |  |
| 2 columns, Local file, 16k-row groups | disco-parquet | 9.6 | 29.6 | 57.9 | yes |
| 2 columns, Local file, 16k-row groups | PyArrow | 17.2 | 48.3 | 161.1 |  |
| 2 columns, Local file, 16k-row groups | DuckDB | 18.5 | 60.7 | 74.6 |  |
| 2 columns, S3 +20 ms, 16k-row groups | disco-parquet | 127.2 | 49.7 | 108.3 | yes |
| 2 columns, S3 +20 ms, 16k-row groups | PyArrow | 850.0 | 134.8 | 145.5 |  |
| Row group, Local file, 16k-row groups | disco-parquet | 0.6 | 0.6 | 7.0 | yes |
| Row group, Local file, 16k-row groups | PyArrow | 1.2 | 1.5 | 15.6 |  |
| Row group, S3 +20 ms, 16k-row groups | disco-parquet | 64.6 | 2.0 | 12.6 | yes |
| Row group, S3 +20 ms, 16k-row groups | PyArrow | 106.9 | 3.6 | 24.4 |  |
| Read dataset, Local file, 16k-row groups | disco-parquet | 38.8 | 140.4 | 173.3 | yes |
| Read dataset, Local file, 16k-row groups | PyArrow | 56.7 | 217.5 | 359.0 |  |
| Read dataset, S3 +20 ms, 16k-row groups | disco-parquet | 262.1 | 197.0 | 196.5 | yes |
| Read dataset, S3 +20 ms, 16k-row groups | PyArrow | 327.5 | 236.2 | 374.8 |  |
| Small files, Local file, 16k-row groups | disco-parquet | 9.8 | 21.6 | 21.5 | yes |
| Small files, Local file, 16k-row groups | PyArrow | 24.6 | 78.3 | 30.2 |  |
| Small files, S3 +20 ms, 16k-row groups | disco-parquet | 55.9 | 26.2 | 34.2 | yes |
| Small files, S3 +20 ms, 16k-row groups | PyArrow | 1,308.4 | 176.2 | 38.2 |  |
| Write file, Local file, 16k-row groups | disco-parquet | 250.9 | 516.0 | 17.8 | yes |
| Write file, Local file, 16k-row groups | PyArrow | 642.5 | 640.9 | 23.4 |  |
| Write file, Local file, 16k-row groups | arro3 | 579.7 | 579.5 | 11.4 | yes |
| Write file, Local file, 16k-row groups | DuckDB | 136.0 | 462.1 | 109.6 | yes |
| Write file, S3 +20 ms, 16k-row groups | disco-parquet | 413.5 | 601.2 | 53.3 | yes |
| Write file, S3 +20 ms, 16k-row groups | PyArrow | 741.0 | 610.7 | 86.7 |  |
| Write dataset, Local file, 16k-row groups | disco-parquet | 217.1 | 551.8 | 23.1 | yes |
| Write dataset, Local file, 16k-row groups | PyArrow | 171.3 | 641.1 | 221.0 | yes |
| Write dataset, S3 +20 ms, 16k-row groups | disco-parquet | 394.4 | 643.6 | 87.3 | yes |
| Write dataset, S3 +20 ms, 16k-row groups | PyArrow | 552.9 | 729.6 | 425.7 |  |
| Read file, Local file, 1M-row groups | disco-parquet | 41.5 | 141.3 | 209.1 | yes |
| Read file, Local file, 1M-row groups | PyArrow | 49.5 | 158.0 | 410.1 |  |
| Read file, Local file, 1M-row groups | arro3 | 125.5 | 125.5 | 192.4 | yes |
| Read file, Local file, 1M-row groups | DuckDB | 126.1 | 240.1 | 369.0 |  |
| Read file, S3 +20 ms, 1M-row groups | disco-parquet | 161.7 | 207.1 | 297.8 | yes |
| Read file, S3 +20 ms, 1M-row groups | PyArrow | 232.5 | 182.5 | 429.5 | yes |
| Read file, S3 +20 ms, 1M-row groups | arro3 | 321.5 | 203.4 | 491.6 |  |
| Stream file, Local file, 1M-row groups | disco-parquet | 58.8 | 112.8 | 43.7 | yes |
| Stream file, Local file, 1M-row groups | PyArrow | 69.7 | 151.7 | 242.8 |  |
| Stream file, Local file, 1M-row groups | arro3 | 114.8 | 114.7 | 30.3 | yes |
| Stream file, Local file, 1M-row groups | DuckDB | 213.6 | 249.6 | 205.3 |  |
| Stream file, S3 +20 ms, 1M-row groups | disco-parquet | 171.9 | 173.7 | 119.8 | yes |
| Stream file, S3 +20 ms, 1M-row groups | PyArrow | 240.9 | 169.7 | 243.8 | yes |
| Metadata, Local file, 1M-row groups | disco-parquet | 0.1 | 0.1 | 4.3 | yes |
| Metadata, Local file, 1M-row groups | PyArrow | 0.3 | 0.3 | 2.6 | yes |
| Metadata, S3 +20 ms, 1M-row groups | disco-parquet | 21.5 | 0.6 | 9.5 | yes |
| Metadata, S3 +20 ms, 1M-row groups | PyArrow | 64.5 | 1.4 | 11.6 |  |
| 2 columns, Local file, 1M-row groups | disco-parquet | 12.6 | 24.7 | 54.4 | yes |
| 2 columns, Local file, 1M-row groups | PyArrow | 13.8 | 28.2 | 174.0 |  |
| 2 columns, Local file, 1M-row groups | DuckDB | 26.5 | 50.7 | 107.7 |  |
| 2 columns, S3 +20 ms, 1M-row groups | disco-parquet | 69.2 | 34.8 | 132.5 | yes |
| 2 columns, S3 +20 ms, 1M-row groups | PyArrow | 170.3 | 34.2 | 195.6 | yes |
| Row group, Local file, 1M-row groups | disco-parquet | 32.4 | 65.1 | 108.2 | yes |
| Row group, Local file, 1M-row groups | PyArrow | 37.0 | 75.7 | 260.8 |  |
| Row group, S3 +20 ms, 1M-row groups | disco-parquet | 105.6 | 92.3 | 174.8 | yes |
| Row group, S3 +20 ms, 1M-row groups | PyArrow | 163.7 | 88.0 | 281.8 | yes |
| Read dataset, Local file, 1M-row groups | disco-parquet | 40.8 | 150.2 | 192.4 | yes |
| Read dataset, Local file, 1M-row groups | PyArrow | 46.4 | 166.8 | 328.9 |  |
| Read dataset, S3 +20 ms, 1M-row groups | disco-parquet | 169.3 | 195.4 | 248.1 | yes |
| Read dataset, S3 +20 ms, 1M-row groups | PyArrow | 329.7 | 208.0 | 333.7 |  |
| Small files, Local file, 1M-row groups | disco-parquet | 10.6 | 24.0 | 20.5 | yes |
| Small files, Local file, 1M-row groups | PyArrow | 24.3 | 75.8 | 30.4 |  |
| Small files, S3 +20 ms, 1M-row groups | disco-parquet | 55.3 | 28.3 | 33.6 | yes |
| Small files, S3 +20 ms, 1M-row groups | PyArrow | 1,301.5 | 180.2 | 37.6 |  |
| Write file, Local file, 1M-row groups | disco-parquet | 134.7 | 276.8 | 114.3 | yes |
| Write file, Local file, 1M-row groups | PyArrow | 317.6 | 317.3 | 58.6 | yes |
| Write file, Local file, 1M-row groups | arro3 | 312.2 | 312.1 | 61.6 | yes |
| Write file, Local file, 1M-row groups | DuckDB | 568.3 | 648.2 | 810.4 |  |
| Write file, S3 +20 ms, 1M-row groups | disco-parquet | 264.7 | 340.6 | 149.5 | yes |
| Write file, S3 +20 ms, 1M-row groups | PyArrow | 488.2 | 361.0 | 124.7 | yes |
| Write dataset, Local file, 1M-row groups | disco-parquet | 121.0 | 420.9 | 71.7 | yes |
| Write dataset, Local file, 1M-row groups | PyArrow | 206.3 | 748.3 | 268.3 |  |
| Write dataset, S3 +20 ms, 1M-row groups | disco-parquet | 248.6 | 524.4 | 112.2 | yes |
| Write dataset, S3 +20 ms, 1M-row groups | PyArrow | 595.3 | 889.0 | 408.3 |  |
| Read file, Local file, 1 CPU | disco-parquet | 142.7 | 142.6 | 207.5 | yes |
| Read file, Local file, 1 CPU | PyArrow | 183.9 | 183.8 | 352.3 |  |
| Read file, Local file, 1 CPU | arro3 | 154.7 | 154.7 | 199.5 | yes |
| Read file, Local file, 1 CPU | DuckDB | 269.0 | 267.2 | 403.6 |  |
| Read file, S3 +20 ms, 1 CPU | disco-parquet | 232.9 | 155.2 | 229.9 | yes |
| Read file, S3 +20 ms, 1 CPU | PyArrow | 353.1 | 213.0 | 361.4 |  |
| Read file, S3 +20 ms, 1 CPU | arro3 | 603.2 | 161.2 | 189.7 | yes |
| Stream file, Local file, 1 CPU | disco-parquet | 125.9 | 125.9 | 35.8 | yes |
| Stream file, Local file, 1 CPU | PyArrow | 169.5 | 169.5 | 216.8 |  |
| Stream file, Local file, 1 CPU | arro3 | 134.6 | 134.0 | 29.9 | yes |
| Stream file, Local file, 1 CPU | DuckDB | 252.5 | 251.8 | 309.0 |  |
| Stream file, S3 +20 ms, 1 CPU | disco-parquet | 231.1 | 153.3 | 86.3 | yes |
| Stream file, S3 +20 ms, 1 CPU | PyArrow | 343.2 | 194.1 | 225.6 |  |
| Metadata, Local file, 1 CPU | disco-parquet | 0.2 | 0.2 | 4.4 | yes |
| Metadata, Local file, 1 CPU | PyArrow | 0.3 | 0.3 | 2.7 | yes |
| Metadata, S3 +20 ms, 1 CPU | disco-parquet | 21.8 | 0.5 | 9.4 | yes |
| Metadata, S3 +20 ms, 1 CPU | PyArrow | 63.7 | 1.3 | 11.5 |  |
| 2 columns, Local file, 1 CPU | disco-parquet | 26.6 | 26.5 | 58.6 | yes |
| 2 columns, Local file, 1 CPU | PyArrow | 29.7 | 29.7 | 100.1 |  |
| 2 columns, Local file, 1 CPU | DuckDB | 61.7 | 59.5 | 120.4 |  |
| 2 columns, S3 +20 ms, 1 CPU | disco-parquet | 98.8 | 33.9 | 84.5 | yes |
| 2 columns, S3 +20 ms, 1 CPU | PyArrow | 228.7 | 47.1 | 133.9 |  |
| Row group, Local file, 1 CPU | disco-parquet | 3.3 | 3.3 | 11.6 | yes |
| Row group, Local file, 1 CPU | PyArrow | 3.3 | 3.2 | 22.8 | yes |
| Row group, S3 +20 ms, 1 CPU | disco-parquet | 46.7 | 4.1 | 18.4 | yes |
| Row group, S3 +20 ms, 1 CPU | PyArrow | 90.0 | 5.6 | 31.6 |  |
| Read dataset, Local file, 1 CPU | disco-parquet | 154.5 | 154.5 | 186.2 | yes |
| Read dataset, Local file, 1 CPU | PyArrow | 180.7 | 180.7 | 262.6 |  |
| Read dataset, S3 +20 ms, 1 CPU | disco-parquet | 252.1 | 152.5 | 203.9 | yes |
| Read dataset, S3 +20 ms, 1 CPU | PyArrow | 404.6 | 213.8 | 273.8 |  |
| Small files, Local file, 1 CPU | disco-parquet | 15.1 | 15.1 | 18.4 | yes |
| Small files, Local file, 1 CPU | PyArrow | 39.6 | 39.1 | 23.1 |  |
| Small files, S3 +20 ms, 1 CPU | disco-parquet | 61.4 | 19.9 | 28.3 | yes |
| Small files, S3 +20 ms, 1 CPU | PyArrow | 1,337.3 | 116.2 | 33.0 |  |
| Write file, Local file, 1 CPU | disco-parquet | 585.2 | 584.9 | 22.8 | yes |
| Write file, Local file, 1 CPU | PyArrow | 738.3 | 738.1 | 72.9 |  |
| Write file, Local file, 1 CPU | arro3 | 620.2 | 620.1 | 27.1 |  |
| Write file, Local file, 1 CPU | DuckDB | 514.0 | 499.6 | 222.0 | yes |
| Write file, S3 +20 ms, 1 CPU | disco-parquet | 774.0 | 657.6 | 100.1 | yes |
| Write file, S3 +20 ms, 1 CPU | PyArrow | 980.7 | 801.8 | 116.5 |  |
| Write dataset, Local file, 1 CPU | disco-parquet | 574.5 | 572.8 | 58.0 | yes |
| Write dataset, Local file, 1 CPU | PyArrow | 873.1 | 872.9 | 247.7 |  |
| Write dataset, S3 +20 ms, 1 CPU | disco-parquet | 806.9 | 678.4 | 113.6 | yes |
| Write dataset, S3 +20 ms, 1 CPU | PyArrow | 1,240.5 | 952.2 | 402.1 |  |
| Read file, Local file, 2 CPUs | disco-parquet | 78.1 | 138.0 | 213.7 | yes |
| Read file, Local file, 2 CPUs | PyArrow | 94.3 | 187.3 | 384.6 |  |
| Read file, Local file, 2 CPUs | arro3 | 151.2 | 151.2 | 201.4 | yes |
| Read file, Local file, 2 CPUs | DuckDB | 144.4 | 278.0 | 418.3 |  |
| Read file, S3 +20 ms, 2 CPUs | disco-parquet | 177.3 | 183.2 | 236.7 | yes |
| Read file, S3 +20 ms, 2 CPUs | PyArrow | 248.5 | 197.0 | 387.7 |  |
| Read file, S3 +20 ms, 2 CPUs | arro3 | 595.3 | 179.6 | 240.6 | yes |
| Stream file, Local file, 2 CPUs | disco-parquet | 89.8 | 131.9 | 37.3 | yes |
| Stream file, Local file, 2 CPUs | PyArrow | 124.3 | 160.5 | 236.8 |  |
| Stream file, Local file, 2 CPUs | arro3 | 124.0 | 122.4 | 30.0 | yes |
| Stream file, Local file, 2 CPUs | DuckDB | 149.0 | 237.9 | 318.4 |  |
| Stream file, S3 +20 ms, 2 CPUs | disco-parquet | 149.8 | 158.2 | 100.8 | yes |
| Stream file, S3 +20 ms, 2 CPUs | PyArrow | 302.3 | 195.1 | 241.7 |  |
| Metadata, Local file, 2 CPUs | disco-parquet | 0.2 | 0.2 | 4.4 | yes |
| Metadata, Local file, 2 CPUs | PyArrow | 0.3 | 0.3 | 2.7 | yes |
| Metadata, S3 +20 ms, 2 CPUs | disco-parquet | 21.7 | 0.6 | 9.5 | yes |
| Metadata, S3 +20 ms, 2 CPUs | PyArrow | 63.7 | 1.2 | 11.5 |  |
| 2 columns, Local file, 2 CPUs | disco-parquet | 17.5 | 31.2 | 61.5 | yes |
| 2 columns, Local file, 2 CPUs | PyArrow | 17.3 | 30.0 | 126.2 | yes |
| 2 columns, Local file, 2 CPUs | DuckDB | 27.4 | 51.7 | 118.1 |  |
| 2 columns, S3 +20 ms, 2 CPUs | disco-parquet | 87.8 | 36.6 | 83.7 | yes |
| 2 columns, S3 +20 ms, 2 CPUs | PyArrow | 227.4 | 50.1 | 133.9 |  |
| Row group, Local file, 2 CPUs | disco-parquet | 2.4 | 3.5 | 13.3 | yes |
| Row group, Local file, 2 CPUs | PyArrow | 3.1 | 3.9 | 34.9 |  |
| Row group, S3 +20 ms, 2 CPUs | disco-parquet | 46.0 | 5.2 | 20.3 | yes |
| Row group, S3 +20 ms, 2 CPUs | PyArrow | 89.7 | 6.2 | 45.7 |  |
| Read dataset, Local file, 2 CPUs | disco-parquet | 80.1 | 152.6 | 187.1 | yes |
| Read dataset, Local file, 2 CPUs | PyArrow | 90.5 | 179.1 | 295.0 |  |
| Read dataset, S3 +20 ms, 2 CPUs | disco-parquet | 185.8 | 172.4 | 246.1 | yes |
| Read dataset, S3 +20 ms, 2 CPUs | PyArrow | 345.4 | 212.9 | 303.8 |  |
| Small files, Local file, 2 CPUs | disco-parquet | 16.0 | 22.7 | 20.3 | yes |
| Small files, Local file, 2 CPUs | PyArrow | 36.0 | 66.2 | 25.8 |  |
| Small files, S3 +20 ms, 2 CPUs | disco-parquet | 59.2 | 26.3 | 31.6 | yes |
| Small files, S3 +20 ms, 2 CPUs | PyArrow | 1,301.2 | 127.3 | 35.7 |  |
| Write file, Local file, 2 CPUs | disco-parquet | 371.0 | 587.2 | 31.2 | yes |
| Write file, Local file, 2 CPUs | PyArrow | 691.0 | 689.9 | 72.7 |  |
| Write file, Local file, 2 CPUs | arro3 | 553.6 | 549.3 | 27.0 | yes |
| Write file, Local file, 2 CPUs | DuckDB | 255.2 | 451.8 | 271.7 | yes |
| Write file, S3 +20 ms, 2 CPUs | disco-parquet | 497.8 | 674.2 | 68.9 | yes |
| Write file, S3 +20 ms, 2 CPUs | PyArrow | 869.0 | 739.3 | 116.3 |  |
| Write dataset, Local file, 2 CPUs | disco-parquet | 252.7 | 495.4 | 61.9 | yes |
| Write dataset, Local file, 2 CPUs | PyArrow | 428.5 | 838.7 | 294.0 |  |
| Write dataset, S3 +20 ms, 2 CPUs | disco-parquet | 504.7 | 685.9 | 120.2 | yes |
| Write dataset, S3 +20 ms, 2 CPUs | PyArrow | 727.3 | 835.6 | 408.0 |  |
| Read file, S3 +100 ms | disco-parquet | 393.8 | 172.6 | 265.8 | yes |
| Read file, S3 +100 ms | PyArrow | 785.0 | 227.4 | 405.6 |  |
| Read file, S3 +100 ms | arro3 | 2,184.7 | 243.7 | 308.5 |  |
| Stream file, S3 +100 ms | disco-parquet | 375.5 | 170.7 | 102.4 | yes |
| Stream file, S3 +100 ms | PyArrow | 718.0 | 194.3 | 267.6 |  |
| Metadata, S3 +100 ms | disco-parquet | 101.9 | 0.7 | 9.5 | yes |
| Metadata, S3 +100 ms | PyArrow | 305.8 | 1.8 | 11.5 |  |
| 2 columns, S3 +100 ms | disco-parquet | 325.6 | 40.8 | 92.7 | yes |
| 2 columns, S3 +100 ms | PyArrow | 1,032.7 | 63.4 | 124.5 |  |
| Row group, S3 +100 ms | disco-parquet | 206.9 | 5.7 | 22.2 | yes |
| Row group, S3 +100 ms | PyArrow | 413.5 | 8.7 | 61.6 |  |
| Read dataset, S3 +100 ms | disco-parquet | 409.2 | 196.7 | 242.0 | yes |
| Read dataset, S3 +100 ms | PyArrow | 1,293.4 | 250.6 | 312.3 |  |
| Small files, S3 +100 ms | disco-parquet | 213.8 | 25.7 | 34.6 | yes |
| Small files, S3 +100 ms | PyArrow | 5,945.6 | 169.5 | 35.7 |  |
| Write file, S3 +100 ms | disco-parquet | 645.4 | 713.5 | 109.5 | yes |
| Write file, S3 +100 ms | PyArrow | 1,336.8 | 803.6 | 153.3 |  |
| Write dataset, S3 +100 ms | disco-parquet | 930.2 | 656.6 | 129.2 | yes |
| Write dataset, S3 +100 ms | PyArrow | 1,789.1 | 883.4 | 431.3 |  |
