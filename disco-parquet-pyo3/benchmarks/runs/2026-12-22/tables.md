# Every number

**Frontier**: no other library is at least as good in wall time, CPU time and memory, and better in one. **Clear**: against each other library, even the worst process beats that library's best by more than 5% in at least one of the three.

| Library | Workloads | Fastest | Least CPU | Least memory | Frontier | Clear |
|---|---:|---:|---:|---:|---:|---:|
| disco-parquet | 216 | 201 | 176 | 160 | 216 | 203 |
| PyArrow | 216 | 14 | 27 | 19 | 54 | 23 |
| arro3 | 54 | 0 | 13 | 37 | 42 | 31 |
| DuckDB | 32 | 1 | 0 | 0 | 1 | 0 |

disco-parquet is ahead of every rival in all three at once in 131 of 216 workloads. Counting only two of the three, it is on the wall time/CPU time frontier in 206 and on the wall time/memory frontier in 216.

## Where disco-parquet is not on the frontier (0)


## All workloads

| Workload | Library | Wall ms | CPU ms | Peak MiB | Frontier |
|---|---|---:|---:|---:|---|
| Read file, Local file | disco-parquet | 45.6 | 149.8 | 220.5 | yes |
| Read file, Local file | PyArrow | 48.1 | 183.2 | 414.9 |  |
| Read file, Local file | arro3 | 171.2 | 171.0 | 198.2 | yes |
| Read file, Local file | DuckDB | 78.1 | 280.0 | 388.9 |  |
| Read file, Buffer | disco-parquet | 43.0 | 147.4 | 248.8 | yes |
| Read file, Buffer | PyArrow | 44.2 | 169.9 | 318.6 |  |
| Read file, Buffer | arro3 | 137.6 | 137.5 | 203.2 | yes |
| Read file, BytesIO | disco-parquet | 50.1 | 151.8 | 272.7 | yes |
| Read file, BytesIO | PyArrow | 52.5 | 183.8 | 400.8 |  |
| Read file, BytesIO | arro3 | 153.1 | 152.6 | 203.7 | yes |
| Read file, Python file | disco-parquet | 59.9 | 163.8 | 260.7 | yes |
| Read file, Python file | PyArrow | 61.2 | 195.9 | 499.1 |  |
| Read file, Python file | arro3 | 173.9 | 173.7 | 200.8 | yes |
| Read file, Python file +1 ms | disco-parquet | 63.4 | 165.0 | 265.8 | yes |
| Read file, Python file +1 ms | PyArrow | 64.5 | 198.0 | 489.0 |  |
| Read file, Python file +1 ms | arro3 | 4,392.1 | 298.8 | 193.1 | yes |
| Read file, HTTP | disco-parquet | 71.3 | 202.3 | 266.3 | yes |
| Read file, HTTP | PyArrow | 143.2 | 277.3 | 508.3 |  |
| Read file, HTTP | arro3 | 220.1 | 228.8 | 294.4 |  |
| Read file, HTTP +20 ms | disco-parquet | 196.8 | 198.9 | 264.8 | yes |
| Read file, HTTP +20 ms | PyArrow | 321.1 | 319.7 | 495.5 |  |
| Read file, HTTP +20 ms | arro3 | 627.6 | 228.5 | 340.0 |  |
| Read file, S3 | disco-parquet | 76.8 | 190.0 | 263.3 | yes |
| Read file, S3 | PyArrow | 75.7 | 210.3 | 420.1 | yes |
| Read file, S3 | arro3 | 228.2 | 227.7 | 317.6 |  |
| Read file, S3 +20 ms | disco-parquet | 174.2 | 194.7 | 255.0 | yes |
| Read file, S3 +20 ms | PyArrow | 237.2 | 207.0 | 389.7 |  |
| Read file, S3 +20 ms | arro3 | 624.5 | 222.1 | 334.9 |  |
| Stream file, Local file | disco-parquet | 75.1 | 147.3 | 41.6 | yes |
| Stream file, Local file | PyArrow | 89.1 | 193.1 | 250.9 |  |
| Stream file, Local file | arro3 | 131.8 | 131.5 | 30.6 | yes |
| Stream file, Local file | DuckDB | 135.7 | 269.4 | 299.8 |  |
| Stream file, Buffer | disco-parquet | 83.0 | 159.2 | 42.9 | yes |
| Stream file, Buffer | PyArrow | 66.0 | 161.7 | 138.7 | yes |
| Stream file, Buffer | arro3 | 124.8 | 123.5 | 30.0 | yes |
| Stream file, BytesIO | disco-parquet | 78.9 | 138.2 | 59.4 | yes |
| Stream file, BytesIO | PyArrow | 102.5 | 207.9 | 235.0 |  |
| Stream file, BytesIO | arro3 | 143.0 | 143.0 | 30.2 | yes |
| Stream file, Python file | disco-parquet | 83.7 | 140.9 | 59.5 | yes |
| Stream file, Python file | PyArrow | 126.4 | 228.4 | 260.2 |  |
| Stream file, Python file | arro3 | 139.7 | 138.5 | 29.6 | yes |
| Stream file, Python file +1 ms | disco-parquet | 101.2 | 137.3 | 60.4 | yes |
| Stream file, Python file +1 ms | PyArrow | 131.9 | 229.5 | 266.5 |  |
| Stream file, Python file +1 ms | arro3 | 4,405.4 | 313.0 | 29.1 | yes |
| Stream file, HTTP | disco-parquet | 80.6 | 191.4 | 136.1 | yes |
| Stream file, HTTP | PyArrow | 179.9 | 280.3 | 292.6 |  |
| Stream file, HTTP | arro3 | 5,478.5 | 5,232.7 | 45.6 | yes |
| Stream file, HTTP +20 ms | disco-parquet | 168.5 | 186.5 | 98.3 | yes |
| Stream file, HTTP +20 ms | PyArrow | 363.5 | 290.8 | 297.7 |  |
| Stream file, HTTP +20 ms | arro3 | 47,923.5 | 5,578.9 | 44.9 | yes |
| Stream file, S3 | disco-parquet | 88.7 | 191.3 | 118.2 | yes |
| Stream file, S3 | PyArrow | 110.9 | 200.6 | 291.8 |  |
| Stream file, S3 | arro3 | 6,548.7 | 5,462.8 | 45.0 | yes |
| Stream file, S3 +20 ms | disco-parquet | 164.8 | 183.9 | 100.9 | yes |
| Stream file, S3 +20 ms | PyArrow | 296.0 | 224.0 | 251.7 |  |
| Stream file, S3 +20 ms | arro3 | 50,133.0 | 5,841.1 | 45.8 | yes |
| Metadata, Local file | disco-parquet | 0.2 | 0.2 | 4.1 | yes |
| Metadata, Local file | PyArrow | 0.4 | 0.4 | 2.6 | yes |
| Metadata, Python file | disco-parquet | 0.2 | 0.2 | 3.9 | yes |
| Metadata, Python file | PyArrow | 0.3 | 0.3 | 2.5 | yes |
| Metadata, Python file +1 ms | disco-parquet | 1.3 | 0.3 | 3.9 | yes |
| Metadata, Python file +1 ms | PyArrow | 1.4 | 0.4 | 2.5 | yes |
| Metadata, HTTP | disco-parquet | 1.1 | 0.8 | 9.1 | yes |
| Metadata, HTTP | PyArrow | 2.4 | 1.8 | 2.8 | yes |
| Metadata, HTTP +20 ms | disco-parquet | 21.6 | 0.7 | 9.1 | yes |
| Metadata, HTTP +20 ms | PyArrow | 66.6 | 2.7 | 2.8 | yes |
| Metadata, S3 | disco-parquet | 1.5 | 0.9 | 9.4 | yes |
| Metadata, S3 | PyArrow | 1.7 | 1.0 | 11.6 |  |
| Metadata, S3 +20 ms | disco-parquet | 22.1 | 0.9 | 9.4 | yes |
| Metadata, S3 +20 ms | PyArrow | 65.7 | 1.9 | 11.6 |  |
| 2 columns, Local file | disco-parquet | 12.4 | 35.5 | 63.9 | yes |
| 2 columns, Local file | PyArrow | 13.1 | 36.2 | 140.3 |  |
| 2 columns, Local file | DuckDB | 21.5 | 66.3 | 114.9 |  |
| 2 columns, Python file | disco-parquet | 15.7 | 42.3 | 69.3 | yes |
| 2 columns, Python file | PyArrow | 23.6 | 52.3 | 150.5 |  |
| 2 columns, Python file +1 ms | disco-parquet | 43.0 | 37.9 | 69.6 | yes |
| 2 columns, Python file +1 ms | PyArrow | 55.3 | 51.7 | 153.4 |  |
| 2 columns, HTTP | disco-parquet | 29.1 | 43.7 | 89.6 | yes |
| 2 columns, HTTP | PyArrow | 131.1 | 151.0 | 298.8 |  |
| 2 columns, HTTP +20 ms | disco-parquet | 99.0 | 52.4 | 89.5 | yes |
| 2 columns, HTTP +20 ms | PyArrow | 938.2 | 203.8 | 279.3 |  |
| 2 columns, S3 | disco-parquet | 29.2 | 46.5 | 94.3 | yes |
| 2 columns, S3 | PyArrow | 28.2 | 48.6 | 152.1 | yes |
| 2 columns, S3 +20 ms | disco-parquet | 89.7 | 45.4 | 89.5 | yes |
| 2 columns, S3 +20 ms | PyArrow | 228.2 | 49.8 | 146.0 |  |
| Row group, Local file | disco-parquet | 2.5 | 4.0 | 14.5 | yes |
| Row group, Local file | PyArrow | 3.2 | 5.8 | 56.9 |  |
| Row group, Python file | disco-parquet | 3.1 | 4.0 | 17.0 | yes |
| Row group, Python file | PyArrow | 4.3 | 7.2 | 53.9 |  |
| Row group, Python file +1 ms | disco-parquet | 5.8 | 4.8 | 16.3 | yes |
| Row group, Python file +1 ms | PyArrow | 6.5 | 6.8 | 47.9 |  |
| Row group, HTTP | disco-parquet | 4.3 | 5.2 | 23.0 | yes |
| Row group, HTTP | PyArrow | 7.7 | 9.0 | 54.7 |  |
| Row group, HTTP +20 ms | disco-parquet | 47.3 | 6.1 | 21.2 | yes |
| Row group, HTTP +20 ms | PyArrow | 94.4 | 11.1 | 52.7 |  |
| Row group, S3 | disco-parquet | 4.9 | 5.2 | 23.5 | yes |
| Row group, S3 | PyArrow | 5.9 | 7.2 | 61.7 |  |
| Row group, S3 +20 ms | disco-parquet | 47.7 | 5.9 | 22.4 | yes |
| Row group, S3 +20 ms | PyArrow | 90.1 | 8.8 | 65.7 |  |
| Read dataset, Local file | disco-parquet | 46.3 | 164.0 | 203.3 | yes |
| Read dataset, Local file | PyArrow | 51.8 | 196.0 | 347.2 |  |
| Read dataset, S3 | disco-parquet | 65.0 | 175.6 | 238.9 | yes |
| Read dataset, S3 | PyArrow | 81.7 | 222.6 | 360.7 |  |
| Read dataset, S3 +20 ms | disco-parquet | 170.0 | 182.5 | 246.9 | yes |
| Read dataset, S3 +20 ms | PyArrow | 333.2 | 212.1 | 336.0 |  |
| Small files, Local file | disco-parquet | 10.4 | 23.9 | 24.1 | yes |
| Small files, Local file | PyArrow | 21.9 | 67.3 | 29.8 |  |
| Small files, S3 | disco-parquet | 20.7 | 34.6 | 35.8 | yes |
| Small files, S3 | PyArrow | 90.4 | 151.6 | 39.3 |  |
| Small files, S3 +20 ms | disco-parquet | 57.4 | 31.2 | 35.6 | yes |
| Small files, S3 +20 ms | PyArrow | 1,344.9 | 222.8 | 37.7 |  |
| Write file, Local file | disco-parquet | 76.2 | 231.5 | 30.7 | yes |
| Write file, Local file | PyArrow | 735.6 | 731.8 | 72.7 |  |
| Write file, Local file | arro3 | 579.7 | 579.0 | 26.8 | yes |
| Write file, Local file | DuckDB | 154.5 | 498.3 | 222.4 |  |
| Write file, BytesIO | disco-parquet | 83.0 | 249.2 | 71.7 | yes |
| Write file, BytesIO | PyArrow | 909.8 | 908.5 | 163.4 |  |
| Write file, BytesIO | arro3 | 634.4 | 632.0 | 114.8 |  |
| Write file, Python file | disco-parquet | 75.2 | 231.8 | 32.2 | yes |
| Write file, Python file | PyArrow | 846.7 | 842.2 | 73.6 |  |
| Write file, Python file | arro3 | 599.1 | 594.0 | 26.5 | yes |
| Write file, Python file +1 ms | disco-parquet | 110.5 | 249.4 | 30.7 | yes |
| Write file, Python file +1 ms | PyArrow | 3,128.2 | 1,041.2 | 73.6 |  |
| Write file, Python file +1 ms | arro3 | 13,930.4 | 1,062.5 | 26.8 | yes |
| Write file, S3 | disco-parquet | 151.0 | 284.9 | 72.9 | yes |
| Write file, S3 | PyArrow | 945.2 | 942.7 | 114.2 |  |
| Write file, S3 +20 ms | disco-parquet | 210.8 | 283.8 | 75.8 | yes |
| Write file, S3 +20 ms | PyArrow | 1,051.4 | 917.4 | 116.1 |  |
| Write dataset, Local file | disco-parquet | 67.5 | 233.4 | 42.2 | yes |
| Write dataset, Local file | PyArrow | 261.1 | 967.9 | 290.0 |  |
| Write dataset, S3 | disco-parquet | 123.8 | 309.7 | 66.2 | yes |
| Write dataset, S3 | PyArrow | 320.4 | 959.9 | 394.6 |  |
| Write dataset, S3 +20 ms | disco-parquet | 156.8 | 278.9 | 68.6 | yes |
| Write dataset, S3 +20 ms | PyArrow | 614.6 | 943.7 | 412.2 |  |
| Read file, Local file, 100 columns | disco-parquet | 44.8 | 167.3 | 330.5 | yes |
| Read file, Local file, 100 columns | PyArrow | 48.2 | 177.4 | 522.7 |  |
| Read file, Local file, 100 columns | arro3 | 172.3 | 171.6 | 206.9 | yes |
| Read file, Local file, 100 columns | DuckDB | 86.3 | 300.7 | 726.2 |  |
| Read file, S3, 100 columns | disco-parquet | 96.4 | 238.1 | 474.4 | yes |
| Read file, S3, 100 columns | PyArrow | 87.0 | 243.6 | 611.8 | yes |
| Read file, S3, 100 columns | arro3 | 281.4 | 297.5 | 560.8 |  |
| Read file, S3 +20 ms, 100 columns | disco-parquet | 228.7 | 239.8 | 493.6 | yes |
| Read file, S3 +20 ms, 100 columns | PyArrow | 293.4 | 224.1 | 591.9 | yes |
| Read file, S3 +20 ms, 100 columns | arro3 | 464.0 | 305.0 | 640.7 |  |
| Stream file, Local file, 100 columns | disco-parquet | 60.4 | 186.3 | 169.8 | yes |
| Stream file, Local file, 100 columns | PyArrow | 80.0 | 202.4 | 529.8 |  |
| Stream file, Local file, 100 columns | arro3 | 162.6 | 162.2 | 155.4 | yes |
| Stream file, Local file, 100 columns | DuckDB | 107.7 | 346.5 | 826.1 |  |
| Stream file, S3, 100 columns | disco-parquet | 100.4 | 244.7 | 279.5 | yes |
| Stream file, S3, 100 columns | PyArrow | 123.9 | 236.4 | 516.6 | yes |
| Stream file, S3 +20 ms, 100 columns | disco-parquet | 233.8 | 232.8 | 268.6 | yes |
| Stream file, S3 +20 ms, 100 columns | PyArrow | 320.8 | 243.3 | 522.4 |  |
| Metadata, Local file, 100 columns | disco-parquet | 0.3 | 0.3 | 4.4 | yes |
| Metadata, Local file, 100 columns | PyArrow | 0.6 | 0.6 | 3.1 | yes |
| Metadata, S3, 100 columns | disco-parquet | 1.4 | 1.0 | 9.6 | yes |
| Metadata, S3, 100 columns | PyArrow | 2.4 | 1.5 | 11.9 |  |
| Metadata, S3 +20 ms, 100 columns | disco-parquet | 22.4 | 1.0 | 9.6 | yes |
| Metadata, S3 +20 ms, 100 columns | PyArrow | 65.4 | 2.1 | 11.9 |  |
| 2 columns, Local file, 100 columns | disco-parquet | 1.9 | 3.2 | 15.3 | yes |
| 2 columns, Local file, 100 columns | PyArrow | 3.9 | 6.6 | 72.5 |  |
| 2 columns, Local file, 100 columns | DuckDB | 5.5 | 10.9 | 22.6 |  |
| 2 columns, S3, 100 columns | disco-parquet | 5.0 | 6.1 | 22.2 | yes |
| 2 columns, S3, 100 columns | PyArrow | 8.0 | 9.7 | 85.8 |  |
| 2 columns, S3 +20 ms, 100 columns | disco-parquet | 48.1 | 7.1 | 22.8 | yes |
| 2 columns, S3 +20 ms, 100 columns | PyArrow | 157.4 | 13.1 | 89.9 |  |
| Row group, Local file, 100 columns | disco-parquet | 16.7 | 52.8 | 89.5 | yes |
| Row group, Local file, 100 columns | PyArrow | 21.3 | 46.8 | 163.6 | yes |
| Row group, S3, 100 columns | disco-parquet | 35.1 | 74.7 | 133.3 | yes |
| Row group, S3, 100 columns | PyArrow | 34.9 | 55.4 | 162.4 | yes |
| Row group, S3 +20 ms, 100 columns | disco-parquet | 94.6 | 84.5 | 133.7 | yes |
| Row group, S3 +20 ms, 100 columns | PyArrow | 149.9 | 58.2 | 166.4 | yes |
| Read dataset, Local file, 100 columns | disco-parquet | 52.7 | 199.1 | 247.5 | yes |
| Read dataset, Local file, 100 columns | PyArrow | 54.2 | 196.6 | 442.3 | yes |
| Read dataset, S3, 100 columns | disco-parquet | 88.7 | 235.4 | 287.1 | yes |
| Read dataset, S3, 100 columns | PyArrow | 95.1 | 238.0 | 392.0 |  |
| Read dataset, S3 +20 ms, 100 columns | disco-parquet | 229.2 | 210.2 | 301.8 | yes |
| Read dataset, S3 +20 ms, 100 columns | PyArrow | 379.7 | 242.7 | 397.1 |  |
| Small files, Local file, 100 columns | disco-parquet | 97.9 | 252.6 | 109.2 | yes |
| Small files, Local file, 100 columns | PyArrow | 162.3 | 527.1 | 203.7 |  |
| Small files, S3, 100 columns | disco-parquet | 132.1 | 221.3 | 202.2 | yes |
| Small files, S3, 100 columns | PyArrow | 231.3 | 541.5 | 185.1 | yes |
| Small files, S3 +20 ms, 100 columns | disco-parquet | 190.1 | 218.1 | 212.2 | yes |
| Small files, S3 +20 ms, 100 columns | PyArrow | 1,422.0 | 706.0 | 164.3 | yes |
| Write file, Local file, 100 columns | disco-parquet | 65.1 | 196.8 | 78.4 | yes |
| Write file, Local file, 100 columns | PyArrow | 1,085.1 | 1,084.8 | 29.0 | yes |
| Write file, Local file, 100 columns | arro3 | 738.5 | 736.0 | 151.5 |  |
| Write file, Local file, 100 columns | DuckDB | 171.3 | 498.0 | 434.4 |  |
| Write file, S3, 100 columns | disco-parquet | 170.3 | 284.4 | 152.4 | yes |
| Write file, S3, 100 columns | PyArrow | 1,182.2 | 1,191.7 | 64.3 | yes |
| Write file, S3 +20 ms, 100 columns | disco-parquet | 246.5 | 290.3 | 156.7 | yes |
| Write file, S3 +20 ms, 100 columns | PyArrow | 1,295.7 | 1,159.0 | 64.3 | yes |
| Write dataset, Local file, 100 columns | disco-parquet | 63.4 | 222.8 | 76.0 | yes |
| Write dataset, Local file, 100 columns | PyArrow | 239.7 | 896.1 | 163.2 |  |
| Write dataset, S3, 100 columns | disco-parquet | 152.0 | 291.2 | 97.0 | yes |
| Write dataset, S3, 100 columns | PyArrow | 379.2 | 1,023.2 | 371.6 |  |
| Write dataset, S3 +20 ms, 100 columns | disco-parquet | 198.7 | 299.9 | 95.0 | yes |
| Write dataset, S3 +20 ms, 100 columns | PyArrow | 658.4 | 998.6 | 371.6 |  |
| Read file, Local file, Long text | disco-parquet | 35.6 | 110.6 | 187.3 | yes |
| Read file, Local file, Long text | PyArrow | 33.3 | 101.5 | 337.8 | yes |
| Read file, Local file, Long text | arro3 | 103.0 | 103.0 | 156.7 | yes |
| Read file, Local file, Long text | DuckDB | 46.7 | 147.8 | 293.2 |  |
| Read file, S3, Long text | disco-parquet | 49.6 | 120.1 | 247.1 | yes |
| Read file, S3, Long text | PyArrow | 48.6 | 113.0 | 359.0 | yes |
| Read file, S3, Long text | arro3 | 114.3 | 110.6 | 282.5 | yes |
| Read file, S3 +20 ms, Long text | disco-parquet | 104.1 | 127.7 | 246.7 | yes |
| Read file, S3 +20 ms, Long text | PyArrow | 186.4 | 116.1 | 355.0 | yes |
| Read file, S3 +20 ms, Long text | arro3 | 265.8 | 113.8 | 299.8 | yes |
| Stream file, Local file, Long text | disco-parquet | 48.9 | 102.0 | 103.7 | yes |
| Stream file, Local file, Long text | PyArrow | 44.6 | 97.7 | 178.6 | yes |
| Stream file, Local file, Long text | arro3 | 92.1 | 92.1 | 67.7 | yes |
| Stream file, Local file, Long text | DuckDB | 73.4 | 144.1 | 232.3 |  |
| Stream file, S3, Long text | disco-parquet | 65.9 | 116.6 | 126.1 | yes |
| Stream file, S3, Long text | PyArrow | 53.3 | 100.5 | 199.7 | yes |
| Stream file, S3 +20 ms, Long text | disco-parquet | 122.2 | 124.4 | 129.5 | yes |
| Stream file, S3 +20 ms, Long text | PyArrow | 153.5 | 106.8 | 185.6 | yes |
| Metadata, Local file, Long text | disco-parquet | 0.1 | 0.1 | 4.1 | yes |
| Metadata, Local file, Long text | PyArrow | 0.3 | 0.3 | 2.6 | yes |
| Metadata, S3, Long text | disco-parquet | 1.0 | 0.7 | 9.4 | yes |
| Metadata, S3, Long text | PyArrow | 1.8 | 1.1 | 11.6 |  |
| Metadata, S3 +20 ms, Long text | disco-parquet | 21.9 | 0.8 | 9.4 | yes |
| Metadata, S3 +20 ms, Long text | PyArrow | 64.5 | 1.7 | 11.6 |  |
| 2 columns, Local file, Long text | disco-parquet | 3.2 | 6.5 | 25.6 | yes |
| 2 columns, Local file, Long text | PyArrow | 4.5 | 9.1 | 77.8 |  |
| 2 columns, Local file, Long text | DuckDB | 8.3 | 20.9 | 46.8 |  |
| 2 columns, S3, Long text | disco-parquet | 9.8 | 13.4 | 40.9 | yes |
| 2 columns, S3, Long text | PyArrow | 10.3 | 14.0 | 87.3 |  |
| 2 columns, S3 +20 ms, Long text | disco-parquet | 52.9 | 15.1 | 41.1 | yes |
| 2 columns, S3 +20 ms, Long text | PyArrow | 160.0 | 17.4 | 91.4 |  |
| Row group, Local file, Long text | disco-parquet | 9.5 | 20.6 | 58.0 | yes |
| Row group, Local file, Long text | PyArrow | 11.1 | 26.0 | 166.7 |  |
| Row group, S3, Long text | disco-parquet | 18.9 | 33.0 | 78.6 | yes |
| Row group, S3, Long text | PyArrow | 17.6 | 27.1 | 175.6 | yes |
| Row group, S3 +20 ms, Long text | disco-parquet | 62.0 | 34.2 | 94.5 | yes |
| Row group, S3 +20 ms, Long text | PyArrow | 103.2 | 29.6 | 167.6 | yes |
| Read dataset, Local file, Long text | disco-parquet | 34.6 | 121.9 | 155.7 | yes |
| Read dataset, Local file, Long text | PyArrow | 30.8 | 109.8 | 354.6 | yes |
| Read dataset, S3, Long text | disco-parquet | 46.4 | 126.5 | 182.3 | yes |
| Read dataset, S3, Long text | PyArrow | 52.0 | 131.7 | 371.9 |  |
| Read dataset, S3 +20 ms, Long text | disco-parquet | 116.0 | 133.9 | 192.8 | yes |
| Read dataset, S3 +20 ms, Long text | PyArrow | 302.0 | 137.0 | 363.7 |  |
| Small files, Local file, Long text | disco-parquet | 13.7 | 32.5 | 48.5 | yes |
| Small files, Local file, Long text | PyArrow | 22.4 | 69.7 | 94.7 |  |
| Small files, S3, Long text | disco-parquet | 16.7 | 35.8 | 53.6 | yes |
| Small files, S3, Long text | PyArrow | 92.4 | 154.1 | 114.8 |  |
| Small files, S3 +20 ms, Long text | disco-parquet | 59.1 | 37.7 | 53.4 | yes |
| Small files, S3 +20 ms, Long text | PyArrow | 1,333.9 | 210.9 | 96.5 |  |
| Write file, Local file, Long text | disco-parquet | 63.6 | 186.6 | 73.4 | yes |
| Write file, Local file, Long text | PyArrow | 183.8 | 183.6 | 72.6 | yes |
| Write file, Local file, Long text | arro3 | 234.3 | 234.2 | 26.4 | yes |
| Write file, Local file, Long text | DuckDB | 78.6 | 274.4 | 374.5 |  |
| Write file, S3, Long text | disco-parquet | 105.6 | 217.6 | 86.9 | yes |
| Write file, S3, Long text | PyArrow | 230.2 | 214.9 | 112.2 | yes |
| Write file, S3 +20 ms, Long text | disco-parquet | 170.0 | 221.5 | 88.5 | yes |
| Write file, S3 +20 ms, Long text | PyArrow | 355.2 | 212.5 | 112.0 | yes |
| Write dataset, Local file, Long text | disco-parquet | 54.2 | 198.4 | 65.9 | yes |
| Write dataset, Local file, Long text | PyArrow | 66.8 | 241.2 | 207.0 |  |
| Write dataset, S3, Long text | disco-parquet | 83.2 | 211.1 | 83.1 | yes |
| Write dataset, S3, Long text | PyArrow | 101.2 | 274.4 | 326.0 |  |
| Write dataset, S3 +20 ms, Long text | disco-parquet | 130.6 | 229.5 | 86.9 | yes |
| Write dataset, S3 +20 ms, Long text | PyArrow | 363.2 | 256.2 | 323.6 |  |
| Read file, Local file, Nested | disco-parquet | 26.4 | 93.2 | 164.5 | yes |
| Read file, Local file, Nested | PyArrow | 29.9 | 89.7 | 296.1 | yes |
| Read file, Local file, Nested | arro3 | 91.5 | 91.4 | 108.4 | yes |
| Read file, Local file, Nested | DuckDB | 47.3 | 158.2 | 260.9 |  |
| Read file, S3, Nested | disco-parquet | 49.1 | 128.8 | 213.2 | yes |
| Read file, S3, Nested | PyArrow | 51.3 | 107.0 | 285.4 | yes |
| Read file, S3, Nested | arro3 | 128.8 | 126.6 | 248.5 | yes |
| Read file, S3 +20 ms, Nested | disco-parquet | 120.4 | 123.7 | 212.7 | yes |
| Read file, S3 +20 ms, Nested | PyArrow | 198.6 | 110.5 | 279.3 | yes |
| Read file, S3 +20 ms, Nested | arro3 | 269.0 | 118.3 | 269.1 | yes |
| Stream file, Local file, Nested | disco-parquet | 49.9 | 91.2 | 68.3 | yes |
| Stream file, Local file, Nested | PyArrow | 48.7 | 90.8 | 236.7 | yes |
| Stream file, Local file, Nested | arro3 | 77.9 | 77.8 | 50.6 | yes |
| Stream file, Local file, Nested | DuckDB | 69.2 | 157.4 | 226.9 |  |
| Stream file, S3, Nested | disco-parquet | 58.7 | 113.2 | 124.9 | yes |
| Stream file, S3, Nested | PyArrow | 65.9 | 99.1 | 239.7 | yes |
| Stream file, S3 +20 ms, Nested | disco-parquet | 125.3 | 105.5 | 129.3 | yes |
| Stream file, S3 +20 ms, Nested | PyArrow | 176.8 | 99.9 | 239.7 | yes |
| Metadata, Local file, Nested | disco-parquet | 0.2 | 0.2 | 4.1 | yes |
| Metadata, Local file, Nested | PyArrow | 0.4 | 0.4 | 2.6 | yes |
| Metadata, S3, Nested | disco-parquet | 1.3 | 0.7 | 9.5 | yes |
| Metadata, S3, Nested | PyArrow | 1.8 | 1.0 | 11.6 |  |
| Metadata, S3 +20 ms, Nested | disco-parquet | 22.4 | 0.9 | 9.4 | yes |
| Metadata, S3 +20 ms, Nested | PyArrow | 64.8 | 1.9 | 11.6 |  |
| 2 columns, Local file, Nested | disco-parquet | 3.4 | 7.4 | 25.9 | yes |
| 2 columns, Local file, Nested | PyArrow | 4.3 | 10.2 | 77.9 |  |
| 2 columns, Local file, Nested | DuckDB | 8.0 | 20.4 | 47.4 |  |
| 2 columns, S3, Nested | disco-parquet | 8.3 | 12.0 | 40.5 | yes |
| 2 columns, S3, Nested | PyArrow | 11.8 | 16.3 | 91.5 |  |
| 2 columns, S3 +20 ms, Nested | disco-parquet | 51.7 | 13.4 | 40.2 | yes |
| 2 columns, S3 +20 ms, Nested | PyArrow | 160.2 | 17.5 | 93.5 |  |
| Row group, Local file, Nested | disco-parquet | 12.1 | 26.2 | 47.3 | yes |
| Row group, Local file, Nested | PyArrow | 11.4 | 20.3 | 112.7 | yes |
| Row group, S3, Nested | disco-parquet | 19.2 | 30.5 | 66.2 | yes |
| Row group, S3, Nested | PyArrow | 18.5 | 25.8 | 135.7 | yes |
| Row group, S3 +20 ms, Nested | disco-parquet | 60.6 | 29.3 | 77.1 | yes |
| Row group, S3 +20 ms, Nested | PyArrow | 100.8 | 24.7 | 127.6 | yes |
| Read dataset, Local file, Nested | disco-parquet | 29.1 | 98.2 | 129.9 | yes |
| Read dataset, Local file, Nested | PyArrow | 29.7 | 101.9 | 243.0 |  |
| Read dataset, S3, Nested | disco-parquet | 46.7 | 113.1 | 175.3 | yes |
| Read dataset, S3, Nested | PyArrow | 53.4 | 121.0 | 274.4 |  |
| Read dataset, S3 +20 ms, Nested | disco-parquet | 137.5 | 118.3 | 179.4 | yes |
| Read dataset, S3 +20 ms, Nested | PyArrow | 303.4 | 127.6 | 256.0 |  |
| Small files, Local file, Nested | disco-parquet | 16.3 | 36.7 | 36.1 | yes |
| Small files, Local file, Nested | PyArrow | 27.8 | 92.0 | 81.9 |  |
| Small files, S3, Nested | disco-parquet | 68.3 | 69.2 | 53.3 | yes |
| Small files, S3, Nested | PyArrow | 114.5 | 173.3 | 87.8 |  |
| Small files, S3 +20 ms, Nested | disco-parquet | 124.4 | 64.2 | 55.4 | yes |
| Small files, S3 +20 ms, Nested | PyArrow | 1,370.5 | 248.8 | 73.5 |  |
| Write file, Local file, Nested | disco-parquet | 38.4 | 122.1 | 51.8 | yes |
| Write file, Local file, Nested | PyArrow | 376.3 | 376.2 | 82.7 |  |
| Write file, Local file, Nested | arro3 | 281.5 | 281.4 | 39.4 | yes |
| Write file, Local file, Nested | DuckDB | 90.6 | 274.3 | 279.4 |  |
| Write file, S3, Nested | disco-parquet | 95.9 | 153.6 | 83.7 | yes |
| Write file, S3, Nested | PyArrow | 395.8 | 383.2 | 94.0 |  |
| Write file, S3 +20 ms, Nested | disco-parquet | 163.2 | 165.2 | 84.5 | yes |
| Write file, S3 +20 ms, Nested | PyArrow | 580.9 | 444.4 | 122.5 |  |
| Write dataset, Local file, Nested | disco-parquet | 33.9 | 121.0 | 39.5 | yes |
| Write dataset, Local file, Nested | PyArrow | 136.7 | 516.3 | 289.5 |  |
| Write dataset, S3, Nested | disco-parquet | 81.5 | 161.1 | 54.7 | yes |
| Write dataset, S3, Nested | PyArrow | 189.2 | 523.5 | 394.4 |  |
| Write dataset, S3 +20 ms, Nested | disco-parquet | 124.1 | 175.8 | 55.2 | yes |
| Write dataset, S3 +20 ms, Nested | PyArrow | 456.5 | 547.3 | 387.8 |  |
| Read file, Local file, 16k-row groups | disco-parquet | 47.0 | 151.1 | 195.6 | yes |
| Read file, Local file, 16k-row groups | PyArrow | 66.2 | 240.0 | 489.1 |  |
| Read file, Local file, 16k-row groups | arro3 | 164.0 | 164.0 | 166.9 | yes |
| Read file, Local file, 16k-row groups | DuckDB | 71.8 | 261.3 | 239.8 |  |
| Read file, S3 +20 ms, 16k-row groups | disco-parquet | 199.2 | 203.4 | 232.9 | yes |
| Read file, S3 +20 ms, 16k-row groups | PyArrow | 285.7 | 299.7 | 513.1 |  |
| Read file, S3 +20 ms, 16k-row groups | arro3 | 3,104.5 | 276.9 | 208.3 | yes |
| Stream file, Local file, 16k-row groups | disco-parquet | 81.1 | 160.8 | 35.1 | yes |
| Stream file, Local file, 16k-row groups | PyArrow | 102.8 | 208.4 | 209.6 |  |
| Stream file, Local file, 16k-row groups | arro3 | 135.2 | 134.6 | 21.6 | yes |
| Stream file, Local file, 16k-row groups | DuckDB | 66.2 | 231.3 | 74.2 | yes |
| Stream file, S3 +20 ms, 16k-row groups | disco-parquet | 223.5 | 233.8 | 76.1 | yes |
| Stream file, S3 +20 ms, 16k-row groups | PyArrow | 304.4 | 226.1 | 228.3 | yes |
| Metadata, Local file, 16k-row groups | disco-parquet | 0.4 | 0.4 | 4.6 | yes |
| Metadata, Local file, 16k-row groups | PyArrow | 1.0 | 1.0 | 3.4 | yes |
| Metadata, S3 +20 ms, 16k-row groups | disco-parquet | 45.5 | 2.3 | 9.8 | yes |
| Metadata, S3 +20 ms, 16k-row groups | PyArrow | 88.6 | 3.3 | 12.1 |  |
| 2 columns, Local file, 16k-row groups | disco-parquet | 13.3 | 34.6 | 60.1 | yes |
| 2 columns, Local file, 16k-row groups | PyArrow | 18.3 | 48.2 | 170.3 |  |
| 2 columns, Local file, 16k-row groups | DuckDB | 21.6 | 68.4 | 75.4 |  |
| 2 columns, S3 +20 ms, 16k-row groups | disco-parquet | 133.3 | 52.7 | 105.5 | yes |
| 2 columns, S3 +20 ms, 16k-row groups | PyArrow | 877.7 | 173.3 | 157.2 |  |
| Row group, Local file, 16k-row groups | disco-parquet | 0.8 | 0.8 | 7.0 | yes |
| Row group, Local file, 16k-row groups | PyArrow | 1.8 | 2.2 | 17.6 |  |
| Row group, S3 +20 ms, 16k-row groups | disco-parquet | 66.5 | 2.8 | 12.4 | yes |
| Row group, S3 +20 ms, 16k-row groups | PyArrow | 113.2 | 5.4 | 26.3 |  |
| Read dataset, Local file, 16k-row groups | disco-parquet | 40.3 | 145.2 | 172.9 | yes |
| Read dataset, Local file, 16k-row groups | PyArrow | 70.8 | 267.5 | 385.1 |  |
| Read dataset, S3 +20 ms, 16k-row groups | disco-parquet | 303.0 | 198.6 | 198.1 | yes |
| Read dataset, S3 +20 ms, 16k-row groups | PyArrow | 369.7 | 324.7 | 389.4 |  |
| Small files, Local file, 16k-row groups | disco-parquet | 11.5 | 23.5 | 23.1 | yes |
| Small files, Local file, 16k-row groups | PyArrow | 25.1 | 82.0 | 30.2 |  |
| Small files, S3 +20 ms, 16k-row groups | disco-parquet | 63.2 | 36.3 | 36.6 | yes |
| Small files, S3 +20 ms, 16k-row groups | PyArrow | 1,341.6 | 202.9 | 38.5 |  |
| Write file, Local file, 16k-row groups | disco-parquet | 127.3 | 367.2 | 14.6 | yes |
| Write file, Local file, 16k-row groups | PyArrow | 668.7 | 668.0 | 23.4 |  |
| Write file, Local file, 16k-row groups | arro3 | 610.5 | 610.4 | 11.2 | yes |
| Write file, Local file, 16k-row groups | DuckDB | 147.7 | 517.3 | 108.7 |  |
| Write file, S3 +20 ms, 16k-row groups | disco-parquet | 240.8 | 348.9 | 51.2 | yes |
| Write file, S3 +20 ms, 16k-row groups | PyArrow | 776.5 | 660.9 | 86.6 |  |
| Write dataset, Local file, 16k-row groups | disco-parquet | 121.6 | 400.3 | 15.9 | yes |
| Write dataset, Local file, 16k-row groups | PyArrow | 209.6 | 766.4 | 194.9 |  |
| Write dataset, S3 +20 ms, 16k-row groups | disco-parquet | 184.5 | 358.2 | 48.4 | yes |
| Write dataset, S3 +20 ms, 16k-row groups | PyArrow | 608.1 | 900.0 | 400.9 |  |
| Read file, Local file, 1M-row groups | disco-parquet | 44.6 | 153.2 | 211.8 | yes |
| Read file, Local file, 1M-row groups | PyArrow | 59.6 | 170.7 | 436.1 |  |
| Read file, Local file, 1M-row groups | arro3 | 132.2 | 131.2 | 192.7 | yes |
| Read file, Local file, 1M-row groups | DuckDB | 128.7 | 246.8 | 366.9 |  |
| Read file, S3 +20 ms, 1M-row groups | disco-parquet | 153.0 | 195.1 | 292.2 | yes |
| Read file, S3 +20 ms, 1M-row groups | PyArrow | 240.6 | 180.2 | 435.4 | yes |
| Read file, S3 +20 ms, 1M-row groups | arro3 | 316.8 | 208.3 | 401.9 |  |
| Stream file, Local file, 1M-row groups | disco-parquet | 70.8 | 136.0 | 43.5 | yes |
| Stream file, Local file, 1M-row groups | PyArrow | 76.6 | 166.8 | 234.8 |  |
| Stream file, Local file, 1M-row groups | arro3 | 121.6 | 120.9 | 29.8 | yes |
| Stream file, Local file, 1M-row groups | DuckDB | 238.2 | 270.3 | 210.9 |  |
| Stream file, S3 +20 ms, 1M-row groups | disco-parquet | 174.7 | 168.2 | 132.9 | yes |
| Stream file, S3 +20 ms, 1M-row groups | PyArrow | 259.4 | 184.0 | 233.8 |  |
| Metadata, Local file, 1M-row groups | disco-parquet | 0.2 | 0.2 | 4.1 | yes |
| Metadata, Local file, 1M-row groups | PyArrow | 0.5 | 0.4 | 2.6 | yes |
| Metadata, S3 +20 ms, 1M-row groups | disco-parquet | 22.7 | 1.0 | 9.4 | yes |
| Metadata, S3 +20 ms, 1M-row groups | PyArrow | 65.3 | 1.7 | 11.6 |  |
| 2 columns, Local file, 1M-row groups | disco-parquet | 15.6 | 27.3 | 54.5 | yes |
| 2 columns, Local file, 1M-row groups | PyArrow | 18.8 | 35.7 | 187.9 |  |
| 2 columns, Local file, 1M-row groups | DuckDB | 29.6 | 55.4 | 102.2 |  |
| 2 columns, S3 +20 ms, 1M-row groups | disco-parquet | 65.6 | 32.4 | 111.4 | yes |
| 2 columns, S3 +20 ms, 1M-row groups | PyArrow | 174.7 | 38.6 | 207.5 |  |
| Row group, Local file, 1M-row groups | disco-parquet | 32.9 | 70.4 | 110.6 | yes |
| Row group, Local file, 1M-row groups | PyArrow | 37.3 | 81.7 | 268.8 |  |
| Row group, S3 +20 ms, 1M-row groups | disco-parquet | 116.1 | 98.5 | 166.6 | yes |
| Row group, S3 +20 ms, 1M-row groups | PyArrow | 175.9 | 93.2 | 263.7 | yes |
| Read dataset, Local file, 1M-row groups | disco-parquet | 43.5 | 163.6 | 187.9 | yes |
| Read dataset, Local file, 1M-row groups | PyArrow | 49.0 | 175.4 | 324.8 |  |
| Read dataset, S3 +20 ms, 1M-row groups | disco-parquet | 172.7 | 188.8 | 241.7 | yes |
| Read dataset, S3 +20 ms, 1M-row groups | PyArrow | 344.8 | 227.4 | 334.0 |  |
| Small files, Local file, 1M-row groups | disco-parquet | 11.9 | 26.4 | 20.8 | yes |
| Small files, Local file, 1M-row groups | PyArrow | 22.7 | 68.4 | 30.4 |  |
| Small files, S3 +20 ms, 1M-row groups | disco-parquet | 61.9 | 34.1 | 35.1 | yes |
| Small files, S3 +20 ms, 1M-row groups | PyArrow | 1,334.1 | 211.6 | 38.4 |  |
| Write file, Local file, 1M-row groups | disco-parquet | 90.1 | 259.9 | 142.8 | yes |
| Write file, Local file, 1M-row groups | PyArrow | 340.3 | 340.1 | 58.6 | yes |
| Write file, Local file, 1M-row groups | arro3 | 324.5 | 324.5 | 60.9 | yes |
| Write file, Local file, 1M-row groups | DuckDB | 616.6 | 680.3 | 719.4 |  |
| Write file, S3 +20 ms, 1M-row groups | disco-parquet | 238.8 | 361.7 | 190.9 | yes |
| Write file, S3 +20 ms, 1M-row groups | PyArrow | 554.9 | 410.9 | 124.6 | yes |
| Write dataset, Local file, 1M-row groups | disco-parquet | 64.0 | 229.7 | 50.5 | yes |
| Write dataset, Local file, 1M-row groups | PyArrow | 244.4 | 947.6 | 288.1 |  |
| Write dataset, S3 +20 ms, 1M-row groups | disco-parquet | 166.8 | 286.5 | 79.3 | yes |
| Write dataset, S3 +20 ms, 1M-row groups | PyArrow | 628.9 | 997.1 | 400.0 |  |
| Read file, Local file, 1 CPU | disco-parquet | 145.0 | 143.5 | 207.6 | yes |
| Read file, Local file, 1 CPU | PyArrow | 182.2 | 182.1 | 350.2 |  |
| Read file, Local file, 1 CPU | arro3 | 156.3 | 156.3 | 200.5 | yes |
| Read file, Local file, 1 CPU | DuckDB | 293.4 | 288.5 | 410.2 |  |
| Read file, S3 +20 ms, 1 CPU | disco-parquet | 232.7 | 165.5 | 224.8 | yes |
| Read file, S3 +20 ms, 1 CPU | PyArrow | 361.9 | 212.1 | 359.5 |  |
| Read file, S3 +20 ms, 1 CPU | arro3 | 614.3 | 184.9 | 189.9 | yes |
| Stream file, Local file, 1 CPU | disco-parquet | 130.6 | 128.9 | 36.2 | yes |
| Stream file, Local file, 1 CPU | PyArrow | 161.1 | 160.7 | 216.8 |  |
| Stream file, Local file, 1 CPU | arro3 | 137.6 | 137.6 | 30.5 | yes |
| Stream file, Local file, 1 CPU | DuckDB | 272.0 | 271.7 | 306.2 |  |
| Stream file, S3 +20 ms, 1 CPU | disco-parquet | 265.1 | 159.1 | 85.9 | yes |
| Stream file, S3 +20 ms, 1 CPU | PyArrow | 370.0 | 199.4 | 225.7 |  |
| Metadata, Local file, 1 CPU | disco-parquet | 0.2 | 0.2 | 4.1 | yes |
| Metadata, Local file, 1 CPU | PyArrow | 0.3 | 0.3 | 2.7 | yes |
| Metadata, S3 +20 ms, 1 CPU | disco-parquet | 21.8 | 0.6 | 9.3 | yes |
| Metadata, S3 +20 ms, 1 CPU | PyArrow | 64.6 | 1.8 | 11.6 |  |
| 2 columns, Local file, 1 CPU | disco-parquet | 29.8 | 29.6 | 60.1 | yes |
| 2 columns, Local file, 1 CPU | PyArrow | 30.3 | 30.3 | 100.1 |  |
| 2 columns, Local file, 1 CPU | DuckDB | 63.0 | 62.5 | 128.8 |  |
| 2 columns, S3 +20 ms, 1 CPU | disco-parquet | 102.3 | 35.2 | 84.8 | yes |
| 2 columns, S3 +20 ms, 1 CPU | PyArrow | 233.7 | 51.6 | 119.9 |  |
| Row group, Local file, 1 CPU | disco-parquet | 3.6 | 3.6 | 12.0 | yes |
| Row group, Local file, 1 CPU | PyArrow | 3.8 | 3.8 | 22.7 |  |
| Row group, S3 +20 ms, 1 CPU | disco-parquet | 48.3 | 4.5 | 18.4 | yes |
| Row group, S3 +20 ms, 1 CPU | PyArrow | 92.7 | 6.8 | 31.6 |  |
| Read dataset, Local file, 1 CPU | disco-parquet | 152.9 | 152.6 | 192.0 | yes |
| Read dataset, Local file, 1 CPU | PyArrow | 186.8 | 186.7 | 262.6 |  |
| Read dataset, S3 +20 ms, 1 CPU | disco-parquet | 260.3 | 158.6 | 209.8 | yes |
| Read dataset, S3 +20 ms, 1 CPU | PyArrow | 416.5 | 218.7 | 273.8 |  |
| Small files, Local file, 1 CPU | disco-parquet | 15.8 | 15.7 | 19.3 | yes |
| Small files, Local file, 1 CPU | PyArrow | 41.2 | 41.0 | 25.3 |  |
| Small files, S3 +20 ms, 1 CPU | disco-parquet | 63.4 | 21.7 | 28.7 | yes |
| Small files, S3 +20 ms, 1 CPU | PyArrow | 1,365.5 | 146.4 | 33.8 |  |
| Write file, Local file, 1 CPU | disco-parquet | 230.1 | 230.0 | 16.5 | yes |
| Write file, Local file, 1 CPU | PyArrow | 816.0 | 815.7 | 72.8 |  |
| Write file, Local file, 1 CPU | arro3 | 622.6 | 622.1 | 27.0 |  |
| Write file, Local file, 1 CPU | DuckDB | 506.9 | 497.6 | 227.1 |  |
| Write file, S3 +20 ms, 1 CPU | disco-parquet | 369.7 | 271.9 | 64.1 | yes |
| Write file, S3 +20 ms, 1 CPU | PyArrow | 1,065.0 | 901.6 | 114.3 |  |
| Write dataset, Local file, 1 CPU | disco-parquet | 230.0 | 229.9 | 23.4 | yes |
| Write dataset, Local file, 1 CPU | PyArrow | 968.4 | 968.1 | 241.6 |  |
| Write dataset, S3 +20 ms, 1 CPU | disco-parquet | 329.4 | 280.1 | 52.0 | yes |
| Write dataset, S3 +20 ms, 1 CPU | PyArrow | 1,356.3 | 1,084.0 | 383.3 |  |
| Read file, Local file, 2 CPUs | disco-parquet | 76.5 | 142.8 | 225.4 | yes |
| Read file, Local file, 2 CPUs | PyArrow | 101.8 | 201.9 | 404.5 |  |
| Read file, Local file, 2 CPUs | arro3 | 151.8 | 150.2 | 203.4 | yes |
| Read file, Local file, 2 CPUs | DuckDB | 149.0 | 280.4 | 426.2 |  |
| Read file, S3 +20 ms, 2 CPUs | disco-parquet | 202.9 | 188.1 | 240.1 | yes |
| Read file, S3 +20 ms, 2 CPUs | PyArrow | 273.3 | 213.5 | 419.7 |  |
| Read file, S3 +20 ms, 2 CPUs | arro3 | 636.4 | 203.5 | 218.6 | yes |
| Stream file, Local file, 2 CPUs | disco-parquet | 94.0 | 140.2 | 38.2 | yes |
| Stream file, Local file, 2 CPUs | PyArrow | 135.0 | 184.2 | 216.8 |  |
| Stream file, Local file, 2 CPUs | arro3 | 137.3 | 137.0 | 30.5 | yes |
| Stream file, Local file, 2 CPUs | DuckDB | 158.7 | 279.2 | 308.1 |  |
| Stream file, S3 +20 ms, 2 CPUs | disco-parquet | 162.9 | 180.5 | 90.9 | yes |
| Stream file, S3 +20 ms, 2 CPUs | PyArrow | 333.4 | 218.5 | 239.7 |  |
| Metadata, Local file, 2 CPUs | disco-parquet | 0.2 | 0.2 | 4.1 | yes |
| Metadata, Local file, 2 CPUs | PyArrow | 0.3 | 0.3 | 2.7 | yes |
| Metadata, S3 +20 ms, 2 CPUs | disco-parquet | 23.0 | 1.1 | 9.4 | yes |
| Metadata, S3 +20 ms, 2 CPUs | PyArrow | 64.4 | 1.7 | 11.5 |  |
| 2 columns, Local file, 2 CPUs | disco-parquet | 17.4 | 32.5 | 62.7 | yes |
| 2 columns, Local file, 2 CPUs | PyArrow | 19.7 | 31.1 | 126.1 | yes |
| 2 columns, Local file, 2 CPUs | DuckDB | 33.8 | 61.5 | 123.8 |  |
| 2 columns, S3 +20 ms, 2 CPUs | disco-parquet | 91.3 | 45.5 | 83.3 | yes |
| 2 columns, S3 +20 ms, 2 CPUs | PyArrow | 231.2 | 52.0 | 138.0 |  |
| Row group, Local file, 2 CPUs | disco-parquet | 2.5 | 3.3 | 12.7 | yes |
| Row group, Local file, 2 CPUs | PyArrow | 3.8 | 4.7 | 34.8 |  |
| Row group, S3 +20 ms, 2 CPUs | disco-parquet | 48.4 | 6.1 | 20.3 | yes |
| Row group, S3 +20 ms, 2 CPUs | PyArrow | 93.3 | 7.4 | 45.7 |  |
| Read dataset, Local file, 2 CPUs | disco-parquet | 80.7 | 157.3 | 196.9 | yes |
| Read dataset, Local file, 2 CPUs | PyArrow | 100.0 | 197.4 | 298.9 |  |
| Read dataset, S3 +20 ms, 2 CPUs | disco-parquet | 205.3 | 181.0 | 253.2 | yes |
| Read dataset, S3 +20 ms, 2 CPUs | PyArrow | 349.2 | 235.0 | 306.2 |  |
| Small files, Local file, 2 CPUs | disco-parquet | 17.5 | 24.6 | 20.0 | yes |
| Small files, Local file, 2 CPUs | PyArrow | 35.0 | 61.9 | 25.6 |  |
| Small files, S3 +20 ms, 2 CPUs | disco-parquet | 60.7 | 27.7 | 32.4 | yes |
| Small files, S3 +20 ms, 2 CPUs | PyArrow | 1,351.9 | 174.5 | 34.7 |  |
| Write file, Local file, 2 CPUs | disco-parquet | 118.2 | 224.5 | 22.4 | yes |
| Write file, Local file, 2 CPUs | PyArrow | 872.2 | 865.3 | 72.7 |  |
| Write file, Local file, 2 CPUs | arro3 | 658.1 | 654.9 | 27.0 |  |
| Write file, Local file, 2 CPUs | DuckDB | 288.0 | 514.9 | 258.8 |  |
| Write file, S3 +20 ms, 2 CPUs | disco-parquet | 265.1 | 288.2 | 66.2 | yes |
| Write file, S3 +20 ms, 2 CPUs | PyArrow | 1,032.3 | 909.3 | 116.2 |  |
| Write dataset, Local file, 2 CPUs | disco-parquet | 122.8 | 237.2 | 32.6 | yes |
| Write dataset, Local file, 2 CPUs | PyArrow | 484.1 | 962.3 | 277.6 |  |
| Write dataset, S3 +20 ms, 2 CPUs | disco-parquet | 211.8 | 320.9 | 64.4 | yes |
| Write dataset, S3 +20 ms, 2 CPUs | PyArrow | 860.5 | 1,032.3 | 393.9 |  |
| Read file, S3 +100 ms | disco-parquet | 424.1 | 220.1 | 271.6 | yes |
| Read file, S3 +100 ms | PyArrow | 797.2 | 282.0 | 411.7 |  |
| Read file, S3 +100 ms | arro3 | 2,161.3 | 223.5 | 318.8 |  |
| Stream file, S3 +100 ms | disco-parquet | 391.7 | 191.1 | 103.0 | yes |
| Stream file, S3 +100 ms | PyArrow | 749.9 | 225.9 | 265.7 |  |
| Metadata, S3 +100 ms | disco-parquet | 103.7 | 1.2 | 9.4 | yes |
| Metadata, S3 +100 ms | PyArrow | 307.3 | 2.1 | 11.6 |  |
| 2 columns, S3 +100 ms | disco-parquet | 330.5 | 52.1 | 94.3 | yes |
| 2 columns, S3 +100 ms | PyArrow | 1,040.6 | 87.2 | 127.7 |  |
| Row group, S3 +100 ms | disco-parquet | 210.3 | 7.5 | 22.0 | yes |
| Row group, S3 +100 ms | PyArrow | 413.6 | 9.9 | 57.7 |  |
| Read dataset, S3 +100 ms | disco-parquet | 420.0 | 207.8 | 249.4 | yes |
| Read dataset, S3 +100 ms | PyArrow | 1,304.4 | 270.3 | 312.4 |  |
| Small files, S3 +100 ms | disco-parquet | 219.8 | 35.0 | 35.5 | yes |
| Small files, S3 +100 ms | PyArrow | 6,019.1 | 263.7 | 38.1 |  |
| Write file, S3 +100 ms | disco-parquet | 450.3 | 304.7 | 73.7 | yes |
| Write file, S3 +100 ms | PyArrow | 1,450.8 | 936.5 | 129.6 |  |
| Write dataset, S3 +100 ms | disco-parquet | 323.4 | 291.2 | 68.5 | yes |
| Write dataset, S3 +100 ms | PyArrow | 1,813.5 | 869.0 | 446.3 |  |
