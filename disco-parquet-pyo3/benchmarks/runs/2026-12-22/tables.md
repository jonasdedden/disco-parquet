# Every number

**Frontier**: no other library is at least as good in wall time, CPU time and memory, and better in one. **Clear**: against each other library, even the worst process beats that library's best by more than 5% in at least one of the three.

| Library | Workloads | Fastest | Least CPU | Least memory | Frontier | Clear |
|---|---:|---:|---:|---:|---:|---:|
| disco-parquet | 216 | 196 | 165 | 158 | 216 | 204 |
| PyArrow | 216 | 20 | 33 | 18 | 62 | 31 |
| arro3 | 54 | 0 | 18 | 40 | 42 | 31 |

disco-parquet is ahead of every rival in all three at once in 122 of 216 workloads. Counting only two of the three, it is on the wall time/CPU time frontier in 203 and on the wall time/memory frontier in 216.

## Where disco-parquet is not on the frontier (0)


## All workloads

| Workload | Library | Wall ms | CPU ms | Peak MiB | Frontier |
|---|---|---:|---:|---:|---|
| Read file, Local file | disco-parquet | 45.5 | 162.2 | 233.2 | yes |
| Read file, Local file | PyArrow | 51.2 | 185.6 | 428.6 |  |
| Read file, Local file | arro3 | 150.8 | 150.8 | 204.8 | yes |
| Read file, Buffer | disco-parquet | 46.2 | 141.6 | 215.3 | yes |
| Read file, Buffer | PyArrow | 43.5 | 167.1 | 314.6 | yes |
| Read file, Buffer | arro3 | 135.1 | 134.7 | 198.0 | yes |
| Read file, BytesIO | disco-parquet | 53.1 | 158.8 | 271.7 | yes |
| Read file, BytesIO | PyArrow | 53.7 | 183.0 | 410.8 |  |
| Read file, BytesIO | arro3 | 148.8 | 148.8 | 200.6 | yes |
| Read file, Python file | disco-parquet | 54.6 | 167.8 | 277.6 | yes |
| Read file, Python file | PyArrow | 67.1 | 209.5 | 503.1 |  |
| Read file, Python file | arro3 | 170.2 | 170.2 | 196.1 | yes |
| Read file, Python file +1 ms | disco-parquet | 58.2 | 145.4 | 273.6 | yes |
| Read file, Python file +1 ms | PyArrow | 67.9 | 200.4 | 497.1 |  |
| Read file, Python file +1 ms | arro3 | 4,367.9 | 283.4 | 190.6 | yes |
| Read file, HTTP | disco-parquet | 66.6 | 180.8 | 262.6 | yes |
| Read file, HTTP | PyArrow | 130.4 | 264.2 | 522.1 |  |
| Read file, HTTP | arro3 | 203.4 | 205.6 | 348.1 |  |
| Read file, HTTP +20 ms | disco-parquet | 178.5 | 176.0 | 262.0 | yes |
| Read file, HTTP +20 ms | PyArrow | 323.8 | 300.0 | 504.7 |  |
| Read file, HTTP +20 ms | arro3 | 624.9 | 215.4 | 302.6 |  |
| Read file, S3 | disco-parquet | 70.2 | 183.4 | 258.5 | yes |
| Read file, S3 | PyArrow | 73.4 | 202.8 | 429.9 |  |
| Read file, S3 | arro3 | 217.4 | 209.2 | 351.0 |  |
| Read file, S3 +20 ms | disco-parquet | 167.1 | 195.4 | 271.4 | yes |
| Read file, S3 +20 ms | PyArrow | 224.5 | 204.2 | 415.9 |  |
| Read file, S3 +20 ms | arro3 | 618.5 | 196.7 | 317.8 |  |
| Stream file, Local file | disco-parquet | 76.2 | 165.7 | 41.3 | yes |
| Stream file, Local file | PyArrow | 85.2 | 179.1 | 270.9 |  |
| Stream file, Local file | arro3 | 133.0 | 132.2 | 30.2 | yes |
| Stream file, Buffer | disco-parquet | 86.6 | 174.2 | 38.8 | yes |
| Stream file, Buffer | PyArrow | 70.1 | 160.3 | 146.7 | yes |
| Stream file, Buffer | arro3 | 121.7 | 121.6 | 30.5 | yes |
| Stream file, BytesIO | disco-parquet | 74.8 | 131.7 | 56.8 | yes |
| Stream file, BytesIO | PyArrow | 91.6 | 182.6 | 240.9 |  |
| Stream file, BytesIO | arro3 | 126.4 | 126.0 | 29.6 | yes |
| Stream file, Python file | disco-parquet | 85.0 | 145.0 | 60.0 | yes |
| Stream file, Python file | PyArrow | 117.0 | 208.7 | 260.3 |  |
| Stream file, Python file | arro3 | 140.3 | 140.1 | 29.6 | yes |
| Stream file, Python file +1 ms | disco-parquet | 101.3 | 136.4 | 61.0 | yes |
| Stream file, Python file +1 ms | PyArrow | 130.6 | 221.5 | 266.4 |  |
| Stream file, Python file +1 ms | arro3 | 4,338.4 | 259.7 | 29.8 | yes |
| Stream file, HTTP | disco-parquet | 82.4 | 189.2 | 125.4 | yes |
| Stream file, HTTP | PyArrow | 180.3 | 279.1 | 324.2 |  |
| Stream file, HTTP | arro3 | 5,120.0 | 5,112.7 | 45.5 | yes |
| Stream file, HTTP +20 ms | disco-parquet | 165.7 | 185.1 | 103.4 | yes |
| Stream file, HTTP +20 ms | PyArrow | 378.6 | 289.8 | 304.5 |  |
| Stream file, HTTP +20 ms | arro3 | 47,369.4 | 5,341.2 | 44.8 | yes |
| Stream file, S3 | disco-parquet | 83.2 | 176.5 | 122.0 | yes |
| Stream file, S3 | PyArrow | 107.8 | 188.6 | 275.9 |  |
| Stream file, S3 | arro3 | 6,104.7 | 5,154.8 | 46.2 | yes |
| Stream file, S3 +20 ms | disco-parquet | 162.6 | 183.2 | 109.7 | yes |
| Stream file, S3 +20 ms | PyArrow | 271.7 | 207.9 | 263.6 |  |
| Stream file, S3 +20 ms | arro3 | 48,788.0 | 5,287.3 | 45.7 | yes |
| Metadata, Local file | disco-parquet | 0.2 | 0.2 | 4.5 | yes |
| Metadata, Local file | PyArrow | 0.3 | 0.3 | 2.7 | yes |
| Metadata, Python file | disco-parquet | 0.2 | 0.2 | 4.0 | yes |
| Metadata, Python file | PyArrow | 0.4 | 0.4 | 2.5 | yes |
| Metadata, Python file +1 ms | disco-parquet | 1.3 | 0.2 | 4.0 | yes |
| Metadata, Python file +1 ms | PyArrow | 1.4 | 0.3 | 2.6 | yes |
| Metadata, HTTP | disco-parquet | 0.8 | 0.6 | 8.9 | yes |
| Metadata, HTTP | PyArrow | 2.8 | 2.0 | 2.8 | yes |
| Metadata, HTTP +20 ms | disco-parquet | 21.3 | 0.6 | 8.9 | yes |
| Metadata, HTTP +20 ms | PyArrow | 64.7 | 2.6 | 2.8 | yes |
| Metadata, S3 | disco-parquet | 0.9 | 0.6 | 9.6 | yes |
| Metadata, S3 | PyArrow | 1.8 | 1.1 | 11.6 |  |
| Metadata, S3 +20 ms | disco-parquet | 21.5 | 0.5 | 9.6 | yes |
| Metadata, S3 +20 ms | PyArrow | 64.3 | 1.5 | 11.6 |  |
| 2 columns, Local file | disco-parquet | 12.2 | 32.8 | 65.0 | yes |
| 2 columns, Local file | PyArrow | 11.1 | 33.7 | 152.3 | yes |
| 2 columns, Python file | disco-parquet | 14.3 | 38.6 | 67.4 | yes |
| 2 columns, Python file | PyArrow | 21.7 | 44.8 | 141.0 |  |
| 2 columns, Python file +1 ms | disco-parquet | 42.5 | 37.8 | 72.4 | yes |
| 2 columns, Python file +1 ms | PyArrow | 52.8 | 43.7 | 148.8 |  |
| 2 columns, HTTP | disco-parquet | 26.7 | 43.1 | 89.9 | yes |
| 2 columns, HTTP | PyArrow | 139.3 | 160.6 | 306.0 |  |
| 2 columns, HTTP +20 ms | disco-parquet | 98.3 | 46.8 | 92.6 | yes |
| 2 columns, HTTP +20 ms | PyArrow | 942.3 | 175.7 | 274.7 |  |
| 2 columns, S3 | disco-parquet | 25.1 | 44.6 | 88.0 | yes |
| 2 columns, S3 | PyArrow | 27.3 | 48.5 | 144.2 |  |
| 2 columns, S3 +20 ms | disco-parquet | 84.7 | 41.0 | 94.5 | yes |
| 2 columns, S3 +20 ms | PyArrow | 226.3 | 47.7 | 142.1 |  |
| Row group, Local file | disco-parquet | 2.3 | 3.7 | 14.4 | yes |
| Row group, Local file | PyArrow | 2.8 | 5.7 | 58.9 |  |
| Row group, Python file | disco-parquet | 3.3 | 4.5 | 18.0 | yes |
| Row group, Python file | PyArrow | 3.8 | 5.6 | 47.9 |  |
| Row group, Python file +1 ms | disco-parquet | 5.3 | 4.2 | 16.4 | yes |
| Row group, Python file +1 ms | PyArrow | 5.9 | 6.2 | 51.9 |  |
| Row group, HTTP | disco-parquet | 4.3 | 5.5 | 22.4 | yes |
| Row group, HTTP | PyArrow | 7.9 | 9.7 | 60.6 |  |
| Row group, HTTP +20 ms | disco-parquet | 46.3 | 5.7 | 21.2 | yes |
| Row group, HTTP +20 ms | PyArrow | 92.5 | 11.0 | 55.2 |  |
| Row group, S3 | disco-parquet | 5.1 | 5.3 | 22.6 | yes |
| Row group, S3 | PyArrow | 6.0 | 6.4 | 63.8 |  |
| Row group, S3 +20 ms | disco-parquet | 46.9 | 5.8 | 22.4 | yes |
| Row group, S3 +20 ms | PyArrow | 90.7 | 7.8 | 61.8 |  |
| Read dataset, Local file | disco-parquet | 40.0 | 150.4 | 204.1 | yes |
| Read dataset, Local file | PyArrow | 49.9 | 187.5 | 349.3 |  |
| Read dataset, S3 | disco-parquet | 71.3 | 186.5 | 236.5 | yes |
| Read dataset, S3 | PyArrow | 76.4 | 211.3 | 354.6 |  |
| Read dataset, S3 +20 ms | disco-parquet | 166.0 | 189.2 | 240.3 | yes |
| Read dataset, S3 +20 ms | PyArrow | 340.1 | 233.1 | 338.1 |  |
| Small files, Local file | disco-parquet | 10.9 | 26.1 | 23.1 | yes |
| Small files, Local file | PyArrow | 21.4 | 66.3 | 30.0 |  |
| Small files, S3 | disco-parquet | 15.0 | 27.9 | 37.0 | yes |
| Small files, S3 | PyArrow | 87.7 | 145.6 | 39.7 |  |
| Small files, S3 +20 ms | disco-parquet | 56.4 | 27.1 | 35.7 | yes |
| Small files, S3 +20 ms | PyArrow | 1,322.2 | 190.6 | 38.2 |  |
| Write file, Local file | disco-parquet | 223.3 | 608.5 | 42.5 | yes |
| Write file, Local file | PyArrow | 731.9 | 731.6 | 72.7 |  |
| Write file, Local file | arro3 | 611.0 | 610.7 | 27.0 | yes |
| Write file, BytesIO | disco-parquet | 252.3 | 653.3 | 121.0 | yes |
| Write file, BytesIO | PyArrow | 777.3 | 775.7 | 163.4 |  |
| Write file, BytesIO | arro3 | 574.4 | 572.8 | 114.6 | yes |
| Write file, Python file | disco-parquet | 223.3 | 584.6 | 41.5 | yes |
| Write file, Python file | PyArrow | 783.8 | 783.7 | 73.6 |  |
| Write file, Python file | arro3 | 580.7 | 576.2 | 26.8 | yes |
| Write file, Python file +1 ms | disco-parquet | 323.9 | 612.5 | 43.6 | yes |
| Write file, Python file +1 ms | PyArrow | 2,928.1 | 845.8 | 73.6 |  |
| Write file, Python file +1 ms | arro3 | 13,916.9 | 1,031.4 | 26.9 | yes |
| Write file, S3 | disco-parquet | 325.2 | 691.5 | 72.5 | yes |
| Write file, S3 | PyArrow | 763.4 | 737.5 | 114.2 |  |
| Write file, S3 +20 ms | disco-parquet | 407.2 | 695.4 | 80.6 | yes |
| Write file, S3 +20 ms | PyArrow | 931.4 | 805.5 | 116.1 |  |
| Write dataset, Local file | disco-parquet | 162.6 | 580.7 | 80.4 | yes |
| Write dataset, Local file | PyArrow | 206.3 | 778.3 | 288.2 |  |
| Write dataset, S3 | disco-parquet | 293.9 | 714.6 | 127.4 | yes |
| Write dataset, S3 | PyArrow | 290.0 | 848.5 | 408.9 | yes |
| Write dataset, S3 +20 ms | disco-parquet | 422.7 | 705.1 | 123.9 | yes |
| Write dataset, S3 +20 ms | PyArrow | 593.1 | 878.5 | 412.4 |  |
| Read file, Local file, 100 columns | disco-parquet | 43.8 | 161.7 | 330.0 | yes |
| Read file, Local file, 100 columns | PyArrow | 52.1 | 182.9 | 554.9 |  |
| Read file, Local file, 100 columns | arro3 | 178.1 | 178.1 | 206.8 | yes |
| Read file, S3, 100 columns | disco-parquet | 98.2 | 242.6 | 462.7 | yes |
| Read file, S3, 100 columns | PyArrow | 85.5 | 223.3 | 626.2 | yes |
| Read file, S3, 100 columns | arro3 | 275.8 | 298.4 | 560.8 |  |
| Read file, S3 +20 ms, 100 columns | disco-parquet | 238.3 | 258.7 | 482.1 | yes |
| Read file, S3 +20 ms, 100 columns | PyArrow | 305.0 | 227.0 | 555.9 | yes |
| Read file, S3 +20 ms, 100 columns | arro3 | 442.8 | 288.7 | 481.7 | yes |
| Stream file, Local file, 100 columns | disco-parquet | 56.0 | 175.5 | 166.4 | yes |
| Stream file, Local file, 100 columns | PyArrow | 79.7 | 193.4 | 531.9 |  |
| Stream file, Local file, 100 columns | arro3 | 152.3 | 152.0 | 155.5 | yes |
| Stream file, S3, 100 columns | disco-parquet | 118.2 | 268.3 | 226.1 | yes |
| Stream file, S3, 100 columns | PyArrow | 126.4 | 228.9 | 520.7 | yes |
| Stream file, S3 +20 ms, 100 columns | disco-parquet | 230.6 | 270.9 | 224.3 | yes |
| Stream file, S3 +20 ms, 100 columns | PyArrow | 329.7 | 235.4 | 522.4 | yes |
| Metadata, Local file, 100 columns | disco-parquet | 0.3 | 0.3 | 4.8 | yes |
| Metadata, Local file, 100 columns | PyArrow | 0.6 | 0.6 | 3.1 | yes |
| Metadata, S3, 100 columns | disco-parquet | 1.1 | 0.7 | 9.8 | yes |
| Metadata, S3, 100 columns | PyArrow | 2.0 | 1.4 | 11.8 |  |
| Metadata, S3 +20 ms, 100 columns | disco-parquet | 21.7 | 0.8 | 9.8 | yes |
| Metadata, S3 +20 ms, 100 columns | PyArrow | 63.7 | 1.5 | 11.8 |  |
| 2 columns, Local file, 100 columns | disco-parquet | 1.8 | 3.2 | 15.2 | yes |
| 2 columns, Local file, 100 columns | PyArrow | 3.4 | 6.8 | 76.5 |  |
| 2 columns, S3, 100 columns | disco-parquet | 4.2 | 5.9 | 23.5 | yes |
| 2 columns, S3, 100 columns | PyArrow | 8.7 | 9.8 | 95.9 |  |
| 2 columns, S3 +20 ms, 100 columns | disco-parquet | 46.8 | 7.0 | 23.2 | yes |
| 2 columns, S3 +20 ms, 100 columns | PyArrow | 153.1 | 11.3 | 83.9 |  |
| Row group, Local file, 100 columns | disco-parquet | 17.5 | 55.3 | 89.7 | yes |
| Row group, Local file, 100 columns | PyArrow | 17.3 | 40.6 | 159.6 | yes |
| Row group, S3, 100 columns | disco-parquet | 42.9 | 88.1 | 131.4 | yes |
| Row group, S3, 100 columns | PyArrow | 33.6 | 49.1 | 162.4 | yes |
| Row group, S3 +20 ms, 100 columns | disco-parquet | 86.6 | 74.0 | 131.4 | yes |
| Row group, S3 +20 ms, 100 columns | PyArrow | 143.4 | 51.7 | 164.4 | yes |
| Read dataset, Local file, 100 columns | disco-parquet | 52.4 | 197.0 | 248.3 | yes |
| Read dataset, Local file, 100 columns | PyArrow | 52.1 | 185.9 | 435.5 | yes |
| Read dataset, S3, 100 columns | disco-parquet | 86.9 | 225.0 | 304.1 | yes |
| Read dataset, S3, 100 columns | PyArrow | 90.5 | 224.0 | 427.6 | yes |
| Read dataset, S3 +20 ms, 100 columns | disco-parquet | 229.7 | 241.4 | 328.9 | yes |
| Read dataset, S3 +20 ms, 100 columns | PyArrow | 355.2 | 228.6 | 389.7 | yes |
| Small files, Local file, 100 columns | disco-parquet | 101.3 | 264.5 | 109.3 | yes |
| Small files, Local file, 100 columns | PyArrow | 147.3 | 490.1 | 172.6 |  |
| Small files, S3, 100 columns | disco-parquet | 122.6 | 206.4 | 197.0 | yes |
| Small files, S3, 100 columns | PyArrow | 204.8 | 490.1 | 209.4 |  |
| Small files, S3 +20 ms, 100 columns | disco-parquet | 191.6 | 220.9 | 225.2 | yes |
| Small files, S3 +20 ms, 100 columns | PyArrow | 1,389.7 | 690.4 | 162.7 | yes |
| Write file, Local file, 100 columns | disco-parquet | 186.8 | 584.7 | 105.8 | yes |
| Write file, Local file, 100 columns | PyArrow | 1,073.0 | 1,070.4 | 29.0 | yes |
| Write file, Local file, 100 columns | arro3 | 679.3 | 675.0 | 151.4 |  |
| Write file, S3, 100 columns | disco-parquet | 389.5 | 788.6 | 191.5 | yes |
| Write file, S3, 100 columns | PyArrow | 1,063.6 | 1,050.7 | 64.2 | yes |
| Write file, S3 +20 ms, 100 columns | disco-parquet | 460.5 | 745.8 | 211.4 | yes |
| Write file, S3 +20 ms, 100 columns | PyArrow | 1,221.6 | 1,097.4 | 86.2 | yes |
| Write dataset, Local file, 100 columns | disco-parquet | 146.8 | 542.0 | 113.6 | yes |
| Write dataset, Local file, 100 columns | PyArrow | 247.0 | 920.2 | 163.1 |  |
| Write dataset, S3, 100 columns | disco-parquet | 338.8 | 748.0 | 184.9 | yes |
| Write dataset, S3, 100 columns | PyArrow | 361.1 | 958.4 | 367.1 |  |
| Write dataset, S3 +20 ms, 100 columns | disco-parquet | 466.3 | 728.4 | 180.5 | yes |
| Write dataset, S3 +20 ms, 100 columns | PyArrow | 644.5 | 948.5 | 367.3 |  |
| Read file, Local file, Long text | disco-parquet | 34.4 | 116.4 | 184.3 | yes |
| Read file, Local file, Long text | PyArrow | 31.1 | 98.5 | 343.8 | yes |
| Read file, Local file, Long text | arro3 | 104.3 | 104.3 | 146.2 | yes |
| Read file, S3, Long text | disco-parquet | 52.8 | 130.4 | 242.0 | yes |
| Read file, S3, Long text | PyArrow | 47.0 | 107.3 | 354.9 | yes |
| Read file, S3, Long text | arro3 | 105.4 | 102.9 | 264.6 | yes |
| Read file, S3 +20 ms, Long text | disco-parquet | 104.1 | 136.5 | 240.9 | yes |
| Read file, S3 +20 ms, Long text | PyArrow | 184.0 | 110.8 | 373.0 | yes |
| Read file, S3 +20 ms, Long text | arro3 | 259.6 | 108.7 | 336.6 | yes |
| Stream file, Local file, Long text | disco-parquet | 52.2 | 105.5 | 88.4 | yes |
| Stream file, Local file, Long text | PyArrow | 40.2 | 90.1 | 186.6 | yes |
| Stream file, Local file, Long text | arro3 | 85.6 | 85.6 | 67.2 | yes |
| Stream file, S3, Long text | disco-parquet | 60.8 | 122.8 | 123.6 | yes |
| Stream file, S3, Long text | PyArrow | 52.9 | 96.6 | 187.6 | yes |
| Stream file, S3 +20 ms, Long text | disco-parquet | 116.6 | 121.4 | 124.7 | yes |
| Stream file, S3 +20 ms, Long text | PyArrow | 146.2 | 100.8 | 185.7 | yes |
| Metadata, Local file, Long text | disco-parquet | 0.1 | 0.1 | 4.4 | yes |
| Metadata, Local file, Long text | PyArrow | 0.2 | 0.2 | 2.6 | yes |
| Metadata, S3, Long text | disco-parquet | 1.0 | 0.6 | 9.5 | yes |
| Metadata, S3, Long text | PyArrow | 1.6 | 1.0 | 11.6 |  |
| Metadata, S3 +20 ms, Long text | disco-parquet | 21.6 | 0.6 | 9.6 | yes |
| Metadata, S3 +20 ms, Long text | PyArrow | 64.4 | 1.2 | 11.6 |  |
| 2 columns, Local file, Long text | disco-parquet | 3.3 | 7.1 | 26.1 | yes |
| 2 columns, Local file, Long text | PyArrow | 3.6 | 8.5 | 79.8 |  |
| 2 columns, S3, Long text | disco-parquet | 8.1 | 12.2 | 38.4 | yes |
| 2 columns, S3, Long text | PyArrow | 11.2 | 13.5 | 77.4 |  |
| 2 columns, S3 +20 ms, Long text | disco-parquet | 50.7 | 12.9 | 40.3 | yes |
| 2 columns, S3 +20 ms, Long text | PyArrow | 158.8 | 17.8 | 93.4 |  |
| Row group, Local file, Long text | disco-parquet | 7.8 | 18.6 | 57.8 | yes |
| Row group, Local file, Long text | PyArrow | 10.2 | 22.1 | 172.7 |  |
| Row group, S3, Long text | disco-parquet | 18.9 | 31.4 | 86.9 | yes |
| Row group, S3, Long text | PyArrow | 14.0 | 24.6 | 173.6 | yes |
| Row group, S3 +20 ms, Long text | disco-parquet | 60.1 | 31.6 | 80.2 | yes |
| Row group, S3 +20 ms, Long text | PyArrow | 101.3 | 28.0 | 171.6 | yes |
| Read dataset, Local file, Long text | disco-parquet | 30.4 | 112.0 | 159.5 | yes |
| Read dataset, Local file, Long text | PyArrow | 28.0 | 100.4 | 350.5 | yes |
| Read dataset, S3, Long text | disco-parquet | 47.4 | 127.4 | 193.5 | yes |
| Read dataset, S3, Long text | PyArrow | 48.7 | 123.5 | 369.9 | yes |
| Read dataset, S3 +20 ms, Long text | disco-parquet | 121.0 | 128.0 | 201.2 | yes |
| Read dataset, S3 +20 ms, Long text | PyArrow | 291.4 | 126.4 | 361.8 | yes |
| Small files, Local file, Long text | disco-parquet | 13.5 | 32.0 | 48.9 | yes |
| Small files, Local file, Long text | PyArrow | 24.3 | 74.9 | 95.1 |  |
| Small files, S3, Long text | disco-parquet | 18.6 | 35.8 | 52.2 | yes |
| Small files, S3, Long text | PyArrow | 86.5 | 141.9 | 108.4 |  |
| Small files, S3 +20 ms, Long text | disco-parquet | 58.0 | 36.1 | 51.2 | yes |
| Small files, S3 +20 ms, Long text | PyArrow | 1,310.4 | 192.7 | 92.9 |  |
| Write file, Local file, Long text | disco-parquet | 80.5 | 206.5 | 61.1 | yes |
| Write file, Local file, Long text | PyArrow | 168.1 | 168.1 | 72.6 | yes |
| Write file, Local file, Long text | arro3 | 223.5 | 220.8 | 26.9 | yes |
| Write file, S3, Long text | disco-parquet | 135.2 | 237.4 | 75.4 | yes |
| Write file, S3, Long text | PyArrow | 215.9 | 196.3 | 112.2 | yes |
| Write file, S3 +20 ms, Long text | disco-parquet | 204.9 | 240.7 | 87.7 | yes |
| Write file, S3 +20 ms, Long text | PyArrow | 329.7 | 196.3 | 112.0 | yes |
| Write dataset, Local file, Long text | disco-parquet | 64.6 | 205.6 | 59.7 | yes |
| Write dataset, Local file, Long text | PyArrow | 61.7 | 218.5 | 247.0 | yes |
| Write dataset, S3, Long text | disco-parquet | 97.5 | 236.6 | 75.2 | yes |
| Write dataset, S3, Long text | PyArrow | 98.1 | 245.4 | 328.1 |  |
| Write dataset, S3 +20 ms, Long text | disco-parquet | 133.4 | 244.4 | 79.6 | yes |
| Write dataset, S3 +20 ms, Long text | PyArrow | 358.7 | 255.5 | 329.5 |  |
| Read file, Local file, Nested | disco-parquet | 28.0 | 92.8 | 164.9 | yes |
| Read file, Local file, Nested | PyArrow | 28.7 | 87.1 | 276.2 | yes |
| Read file, Local file, Nested | arro3 | 91.3 | 91.3 | 105.6 | yes |
| Read file, S3, Nested | disco-parquet | 44.2 | 108.3 | 225.7 | yes |
| Read file, S3, Nested | PyArrow | 44.4 | 91.7 | 281.4 | yes |
| Read file, S3, Nested | arro3 | 122.9 | 123.3 | 254.8 |  |
| Read file, S3 +20 ms, Nested | disco-parquet | 115.4 | 109.3 | 225.2 | yes |
| Read file, S3 +20 ms, Nested | PyArrow | 191.9 | 102.9 | 285.2 | yes |
| Read file, S3 +20 ms, Nested | arro3 | 259.3 | 111.1 | 218.8 | yes |
| Stream file, Local file, Nested | disco-parquet | 46.3 | 78.8 | 73.7 | yes |
| Stream file, Local file, Nested | PyArrow | 50.4 | 93.4 | 214.7 |  |
| Stream file, Local file, Nested | arro3 | 74.2 | 73.8 | 52.2 | yes |
| Stream file, S3, Nested | disco-parquet | 52.6 | 91.9 | 134.5 | yes |
| Stream file, S3, Nested | PyArrow | 60.4 | 88.5 | 233.7 | yes |
| Stream file, S3 +20 ms, Nested | disco-parquet | 121.3 | 97.6 | 131.9 | yes |
| Stream file, S3 +20 ms, Nested | PyArrow | 175.9 | 93.1 | 227.8 | yes |
| Metadata, Local file, Nested | disco-parquet | 0.1 | 0.1 | 4.5 | yes |
| Metadata, Local file, Nested | PyArrow | 0.3 | 0.3 | 2.6 | yes |
| Metadata, S3, Nested | disco-parquet | 1.1 | 0.7 | 9.6 | yes |
| Metadata, S3, Nested | PyArrow | 2.0 | 1.1 | 11.6 |  |
| Metadata, S3 +20 ms, Nested | disco-parquet | 21.4 | 0.6 | 9.6 | yes |
| Metadata, S3 +20 ms, Nested | PyArrow | 64.0 | 1.4 | 11.6 |  |
| 2 columns, Local file, Nested | disco-parquet | 2.9 | 6.5 | 24.9 | yes |
| 2 columns, Local file, Nested | PyArrow | 3.7 | 8.9 | 81.9 |  |
| 2 columns, S3, Nested | disco-parquet | 7.4 | 13.7 | 38.8 | yes |
| 2 columns, S3, Nested | PyArrow | 9.3 | 11.4 | 91.4 | yes |
| 2 columns, S3 +20 ms, Nested | disco-parquet | 51.3 | 12.5 | 39.6 | yes |
| 2 columns, S3 +20 ms, Nested | PyArrow | 157.4 | 15.6 | 93.4 |  |
| Row group, Local file, Nested | disco-parquet | 12.7 | 22.3 | 48.4 | yes |
| Row group, Local file, Nested | PyArrow | 11.1 | 22.4 | 132.7 | yes |
| Row group, S3, Nested | disco-parquet | 20.1 | 27.0 | 79.3 | yes |
| Row group, S3, Nested | PyArrow | 17.0 | 22.9 | 127.7 | yes |
| Row group, S3 +20 ms, Nested | disco-parquet | 58.0 | 22.9 | 83.3 | yes |
| Row group, S3 +20 ms, Nested | PyArrow | 99.9 | 22.9 | 125.7 |  |
| Read dataset, Local file, Nested | disco-parquet | 25.3 | 90.0 | 123.6 | yes |
| Read dataset, Local file, Nested | PyArrow | 30.4 | 102.8 | 255.0 |  |
| Read dataset, S3, Nested | disco-parquet | 42.5 | 107.1 | 174.3 | yes |
| Read dataset, S3, Nested | PyArrow | 50.8 | 117.4 | 268.4 |  |
| Read dataset, S3 +20 ms, Nested | disco-parquet | 123.6 | 115.4 | 177.3 | yes |
| Read dataset, S3 +20 ms, Nested | PyArrow | 302.1 | 125.2 | 246.1 |  |
| Small files, Local file, Nested | disco-parquet | 16.5 | 38.7 | 34.1 | yes |
| Small files, Local file, Nested | PyArrow | 30.7 | 94.2 | 84.2 |  |
| Small files, S3, Nested | disco-parquet | 64.6 | 65.9 | 51.8 | yes |
| Small files, S3, Nested | PyArrow | 98.4 | 150.6 | 93.4 |  |
| Small files, S3 +20 ms, Nested | disco-parquet | 123.4 | 62.4 | 54.5 | yes |
| Small files, S3 +20 ms, Nested | PyArrow | 1,327.5 | 196.4 | 78.8 |  |
| Write file, Local file, Nested | disco-parquet | 83.7 | 220.8 | 67.3 | yes |
| Write file, Local file, Nested | PyArrow | 340.5 | 340.4 | 82.7 |  |
| Write file, Local file, Nested | arro3 | 260.5 | 260.4 | 39.2 | yes |
| Write file, S3, Nested | disco-parquet | 172.1 | 291.4 | 91.8 | yes |
| Write file, S3, Nested | PyArrow | 371.7 | 352.0 | 94.0 |  |
| Write file, S3 +20 ms, Nested | disco-parquet | 243.1 | 310.5 | 97.3 | yes |
| Write file, S3 +20 ms, Nested | PyArrow | 519.1 | 372.9 | 122.5 |  |
| Write dataset, Local file, Nested | disco-parquet | 90.1 | 274.5 | 66.0 | yes |
| Write dataset, Local file, Nested | PyArrow | 124.3 | 463.3 | 289.5 |  |
| Write dataset, S3, Nested | disco-parquet | 158.0 | 366.2 | 103.8 | yes |
| Write dataset, S3, Nested | PyArrow | 167.1 | 459.6 | 394.7 |  |
| Write dataset, S3 +20 ms, Nested | disco-parquet | 186.3 | 340.9 | 103.2 | yes |
| Write dataset, S3 +20 ms, Nested | PyArrow | 432.9 | 485.0 | 373.9 |  |
| Read file, Local file, 16k-row groups | disco-parquet | 43.2 | 143.0 | 179.0 | yes |
| Read file, Local file, 16k-row groups | PyArrow | 60.5 | 221.0 | 514.6 |  |
| Read file, Local file, 16k-row groups | arro3 | 151.2 | 149.6 | 169.8 | yes |
| Read file, S3 +20 ms, 16k-row groups | disco-parquet | 171.4 | 174.8 | 235.6 | yes |
| Read file, S3 +20 ms, 16k-row groups | PyArrow | 260.4 | 242.0 | 521.3 |  |
| Read file, S3 +20 ms, 16k-row groups | arro3 | 2,935.6 | 216.6 | 193.9 | yes |
| Stream file, Local file, 16k-row groups | disco-parquet | 64.6 | 129.6 | 34.1 | yes |
| Stream file, Local file, 16k-row groups | PyArrow | 81.4 | 172.6 | 217.6 |  |
| Stream file, Local file, 16k-row groups | arro3 | 121.7 | 121.1 | 22.2 | yes |
| Stream file, S3 +20 ms, 16k-row groups | disco-parquet | 460.4 | 235.8 | 35.7 | yes |
| Stream file, S3 +20 ms, 16k-row groups | PyArrow | 274.1 | 193.1 | 256.4 | yes |
| Metadata, Local file, 16k-row groups | disco-parquet | 0.4 | 0.4 | 5.0 | yes |
| Metadata, Local file, 16k-row groups | PyArrow | 0.8 | 0.8 | 3.4 | yes |
| Metadata, S3 +20 ms, 16k-row groups | disco-parquet | 43.0 | 1.1 | 9.9 | yes |
| Metadata, S3 +20 ms, 16k-row groups | PyArrow | 85.3 | 2.0 | 12.2 |  |
| 2 columns, Local file, 16k-row groups | disco-parquet | 11.2 | 31.1 | 59.4 | yes |
| 2 columns, Local file, 16k-row groups | PyArrow | 17.1 | 44.1 | 160.5 |  |
| 2 columns, S3 +20 ms, 16k-row groups | disco-parquet | 129.2 | 51.6 | 109.4 | yes |
| 2 columns, S3 +20 ms, 16k-row groups | PyArrow | 850.0 | 143.8 | 157.0 |  |
| Row group, Local file, 16k-row groups | disco-parquet | 0.6 | 0.6 | 6.9 | yes |
| Row group, Local file, 16k-row groups | PyArrow | 1.4 | 1.6 | 17.6 |  |
| Row group, S3 +20 ms, 16k-row groups | disco-parquet | 64.6 | 1.9 | 12.7 | yes |
| Row group, S3 +20 ms, 16k-row groups | PyArrow | 107.1 | 3.1 | 26.3 |  |
| Read dataset, Local file, 16k-row groups | disco-parquet | 39.6 | 143.4 | 172.6 | yes |
| Read dataset, Local file, 16k-row groups | PyArrow | 58.7 | 224.4 | 358.7 |  |
| Read dataset, S3 +20 ms, 16k-row groups | disco-parquet | 256.8 | 186.2 | 194.2 | yes |
| Read dataset, S3 +20 ms, 16k-row groups | PyArrow | 328.4 | 242.3 | 377.2 |  |
| Small files, Local file, 16k-row groups | disco-parquet | 10.5 | 23.7 | 21.2 | yes |
| Small files, Local file, 16k-row groups | PyArrow | 21.4 | 65.5 | 30.2 |  |
| Small files, S3 +20 ms, 16k-row groups | disco-parquet | 56.4 | 26.9 | 35.5 | yes |
| Small files, S3 +20 ms, 16k-row groups | PyArrow | 1,288.1 | 153.2 | 38.3 |  |
| Write file, Local file, 16k-row groups | disco-parquet | 268.1 | 551.8 | 17.5 | yes |
| Write file, Local file, 16k-row groups | PyArrow | 636.9 | 636.8 | 23.5 |  |
| Write file, Local file, 16k-row groups | arro3 | 570.4 | 569.6 | 11.2 | yes |
| Write file, S3 +20 ms, 16k-row groups | disco-parquet | 432.0 | 629.7 | 56.6 | yes |
| Write file, S3 +20 ms, 16k-row groups | PyArrow | 740.2 | 609.0 | 86.8 | yes |
| Write dataset, Local file, 16k-row groups | disco-parquet | 222.5 | 546.1 | 22.6 | yes |
| Write dataset, Local file, 16k-row groups | PyArrow | 178.3 | 633.6 | 209.1 | yes |
| Write dataset, S3 +20 ms, 16k-row groups | disco-parquet | 408.4 | 627.4 | 86.9 | yes |
| Write dataset, S3 +20 ms, 16k-row groups | PyArrow | 541.2 | 680.7 | 409.3 |  |
| Read file, Local file, 1M-row groups | disco-parquet | 40.8 | 135.6 | 215.2 | yes |
| Read file, Local file, 1M-row groups | PyArrow | 52.0 | 162.5 | 418.1 |  |
| Read file, Local file, 1M-row groups | arro3 | 146.2 | 144.2 | 189.3 | yes |
| Read file, S3 +20 ms, 1M-row groups | disco-parquet | 149.7 | 181.4 | 314.3 | yes |
| Read file, S3 +20 ms, 1M-row groups | PyArrow | 230.3 | 176.0 | 441.4 | yes |
| Read file, S3 +20 ms, 1M-row groups | arro3 | 304.8 | 194.4 | 489.5 |  |
| Stream file, Local file, 1M-row groups | disco-parquet | 61.0 | 117.2 | 44.7 | yes |
| Stream file, Local file, 1M-row groups | PyArrow | 68.4 | 150.2 | 244.8 |  |
| Stream file, Local file, 1M-row groups | arro3 | 112.9 | 107.5 | 30.3 | yes |
| Stream file, S3 +20 ms, 1M-row groups | disco-parquet | 158.9 | 161.7 | 123.4 | yes |
| Stream file, S3 +20 ms, 1M-row groups | PyArrow | 229.5 | 162.5 | 247.9 |  |
| Metadata, Local file, 1M-row groups | disco-parquet | 0.1 | 0.1 | 4.4 | yes |
| Metadata, Local file, 1M-row groups | PyArrow | 0.2 | 0.2 | 2.6 | yes |
| Metadata, S3 +20 ms, 1M-row groups | disco-parquet | 21.5 | 0.6 | 9.6 | yes |
| Metadata, S3 +20 ms, 1M-row groups | PyArrow | 63.7 | 1.2 | 11.5 |  |
| 2 columns, Local file, 1M-row groups | disco-parquet | 13.4 | 25.8 | 58.1 | yes |
| 2 columns, Local file, 1M-row groups | PyArrow | 13.3 | 28.2 | 182.0 | yes |
| 2 columns, S3 +20 ms, 1M-row groups | disco-parquet | 66.0 | 34.7 | 103.6 | yes |
| 2 columns, S3 +20 ms, 1M-row groups | PyArrow | 170.5 | 35.9 | 195.6 |  |
| Row group, Local file, 1M-row groups | disco-parquet | 33.2 | 65.4 | 102.6 | yes |
| Row group, Local file, 1M-row groups | PyArrow | 34.9 | 77.4 | 260.8 |  |
| Row group, S3 +20 ms, 1M-row groups | disco-parquet | 104.5 | 92.8 | 152.0 | yes |
| Row group, S3 +20 ms, 1M-row groups | PyArrow | 164.6 | 86.0 | 275.8 | yes |
| Read dataset, Local file, 1M-row groups | disco-parquet | 41.0 | 152.3 | 188.8 | yes |
| Read dataset, Local file, 1M-row groups | PyArrow | 46.3 | 171.5 | 332.8 |  |
| Read dataset, S3 +20 ms, 1M-row groups | disco-parquet | 156.3 | 181.4 | 250.5 | yes |
| Read dataset, S3 +20 ms, 1M-row groups | PyArrow | 322.0 | 199.3 | 333.8 |  |
| Small files, Local file, 1M-row groups | disco-parquet | 10.6 | 22.8 | 21.6 | yes |
| Small files, Local file, 1M-row groups | PyArrow | 21.6 | 66.5 | 30.0 |  |
| Small files, S3 +20 ms, 1M-row groups | disco-parquet | 56.4 | 28.1 | 34.2 | yes |
| Small files, S3 +20 ms, 1M-row groups | PyArrow | 1,296.0 | 161.9 | 38.1 |  |
| Write file, Local file, 1M-row groups | disco-parquet | 121.5 | 267.1 | 112.9 | yes |
| Write file, Local file, 1M-row groups | PyArrow | 305.6 | 304.0 | 58.6 | yes |
| Write file, Local file, 1M-row groups | arro3 | 320.1 | 319.9 | 61.6 |  |
| Write file, S3 +20 ms, 1M-row groups | disco-parquet | 265.3 | 333.2 | 146.0 | yes |
| Write file, S3 +20 ms, 1M-row groups | PyArrow | 484.2 | 355.5 | 124.5 | yes |
| Write dataset, Local file, 1M-row groups | disco-parquet | 127.3 | 442.7 | 68.6 | yes |
| Write dataset, Local file, 1M-row groups | PyArrow | 205.6 | 772.9 | 286.3 |  |
| Write dataset, S3 +20 ms, 1M-row groups | disco-parquet | 237.3 | 491.3 | 112.2 | yes |
| Write dataset, S3 +20 ms, 1M-row groups | PyArrow | 581.0 | 854.7 | 400.2 |  |
| Read file, Local file, 1 CPU | disco-parquet | 129.8 | 129.6 | 207.5 | yes |
| Read file, Local file, 1 CPU | PyArrow | 180.2 | 180.1 | 354.2 |  |
| Read file, Local file, 1 CPU | arro3 | 156.9 | 156.9 | 201.7 | yes |
| Read file, S3 +20 ms, 1 CPU | disco-parquet | 222.5 | 147.8 | 224.1 | yes |
| Read file, S3 +20 ms, 1 CPU | PyArrow | 352.7 | 195.0 | 359.4 |  |
| Read file, S3 +20 ms, 1 CPU | arro3 | 640.3 | 206.3 | 190.0 | yes |
| Stream file, Local file, 1 CPU | disco-parquet | 122.8 | 122.7 | 36.7 | yes |
| Stream file, Local file, 1 CPU | PyArrow | 172.0 | 171.9 | 216.8 |  |
| Stream file, Local file, 1 CPU | arro3 | 138.1 | 138.0 | 29.8 | yes |
| Stream file, S3 +20 ms, 1 CPU | disco-parquet | 234.7 | 153.8 | 86.5 | yes |
| Stream file, S3 +20 ms, 1 CPU | PyArrow | 352.3 | 183.6 | 225.7 |  |
| Metadata, Local file, 1 CPU | disco-parquet | 0.2 | 0.2 | 4.5 | yes |
| Metadata, Local file, 1 CPU | PyArrow | 0.3 | 0.3 | 2.7 | yes |
| Metadata, S3 +20 ms, 1 CPU | disco-parquet | 22.7 | 0.7 | 9.6 | yes |
| Metadata, S3 +20 ms, 1 CPU | PyArrow | 65.9 | 1.5 | 11.6 |  |
| 2 columns, Local file, 1 CPU | disco-parquet | 30.7 | 30.7 | 59.6 | yes |
| 2 columns, Local file, 1 CPU | PyArrow | 30.9 | 30.9 | 100.1 |  |
| 2 columns, S3 +20 ms, 1 CPU | disco-parquet | 105.5 | 43.8 | 84.2 | yes |
| 2 columns, S3 +20 ms, 1 CPU | PyArrow | 232.4 | 49.6 | 115.9 |  |
| Row group, Local file, 1 CPU | disco-parquet | 2.9 | 2.9 | 11.5 | yes |
| Row group, Local file, 1 CPU | PyArrow | 3.4 | 3.4 | 22.7 |  |
| Row group, S3 +20 ms, 1 CPU | disco-parquet | 48.7 | 4.9 | 18.7 | yes |
| Row group, S3 +20 ms, 1 CPU | PyArrow | 94.8 | 7.3 | 31.7 |  |
| Read dataset, Local file, 1 CPU | disco-parquet | 155.5 | 155.4 | 246.3 | yes |
| Read dataset, Local file, 1 CPU | PyArrow | 169.5 | 169.4 | 262.7 |  |
| Read dataset, S3 +20 ms, 1 CPU | disco-parquet | 261.3 | 169.8 | 212.1 | yes |
| Read dataset, S3 +20 ms, 1 CPU | PyArrow | 421.5 | 224.7 | 273.9 |  |
| Small files, Local file, 1 CPU | disco-parquet | 21.2 | 21.2 | 19.0 | yes |
| Small files, Local file, 1 CPU | PyArrow | 39.4 | 39.4 | 23.2 |  |
| Small files, S3 +20 ms, 1 CPU | disco-parquet | 67.6 | 27.2 | 29.6 | yes |
| Small files, S3 +20 ms, 1 CPU | PyArrow | 1,346.4 | 145.2 | 33.9 |  |
| Write file, Local file, 1 CPU | disco-parquet | 525.7 | 523.7 | 23.0 | yes |
| Write file, Local file, 1 CPU | PyArrow | 783.6 | 783.2 | 72.8 |  |
| Write file, Local file, 1 CPU | arro3 | 583.2 | 579.9 | 26.6 |  |
| Write file, S3 +20 ms, 1 CPU | disco-parquet | 849.7 | 727.8 | 93.1 | yes |
| Write file, S3 +20 ms, 1 CPU | PyArrow | 1,034.5 | 858.0 | 114.3 |  |
| Write dataset, Local file, 1 CPU | disco-parquet | 507.3 | 506.4 | 57.5 | yes |
| Write dataset, Local file, 1 CPU | PyArrow | 870.4 | 869.9 | 259.6 |  |
| Write dataset, S3 +20 ms, 1 CPU | disco-parquet | 753.4 | 657.7 | 105.4 | yes |
| Write dataset, S3 +20 ms, 1 CPU | PyArrow | 1,169.3 | 887.0 | 396.9 |  |
| Read file, Local file, 2 CPUs | disco-parquet | 75.5 | 136.7 | 200.0 | yes |
| Read file, Local file, 2 CPUs | PyArrow | 92.3 | 180.6 | 384.7 |  |
| Read file, Local file, 2 CPUs | arro3 | 149.3 | 147.3 | 193.2 | yes |
| Read file, S3 +20 ms, 2 CPUs | disco-parquet | 194.5 | 169.7 | 233.3 | yes |
| Read file, S3 +20 ms, 2 CPUs | PyArrow | 263.5 | 203.9 | 427.8 |  |
| Read file, S3 +20 ms, 2 CPUs | arro3 | 607.1 | 194.2 | 238.8 |  |
| Stream file, Local file, 2 CPUs | disco-parquet | 94.6 | 139.8 | 37.7 | yes |
| Stream file, Local file, 2 CPUs | PyArrow | 126.9 | 169.5 | 234.8 |  |
| Stream file, Local file, 2 CPUs | arro3 | 137.1 | 137.1 | 29.8 | yes |
| Stream file, S3 +20 ms, 2 CPUs | disco-parquet | 158.9 | 162.5 | 92.0 | yes |
| Stream file, S3 +20 ms, 2 CPUs | PyArrow | 290.1 | 187.5 | 255.6 |  |
| Metadata, Local file, 2 CPUs | disco-parquet | 0.1 | 0.1 | 4.5 | yes |
| Metadata, Local file, 2 CPUs | PyArrow | 0.3 | 0.3 | 2.7 | yes |
| Metadata, S3 +20 ms, 2 CPUs | disco-parquet | 21.5 | 0.6 | 9.6 | yes |
| Metadata, S3 +20 ms, 2 CPUs | PyArrow | 64.9 | 1.2 | 11.6 |  |
| 2 columns, Local file, 2 CPUs | disco-parquet | 17.4 | 29.5 | 61.9 | yes |
| 2 columns, Local file, 2 CPUs | PyArrow | 17.8 | 29.5 | 124.2 | yes |
| 2 columns, S3 +20 ms, 2 CPUs | disco-parquet | 89.4 | 36.2 | 84.9 | yes |
| 2 columns, S3 +20 ms, 2 CPUs | PyArrow | 226.2 | 44.8 | 132.0 |  |
| Row group, Local file, 2 CPUs | disco-parquet | 2.6 | 3.5 | 13.9 | yes |
| Row group, Local file, 2 CPUs | PyArrow | 3.3 | 3.9 | 36.8 |  |
| Row group, S3 +20 ms, 2 CPUs | disco-parquet | 46.5 | 5.4 | 19.8 | yes |
| Row group, S3 +20 ms, 2 CPUs | PyArrow | 89.6 | 6.1 | 45.7 |  |
| Read dataset, Local file, 2 CPUs | disco-parquet | 77.8 | 153.4 | 198.5 | yes |
| Read dataset, Local file, 2 CPUs | PyArrow | 85.3 | 169.2 | 298.8 |  |
| Read dataset, S3 +20 ms, 2 CPUs | disco-parquet | 201.9 | 175.9 | 249.7 | yes |
| Read dataset, S3 +20 ms, 2 CPUs | PyArrow | 339.6 | 212.0 | 296.0 |  |
| Small files, Local file, 2 CPUs | disco-parquet | 16.1 | 22.0 | 18.8 | yes |
| Small files, Local file, 2 CPUs | PyArrow | 35.4 | 65.4 | 25.8 |  |
| Small files, S3 +20 ms, 2 CPUs | disco-parquet | 58.8 | 27.7 | 32.0 | yes |
| Small files, S3 +20 ms, 2 CPUs | PyArrow | 1,299.4 | 123.7 | 35.1 |  |
| Write file, Local file, 2 CPUs | disco-parquet | 369.1 | 590.4 | 31.0 | yes |
| Write file, Local file, 2 CPUs | PyArrow | 726.5 | 726.5 | 72.6 |  |
| Write file, Local file, 2 CPUs | arro3 | 545.9 | 545.1 | 26.8 | yes |
| Write file, S3 +20 ms, 2 CPUs | disco-parquet | 496.4 | 678.7 | 66.4 | yes |
| Write file, S3 +20 ms, 2 CPUs | PyArrow | 927.0 | 788.6 | 116.2 |  |
| Write dataset, Local file, 2 CPUs | disco-parquet | 264.9 | 521.5 | 62.6 | yes |
| Write dataset, Local file, 2 CPUs | PyArrow | 403.8 | 799.4 | 267.9 |  |
| Write dataset, S3 +20 ms, 2 CPUs | disco-parquet | 495.8 | 682.1 | 119.8 | yes |
| Write dataset, S3 +20 ms, 2 CPUs | PyArrow | 776.2 | 893.5 | 388.2 |  |
| Read file, S3 +100 ms | disco-parquet | 401.9 | 176.6 | 280.9 | yes |
| Read file, S3 +100 ms | PyArrow | 779.3 | 224.2 | 409.2 |  |
| Read file, S3 +100 ms | arro3 | 2,140.7 | 218.1 | 322.0 |  |
| Stream file, S3 +100 ms | disco-parquet | 387.1 | 177.6 | 97.8 | yes |
| Stream file, S3 +100 ms | PyArrow | 725.9 | 201.5 | 273.7 |  |
| Metadata, S3 +100 ms | disco-parquet | 101.6 | 0.6 | 9.6 | yes |
| Metadata, S3 +100 ms | PyArrow | 305.1 | 1.8 | 11.6 |  |
| 2 columns, S3 +100 ms | disco-parquet | 328.2 | 47.4 | 90.7 | yes |
| 2 columns, S3 +100 ms | PyArrow | 1,032.0 | 65.7 | 125.0 |  |
| Row group, S3 +100 ms | disco-parquet | 208.4 | 6.3 | 21.2 | yes |
| Row group, S3 +100 ms | PyArrow | 410.5 | 8.4 | 59.5 |  |
| Read dataset, S3 +100 ms | disco-parquet | 399.8 | 194.5 | 241.6 | yes |
| Read dataset, S3 +100 ms | PyArrow | 1,301.1 | 260.9 | 315.7 |  |
| Small files, S3 +100 ms | disco-parquet | 215.1 | 27.7 | 34.5 | yes |
| Small files, S3 +100 ms | PyArrow | 5,969.3 | 212.1 | 36.3 |  |
| Write file, S3 +100 ms | disco-parquet | 643.0 | 717.6 | 116.5 | yes |
| Write file, S3 +100 ms | PyArrow | 1,358.9 | 813.2 | 153.7 |  |
| Write dataset, S3 +100 ms | disco-parquet | 929.4 | 687.6 | 121.6 | yes |
| Write dataset, S3 +100 ms | PyArrow | 1,782.9 | 869.8 | 437.0 |  |
