# All measured workloads

Medians across workers. ΔRSS is peak resident growth above the prepared baseline, not total RAM. HTTP rows for PyArrow use fsspec. First = first streamed batch (ms). Calls = Python reads/writes.

**Clear** = separated from every tested rival; **yes** = Pareto at the medians only. Both compare against all measured configurations, including those filtered out of this table. See [method](README.md) and [raw trials](results.json).

## Defaults only

The first three columns count results within 5% of the minimum. The last two test all three metrics together. No memory floor. Compare like denominators: arro3 has fewer operations.

| Scope | Library | Cases | Wall | CPU | ΔRSS | Pareto | Clear |
|---|---|---:|---:|---:|---:|---:|---:|
| Available | disco-parquet | 54 | 37 | 45 | 31 | 53 | 49 |
| Available | PyArrow | 54 | 23 | 6 | 5 | 24 | 11 |
| Available | arro3 | 22 | 0 | 8 | 20 | 20 | 17 |
| All three | disco-parquet | 22 | 16 | 18 | 4 | 22 | 21 |
| All three | PyArrow | 22 | 10 | 0 | 0 | 7 | 2 |
| All three | arro3 | 22 | 0 | 8 | 20 | 20 | 17 |

## By workload · frontier against all tested settings

## `read_file`

| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |
|---|---|---:|---:|---:|---:|---:|---|
| local | arro3 | 117.209 | 0.115563 | 201.8 | — | — | **Clear** |
| local | disco-parquet | 32.709 | 0.111985 | 246.2 | — | — | **Clear** |
| local | pyarrow | 33.275 | 0.189716 | 495.3 | — | — | no |
| memory | arro3 | 98.953 | 0.098639 | 202.4 | — | — | **Clear** |
| memory | disco-parquet | 32.400 | 0.103489 | 249.1 | — | — | **Clear** |
| memory | pyarrow | 29.725 | 0.172601 | 360.6 | — | — | yes |
| bytesio | arro3 | 114.012 | 0.113642 | 202.0 | — | — | **Clear** |
| bytesio | disco-parquet | 33.970 | 0.114074 | 261.8 | — | — | **Clear** |
| bytesio | pyarrow | 31.728 | 0.187233 | 471.3 | — | — | yes |
| pyfile | arro3 | 118.534 | 0.118139 | 198.9 | — | 3,861 | **Clear** |
| pyfile | disco-parquet | 36.288 | 0.116859 | 264.6 | — | 17 | **Clear** |
| pyfile | pyarrow | 42.645 | 0.204502 | 586.5 | — | 4 | no |
| pyfile+1ms | arro3 | 4,762.721 | 0.511379 | 200.5 | — | 3,861 | **Clear** |
| pyfile+1ms | disco-parquet | 46.175 | 0.115174 | 264.5 | — | 17 | **Clear** |
| pyfile+1ms | pyarrow | 43.509 | 0.205265 | 588.8 | — | 4 | no |
| http | arro3 | 142.532 | 0.132467 | 263.7 | — | — | **Clear** |
| http | disco-parquet | 38.152 | 0.164477 | 328.7 | — | — | **Clear** |
| http | pyarrow | 58.803 | 0.224296 | 568.1 | — | — | no |
| http+20ms | arro3 | 594.007 | 0.148510 | 304.5 | — | — | yes |
| http+20ms | disco-parquet | 190.422 | 0.158910 | 338.9 | — | — | **Clear** |
| http+20ms | pyarrow | 236.598 | 0.232374 | 565.3 | — | — | no |
| s3 | arro3 | 159.279 | 0.140489 | 333.2 | — | — | **Clear** |
| s3 | disco-parquet | 47.079 | 0.168513 | 316.5 | — | — | **Clear** |
| s3 | pyarrow | 48.107 | 0.207527 | 478.3 | — | — | no |
| s3+20ms | arro3 | 583.459 | 0.147837 | 273.5 | — | — | yes |
| s3+20ms | disco-parquet | 183.055 | 0.170935 | 327.1 | — | — | **Clear** |
| s3+20ms | pyarrow | 219.148 | 0.209621 | 472.3 | — | — | no |

## `stream_file`

| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |
|---|---|---:|---:|---:|---:|---:|---|
| local | arro3 | 106.904 | 0.103911 | 29.7 | 5.3 | — | no |
| local | disco-parquet | 87.787 | 0.088356 | 31.2 | 4.6 | — | yes |
| local | pyarrow | 83.970 | 0.205898 | 357.0 | 6.7 | — | no |
| memory | arro3 | 95.488 | 0.095155 | 30.5 | 4.8 | — | no |
| memory | disco-parquet | 84.682 | 0.084371 | 27.3 | 3.9 | — | **Clear** |
| memory | pyarrow | 74.561 | 0.193009 | 204.6 | 3.3 | — | **Clear** |
| bytesio | arro3 | 99.881 | 0.098435 | 30.6 | 4.6 | — | **Clear** |
| bytesio | disco-parquet | 87.575 | 0.086371 | 39.4 | 4.4 | — | **Clear** |
| bytesio | pyarrow | 83.199 | 0.204478 | 310.8 | 5.9 | — | yes |
| pyfile | arro3 | 110.154 | 0.109339 | 30.2 | 5.4 | 3,861 | **Clear** |
| pyfile | disco-parquet | 93.336 | 0.092021 | 38.3 | 4.9 | 17 | yes |
| pyfile | pyarrow | 94.527 | 0.215050 | 336.6 | 8.5 | 4 | no |
| pyfile+1ms | arro3 | 4,712.374 | 0.452193 | 30.1 | 202.3 | 3,861 | **Clear** |
| pyfile+1ms | disco-parquet | 109.745 | 0.090186 | 39.0 | 6.8 | 17 | yes |
| pyfile+1ms | pyarrow | 95.338 | 0.210151 | 330.1 | 10.9 | 4 | yes |
| http | arro3 | 4,034.620 | 3.031779 | 47.4 | 192.2 | — | **Clear** |
| http | disco-parquet | 98.657 | 0.127205 | 172.1 | 17.5 | — | **Clear** |
| http | pyarrow | 122.430 | 0.236591 | 384.4 | 25.0 | — | no |
| http+20ms | arro3 | 52,755.813 | 6.084704 | 45.5 | 2241.7 | — | **Clear** |
| http+20ms | disco-parquet | 231.207 | 0.132096 | 129.7 | 122.1 | — | **Clear** |
| http+20ms | pyarrow | 291.134 | 0.244339 | 390.9 | 124.4 | — | no |
| s3 | arro3 | 4,851.476 | 3.141795 | 52.4 | 222.4 | — | **Clear** |
| s3 | disco-parquet | 108.379 | 0.135908 | 174.9 | 18.4 | — | **Clear** |
| s3 | pyarrow | 114.360 | 0.228565 | 376.3 | 17.0 | — | no |
| s3+20ms | arro3 | 54,171.163 | 6.392415 | 47.8 | 2249.4 | — | **Clear** |
| s3+20ms | disco-parquet | 228.391 | 0.137541 | 145.2 | 114.4 | — | **Clear** |
| s3+20ms | pyarrow | 261.376 | 0.231945 | 360.2 | 115.2 | — | no |

## `read_metadata`

| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |
|---|---|---:|---:|---:|---:|---:|---|
| local | disco-parquet | 0.114 | 0.000113 | 3.4 | — | — | yes |
| local | pyarrow | 0.227 | 0.000227 | 2.8 | — | — | yes |
| pyfile | disco-parquet | 0.170 | 0.000170 | 3.3 | — | 1 | yes |
| pyfile | pyarrow | 0.256 | 0.000251 | 2.6 | — | 1 | yes |
| pyfile+1ms | disco-parquet | 1.258 | 0.000174 | 3.3 | — | 1 | yes |
| pyfile+1ms | pyarrow | 1.359 | 0.000307 | 2.5 | — | 1 | yes |
| http | disco-parquet | 3.481 | 0.002954 | 7.9 | — | — | no |
| http | pyarrow | 2.290 | 0.001283 | 3.1 | — | — | **Clear** |
| http+20ms | disco-parquet | 46.996 | 0.003778 | 7.9 | — | — | **Clear** |
| http+20ms | pyarrow | 69.130 | 0.002974 | 3.2 | — | — | **Clear** |
| s3 | disco-parquet | 3.831 | 0.003048 | 8.5 | — | — | **Clear** |
| s3 | pyarrow | 1.961 | 0.000932 | 12.0 | — | — | **Clear** |
| s3+20ms | disco-parquet | 47.895 | 0.003061 | 8.5 | — | — | **Clear** |
| s3+20ms | pyarrow | 67.251 | 0.002040 | 12.0 | — | — | yes |

## `read_columns`

| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |
|---|---|---:|---:|---:|---:|---:|---|
| local | disco-parquet | 9.769 | 0.023935 | 74.2 | — | — | **Clear** |
| local | disco-parquet-lowmem | 17.277 | 0.016329 | 71.5 | — | — | **Clear** |
| local | pyarrow | 8.114 | 0.044076 | 192.6 | — | — | yes |
| pyfile | disco-parquet | 9.093 | 0.022803 | 81.3 | — | 32 | **Clear** |
| pyfile | disco-parquet-lowmem | 16.678 | 0.016260 | 69.3 | — | 32 | **Clear** |
| pyfile | pyarrow | 16.507 | 0.051889 | 175.0 | — | 33 | no |
| pyfile+1ms | disco-parquet | 44.426 | 0.025600 | 79.3 | — | 32 | **Clear** |
| pyfile+1ms | disco-parquet-lowmem | 54.129 | 0.018623 | 68.8 | — | 32 | **Clear** |
| pyfile+1ms | pyarrow | 53.085 | 0.050552 | 180.2 | — | 33 | no |
| http | disco-parquet | 19.037 | 0.041379 | 104.4 | — | — | **Clear** |
| http | pyarrow | 100.548 | 0.115465 | 293.5 | — | — | no |
| http+20ms | disco-parquet | 138.834 | 0.047184 | 101.8 | — | — | **Clear** |
| http+20ms | pyarrow | 942.636 | 0.165122 | 257.8 | — | — | no |
| s3 | disco-parquet | 18.597 | 0.042485 | 104.3 | — | — | **Clear** |
| s3 | pyarrow | 19.265 | 0.057652 | 188.4 | — | — | no |
| s3+20ms | disco-parquet | 134.168 | 0.050462 | 106.6 | — | — | **Clear** |
| s3+20ms | pyarrow | 239.697 | 0.066414 | 190.4 | — | — | no |
| s3+20ms | pyarrow-lowmem | 246.129 | 0.068154 | 94.1 | — | — | **Clear** |

## `read_row_group`

| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |
|---|---|---:|---:|---:|---:|---:|---|
| local | disco-parquet | 2.937 | 0.002927 | 10.8 | — | — | **Clear** |
| local | pyarrow | 2.124 | 0.004266 | 69.1 | — | — | yes |
| pyfile | disco-parquet | 3.750 | 0.003729 | 12.2 | — | 2 | **Clear** |
| pyfile | pyarrow | 3.403 | 0.005386 | 76.2 | — | 2 | yes |
| pyfile+1ms | disco-parquet | 6.043 | 0.003878 | 12.2 | — | 2 | **Clear** |
| pyfile+1ms | pyarrow | 5.167 | 0.005292 | 72.1 | — | 2 | yes |
| http | disco-parquet | 7.843 | 0.007114 | 20.3 | — | — | **Clear** |
| http | pyarrow | 7.663 | 0.008188 | 75.3 | — | — | yes |
| http+20ms | disco-parquet | 76.922 | 0.009945 | 20.9 | — | — | **Clear** |
| http+20ms | pyarrow | 97.964 | 0.012954 | 73.4 | — | — | no |
| s3 | disco-parquet | 8.170 | 0.006485 | 19.9 | — | — | **Clear** |
| s3 | pyarrow | 5.608 | 0.006113 | 84.3 | — | — | **Clear** |
| s3+20ms | disco-parquet | 78.094 | 0.009897 | 19.1 | — | — | **Clear** |
| s3+20ms | pyarrow | 95.919 | 0.010016 | 80.2 | — | — | no |

## `read_dataset`

| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |
|---|---|---:|---:|---:|---:|---:|---|
| local | disco-parquet | 36.045 | 0.119087 | 234.9 | — | — | **Clear** |
| local | pyarrow | 31.281 | 0.193977 | 438.6 | — | — | **Clear** |
| s3 | disco-parquet | 45.589 | 0.163657 | 321.3 | — | — | **Clear** |
| s3 | pyarrow | 54.411 | 0.219901 | 464.8 | — | — | no |
| s3+20ms | disco-parquet | 185.503 | 0.170907 | 317.4 | — | — | **Clear** |
| s3+20ms | pyarrow | 326.675 | 0.229450 | 454.4 | — | — | no |

## `read_small_files`

| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |
|---|---|---:|---:|---:|---:|---:|---|
| local | disco-parquet | 6.509 | 0.018785 | 17.3 | — | — | **Clear** |
| local | disco-parquet-lowmem | 11.894 | 0.010895 | 14.1 | — | — | **Clear** |
| local | pyarrow | 13.539 | 0.069687 | 38.2 | — | — | no |
| s3 | disco-parquet | 14.937 | 0.027670 | 33.4 | — | — | **Clear** |
| s3 | pyarrow | 59.665 | 0.125445 | 56.1 | — | — | no |
| s3+20ms | disco-parquet | 112.693 | 0.035177 | 33.1 | — | — | **Clear** |
| s3+20ms | pyarrow | 1,419.161 | 0.335314 | 47.1 | — | — | no |

## `write_file`

| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |
|---|---|---:|---:|---:|---:|---:|---|
| local | arro3 | 452.458 | 0.444092 | 26.9 | — | — | yes |
| local | disco-parquet | 411.263 | 0.409846 | 28.0 | — | — | yes |
| local | pyarrow | 517.976 | 0.509393 | 73.0 | — | — | no |
| bytesio | arro3 | 456.467 | 0.454941 | 115.5 | — | — | no |
| bytesio | disco-parquet | 429.291 | 0.419228 | 112.3 | — | — | yes |
| bytesio | pyarrow | 536.016 | 0.527888 | 164.7 | — | — | no |
| pyfile | arro3 | 479.280 | 0.476878 | 26.9 | — | 12,108 | yes |
| pyfile | disco-parquet | 417.065 | 0.409452 | 28.8 | — | 92 | yes |
| pyfile | pyarrow | 514.153 | 0.512616 | 73.7 | — | 1,968 | no |
| pyfile+1ms | arro3 | 14,814.274 | 1.444813 | 26.5 | — | 12,108 | **Clear** |
| pyfile+1ms | disco-parquet | 539.203 | 0.431718 | 29.1 | — | 92 | yes |
| pyfile+1ms | pyarrow | 2,882.071 | 0.715883 | 73.4 | — | 1,968 | no |
| s3 | disco-parquet | 477.428 | 0.430508 | 50.1 | — | — | **Clear** |
| s3 | pyarrow | 564.855 | 0.536001 | 114.4 | — | — | no |
| s3+20ms | disco-parquet | 554.463 | 0.434148 | 53.8 | — | — | **Clear** |
| s3+20ms | pyarrow | 706.076 | 0.565534 | 123.5 | — | — | no |

## `write_dataset`

| Source | Library / configuration | Wall ms | CPU-s | ΔRSS MiB | First ms | Calls | Frontier |
|---|---|---:|---:|---:|---:|---:|---|
| local | disco-parquet | 208.369 | 0.404409 | 76.7 | — | — | **Clear** |
| local | disco-parquet-lowmem | 403.214 | 0.397043 | 51.0 | — | — | **Clear** |
| local | pyarrow | 137.437 | 0.774563 | 258.5 | — | — | yes |
| s3 | disco-parquet | 351.791 | 0.446056 | 95.1 | — | — | **Clear** |
| s3 | pyarrow | 181.821 | 0.897297 | 397.5 | — | — | **Clear** |
| s3+20ms | disco-parquet | 658.961 | 0.448143 | 95.4 | — | — | **Clear** |
| s3+20ms | pyarrow | 516.609 | 0.839144 | 435.4 | — | — | no |
