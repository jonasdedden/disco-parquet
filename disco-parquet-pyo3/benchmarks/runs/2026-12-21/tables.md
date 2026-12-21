### default: `read_file`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | **29.9 ms** | 0.181 s | 485 |
| local | arro3 | 108.8 ms | **0.109 s** | **206** |
| local | disco-parquet | 32.1 ms | **0.106 s** | 249 |
| memory | pyarrow | 29.1 ms | 0.173 s | 383 |
| memory | arro3 | 103.1 ms | 0.103 s | **207** |
| memory | disco-parquet | **26.3 ms** | **0.095 s** | 253 |
| bytesio | pyarrow | **28.4 ms** | 0.185 s | 462 |
| bytesio | arro3 | 108.2 ms | **0.108 s** | **204** |
| bytesio | disco-parquet | 35.8 ms | 0.114 s | 275 |
| pyfile | pyarrow | 36.2 ms | 0.205 s | 607 |
| pyfile | arro3 | 110.3 ms | **0.110 s** | **205** |
| pyfile | disco-parquet | **33.0 ms** | **0.111 s** | 264 |
| pyfile+1ms | pyarrow | **38.3 ms** | 0.199 s | 613 |
| pyfile+1ms | arro3 | 4.78 s | 0.524 s | **202** |
| pyfile+1ms | disco-parquet | 50.0 ms | **0.118 s** | 261 |
| http | pyarrow | 55.0 ms | 0.215 s | 553 |
| http | arro3 | 134.7 ms | **0.127 s** | 356 |
| http | disco-parquet | **37.2 ms** | 0.166 s | **331** |
| http+20ms | pyarrow | 215.2 ms | 0.233 s | 596 |
| http+20ms | arro3 | 607.1 ms | 0.171 s | 370 |
| http+20ms | disco-parquet | **185.0 ms** | **0.161 s** | **333** |
| s3 | pyarrow | 47.1 ms | 0.203 s | 522 |
| s3 | pyarrow-system | 49.0 ms | 0.216 s | 317 |
| s3 | arro3 | 157.5 ms | **0.143 s** | **295** |
| s3 | disco-parquet | **44.7 ms** | 0.164 s | 341 |
| s3+20ms | pyarrow | 195.9 ms | 0.214 s | 504 |
| s3+20ms | pyarrow-lowmem | 301.1 ms | 0.176 s | **279** |
| s3+20ms | arro3 | 581.3 ms | **0.160 s** | **271** |
| s3+20ms | disco-parquet | **176.6 ms** | **0.162 s** | 377 |

### default: `stream_file`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | **82.5 ms** | 0.202 s | 389 |
| local | pyarrow-jemalloc | **80.6 ms** | 0.198 s | 269 |
| local | arro3 | 95.7 ms | 0.095 s | **31** |
| local | disco-parquet | 84.6 ms | **0.086 s** | **32** |
| memory | pyarrow | **73.8 ms** | 0.190 s | 213 |
| memory | arro3 | 96.1 ms | 0.095 s | 32 |
| memory | disco-parquet | 89.8 ms | **0.089 s** | **27** |
| bytesio | pyarrow | **83.1 ms** | 0.201 s | 323 |
| bytesio | arro3 | 94.5 ms | 0.094 s | **31** |
| bytesio | disco-parquet | **85.5 ms** | **0.085 s** | 39 |
| pyfile | pyarrow | 94.0 ms | 0.212 s | 345 |
| pyfile | arro3 | 102.5 ms | 0.102 s | **31** |
| pyfile | disco-parquet | **87.1 ms** | **0.087 s** | 43 |
| pyfile+1ms | pyarrow | **95.4 ms** | 0.213 s | 357 |
| pyfile+1ms | arro3 | 4.82 s | 0.540 s | **30** |
| pyfile+1ms | disco-parquet | 107.7 ms | **0.088 s** | 38 |
| http | pyarrow | 116.9 ms | 0.236 s | 398 |
| http | arro3 | 3.80 s | 2.918 s | **45** |
| http | disco-parquet | **94.6 ms** | **0.119 s** | 194 |
| http | disco-parquet-lowmem | 105.3 ms | **0.124 s** | 132 |
| http+20ms | pyarrow | 266.5 ms | 0.243 s | 422 |
| http+20ms | arro3 | 52.29 s | 6.001 s | **46** |
| http+20ms | disco-parquet | **227.2 ms** | **0.125 s** | 152 |
| s3 | pyarrow | **108.3 ms** | 0.219 s | 379 |
| s3 | arro3 | 4.50 s | 3.101 s | **45** |
| s3 | disco-parquet | **112.5 ms** | 0.138 s | 192 |
| s3 | disco-parquet-lowmem | **108.7 ms** | **0.125 s** | 142 |
| s3+20ms | pyarrow | **234.9 ms** | 0.221 s | 383 |
| s3+20ms | arro3 | 54.21 s | 6.805 s | **47** |
| s3+20ms | disco-parquet | **225.1 ms** | **0.128 s** | 174 |

### default: `read_metadata`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 0.2 ms | 0.000 s | **3** |
| local | arro3 | 0.1 ms | 0.000 s | 5 |
| local | disco-parquet | 0.1 ms | 0.000 s | 3 |
| local | disco-parquet-mimalloc | **0.1 ms** | **0.000 s** | 5 |
| pyfile | pyarrow | 0.2 ms | 0.000 s | **3** |
| pyfile | arro3 | 0.1 ms | 0.000 s | 5 |
| pyfile | disco-parquet | **0.1 ms** | **0.000 s** | 3 |
| pyfile+1ms | pyarrow | **1.3 ms** | 0.000 s | **3** |
| pyfile+1ms | arro3 | 3.4 ms | **0.000 s** | 5 |
| pyfile+1ms | disco-parquet | **1.3 ms** | **0.000 s** | 3 |
| http | pyarrow | **1.6 ms** | **0.001 s** | **3** |
| http | arro3 | 2.2 ms | **0.001 s** | 6 |
| http | disco-parquet | 3.4 ms | 0.003 s | 8 |
| http+20ms | pyarrow | **46.6 ms** | **0.003 s** | **3** |
| http+20ms | arro3 | 69.3 ms | **0.003 s** | 6 |
| http+20ms | disco-parquet | **47.9 ms** | 0.004 s | 8 |
| s3 | pyarrow | 1.9 ms | 0.001 s | **3** |
| s3 | pyarrow-system | **1.4 ms** | **0.001 s** | **3** |
| s3 | arro3 | 2.5 ms | 0.001 s | 7 |
| s3 | disco-parquet | 3.5 ms | 0.003 s | 8 |
| s3+20ms | pyarrow | **47.4 ms** | **0.002 s** | **3** |
| s3+20ms | arro3 | 71.7 ms | 0.003 s | 7 |
| s3+20ms | disco-parquet | **48.7 ms** | 0.004 s | 8 |

### default: `read_columns`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 7.9 ms | 0.043 s | 205 |
| local | disco-parquet | **6.7 ms** | **0.021 s** | **79** |
| pyfile | pyarrow | 11.6 ms | 0.048 s | 177 |
| pyfile | disco-parquet | **10.3 ms** | 0.024 s | 85 |
| pyfile | disco-parquet-lowmem | 16.3 ms | **0.016 s** | **70** |
| pyfile+1ms | pyarrow | 52.7 ms | 0.053 s | 185 |
| pyfile+1ms | disco-parquet | **44.0 ms** | **0.028 s** | **83** |
| http | pyarrow | 98.9 ms | 0.110 s | 317 |
| http | disco-parquet | **18.3 ms** | **0.041 s** | **102** |
| http+20ms | pyarrow | 964.6 ms | 0.163 s | 307 |
| http+20ms | disco-parquet | **135.1 ms** | **0.050 s** | **108** |
| s3 | pyarrow | **18.1 ms** | 0.059 s | 192 |
| s3 | disco-parquet | 19.1 ms | 0.041 s | 103 |
| s3 | disco-parquet-lowmem | 36.0 ms | **0.032 s** | **94** |
| s3+20ms | pyarrow | 199.0 ms | 0.075 s | 187 |
| s3+20ms | pyarrow-lowmem | 203.7 ms | 0.064 s | **90** |
| s3+20ms | disco-parquet | **136.9 ms** | **0.050 s** | 117 |

### default: `read_row_group`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | **2.5 ms** | 0.004 s | 75 |
| local | disco-parquet | 3.1 ms | **0.003 s** | **11** |
| pyfile | pyarrow | **3.1 ms** | 0.005 s | 84 |
| pyfile | disco-parquet | **3.2 ms** | **0.003 s** | **12** |
| pyfile+1ms | pyarrow | **5.1 ms** | 0.005 s | 86 |
| pyfile+1ms | disco-parquet | 5.9 ms | **0.004 s** | **12** |
| http | pyarrow | **6.6 ms** | 0.007 s | 82 |
| http | disco-parquet | 7.3 ms | **0.006 s** | **22** |
| http+20ms | pyarrow | 80.1 ms | 0.014 s | 84 |
| http+20ms | disco-parquet | **75.0 ms** | **0.008 s** | **24** |
| s3 | pyarrow | **5.0 ms** | 0.005 s | 71 |
| s3 | pyarrow-lowmem | 6.5 ms | **0.005 s** | **22** |
| s3 | pyarrow-system | 5.4 ms | 0.006 s | 55 |
| s3 | disco-parquet | 8.0 ms | 0.006 s | **23** |
| s3+20ms | pyarrow | **77.0 ms** | 0.013 s | 83 |
| s3+20ms | pyarrow-lowmem | **77.6 ms** | **0.009 s** | **22** |
| s3+20ms | disco-parquet | **77.5 ms** | 0.009 s | **23** |

### default: `read_dataset`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | **30.5 ms** | 0.189 s | 444 |
| local | arro3 | 107.2 ms | **0.107 s** | **199** |
| local | disco-parquet | 34.9 ms | 0.121 s | 274 |
| s3 | pyarrow | 49.1 ms | 0.216 s | 458 |
| s3 | pyarrow-system | 54.1 ms | 0.237 s | **293** |
| s3 | arro3 | **40.5 ms** | **0.162 s** | 346 |
| s3 | disco-parquet | **42.5 ms** | **0.161 s** | 333 |
| s3+20ms | pyarrow | 289.7 ms | 0.231 s | 433 |
| s3+20ms | pyarrow-lowmem | 357.8 ms | 0.185 s | **240** |
| s3+20ms | pyarrow-system | 303.9 ms | 0.250 s | 325 |
| s3+20ms | arro3 | **192.8 ms** | **0.168 s** | 353 |
| s3+20ms | disco-parquet | **196.6 ms** | **0.168 s** | 346 |

### default: `read_small_files`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 12.9 ms | 0.072 s | 39 |
| local | arro3 | 11.3 ms | **0.011 s** | **16** |
| local | disco-parquet | **6.1 ms** | 0.017 s | 17 |
| s3 | pyarrow | 56.8 ms | 0.129 s | 40 |
| s3 | pyarrow-lowmem | 53.1 ms | 0.095 s | **22** |
| s3 | arro3 | 35.5 ms | 0.049 s | 30 |
| s3 | disco-parquet | **13.0 ms** | **0.029 s** | 33 |
| s3+20ms | pyarrow | 1.41 s | 0.403 s | 42 |
| s3+20ms | pyarrow-lowmem | 1.42 s | 0.280 s | **22** |
| s3+20ms | arro3 | **110.5 ms** | 0.049 s | 30 |
| s3+20ms | disco-parquet | 118.3 ms | **0.041 s** | 33 |

### default: `write_file`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 502.4 ms | 0.500 s | **1** |
| local | arro3 | 466.0 ms | 0.464 s | 26 |
| local | disco-parquet | **397.7 ms** | **0.396 s** | 28 |
| bytesio | pyarrow | 521.5 ms | 0.519 s | **115** |
| bytesio | arro3 | 468.0 ms | 0.466 s | **116** |
| bytesio | disco-parquet | **418.7 ms** | **0.417 s** | **112** |
| pyfile | pyarrow | 511.3 ms | 0.509 s | **25** |
| pyfile | arro3 | 441.5 ms | 0.439 s | 27 |
| pyfile | disco-parquet | **394.9 ms** | **0.393 s** | 28 |
| pyfile+1ms | pyarrow | 3.24 s | 1.057 s | **23** |
| pyfile+1ms | arro3 | 15.34 s | 1.835 s | 26 |
| pyfile+1ms | disco-parquet | **509.1 ms** | **0.405 s** | 28 |
| s3 | pyarrow | 558.5 ms | 0.537 s | 52 |
| s3 | arro3 | 544.3 ms | 0.570 s | 54 |
| s3 | disco-parquet | **452.5 ms** | **0.438 s** | **49** |
| s3+20ms | pyarrow | 650.6 ms | 0.547 s | 60 |
| s3+20ms | pyarrow-system | 646.7 ms | 0.539 s | **29** |
| s3+20ms | arro3 | 616.3 ms | 0.556 s | 61 |
| s3+20ms | disco-parquet | **555.1 ms** | **0.444 s** | 54 |
| s3+20ms | disco-parquet-lowmem | 926.3 ms | **0.449 s** | 42 |

### default: `write_dataset`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | **127.8 ms** | 0.764 s | 164 |
| local | arro3 | 488.5 ms | 0.487 s | **30** |
| local | disco-parquet | 205.2 ms | **0.400 s** | 72 |
| local | disco-parquet-lowmem | 397.5 ms | **0.392 s** | 50 |
| s3 | pyarrow | **172.4 ms** | 0.826 s | 301 |
| s3 | arro3 | 726.1 ms | 0.530 s | **39** |
| s3 | disco-parquet | 346.9 ms | **0.447 s** | 98 |
| s3 | disco-parquet-lowmem | 635.8 ms | **0.443 s** | 65 |
| s3+20ms | pyarrow | **449.8 ms** | 0.859 s | 294 |
| s3+20ms | arro3 | 1.26 s | 0.559 s | **37** |
| s3+20ms | disco-parquet | 687.9 ms | **0.485 s** | 94 |

### rg16k: `read_file`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 36.3 ms | 0.215 s | 512 |
| local | arro3 | 114.1 ms | 0.114 s | **172** |
| local | disco-parquet | **31.6 ms** | **0.104 s** | 192 |
| s3 | pyarrow | **56.8 ms** | 0.240 s | 513 |
| s3 | arro3 | 246.9 ms | **0.160 s** | **208** |
| s3 | disco-parquet | **58.6 ms** | 0.171 s | 242 |
| s3+20ms | pyarrow | **217.7 ms** | 0.246 s | 517 |
| s3+20ms | arro3 | 3.23 s | 0.326 s | **209** |
| s3+20ms | disco-parquet | **220.9 ms** | **0.172 s** | 248 |

### rg16k: `stream_file`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 96.0 ms | 0.208 s | 280 |
| local | arro3 | 93.3 ms | 0.093 s | **23** |
| local | disco-parquet | **82.5 ms** | **0.085 s** | **23** |
| s3 | pyarrow | 118.9 ms | 0.225 s | 262 |
| s3 | arro3 | 7.64 s | 4.468 s | **38** |
| s3 | disco-parquet | **102.2 ms** | **0.154 s** | 63 |
| s3+20ms | pyarrow | **272.4 ms** | 0.234 s | 274 |
| s3+20ms | pyarrow-lowmem | 343.8 ms | **0.184 s** | 158 |
| s3+20ms | disco-parquet | 508.3 ms | 0.198 s | **79** |

### rg16k: `read_metadata`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 0.5 ms | 0.000 s | **4** |
| local | arro3 | **0.3 ms** | **0.000 s** | 6 |
| local | disco-parquet | **0.3 ms** | **0.000 s** | 4 |
| s3 | pyarrow | **3.0 ms** | **0.001 s** | **4** |
| s3 | arro3 | 4.8 ms | 0.003 s | 7 |
| s3 | disco-parquet | 4.3 ms | 0.003 s | 9 |
| s3+20ms | pyarrow | **70.8 ms** | **0.003 s** | **4** |
| s3+20ms | arro3 | 74.0 ms | 0.006 s | 7 |
| s3+20ms | disco-parquet | **70.1 ms** | 0.005 s | 9 |

### rg16k: `read_columns`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 9.5 ms | 0.055 s | 185 |
| local | disco-parquet | **8.1 ms** | 0.019 s | 69 |
| local | disco-parquet-lowmem | 14.6 ms | **0.014 s** | **65** |
| s3 | pyarrow | 61.8 ms | 0.131 s | 194 |
| s3 | pyarrow-lowmem | 60.3 ms | 0.102 s | **93** |
| s3 | disco-parquet | **33.5 ms** | **0.061 s** | 102 |
| s3+20ms | pyarrow | 903.4 ms | 0.274 s | 167 |
| s3+20ms | disco-parquet | **173.9 ms** | **0.060 s** | **99** |

### rg16k: `read_row_group`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 1.1 ms | 0.001 s | 24 |
| local | disco-parquet | **0.4 ms** | **0.000 s** | **7** |
| s3 | pyarrow | **4.4 ms** | 0.003 s | 22 |
| s3 | pyarrow-lowmem | 4.6 ms | **0.002 s** | **10** |
| s3 | disco-parquet | 5.7 ms | 0.004 s | 12 |
| s3+20ms | pyarrow | **96.4 ms** | **0.006 s** | 26 |
| s3+20ms | pyarrow-lowmem | **98.6 ms** | **0.006 s** | **10** |
| s3+20ms | disco-parquet | **96.2 ms** | **0.006 s** | 12 |

### rg16k: `write_file`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 442.3 ms | 0.440 s | **1** |
| local | arro3 | 416.0 ms | 0.414 s | 10 |
| local | disco-parquet | **357.1 ms** | **0.355 s** | 11 |
| s3 | pyarrow | 497.3 ms | 0.488 s | **7** |
| s3 | arro3 | 540.9 ms | 0.578 s | 41 |
| s3 | disco-parquet | **415.5 ms** | **0.409 s** | 32 |
| s3+20ms | pyarrow | 575.8 ms | 0.479 s | 37 |
| s3+20ms | arro3 | 579.7 ms | 0.538 s | 49 |
| s3+20ms | disco-parquet | **503.0 ms** | **0.408 s** | 42 |
| s3+20ms | disco-parquet-lowmem | 913.2 ms | **0.420 s** | **26** |

### rg1M: `read_file`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | **37.4 ms** | 0.166 s | 568 |
| local | arro3 | 95.5 ms | 0.095 s | **190** |
| local | disco-parquet | 41.6 ms | **0.078 s** | 207 |
| s3 | pyarrow | **49.0 ms** | 0.179 s | 547 |
| s3 | arro3 | 125.4 ms | 0.114 s | 419 |
| s3 | disco-parquet | 66.9 ms | **0.106 s** | **391** |
| s3+20ms | pyarrow | 183.9 ms | 0.185 s | 547 |
| s3+20ms | pyarrow-lowmem | 301.4 ms | 0.161 s | **264** |
| s3+20ms | arro3 | 215.0 ms | **0.105 s** | 316 |
| s3+20ms | disco-parquet | **154.7 ms** | 0.117 s | 344 |

### rg1M: `stream_file`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 81.1 ms | 0.194 s | 303 |
| local | arro3 | 82.4 ms | 0.082 s | **31** |
| local | disco-parquet | **72.2 ms** | **0.073 s** | 32 |
| s3 | pyarrow | **95.4 ms** | 0.203 s | 307 |
| s3 | pyarrow-lowmem | 170.0 ms | 0.158 s | 119 |
| s3 | arro3 | 4.03 s | 2.663 s | **45** |
| s3 | disco-parquet | 102.2 ms | **0.098 s** | 167 |
| s3+20ms | pyarrow | 231.2 ms | 0.209 s | 279 |
| s3+20ms | pyarrow-lowmem | 288.0 ms | 0.166 s | 118 |
| s3+20ms | arro3 | 44.58 s | 5.017 s | **46** |
| s3+20ms | disco-parquet | **192.4 ms** | **0.102 s** | 150 |

### rg1M: `read_metadata`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 0.1 ms | 0.000 s | **3** |
| local | arro3 | 0.1 ms | 0.000 s | 5 |
| local | disco-parquet | **0.0 ms** | **0.000 s** | 4 |
| s3 | pyarrow | **1.7 ms** | **0.001 s** | **3** |
| s3 | arro3 | 2.2 ms | **0.001 s** | 7 |
| s3 | disco-parquet | 3.7 ms | 0.003 s | 9 |
| s3+20ms | pyarrow | **46.2 ms** | **0.002 s** | **3** |
| s3+20ms | arro3 | 68.8 ms | 0.002 s | 7 |
| s3+20ms | disco-parquet | **47.7 ms** | 0.003 s | 9 |

### rg1M: `read_columns`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 17.5 ms | 0.036 s | 266 |
| local | disco-parquet | **6.6 ms** | **0.011 s** | **70** |
| s3 | pyarrow | 25.6 ms | 0.039 s | 227 |
| s3 | pyarrow-lowmem | 42.8 ms | 0.041 s | **106** |
| s3 | disco-parquet | **16.4 ms** | 0.022 s | 156 |
| s3 | disco-parquet-lowmem | 22.3 ms | **0.019 s** | 119 |
| s3+20ms | pyarrow | 141.0 ms | 0.042 s | 239 |
| s3+20ms | pyarrow-lowmem | 158.0 ms | 0.044 s | **94** |
| s3+20ms | disco-parquet | **113.3 ms** | **0.023 s** | 123 |

### rg1M: `read_row_group`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | **38.3 ms** | 0.083 s | 355 |
| local | disco-parquet | 43.8 ms | **0.043 s** | **87** |
| s3 | pyarrow | **40.7 ms** | 0.078 s | 339 |
| s3 | disco-parquet | 60.3 ms | **0.053 s** | **196** |
| s3+20ms | pyarrow | **139.6 ms** | 0.081 s | 341 |
| s3+20ms | pyarrow-lowmem | 182.1 ms | 0.079 s | **172** |
| s3+20ms | disco-parquet | **133.3 ms** | **0.060 s** | 205 |

### rg1M: `write_file`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 219.1 ms | 0.218 s | **2** |
| local | arro3 | 206.3 ms | 0.205 s | 58 |
| local | disco-parquet | **172.1 ms** | **0.171 s** | 53 |
| s3 | pyarrow | 262.2 ms | 0.249 s | **18** |
| s3 | arro3 | 269.9 ms | 0.273 s | 96 |
| s3 | disco-parquet | **234.7 ms** | **0.203 s** | 68 |
| s3+20ms | pyarrow | 354.4 ms | 0.249 s | **26** |
| s3+20ms | arro3 | **336.7 ms** | 0.272 s | 96 |
| s3+20ms | disco-parquet | **339.5 ms** | **0.205 s** | 71 |

### many-files: `read_dataset`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | **34.5 ms** | 0.215 s | 428 |
| local | arro3 | 110.2 ms | **0.110 s** | **197** |
| local | disco-parquet | **36.0 ms** | 0.124 s | 240 |
| s3 | pyarrow | 71.0 ms | 0.256 s | 429 |
| s3 | arro3 | **44.9 ms** | **0.181 s** | **292** |
| s3 | disco-parquet | **46.2 ms** | **0.178 s** | **303** |
| s3+20ms | pyarrow | 604.0 ms | 0.299 s | 410 |
| s3+20ms | pyarrow-lowmem | 600.8 ms | 0.230 s | **193** |
| s3+20ms | arro3 | **173.5 ms** | **0.191 s** | 320 |
| s3+20ms | disco-parquet | 201.9 ms | **0.186 s** | 301 |

### many-files: `read_small_files`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | 60.0 ms | 0.349 s | 112 |
| local | arro3 | 57.9 ms | 0.058 s | **50** |
| local | disco-parquet | **31.0 ms** | 0.094 s | 58 |
| local | disco-parquet-lowmem | 59.1 ms | **0.054 s** | **48** |
| s3 | pyarrow | 282.4 ms | 0.656 s | 109 |
| s3 | pyarrow-lowmem | 259.9 ms | 0.459 s | **64** |
| s3 | arro3 | 139.5 ms | 0.237 s | 100 |
| s3 | disco-parquet | **41.9 ms** | **0.116 s** | 73 |
| s3+20ms | pyarrow | 6.36 s | 1.828 s | 88 |
| s3+20ms | pyarrow-lowmem | 6.47 s | 1.320 s | **63** |
| s3+20ms | arro3 | 240.2 ms | 0.238 s | 105 |
| s3+20ms | disco-parquet | **224.2 ms** | **0.137 s** | 70 |

### many-files: `write_dataset`

| storage | configuration | wall | CPU | peak MiB |
|---|---|---:|---:|---:|
| local | pyarrow | **109.3 ms** | 0.762 s | 383 |
| local | arro3 | 463.9 ms | **0.459 s** | 20 |
| local | arro3 | 542.8 ms | 0.535 s | **15** |
| local | disco-parquet | 238.4 ms | **0.468 s** | 33 |
| s3 | pyarrow | **176.3 ms** | 0.824 s | 667 |
| s3 | arro3 | 725.6 ms | **0.536 s** | 24 |
| s3 | arro3 | 770.8 ms | **0.562 s** | **20** |
| s3 | disco-parquet | 415.9 ms | 0.570 s | 42 |
| s3+20ms | pyarrow | **656.5 ms** | 0.961 s | 649 |
| s3+20ms | arro3 | 1.85 s | 0.896 s | 23 |
| s3+20ms | arro3 | 1.58 s | **0.638 s** | **19** |
| s3+20ms | disco-parquet | 832.9 ms | **0.647 s** | 41 |
