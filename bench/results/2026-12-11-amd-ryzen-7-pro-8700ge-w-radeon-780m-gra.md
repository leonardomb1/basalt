# 2026-12-11: SF1, 8 threads, best of 3

Machine: AMD Ryzen 7 PRO 8700GE w/ Radeon 780M Graphics, Linux 6.12.118+deb13-amd64. Data: TPC-H SF1 as Parquet (`bench.py gen`).

Versions: basalt 0.15.2, duckdb v2.0.0, clickhouse 26.11.1.2310, polars 2.1.0, datafusion 55.0.0.

Every engine runs as a process; a query's time is its wall time less the engine's
startup (a `SELECT 1`). Memory is the process's resident memory in MB, peak / average
(sampled every millisecond); Polars and DataFusion include Python and the library.

## Startup

| engine | wall | peak memory (MB) |
|---|---|---|
| basalt | 1 ms | 15 |
| duckdb | 27 ms | 50 |
| clickhouse | 47 ms | 200 |
| polars | 128 ms | 136 |
| datafusion | 93 ms | 117 |

## Analytics: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 21 ms | 71 ms | 68 ms | 59 ms | 65 ms |
| median | 101 ms | 59 ms | 80 ms | 187 ms | 123 ms |
| pivot | 20 ms | 14 ms | 18 ms | 19 ms | 13 ms |
| q01_agg | 60 ms | 43 ms | 78 ms | 63 ms | 74 ms |
| q03_join_topn | 52 ms | 43 ms | 70 ms | 27 ms | 49 ms |
| q05_join_chain | 57 ms | 42 ms | 78 ms | 28 ms | 66 ms |
| q06_filter | 23 ms | 23 ms | 30 ms | 15 ms | 27 ms |
| q12_join_case | 44 ms | 33 ms | 54 ms | 16 ms | 41 ms |
| q13_outer_like | 85 ms | 60 ms | 68 ms | 39 ms | 46 ms |
| q16_distinct_notin | 21 ms | 22 ms | 22 ms | 16 ms | 19 ms |
| q18_in_having | 105 ms | 57 ms | 80 ms | 63 ms | 145 ms |
| q21_exists | 115 ms | 84 ms | 137 ms | 115 ms | 137 ms |
| rollup | 35 ms | 28 ms | 67 ms | 84 ms | 56 ms |
| star_join | 47 ms | 46 ms | 50 ms | 29 ms | 72 ms |
| string_group | 24 ms | 21 ms | 63 ms | 40 ms | 24 ms |
| string_like | 56 ms | 81 ms | 53 ms | 60 ms | 75 ms |
| topn_sort | 22 ms | 26 ms | 14 ms | 21 ms | 21 ms |
| window_running | 65 ms | 65 ms | 63 ms | 73 ms | 116 ms |
| window_topk | 36 ms | 46 ms | 49 ms | 38 ms | 55 ms |

## Analytics: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 92 / 59 | 374 / 209 | 457 / 229 | 373 / 143 | 343 / 147 |
| median | 200 / 139 | 314 / 177 | 465 / 270 | 1076 / 500 | 786 / 353 |
| pivot | 138 / 83 | 139 / 58 | 279 / 132 | 284 / 88 | 214 / 67 |
| q01_agg | 231 / 185 | 243 / 123 | 445 / 244 | 486 / 182 | 304 / 144 |
| q03_join_topn | 188 / 120 | 300 / 128 | 521 / 258 | 234 / 85 | 414 / 142 |
| q05_join_chain | 202 / 129 | 309 / 132 | 434 / 239 | 245 / 87 | 465 / 179 |
| q06_filter | 124 / 85 | 209 / 82 | 311 / 148 | 243 / 79 | 274 / 95 |
| q12_join_case | 140 / 84 | 244 / 102 | 328 / 188 | 222 / 75 | 310 / 111 |
| q13_outer_like | 302 / 181 | 369 / 189 | 443 / 260 | 381 / 127 | 388 / 142 |
| q16_distinct_notin | 102 / 50 | 172 / 68 | 267 / 136 | 213 / 71 | 291 / 80 |
| q18_in_having | 283 / 141 | 269 / 147 | 467 / 277 | 467 / 174 | 765 / 366 |
| q21_exists | 225 / 157 | 334 / 185 | 631 / 395 | 655 / 277 | 856 / 371 |
| rollup | 174 / 122 | 206 / 90 | 392 / 231 | 584 / 231 | 271 / 123 |
| star_join | 196 / 122 | 405 / 168 | 417 / 203 | 235 / 91 | 511 / 199 |
| string_group | 175 / 117 | 140 / 68 | 409 / 239 | 513 / 161 | 201 / 79 |
| string_like | 141 / 111 | 357 / 203 | 482 / 231 | 277 / 128 | 278 / 141 |
| topn_sort | 119 / 79 | 216 / 86 | 277 / 119 | 308 / 94 | 242 / 84 |
| window_running | 325 / 181 | 273 / 173 | 390 / 230 | 402 / 164 | 399 / 229 |
| window_topk | 144 / 89 | 311 / 159 | 292 / 179 | 320 / 112 | 364 / 154 |

## Lake: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 64 ms | 101 ms | 81 ms | 341 ms | n/a |
| iceberg_q03_join_topn | 55 ms | 102 ms | 104 ms | 313 ms | n/a |
| iceberg_q05_join_chain | 60 ms | 99 ms | 163 ms | 326 ms | n/a |
| iceberg_q06_filter | 25 ms | 69 ms | 41 ms | 289 ms | n/a |
| iceberg_q18_in_having | 99 ms | 107 ms | 103 ms | 350 ms | n/a |
| delta_q01_agg | 63 ms | 94 ms | 168 ms | 112 ms | 242 ms |
| delta_q03_join_topn | 55 ms | 111 ms | 95 ms | 69 ms | 193 ms |
| delta_q05_join_chain | 57 ms | 118 ms | 170 ms | 75 ms | 219 ms |
| delta_q06_filter | 25 ms | 76 ms | 53 ms | 57 ms | 160 ms |
| delta_q18_in_having | 99 ms | 115 ms | 110 ms | 104 ms | 373 ms |

## Lake: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 234 / 182 | 273 / 123 | 414 / 254 | 922 / 260 | n/a |
| iceberg_q03_join_topn | 192 / 123 | 386 / 147 | 603 / 336 | 554 / 168 | n/a |
| iceberg_q05_join_chain | 198 / 126 | 360 / 147 | 663 / 434 | 519 / 161 | n/a |
| iceberg_q06_filter | 124 / 88 | 249 / 88 | 365 / 190 | 464 / 144 | n/a |
| iceberg_q18_in_having | 294 / 149 | 357 / 154 | 525 / 318 | 859 / 254 | n/a |
| delta_q01_agg | 233 / 182 | 271 / 109 | 551 / 406 | 1003 / 325 | 867 / 438 |
| delta_q03_join_topn | 189 / 125 | 364 / 145 | 572 / 318 | 449 / 155 | 773 / 364 |
| delta_q05_join_chain | 195 / 128 | 334 / 128 | 652 / 436 | 519 / 182 | 931 / 448 |
| delta_q06_filter | 123 / 90 | 251 / 82 | 390 / 223 | 388 / 122 | 561 / 252 |
| delta_q18_in_having | 293 / 146 | 316 / 140 | 533 / 341 | 729 / 259 | 2284 / 984 |

## Movement: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 1340 ms | 1605 ms | 511 ms | 1304 ms | 765 ms |
| parquet_to_parquet | 332 ms | 674 ms | 756 ms | 613 ms | 1094 ms |
| csv_to_parquet | 1329 ms | 1155 ms | 1028 ms | 974 ms | 1169 ms |
| csvgz_to_parquet | 1886 ms | 2275 ms | 1256 ms | 1429 ms | 3238 ms |
| ndjson_to_parquet | 1139 ms | 1492 ms | 1813 ms | 1535 ms | 1663 ms |
| orders_transform | 89 ms | 39 ms | 68 ms | 43 ms | 75 ms |
| parquet_to_iceberg | 871 ms | n/a | n/a | 1866 ms | n/a |
| parquet_to_delta | 838 ms | n/a | n/a | 890 ms | n/a |

## Movement: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 769 / 463 | 1615 / 1435 | 1284 / 977 | 1072 / 743 | 1107 / 762 |
| parquet_to_parquet | 17 / 16 | 1408 / 1194 | 1815 / 1405 | 1046 / 770 | 812 / 610 |
| csv_to_parquet | 1414 / 1007 | 1843 / 1402 | 2201 / 1352 | 1279 / 1022 | 548 / 448 |
| csvgz_to_parquet | 327 / 265 | 1473 / 903 | 1233 / 898 | 1834 / 1236 | 406 / 350 |
| ndjson_to_parquet | 818 / 577 | 1796 / 1204 | 3123 / 1727 | 2397 / 1146 | 562 / 464 |
| orders_transform | 223 / 131 | 229 / 126 | 351 / 226 | 267 / 110 | 314 / 159 |
| parquet_to_iceberg | 1303 / 931 | n/a | n/a | 2221 / 1444 | n/a |
| parquet_to_delta | 1336 / 942 | n/a | n/a | 2963 / 2092 | n/a |

## Database: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 518 ms | 398 ms | 985 ms | 1371 ms | n/a |
| parquet_to_pg | 749 ms | 1475 ms | 3383 ms | 2341 ms | n/a |
| mysql_to_parquet | 905 ms | 3877 ms | 946 ms | 1047 ms | n/a |
| parquet_to_mysql | 8157 ms | 17.2 s | 10.5 s | n/a | n/a |
| mssql_to_parquet | 1403 ms | n/a | n/a | 6525 ms | n/a |
| parquet_to_mssql | 1197 ms | n/a | n/a | n/a | n/a |
| pg_to_mysql | 8317 ms | 17.6 s | 11.5 s | n/a | n/a |

## Database: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 526 / 180 | 740 / 348 | 787 / 472 | 817 / 271 | n/a |
| parquet_to_pg | 469 / 348 | 334 / 257 | 732 / 644 | 873 / 707 | n/a |
| mysql_to_parquet | 165 / 109 | 189 / 164 | 790 / 462 | 814 / 277 | n/a |
| parquet_to_mysql | 477 / 387 | 332 / 261 | 929 / 844 | n/a | n/a |
| mssql_to_parquet | 132 / 108 | n/a | n/a | 833 / 205 | n/a |
| parquet_to_mssql | 431 / 360 | n/a | n/a | n/a | n/a |
| pg_to_mysql | 75 / 74 | 120 / 119 | 652 / 614 | n/a | n/a |
