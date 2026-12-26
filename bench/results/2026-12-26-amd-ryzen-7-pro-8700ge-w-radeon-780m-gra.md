# 2026-12-26: SF1, 8 threads, best of 3

Machine: AMD Ryzen 7 PRO 8700GE w/ Radeon 780M Graphics, Linux 6.12.122+deb13-amd64. Data: TPC-H SF1 as Parquet (`bench.py gen`).

Versions: basalt 0.20.0, duckdb v2.0.0, clickhouse 26.11.1.2310, polars 2.1.0, datafusion 55.0.0.

Every engine runs as a process; a query's time is its wall time less the engine's
startup (a `SELECT 1`). Memory is the process's resident memory in MB, peak / average
(sampled every millisecond); Polars and DataFusion include Python and the library.

## Startup

| engine | wall | peak memory (MB) |
|---|---|---|
| basalt | 1 ms | 15 |
| duckdb | 27 ms | 48 |
| clickhouse | 48 ms | 215 |
| polars | 126 ms | 136 |
| datafusion | 92 ms | 118 |

## Analytics: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 18 ms | 67 ms | 62 ms | 59 ms | 64 ms |
| median | 95 ms | 56 ms | 82 ms | 155 ms | 93 ms |
| pivot | 13 ms | 13 ms | 15 ms | 17 ms | 13 ms |
| q01_agg | 38 ms | 38 ms | 72 ms | 62 ms | 67 ms |
| q03_join_topn | 31 ms | 41 ms | 71 ms | 28 ms | 46 ms |
| q05_join_chain | 31 ms | 42 ms | 69 ms | 26 ms | 67 ms |
| q06_filter | 13 ms | 24 ms | 30 ms | 18 ms | 28 ms |
| q12_join_case | 26 ms | 32 ms | 47 ms | 21 ms | 41 ms |
| q13_outer_like | 55 ms | 59 ms | 60 ms | 40 ms | 45 ms |
| q16_distinct_notin | 15 ms | 19 ms | 32 ms | 15 ms | 20 ms |
| q18_in_having | 80 ms | 57 ms | 74 ms | 59 ms | 146 ms |
| q21_exists | 59 ms | 80 ms | 112 ms | 113 ms | 135 ms |
| rollup | 25 ms | 30 ms | 44 ms | 88 ms | 55 ms |
| star_join | 34 ms | 47 ms | 46 ms | 33 ms | 76 ms |
| string_group | 11 ms | 21 ms | 52 ms | 39 ms | 29 ms |
| string_like | 45 ms | 77 ms | 52 ms | 67 ms | 73 ms |
| topn_sort | 13 ms | 23 ms | 19 ms | 23 ms | 18 ms |
| window_running | 65 ms | 65 ms | 51 ms | 77 ms | 113 ms |
| window_topk | 32 ms | 48 ms | 41 ms | 37 ms | 54 ms |

## Analytics: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 57 / 36 | 424 / 222 | 480 / 258 | 372 / 149 | 341 / 147 |
| median | 160 / 113 | 317 / 170 | 466 / 282 | 1087 / 524 | 816 / 307 |
| pivot | 49 / 34 | 134 / 56 | 300 / 139 | 273 / 84 | 219 / 68 |
| q01_agg | 83 / 65 | 233 / 112 | 451 / 246 | 487 / 183 | 301 / 140 |
| q03_join_topn | 97 / 65 | 309 / 133 | 535 / 275 | 236 / 85 | 407 / 144 |
| q05_join_chain | 97 / 64 | 321 / 137 | 439 / 238 | 257 / 91 | 460 / 177 |
| q06_filter | 39 / 26 | 211 / 82 | 322 / 166 | 237 / 79 | 271 / 93 |
| q12_join_case | 75 / 52 | 246 / 108 | 333 / 192 | 227 / 79 | 323 / 117 |
| q13_outer_like | 254 / 139 | 365 / 188 | 456 / 262 | 378 / 129 | 392 / 140 |
| q16_distinct_notin | 60 / 28 | 174 / 70 | 283 / 155 | 231 / 74 | 292 / 82 |
| q18_in_having | 274 / 124 | 287 / 156 | 482 / 277 | 415 / 159 | 765 / 359 |
| q21_exists | 192 / 95 | 326 / 190 | 633 / 375 | 686 / 288 | 875 / 375 |
| rollup | 64 / 51 | 208 / 90 | 393 / 199 | 634 / 247 | 270 / 119 |
| star_join | 111 / 71 | 362 / 154 | 413 / 205 | 239 / 91 | 504 / 198 |
| string_group | 51 / 29 | 144 / 69 | 411 / 230 | 520 / 156 | 206 / 82 |
| string_like | 65 / 55 | 361 / 207 | 503 / 244 | 277 / 128 | 279 / 138 |
| topn_sort | 49 / 33 | 218 / 89 | 287 / 142 | 296 / 93 | 250 / 79 |
| window_running | 305 / 169 | 283 / 179 | 390 / 220 | 401 / 173 | 380 / 219 |
| window_topk | 149 / 87 | 311 / 159 | 305 / 183 | 321 / 112 | 348 / 144 |

## Lake: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 36 ms | 96 ms | 109 ms | 347 ms | n/a |
| iceberg_q03_join_topn | 30 ms | 98 ms | 91 ms | 319 ms | n/a |
| iceberg_q05_join_chain | 29 ms | 104 ms | 172 ms | 326 ms | n/a |
| iceberg_q06_filter | 12 ms | 68 ms | 47 ms | 286 ms | n/a |
| iceberg_q18_in_having | 81 ms | 110 ms | 106 ms | 348 ms | n/a |
| delta_q01_agg | 37 ms | 97 ms | 151 ms | 114 ms | 237 ms |
| delta_q03_join_topn | 29 ms | 108 ms | 86 ms | 66 ms | 193 ms |
| delta_q05_join_chain | 28 ms | 114 ms | 165 ms | 75 ms | 217 ms |
| delta_q06_filter | 11 ms | 77 ms | 43 ms | 54 ms | 160 ms |
| delta_q18_in_having | 78 ms | 111 ms | 110 ms | 102 ms | 366 ms |

## Lake: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 81 / 63 | 269 / 109 | 448 / 284 | 1000 / 279 | n/a |
| iceberg_q03_join_topn | 119 / 72 | 389 / 161 | 600 / 321 | 561 / 169 | n/a |
| iceberg_q05_join_chain | 107 / 66 | 362 / 146 | 662 / 442 | 539 / 167 | n/a |
| iceberg_q06_filter | 40 / 25 | 264 / 89 | 373 / 212 | 466 / 142 | n/a |
| iceberg_q18_in_having | 280 / 124 | 379 / 156 | 545 / 332 | 805 / 243 | n/a |
| delta_q01_agg | 83 / 65 | 268 / 113 | 474 / 347 | 972 / 314 | 884 / 451 |
| delta_q03_join_topn | 112 / 71 | 354 / 144 | 581 / 308 | 439 / 154 | 749 / 358 |
| delta_q05_join_chain | 101 / 64 | 330 / 134 | 660 / 439 | 530 / 185 | 931 / 460 |
| delta_q06_filter | 42 / 26 | 253 / 81 | 389 / 205 | 380 / 119 | 564 / 250 |
| delta_q18_in_having | 276 / 127 | 324 / 144 | 596 / 371 | 726 / 253 | 2283 / 997 |

## Movement: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 1272 ms | 1430 ms | 465 ms | 1591 ms | 725 ms |
| parquet_to_parquet | 324 ms | 649 ms | 724 ms | 614 ms | 1079 ms |
| csv_to_parquet | 1183 ms | 1132 ms | 1034 ms | 978 ms | 1190 ms |
| csvgz_to_parquet | 1767 ms | 2198 ms | 1257 ms | 1438 ms | 3223 ms |
| ndjson_to_parquet | 1026 ms | 1282 ms | 1788 ms | 1459 ms | 1671 ms |
| orders_transform | 58 ms | 44 ms | 67 ms | 48 ms | 76 ms |
| parquet_to_iceberg | 766 ms | n/a | n/a | 1784 ms | n/a |
| parquet_to_delta | 864 ms | n/a | n/a | 765 ms | n/a |

## Movement: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 560 / 398 | 1612 / 1473 | 1336 / 1026 | 1206 / 708 | 1090 / 751 |
| parquet_to_parquet | 17 / 17 | 1377 / 1169 | 2024 / 1577 | 1019 / 755 | 796 / 618 |
| csv_to_parquet | 1464 / 1009 | 1810 / 1340 | 2119 / 1378 | 1309 / 1067 | 564 / 458 |
| csvgz_to_parquet | 265 / 219 | 1415 / 922 | 1322 / 916 | 1899 / 1274 | 416 / 351 |
| ndjson_to_parquet | 781 / 526 | 1644 / 1101 | 3077 / 1733 | 2391 / 1166 | 552 / 463 |
| orders_transform | 196 / 104 | 226 / 132 | 350 / 230 | 279 / 116 | 313 / 160 |
| parquet_to_iceberg | 989 / 720 | n/a | n/a | 2330 / 1480 | n/a |
| parquet_to_delta | 936 / 694 | n/a | n/a | 3078 / 2222 | n/a |

## Database: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 467 ms | 392 ms | 986 ms | 1345 ms | n/a |
| parquet_to_pg | 1064 ms | 1596 ms | 3377 ms | 2510 ms | n/a |
| mysql_to_parquet | 810 ms | 3829 ms | 888 ms | 996 ms | n/a |
| parquet_to_mysql | 8588 ms | 17.6 s | 11.0 s | n/a | n/a |
| mssql_to_parquet | 1325 ms | n/a | n/a | 6560 ms | n/a |
| parquet_to_mssql | 1207 ms | n/a | n/a | n/a | n/a |
| pg_to_mysql | 8951 ms | 18.2 s | 11.2 s | n/a | n/a |

## Database: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 473 / 180 | 688 / 333 | 721 / 450 | 829 / 264 | n/a |
| parquet_to_pg | 270 / 232 | 347 / 271 | 734 / 648 | 873 / 706 | n/a |
| mysql_to_parquet | 163 / 113 | 187 / 168 | 794 / 460 | 828 / 269 | n/a |
| parquet_to_mysql | 270 / 241 | 338 / 261 | 948 / 864 | n/a | n/a |
| mssql_to_parquet | 142 / 116 | n/a | n/a | 826 / 200 | n/a |
| parquet_to_mssql | 274 / 242 | n/a | n/a | n/a | n/a |
| pg_to_mysql | 77 / 76 | 119 / 117 | 692 / 650 | n/a | n/a |
