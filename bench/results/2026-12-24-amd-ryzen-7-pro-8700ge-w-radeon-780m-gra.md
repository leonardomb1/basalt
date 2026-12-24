# 2026-12-24: SF1, 8 threads, best of 3

Machine: AMD Ryzen 7 PRO 8700GE w/ Radeon 780M Graphics, Linux 6.12.122+deb13-amd64. Data: TPC-H SF1 as Parquet (`bench.py gen`).

Versions: basalt 0.19.8, duckdb v2.0.0, clickhouse 26.11.1.2310, polars 2.1.0, datafusion 55.0.0.

Every engine runs as a process; a query's time is its wall time less the engine's
startup (a `SELECT 1`). Memory is the process's resident memory in MB, peak / average
(sampled every millisecond); Polars and DataFusion include Python and the library.

## Startup

| engine | wall | peak memory (MB) |
|---|---|---|
| basalt | 1 ms | 15 |
| duckdb | 28 ms | 52 |
| clickhouse | 47 ms | 214 |
| polars | 126 ms | 137 |
| datafusion | 92 ms | 118 |

## Analytics: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 19 ms | 67 ms | 67 ms | 64 ms | 64 ms |
| median | 100 ms | 57 ms | 70 ms | 158 ms | 92 ms |
| pivot | 19 ms | 12 ms | 17 ms | 18 ms | 11 ms |
| q01_agg | 60 ms | 40 ms | 80 ms | 67 ms | 72 ms |
| q03_join_topn | 48 ms | 43 ms | 70 ms | 29 ms | 45 ms |
| q05_join_chain | 55 ms | 43 ms | 70 ms | 29 ms | 64 ms |
| q06_filter | 24 ms | 24 ms | 21 ms | 16 ms | 28 ms |
| q12_join_case | 36 ms | 30 ms | 55 ms | 19 ms | 42 ms |
| q13_outer_like | 79 ms | 58 ms | 62 ms | 41 ms | 44 ms |
| q16_distinct_notin | 19 ms | 20 ms | 32 ms | 16 ms | 19 ms |
| q18_in_having | 93 ms | 57 ms | 79 ms | 63 ms | 149 ms |
| q21_exists | 112 ms | 81 ms | 118 ms | 115 ms | 136 ms |
| rollup | 34 ms | 27 ms | 45 ms | 88 ms | 60 ms |
| star_join | 44 ms | 44 ms | 48 ms | 31 ms | 73 ms |
| string_group | 24 ms | 20 ms | 53 ms | 42 ms | 27 ms |
| string_like | 51 ms | 78 ms | 52 ms | 62 ms | 67 ms |
| topn_sort | 19 ms | 22 ms | 13 ms | 33 ms | 19 ms |
| window_running | 67 ms | 62 ms | 62 ms | 75 ms | 124 ms |
| window_topk | 34 ms | 43 ms | 42 ms | 40 ms | 55 ms |

## Analytics: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 67 / 46 | 410 / 215 | 468 / 261 | 375 / 148 | 331 / 144 |
| median | 198 / 142 | 313 / 171 | 474 / 268 | 1097 / 523 | 812 / 307 |
| pivot | 141 / 83 | 136 / 56 | 301 / 141 | 279 / 88 | 217 / 69 |
| q01_agg | 225 / 174 | 244 / 123 | 444 / 250 | 516 / 186 | 305 / 146 |
| q03_join_topn | 144 / 96 | 319 / 135 | 533 / 275 | 236 / 87 | 399 / 138 |
| q05_join_chain | 214 / 131 | 342 / 140 | 439 / 238 | 237 / 85 | 464 / 176 |
| q06_filter | 124 / 81 | 219 / 86 | 324 / 148 | 239 / 79 | 278 / 95 |
| q12_join_case | 108 / 70 | 237 / 103 | 338 / 198 | 223 / 79 | 330 / 118 |
| q13_outer_like | 371 / 225 | 365 / 194 | 454 / 262 | 377 / 133 | 375 / 139 |
| q16_distinct_notin | 99 / 52 | 172 / 68 | 281 / 159 | 220 / 72 | 285 / 83 |
| q18_in_having | 281 / 127 | 293 / 159 | 483 / 295 | 428 / 163 | 776 / 384 |
| q21_exists | 241 / 162 | 337 / 188 | 641 / 374 | 654 / 278 | 878 / 388 |
| rollup | 180 / 119 | 208 / 92 | 401 / 197 | 593 / 241 | 272 / 128 |
| star_join | 181 / 115 | 375 / 154 | 423 / 209 | 237 / 88 | 493 / 200 |
| string_group | 175 / 110 | 139 / 65 | 408 / 228 | 523 / 169 | 201 / 80 |
| string_like | 139 / 112 | 359 / 206 | 503 / 242 | 279 / 130 | 282 / 137 |
| topn_sort | 78 / 57 | 217 / 88 | 280 / 124 | 370 / 112 | 243 / 76 |
| window_running | 317 / 169 | 276 / 173 | 393 / 236 | 401 / 169 | 383 / 231 |
| window_topk | 140 / 84 | 307 / 152 | 309 / 178 | 315 / 112 | 350 / 143 |

## Lake: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 61 ms | 97 ms | 81 ms | 338 ms | n/a |
| iceberg_q03_join_topn | 53 ms | 98 ms | 87 ms | 311 ms | n/a |
| iceberg_q05_join_chain | 57 ms | 93 ms | 158 ms | 324 ms | n/a |
| iceberg_q06_filter | 26 ms | 69 ms | 37 ms | 285 ms | n/a |
| iceberg_q18_in_having | 96 ms | 103 ms | 109 ms | 345 ms | n/a |
| delta_q01_agg | 61 ms | 96 ms | 152 ms | 114 ms | 232 ms |
| delta_q03_join_topn | 50 ms | 107 ms | 107 ms | 69 ms | 192 ms |
| delta_q05_join_chain | 57 ms | 112 ms | 179 ms | 76 ms | 214 ms |
| delta_q06_filter | 26 ms | 77 ms | 49 ms | 55 ms | 160 ms |
| delta_q18_in_having | 96 ms | 114 ms | 105 ms | 106 ms | 374 ms |

## Lake: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 235 / 180 | 277 / 127 | 432 / 257 | 876 / 256 | n/a |
| iceberg_q03_join_topn | 190 / 120 | 390 / 160 | 600 / 310 | 580 / 171 | n/a |
| iceberg_q05_join_chain | 199 / 134 | 362 / 146 | 642 / 429 | 533 / 165 | n/a |
| iceberg_q06_filter | 122 / 83 | 257 / 83 | 356 / 189 | 485 / 147 | n/a |
| iceberg_q18_in_having | 291 / 146 | 369 / 172 | 576 / 352 | 801 / 239 | n/a |
| delta_q01_agg | 232 / 181 | 261 / 111 | 563 / 407 | 1016 / 313 | 885 / 427 |
| delta_q03_join_topn | 192 / 120 | 369 / 150 | 577 / 348 | 445 / 155 | 782 / 375 |
| delta_q05_join_chain | 199 / 132 | 328 / 127 | 648 / 447 | 509 / 181 | 938 / 456 |
| delta_q06_filter | 123 / 85 | 255 / 84 | 386 / 224 | 390 / 120 | 569 / 265 |
| delta_q18_in_having | 295 / 149 | 325 / 145 | 513 / 332 | 723 / 255 | 2325 / 1007 |

## Movement: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 1481 ms | 1565 ms | 472 ms | 1121 ms | 728 ms |
| parquet_to_parquet | 303 ms | 614 ms | 709 ms | 600 ms | 1119 ms |
| csv_to_parquet | 1174 ms | 1119 ms | 1036 ms | 967 ms | 1198 ms |
| csvgz_to_parquet | 1781 ms | 2217 ms | 1271 ms | 1431 ms | 3239 ms |
| ndjson_to_parquet | 998 ms | 1344 ms | 1818 ms | 1506 ms | 1685 ms |
| orders_transform | 57 ms | 38 ms | 66 ms | 36 ms | 74 ms |
| parquet_to_iceberg | 781 ms | n/a | n/a | 1797 ms | n/a |
| parquet_to_delta | 762 ms | n/a | n/a | 778 ms | n/a |

## Movement: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 758 / 452 | 1780 / 1609 | 1311 / 1025 | 1190 / 844 | 1125 / 770 |
| parquet_to_parquet | 17 / 16 | 1698 / 1407 | 2057 / 1594 | 1052 / 771 | 788 / 611 |
| csv_to_parquet | 1444 / 1012 | 1918 / 1402 | 2263 / 1405 | 1272 / 1037 | 548 / 449 |
| csvgz_to_parquet | 251 / 212 | 1603 / 985 | 1305 / 932 | 1908 / 1277 | 426 / 351 |
| ndjson_to_parquet | 825 / 558 | 1867 / 1223 | 3153 / 1751 | 2403 / 1178 | 584 / 478 |
| orders_transform | 211 / 120 | 231 / 123 | 368 / 242 | 275 / 102 | 311 / 161 |
| parquet_to_iceberg | 1187 / 842 | n/a | n/a | 2333 / 1468 | n/a |
| parquet_to_delta | 1175 / 848 | n/a | n/a | 3052 / 2207 | n/a |

## Database: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 473 ms | 402 ms | 975 ms | 1324 ms | n/a |
| parquet_to_pg | 927 ms | 1588 ms | 3431 ms | 2386 ms | n/a |
| mysql_to_parquet | 818 ms | 3862 ms | 881 ms | 1001 ms | n/a |
| parquet_to_mysql | 8472 ms | 17.3 s | 10.5 s | n/a | n/a |
| mssql_to_parquet | 1302 ms | n/a | n/a | 6471 ms | n/a |
| parquet_to_mssql | 1173 ms | n/a | n/a | n/a | n/a |
| pg_to_mysql | 8150 ms | 17.5 s | 10.7 s | n/a | n/a |

## Database: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 479 / 179 | 653 / 315 | 762 / 460 | 825 / 256 | n/a |
| parquet_to_pg | 475 / 351 | 333 / 255 | 726 / 670 | 869 / 706 | n/a |
| mysql_to_parquet | 151 / 115 | 192 / 168 | 687 / 406 | 810 / 264 | n/a |
| parquet_to_mysql | 473 / 377 | 334 / 264 | 900 / 836 | n/a | n/a |
| mssql_to_parquet | 141 / 113 | n/a | n/a | 822 / 202 | n/a |
| parquet_to_mssql | 430 / 353 | n/a | n/a | n/a | n/a |
| pg_to_mysql | 76 / 75 | 120 / 119 | 690 / 649 | n/a | n/a |
