# 2026-12-22: SF1, 8 threads, best of 3

Machine: AMD Ryzen 7 PRO 8700GE w/ Radeon 780M Graphics, Linux 6.12.122+deb13-amd64. Data: TPC-H SF1 as Parquet (`bench.py gen`).

Versions: basalt 0.19.3, duckdb v2.0.0, clickhouse 26.11.1.2310, polars 2.1.0, datafusion 55.0.0.

Every engine runs as a process; a query's time is its wall time less the engine's
startup (a `SELECT 1`). Memory is the process's resident memory in MB, peak / average
(sampled every millisecond); Polars and DataFusion include Python and the library.

## Startup

| engine | wall | peak memory (MB) |
|---|---|---|
| basalt | 1 ms | 15 |
| duckdb | 27 ms | 50 |
| clickhouse | 46 ms | 219 |
| polars | 126 ms | 139 |
| datafusion | 89 ms | 118 |

## Analytics: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 18 ms | 67 ms | 59 ms | 64 ms | 67 ms |
| median | 101 ms | 57 ms | 81 ms | 157 ms | 99 ms |
| pivot | 20 ms | 13 ms | 20 ms | 16 ms | 15 ms |
| q01_agg | 57 ms | 39 ms | 73 ms | 58 ms | 74 ms |
| q03_join_topn | 48 ms | 42 ms | 73 ms | 26 ms | 49 ms |
| q05_join_chain | 56 ms | 43 ms | 68 ms | 26 ms | 68 ms |
| q06_filter | 23 ms | 23 ms | 21 ms | 17 ms | 31 ms |
| q12_join_case | 36 ms | 32 ms | 51 ms | 20 ms | 42 ms |
| q13_outer_like | 79 ms | 57 ms | 63 ms | 42 ms | 48 ms |
| q16_distinct_notin | 20 ms | 20 ms | 31 ms | 15 ms | 20 ms |
| q18_in_having | 95 ms | 56 ms | 83 ms | 61 ms | 148 ms |
| q21_exists | 111 ms | 81 ms | 121 ms | 111 ms | 138 ms |
| rollup | 34 ms | 29 ms | 47 ms | 87 ms | 58 ms |
| star_join | 43 ms | 47 ms | 48 ms | 27 ms | 73 ms |
| string_group | 25 ms | 21 ms | 52 ms | 40 ms | 30 ms |
| string_like | 51 ms | 79 ms | 61 ms | 62 ms | 76 ms |
| topn_sort | 18 ms | 23 ms | 11 ms | 25 ms | 20 ms |
| window_running | 66 ms | 64 ms | 59 ms | 77 ms | 127 ms |
| window_topk | 32 ms | 44 ms | 38 ms | 36 ms | 61 ms |

## Analytics: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 63 / 42 | 418 / 228 | 485 / 254 | 378 / 153 | 335 / 148 |
| median | 196 / 140 | 311 / 165 | 478 / 284 | 1098 / 522 | 732 / 299 |
| pivot | 145 / 81 | 137 / 57 | 299 / 155 | 287 / 86 | 215 / 68 |
| q01_agg | 246 / 181 | 231 / 116 | 461 / 254 | 516 / 188 | 307 / 146 |
| q03_join_topn | 146 / 98 | 309 / 125 | 532 / 275 | 232 / 85 | 397 / 141 |
| q05_join_chain | 218 / 134 | 324 / 134 | 437 / 238 | 248 / 89 | 470 / 184 |
| q06_filter | 126 / 84 | 210 / 84 | 321 / 149 | 240 / 81 | 270 / 93 |
| q12_join_case | 109 / 69 | 240 / 101 | 346 / 196 | 226 / 79 | 319 / 114 |
| q13_outer_like | 298 / 181 | 371 / 193 | 458 / 270 | 380 / 130 | 385 / 139 |
| q16_distinct_notin | 98 / 49 | 166 / 65 | 286 / 157 | 214 / 73 | 291 / 83 |
| q18_in_having | 286 / 126 | 289 / 159 | 463 / 283 | 448 / 174 | 774 / 369 |
| q21_exists | 246 / 160 | 348 / 187 | 635 / 378 | 687 / 289 | 857 / 378 |
| rollup | 150 / 111 | 208 / 91 | 401 / 213 | 579 / 219 | 270 / 118 |
| star_join | 180 / 115 | 369 / 155 | 428 / 209 | 233 / 90 | 506 / 198 |
| string_group | 175 / 114 | 143 / 67 | 431 / 228 | 526 / 164 | 204 / 80 |
| string_like | 139 / 113 | 368 / 209 | 494 / 261 | 281 / 132 | 280 / 136 |
| topn_sort | 73 / 55 | 229 / 90 | 285 / 123 | 306 / 93 | 242 / 81 |
| window_running | 321 / 172 | 278 / 177 | 390 / 221 | 403 / 171 | 383 / 230 |
| window_topk | 142 / 84 | 310 / 153 | 306 / 180 | 319 / 115 | 362 / 160 |

## Lake: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 64 ms | 96 ms | 87 ms | 338 ms | n/a |
| iceberg_q03_join_topn | 52 ms | 103 ms | 85 ms | 316 ms | n/a |
| iceberg_q05_join_chain | 62 ms | 101 ms | 185 ms | 328 ms | n/a |
| iceberg_q06_filter | 26 ms | 70 ms | 45 ms | 287 ms | n/a |
| iceberg_q18_in_having | 97 ms | 104 ms | 109 ms | 350 ms | n/a |
| delta_q01_agg | 61 ms | 99 ms | 153 ms | 117 ms | 236 ms |
| delta_q03_join_topn | 50 ms | 109 ms | 94 ms | 69 ms | 192 ms |
| delta_q05_join_chain | 54 ms | 114 ms | 157 ms | 76 ms | 217 ms |
| delta_q06_filter | 25 ms | 73 ms | 46 ms | 57 ms | 163 ms |
| delta_q18_in_having | 96 ms | 115 ms | 109 ms | 102 ms | 374 ms |

## Lake: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 235 / 180 | 278 / 115 | 453 / 275 | 836 / 246 | n/a |
| iceberg_q03_join_topn | 190 / 117 | 371 / 148 | 592 / 306 | 551 / 166 | n/a |
| iceberg_q05_join_chain | 200 / 136 | 350 / 146 | 668 / 445 | 535 / 172 | n/a |
| iceberg_q06_filter | 130 / 91 | 252 / 85 | 367 / 204 | 475 / 146 | n/a |
| iceberg_q18_in_having | 292 / 145 | 356 / 150 | 592 / 359 | 849 / 264 | n/a |
| delta_q01_agg | 234 / 181 | 269 / 109 | 579 / 413 | 1002 / 326 | 854 / 423 |
| delta_q03_join_topn | 189 / 118 | 353 / 143 | 586 / 326 | 442 / 153 | 797 / 369 |
| delta_q05_join_chain | 197 / 131 | 328 / 132 | 653 / 430 | 521 / 184 | 945 / 460 |
| delta_q06_filter | 119 / 86 | 256 / 84 | 384 / 212 | 383 / 119 | 529 / 244 |
| delta_q18_in_having | 287 / 144 | 326 / 140 | 518 / 332 | 712 / 246 | 2302 / 1010 |

## Movement: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 1274 ms | 1990 ms | 467 ms | 1280 ms | 738 ms |
| parquet_to_parquet | 316 ms | 629 ms | 713 ms | 625 ms | 1093 ms |
| csv_to_parquet | 1143 ms | 1110 ms | 1052 ms | 1012 ms | 1175 ms |
| csvgz_to_parquet | 1780 ms | 2188 ms | 1263 ms | 1407 ms | 3240 ms |
| ndjson_to_parquet | 1001 ms | 1306 ms | 1796 ms | 1532 ms | 1677 ms |
| orders_transform | 57 ms | 45 ms | 69 ms | 47 ms | 77 ms |
| parquet_to_iceberg | 791 ms | n/a | n/a | 1780 ms | n/a |
| parquet_to_delta | 774 ms | n/a | n/a | 775 ms | n/a |

## Movement: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 755 / 456 | 1966 / 1809 | 1298 / 1003 | 1043 / 731 | 1112 / 740 |
| parquet_to_parquet | 19 / 18 | 1404 / 1179 | 1923 / 1508 | 1084 / 791 | 791 / 610 |
| csv_to_parquet | 1439 / 1005 | 2202 / 1599 | 2149 / 1396 | 1316 / 1049 | 543 / 441 |
| csvgz_to_parquet | 249 / 210 | 1492 / 926 | 1367 / 962 | 1899 / 1285 | 409 / 347 |
| ndjson_to_parquet | 803 / 552 | 1764 / 1134 | 3089 / 1730 | 2392 / 1165 | 572 / 477 |
| orders_transform | 216 / 124 | 231 / 134 | 360 / 237 | 272 / 115 | 318 / 156 |
| parquet_to_iceberg | 1191 / 850 | n/a | n/a | 2322 / 1499 | n/a |
| parquet_to_delta | 1185 / 843 | n/a | n/a | 3075 / 2217 | n/a |

## Database: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 470 ms | 429 ms | 970 ms | 1351 ms | n/a |
| parquet_to_pg | 709 ms | 1489 ms | 3497 ms | 2393 ms | n/a |
| mysql_to_parquet | 834 ms | 3903 ms | 889 ms | 1083 ms | n/a |
| parquet_to_mysql | 8016 ms | 17.3 s | 10.2 s | n/a | n/a |
| mssql_to_parquet | 1336 ms | n/a | n/a | 6522 ms | n/a |
| parquet_to_mssql | 1214 ms | n/a | n/a | n/a | n/a |
| pg_to_mysql | 8390 ms | 17.2 s | 11.0 s | n/a | n/a |

## Database: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 493 / 174 | 734 / 373 | 764 / 458 | 822 / 264 | n/a |
| parquet_to_pg | 461 / 342 | 339 / 260 | 730 / 683 | 874 / 709 | n/a |
| mysql_to_parquet | 154 / 116 | 187 / 165 | 765 / 440 | 832 / 301 | n/a |
| parquet_to_mysql | 473 / 369 | 327 / 258 | 893 / 830 | n/a | n/a |
| mssql_to_parquet | 139 / 113 | n/a | n/a | 821 / 199 | n/a |
| parquet_to_mssql | 437 / 364 | n/a | n/a | n/a | n/a |
| pg_to_mysql | 74 / 73 | 126 / 125 | 689 / 655 | n/a | n/a |
