# 2026-12-14: SF1, 8 threads, best of 3

Machine: AMD Ryzen 7 PRO 8700GE w/ Radeon 780M Graphics, Linux 6.12.121+deb13-amd64. Data: TPC-H SF1 as Parquet (`bench.py gen`).

Versions: basalt 0.16.6, duckdb v2.0.0, clickhouse 26.11.1.2310, polars 2.1.0, datafusion 55.0.0.

Every engine runs as a process; a query's time is its wall time less the engine's
startup (a `SELECT 1`). Memory is the process's resident memory in MB, peak / average
(sampled every millisecond); Polars and DataFusion include Python and the library.

## Startup

| engine | wall | peak memory (MB) |
|---|---|---|
| basalt | 1 ms | 15 |
| duckdb | 26 ms | 50 |
| clickhouse | 42 ms | 216 |
| polars | 125 ms | 139 |
| datafusion | 89 ms | 118 |

## Analytics: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 19 ms | 68 ms | 73 ms | 63 ms | 66 ms |
| median | 99 ms | 59 ms | 79 ms | 155 ms | 94 ms |
| pivot | 19 ms | 14 ms | 19 ms | 18 ms | 13 ms |
| q01_agg | 59 ms | 42 ms | 74 ms | 57 ms | 73 ms |
| q03_join_topn | 48 ms | 42 ms | 72 ms | 26 ms | 49 ms |
| q05_join_chain | 54 ms | 45 ms | 76 ms | 26 ms | 69 ms |
| q06_filter | 22 ms | 25 ms | 22 ms | 19 ms | 28 ms |
| q12_join_case | 40 ms | 33 ms | 49 ms | 19 ms | 45 ms |
| q13_outer_like | 82 ms | 60 ms | 62 ms | 40 ms | 48 ms |
| q16_distinct_notin | 22 ms | 21 ms | 32 ms | 14 ms | 20 ms |
| q18_in_having | 95 ms | 60 ms | 72 ms | 64 ms | 153 ms |
| q21_exists | 111 ms | 84 ms | 117 ms | 118 ms | 133 ms |
| rollup | 34 ms | 27 ms | 47 ms | 87 ms | 58 ms |
| star_join | 43 ms | 47 ms | 48 ms | 29 ms | 73 ms |
| string_group | 26 ms | 22 ms | 63 ms | 40 ms | 28 ms |
| string_like | 53 ms | 80 ms | 56 ms | 67 ms | 72 ms |
| topn_sort | 18 ms | 24 ms | 14 ms | 23 ms | 22 ms |
| window_running | 66 ms | 64 ms | 58 ms | 77 ms | 115 ms |
| window_topk | 33 ms | 46 ms | 51 ms | 38 ms | 56 ms |

## Analytics: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 64 / 47 | 422 / 224 | 486 / 285 | 428 / 167 | 331 / 146 |
| median | 201 / 142 | 319 / 179 | 482 / 289 | 1094 / 535 | 780 / 295 |
| pivot | 139 / 87 | 140 / 59 | 298 / 151 | 282 / 87 | 217 / 68 |
| q01_agg | 245 / 182 | 236 / 119 | 461 / 255 | 530 / 185 | 313 / 143 |
| q03_join_topn | 141 / 90 | 312 / 131 | 542 / 285 | 241 / 87 | 407 / 146 |
| q05_join_chain | 220 / 136 | 309 / 130 | 444 / 258 | 234 / 86 | 468 / 184 |
| q06_filter | 126 / 85 | 221 / 88 | 321 / 154 | 234 / 77 | 280 / 95 |
| q12_join_case | 127 / 81 | 248 / 107 | 335 / 196 | 224 / 77 | 323 / 119 |
| q13_outer_like | 298 / 178 | 368 / 193 | 455 / 267 | 383 / 132 | 372 / 142 |
| q16_distinct_notin | 100 / 52 | 174 / 69 | 281 / 158 | 218 / 72 | 294 / 85 |
| q18_in_having | 285 / 127 | 284 / 160 | 459 / 276 | 463 / 174 | 770 / 376 |
| q21_exists | 246 / 160 | 326 / 182 | 636 / 387 | 656 / 289 | 878 / 384 |
| rollup | 164 / 118 | 208 / 89 | 395 / 209 | 550 / 215 | 280 / 127 |
| star_join | 182 / 116 | 389 / 160 | 423 / 212 | 237 / 85 | 502 / 201 |
| string_group | 176 / 112 | 141 / 68 | 411 / 244 | 505 / 157 | 202 / 84 |
| string_like | 143 / 117 | 367 / 209 | 494 / 246 | 279 / 132 | 291 / 141 |
| topn_sort | 74 / 55 | 213 / 86 | 282 / 126 | 301 / 90 | 241 / 77 |
| window_running | 322 / 172 | 274 / 173 | 394 / 228 | 399 / 169 | 385 / 225 |
| window_topk | 140 / 84 | 311 / 160 | 307 / 197 | 316 / 114 | 352 / 155 |

## Lake: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 64 ms | 93 ms | 81 ms | 341 ms | n/a |
| iceberg_q03_join_topn | 53 ms | 95 ms | 104 ms | 312 ms | n/a |
| iceberg_q05_join_chain | 56 ms | 97 ms | 165 ms | 324 ms | n/a |
| iceberg_q06_filter | 25 ms | 69 ms | 44 ms | 287 ms | n/a |
| iceberg_q18_in_having | 98 ms | 109 ms | 102 ms | 350 ms | n/a |
| delta_q01_agg | 62 ms | 99 ms | 154 ms | 115 ms | 237 ms |
| delta_q03_join_topn | 51 ms | 113 ms | 94 ms | 73 ms | 195 ms |
| delta_q05_join_chain | 56 ms | 117 ms | 162 ms | 74 ms | 219 ms |
| delta_q06_filter | 26 ms | 73 ms | 53 ms | 56 ms | 160 ms |
| delta_q18_in_having | 96 ms | 116 ms | 126 ms | 106 ms | 373 ms |

## Lake: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 234 / 178 | 263 / 118 | 445 / 264 | 864 / 249 | n/a |
| iceberg_q03_join_topn | 189 / 117 | 372 / 148 | 597 / 349 | 563 / 168 | n/a |
| iceberg_q05_join_chain | 195 / 132 | 357 / 150 | 678 / 453 | 527 / 168 | n/a |
| iceberg_q06_filter | 127 / 90 | 265 / 91 | 356 / 214 | 474 / 145 | n/a |
| iceberg_q18_in_having | 290 / 146 | 374 / 158 | 557 / 345 | 799 / 243 | n/a |
| delta_q01_agg | 232 / 178 | 267 / 123 | 560 / 413 | 999 / 316 | 906 / 448 |
| delta_q03_join_topn | 188 / 116 | 354 / 151 | 609 / 339 | 449 / 158 | 810 / 380 |
| delta_q05_join_chain | 193 / 135 | 330 / 126 | 657 / 432 | 516 / 182 | 937 / 460 |
| delta_q06_filter | 125 / 85 | 250 / 86 | 382 / 223 | 385 / 124 | 549 / 254 |
| delta_q18_in_having | 295 / 150 | 321 / 139 | 524 / 373 | 718 / 259 | 2336 / 1017 |

## Movement: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 1297 ms | 1466 ms | 474 ms | 1275 ms | 734 ms |
| parquet_to_parquet | 341 ms | 658 ms | 701 ms | 631 ms | 1110 ms |
| csv_to_parquet | 1257 ms | 1087 ms | 1032 ms | 951 ms | 1157 ms |
| csvgz_to_parquet | 1881 ms | 2231 ms | 1270 ms | 1402 ms | 3248 ms |
| ndjson_to_parquet | 1133 ms | 1335 ms | 1807 ms | 1502 ms | 1662 ms |
| orders_transform | 72 ms | 47 ms | 69 ms | 50 ms | 77 ms |
| parquet_to_iceberg | 870 ms | n/a | n/a | 1791 ms | n/a |
| parquet_to_delta | 827 ms | n/a | n/a | 766 ms | n/a |

## Movement: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 746 / 450 | 1671 / 1515 | 1287 / 1006 | 1076 / 733 | 1087 / 758 |
| parquet_to_parquet | 19 / 18 | 1493 / 1264 | 1980 / 1583 | 972 / 748 | 799 / 614 |
| csv_to_parquet | 1428 / 1026 | 1719 / 1333 | 2033 / 1320 | 1277 / 1034 | 548 / 461 |
| csvgz_to_parquet | 351 / 286 | 1571 / 965 | 1229 / 915 | 1926 / 1283 | 419 / 351 |
| ndjson_to_parquet | 792 / 558 | 1678 / 1161 | 3111 / 1754 | 2394 / 1160 | 560 / 467 |
| orders_transform | 229 / 134 | 220 / 128 | 365 / 242 | 284 / 115 | 314 / 159 |
| parquet_to_iceberg | 1260 / 910 | n/a | n/a | 2345 / 1491 | n/a |
| parquet_to_delta | 1279 / 899 | n/a | n/a | 3062 / 2197 | n/a |

## Database: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 525 ms | 430 ms | 970 ms | 1329 ms | n/a |
| parquet_to_pg | 793 ms | 1534 ms | 3401 ms | 2332 ms | n/a |
| mysql_to_parquet | 846 ms | 3810 ms | 903 ms | 1039 ms | n/a |
| parquet_to_mysql | 7437 ms | 17.1 s | 10.6 s | n/a | n/a |
| mssql_to_parquet | 1377 ms | n/a | n/a | 6574 ms | n/a |
| parquet_to_mssql | 1178 ms | n/a | n/a | n/a | n/a |
| pg_to_mysql | 8218 ms | 17.6 s | 10.8 s | n/a | n/a |

## Database: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 523 / 171 | 714 / 366 | 783 / 463 | 824 / 253 | n/a |
| parquet_to_pg | 475 / 346 | 335 / 256 | 741 / 676 | 873 / 709 | n/a |
| mysql_to_parquet | 189 / 110 | 190 / 172 | 750 / 455 | 821 / 279 | n/a |
| parquet_to_mysql | 476 / 392 | 329 / 259 | 913 / 847 | n/a | n/a |
| mssql_to_parquet | 133 / 110 | n/a | n/a | 833 / 200 | n/a |
| parquet_to_mssql | 461 / 358 | n/a | n/a | n/a | n/a |
| pg_to_mysql | 79 / 78 | 118 / 117 | 692 / 661 | n/a | n/a |
