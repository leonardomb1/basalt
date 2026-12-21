# 2026-12-21: SF1, 8 threads, best of 3

Machine: AMD Ryzen 7 PRO 8700GE w/ Radeon 780M Graphics, Linux 6.12.122+deb13-amd64. Data: TPC-H SF1 as Parquet (`bench.py gen`).

Versions: basalt 0.18.0, duckdb v2.0.0, clickhouse 26.11.1.2310, polars 2.1.0, datafusion 55.0.0.

Every engine runs as a process; a query's time is its wall time less the engine's
startup (a `SELECT 1`). Memory is the process's resident memory in MB, peak / average
(sampled every millisecond); Polars and DataFusion include Python and the library.

## Startup

| engine | wall | peak memory (MB) |
|---|---|---|
| basalt | 1 ms | 15 |
| duckdb | 28 ms | 52 |
| clickhouse | 45 ms | 218 |
| polars | 128 ms | 137 |
| datafusion | 89 ms | 118 |

## Analytics: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 18 ms | 67 ms | 61 ms | 61 ms | 68 ms |
| median | 100 ms | 59 ms | 70 ms | 158 ms | 96 ms |
| pivot | 19 ms | 13 ms | 18 ms | 16 ms | 15 ms |
| q01_agg | 57 ms | 40 ms | 70 ms | 58 ms | 73 ms |
| q03_join_topn | 47 ms | 43 ms | 77 ms | 28 ms | 49 ms |
| q05_join_chain | 54 ms | 44 ms | 69 ms | 28 ms | 68 ms |
| q06_filter | 24 ms | 26 ms | 23 ms | 14 ms | 28 ms |
| q12_join_case | 37 ms | 34 ms | 48 ms | 18 ms | 42 ms |
| q13_outer_like | 81 ms | 58 ms | 60 ms | 41 ms | 47 ms |
| q16_distinct_notin | 20 ms | 21 ms | 23 ms | 14 ms | 19 ms |
| q18_in_having | 96 ms | 58 ms | 70 ms | 59 ms | 149 ms |
| q21_exists | 114 ms | 83 ms | 116 ms | 109 ms | 131 ms |
| rollup | 35 ms | 28 ms | 46 ms | 86 ms | 58 ms |
| star_join | 43 ms | 45 ms | 47 ms | 27 ms | 73 ms |
| string_group | 25 ms | 21 ms | 60 ms | 37 ms | 30 ms |
| string_like | 53 ms | 79 ms | 53 ms | 62 ms | 73 ms |
| topn_sort | 19 ms | 24 ms | 12 ms | 27 ms | 21 ms |
| window_running | 67 ms | 67 ms | 60 ms | 77 ms | 122 ms |
| window_topk | 35 ms | 44 ms | 41 ms | 37 ms | 56 ms |

## Analytics: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 64 / 43 | 408 / 219 | 493 / 261 | 394 / 161 | 331 / 144 |
| median | 197 / 136 | 321 / 174 | 474 / 268 | 1088 / 512 | 846 / 328 |
| pivot | 145 / 82 | 138 / 58 | 301 / 144 | 286 / 88 | 218 / 68 |
| q01_agg | 240 / 176 | 239 / 114 | 466 / 251 | 513 / 187 | 314 / 145 |
| q03_join_topn | 144 / 98 | 310 / 128 | 541 / 275 | 236 / 86 | 407 / 142 |
| q05_join_chain | 219 / 139 | 313 / 130 | 442 / 239 | 237 / 85 | 460 / 179 |
| q06_filter | 124 / 82 | 217 / 87 | 317 / 152 | 242 / 79 | 281 / 96 |
| q12_join_case | 113 / 69 | 250 / 106 | 337 / 198 | 223 / 78 | 326 / 116 |
| q13_outer_like | 302 / 180 | 369 / 195 | 458 / 269 | 385 / 132 | 377 / 139 |
| q16_distinct_notin | 100 / 51 | 178 / 69 | 281 / 145 | 220 / 71 | 286 / 84 |
| q18_in_having | 289 / 128 | 285 / 150 | 465 / 272 | 432 / 157 | 775 / 364 |
| q21_exists | 247 / 162 | 330 / 186 | 644 / 386 | 650 / 268 | 839 / 369 |
| rollup | 175 / 119 | 202 / 91 | 390 / 198 | 559 / 225 | 272 / 126 |
| star_join | 182 / 119 | 382 / 164 | 426 / 208 | 239 / 91 | 503 / 207 |
| string_group | 178 / 120 | 142 / 69 | 414 / 254 | 504 / 154 | 208 / 83 |
| string_like | 139 / 113 | 351 / 202 | 507 / 243 | 277 / 129 | 282 / 138 |
| topn_sort | 74 / 53 | 212 / 81 | 285 / 131 | 340 / 101 | 244 / 78 |
| window_running | 325 / 171 | 280 / 175 | 389 / 228 | 396 / 165 | 393 / 230 |
| window_topk | 139 / 84 | 312 / 159 | 301 / 184 | 317 / 115 | 360 / 154 |

## Lake: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 62 ms | 94 ms | 82 ms | 347 ms | n/a |
| iceberg_q03_join_topn | 51 ms | 104 ms | 91 ms | 314 ms | n/a |
| iceberg_q05_join_chain | 56 ms | 100 ms | 163 ms | 326 ms | n/a |
| iceberg_q06_filter | 26 ms | 70 ms | 37 ms | 295 ms | n/a |
| iceberg_q18_in_having | 97 ms | 104 ms | 101 ms | 347 ms | n/a |
| delta_q01_agg | 62 ms | 95 ms | 157 ms | 113 ms | 239 ms |
| delta_q03_join_topn | 51 ms | 110 ms | 90 ms | 67 ms | 193 ms |
| delta_q05_join_chain | 55 ms | 112 ms | 160 ms | 71 ms | 220 ms |
| delta_q06_filter | 25 ms | 74 ms | 52 ms | 53 ms | 164 ms |
| delta_q18_in_having | 99 ms | 113 ms | 105 ms | 101 ms | 375 ms |

## Lake: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_q01_agg | 234 / 179 | 279 / 114 | 439 / 275 | 1016 / 287 | n/a |
| iceberg_q03_join_topn | 189 / 116 | 393 / 158 | 599 / 326 | 556 / 167 | n/a |
| iceberg_q05_join_chain | 200 / 132 | 359 / 146 | 683 / 450 | 526 / 162 | n/a |
| iceberg_q06_filter | 126 / 86 | 250 / 83 | 373 / 198 | 488 / 151 | n/a |
| iceberg_q18_in_having | 288 / 147 | 365 / 163 | 577 / 360 | 802 / 240 | n/a |
| delta_q01_agg | 232 / 180 | 269 / 111 | 558 / 417 | 1002 / 336 | 844 / 427 |
| delta_q03_join_topn | 186 / 119 | 351 / 137 | 577 / 331 | 446 / 153 | 794 / 379 |
| delta_q05_join_chain | 195 / 129 | 320 / 129 | 652 / 433 | 486 / 171 | 922 / 448 |
| delta_q06_filter | 122 / 89 | 248 / 82 | 388 / 233 | 384 / 121 | 543 / 245 |
| delta_q18_in_having | 288 / 145 | 326 / 144 | 497 / 323 | 715 / 248 | 2292 / 1011 |

## Movement: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 1239 ms | 1450 ms | 477 ms | 1271 ms | 736 ms |
| parquet_to_parquet | 313 ms | 657 ms | 695 ms | 609 ms | 1091 ms |
| csv_to_parquet | 1174 ms | 1162 ms | 1025 ms | 962 ms | 1168 ms |
| csvgz_to_parquet | 1777 ms | 2204 ms | 1259 ms | 1445 ms | 3247 ms |
| ndjson_to_parquet | 988 ms | 1343 ms | 1784 ms | 1499 ms | 1660 ms |
| orders_transform | 66 ms | 46 ms | 67 ms | 39 ms | 79 ms |
| parquet_to_iceberg | 821 ms | n/a | n/a | 1831 ms | n/a |
| parquet_to_delta | 759 ms | n/a | n/a | 861 ms | n/a |

## Movement: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 760 / 466 | 1706 / 1532 | 1315 / 1018 | 1280 / 864 | 1073 / 762 |
| parquet_to_parquet | 17 / 16 | 1479 / 1244 | 1872 / 1509 | 1032 / 773 | 824 / 611 |
| csv_to_parquet | 1439 / 994 | 2150 / 1590 | 2037 / 1339 | 1342 / 1053 | 555 / 451 |
| csvgz_to_parquet | 313 / 219 | 1339 / 892 | 1245 / 915 | 1931 / 1301 | 419 / 347 |
| ndjson_to_parquet | 786 / 548 | 1816 / 1195 | 3101 / 1745 | 2400 / 1153 | 573 / 480 |
| orders_transform | 221 / 115 | 230 / 133 | 358 / 240 | 277 / 110 | 332 / 164 |
| parquet_to_iceberg | 1145 / 815 | n/a | n/a | 2289 / 1463 | n/a |
| parquet_to_delta | 1179 / 852 | n/a | n/a | 2982 / 2105 | n/a |

## Database: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 460 ms | 420 ms | 980 ms | 1318 ms | n/a |
| parquet_to_pg | 747 ms | 1425 ms | 3385 ms | 2299 ms | n/a |
| mysql_to_parquet | 823 ms | 3787 ms | 869 ms | 985 ms | n/a |
| parquet_to_mysql | 7544 ms | 16.9 s | 11.0 s | n/a | n/a |
| mssql_to_parquet | 1326 ms | n/a | n/a | 6560 ms | n/a |
| parquet_to_mssql | 1160 ms | n/a | n/a | n/a | n/a |
| pg_to_mysql | 8204 ms | 17.5 s | 11.5 s | n/a | n/a |

## Database: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 485 / 188 | 646 / 342 | 746 / 457 | 828 / 259 | n/a |
| parquet_to_pg | 473 / 351 | 335 / 261 | 711 / 635 | 874 / 710 | n/a |
| mysql_to_parquet | 149 / 111 | 195 / 174 | 776 / 449 | 821 / 266 | n/a |
| parquet_to_mysql | 475 / 395 | 331 / 257 | 939 / 856 | n/a | n/a |
| mssql_to_parquet | 139 / 113 | n/a | n/a | 790 / 204 | n/a |
| parquet_to_mssql | 480 / 363 | n/a | n/a | n/a | n/a |
| pg_to_mysql | 74 / 73 | 124 / 123 | 624 / 592 | n/a | n/a |
