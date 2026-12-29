# 2026-12-29: SF10, 8 threads, best of 5

Machine: AMD Ryzen 7 PRO 8700GE w/ Radeon 780M Graphics, Linux 6.12.122+deb13-amd64. Data: TPC-H SF10 as Parquet (`bench.py gen`), the database suite's from tpch-sf1.

Versions: basalt 0.20.2, duckdb v2.0.1, clickhouse 26.12.11.7, polars 2.2.0, datafusion 56.0.0.

Every engine runs as a process; a query's time is its wall time less the engine's
startup (a `SELECT 1`). Memory is the process's resident memory in MB, peak / average
(sampled every millisecond); Polars and DataFusion include Python and the library.

## Startup

| engine | wall | peak memory (MB) |
|---|---|---|
| basalt | 1 ms | 15 |
| duckdb | 27 ms | 54 |
| clickhouse | 37 ms | 190 |
| polars | 135 ms | 143 |
| datafusion | 92 ms | 123 |

## Overall

Over the queries every engine finished: the geometric mean of an engine's time over the
fastest engine's on each, how many it was the fastest at, and its times added up.

The 22 TPC-H queries (22 of 22 finished by all):

| | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| times the fastest | 1.35 | 1.36 | 2.08 | 1.06 | 2.27 |
| fastest at | 3 | 1 | 0 | 18 | 0 |
| in all | 5.84 s | 5.64 s | 9.42 s | 4.76 s | 11.16 s |

The other analytical queries (10 of 10 finished by all):

| | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| times the fastest | 1.20 | 1.45 | 1.67 | 1.88 | 2.41 |
| fastest at | 4 | 3 | 2 | 1 | 0 |
| in all | 2.76 s | 3.16 s | 3.58 s | 4.79 s | 5.52 s |


## Analytics: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 452 ms | 511 ms | 390 ms | 658 ms | 985 ms |
| median | 204 ms | 414 ms | 579 ms | 1606 ms | 802 ms |
| pivot | 44 ms | 51 ms | 93 ms | 91 ms | 60 ms |
| rollup | 182 ms | 152 ms | 321 ms | 464 ms | 448 ms |
| star_join | 281 ms | 305 ms | 338 ms | 225 ms | 639 ms |
| string_group | 64 ms | 126 ms | 369 ms | 146 ms | 203 ms |
| string_like | 376 ms | 633 ms | 445 ms | 526 ms | 634 ms |
| topn_sort | 46 ms | 54 ms | 18 ms | 29 ms | 63 ms |
| tpch_q01 | 285 ms | 239 ms | 545 ms | 420 ms | 607 ms |
| tpch_q02 | 104 ms | 87 ms | 225 ms | 39 ms | 137 ms |
| tpch_q03 | 208 ms | 292 ms | 424 ms | 198 ms | 357 ms |
| tpch_q04 | 111 ms | 166 ms | 158 ms | 134 ms | 177 ms |
| tpch_q05 | 372 ms | 277 ms | 1446 ms | 219 ms | 566 ms |
| tpch_q06 | 97 ms | 118 ms | 140 ms | 99 ms | 162 ms |
| tpch_q07 | 296 ms | 285 ms | 509 ms | 284 ms | 854 ms |
| tpch_q08 | 393 ms | 333 ms | 325 ms | 236 ms | 422 ms |
| tpch_q09 | 692 ms | 593 ms | 719 ms | 379 ms | 873 ms |
| tpch_q10 | 388 ms | 315 ms | 421 ms | 301 ms | 542 ms |
| tpch_q11 | 56 ms | 74 ms | 194 ms | 39 ms | 89 ms |
| tpch_q12 | 183 ms | 171 ms | 310 ms | 112 ms | 208 ms |
| tpch_q13 | 386 ms | 405 ms | 490 ms | 350 ms | 467 ms |
| tpch_q14 | 190 ms | 210 ms | 177 ms | 142 ms | 227 ms |
| tpch_q15 | 177 ms | 195 ms | 333 ms | 141 ms | 437 ms |
| tpch_q16 | 76 ms | 98 ms | 98 ms | 70 ms | 125 ms |
| tpch_q17 | 228 ms | 254 ms | 543 ms | 180 ms | 1031 ms |
| tpch_q18 | 320 ms | 455 ms | 532 ms | 539 ms | 1629 ms |
| tpch_q19 | 245 ms | 196 ms | 325 ms | 138 ms | 333 ms |
| tpch_q20 | 317 ms | 225 ms | 243 ms | 179 ms | 410 ms |
| tpch_q21 | 615 ms | 564 ms | 1172 ms | 484 ms | 1417 ms |
| tpch_q22 | 98 ms | 91 ms | 93 ms | 74 ms | 85 ms |
| window_running | 721 ms | 552 ms | 560 ms | 652 ms | 1144 ms |
| window_topk | 389 ms | 365 ms | 466 ms | 398 ms | 541 ms |

## Analytics: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| distinct_count | 1556 / 897 | 1352 / 881 | 1730 / 1076 | 2081 / 1378 | 1764 / 986 |
| median | 568 / 326 | 1241 / 799 | 2354 / 1482 | 8388 / 5423 | 4376 / 2441 |
| pivot | 53 / 47 | 217 / 125 | 591 / 328 | 589 / 240 | 338 / 141 |
| rollup | 75 / 72 | 234 / 171 | 1058 / 644 | 2664 / 1473 | 601 / 390 |
| star_join | 203 / 182 | 663 / 459 | 1839 / 973 | 385 / 242 | 1647 / 992 |
| string_group | 63 / 56 | 154 / 109 | 1204 / 776 | 679 / 341 | 258 / 179 |
| string_like | 84 / 75 | 392 / 276 | 1739 / 1003 | 306 / 243 | 988 / 544 |
| topn_sort | 62 / 50 | 193 / 109 | 300 / 118 | 304 / 96 | 403 / 158 |
| tpch_q01 | 94 / 90 | 253 / 199 | 1236 / 753 | 574 / 399 | 993 / 546 |
| tpch_q02 | 183 / 104 | 417 / 247 | 945 / 541 | 268 / 99 | 790 / 327 |
| tpch_q03 | 275 / 218 | 726 / 526 | 2535 / 1352 | 379 / 212 | 906 / 570 |
| tpch_q04 | 185 / 116 | 332 / 238 | 846 / 424 | 399 / 202 | 564 / 324 |
| tpch_q05 | 507 / 391 | 437 / 322 | 4326 / 2881 | 461 / 255 | 1154 / 792 |
| tpch_q06 | 51 / 47 | 254 / 167 | 842 / 429 | 250 / 134 | 720 / 340 |
| tpch_q07 | 323 / 267 | 562 / 374 | 1409 / 825 | 1000 / 522 | 2026 / 1432 |
| tpch_q08 | 461 / 367 | 575 / 420 | 1457 / 696 | 319 / 210 | 1321 / 750 |
| tpch_q09 | 1110 / 750 | 1100 / 853 | 2519 / 1403 | 810 / 385 | 2655 / 1788 |
| tpch_q10 | 639 / 431 | 813 / 397 | 1824 / 1156 | 922 / 511 | 1858 / 1168 |
| tpch_q11 | 112 / 74 | 362 / 186 | 823 / 506 | 319 / 106 | 514 / 206 |
| tpch_q12 | 182 / 139 | 308 / 205 | 869 / 506 | 255 / 135 | 890 / 435 |
| tpch_q13 | 617 / 408 | 1184 / 734 | 1729 / 1182 | 907 / 536 | 1006 / 642 |
| tpch_q14 | 229 / 177 | 512 / 363 | 1334 / 644 | 391 / 174 | 1046 / 542 |
| tpch_q15 | 130 / 96 | 457 / 275 | 1267 / 698 | 320 / 170 | 1073 / 733 |
| tpch_q16 | 174 / 114 | 585 / 319 | 536 / 301 | 345 / 139 | 797 / 312 |
| tpch_q17 | 147 / 118 | 374 / 274 | 2223 / 1410 | 245 / 160 | 1380 / 1070 |
| tpch_q18 | 385 / 191 | 1215 / 792 | 1915 / 1332 | 1747 / 944 | 4791 / 2481 |
| tpch_q19 | 289 / 213 | 347 / 239 | 1190 / 645 | 241 / 145 | 1268 / 643 |
| tpch_q20 | 182 / 112 | 402 / 309 | 1254 / 637 | 572 / 276 | 1350 / 757 |
| tpch_q21 | 725 / 450 | 630 / 503 | 3403 / 2111 | 533 / 369 | 3426 / 2527 |
| tpch_q22 | 132 / 92 | 315 / 176 | 604 / 324 | 339 / 149 | 489 / 198 |
| window_running | 2285 / 1161 | 1297 / 1037 | 1106 / 859 | 2008 / 1174 | 1730 / 1476 |
| window_topk | 944 / 571 | 1954 / 1241 | 757 / 557 | 1173 / 729 | 1586 / 1149 |

## Lake: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_tpch_q01 | 262 ms | 270 ms | 594 ms | 856 ms | n/a |
| iceberg_tpch_q03 | 112 ms | 172 ms | 315 ms | 622 ms | n/a |
| iceberg_tpch_q05 | 177 ms | 178 ms | 306 ms | 615 ms | n/a |
| iceberg_tpch_q06 | 60 ms | 107 ms | 164 ms | 458 ms | n/a |
| iceberg_tpch_q18 | 450 ms | 388 ms | 544 ms | 996 ms | n/a |
| delta_tpch_q01 | 259 ms | 300 ms | 781 ms | 575 ms | 1556 ms |
| delta_tpch_q03 | 113 ms | 198 ms | 487 ms | 275 ms | 958 ms |
| delta_tpch_q05 | 176 ms | 219 ms | 1624 ms | 261 ms | 1107 ms |
| delta_tpch_q06 | 60 ms | 127 ms | 260 ms | 167 ms | 803 ms |
| delta_tpch_q18 | 451 ms | 416 ms | 544 ms | 676 ms | 3141 ms |

## Lake: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| iceberg_tpch_q01 | 100 / 82 | 251 / 191 | 824 / 614 | 2575 / 1222 | n/a |
| iceberg_tpch_q03 | 231 / 160 | 414 / 248 | 555 / 429 | 1090 / 435 | n/a |
| iceberg_tpch_q05 | 270 / 179 | 348 / 226 | 1345 / 694 | 1054 / 399 | n/a |
| iceberg_tpch_q06 | 65 / 43 | 222 / 126 | 311 / 253 | 770 / 275 | n/a |
| iceberg_tpch_q18 | 1458 / 685 | 1206 / 751 | 1802 / 1377 | 3567 / 1586 | n/a |
| delta_tpch_q01 | 101 / 83 | 266 / 192 | 1629 / 1152 | 2367 / 1420 | 4599 / 3280 |
| delta_tpch_q03 | 237 / 165 | 421 / 232 | 2766 / 1674 | 586 / 330 | 2394 / 1562 |
| delta_tpch_q05 | 267 / 177 | 347 / 212 | 3734 / 2966 | 727 / 387 | 3156 / 1810 |
| delta_tpch_q06 | 64 / 42 | 237 / 124 | 672 / 436 | 551 / 267 | 925 / 676 |
| delta_tpch_q18 | 1539 / 700 | 1132 / 682 | 2044 / 1508 | 3394 / 1785 | 14602 / 7691 |

## Movement: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 15.3 s | 17.3 s | 5515 ms | 13.6 s | 6220 ms |
| parquet_to_parquet | 3306 ms | 6938 ms | 5843 ms | 5506 ms | 11.0 s |
| csv_to_parquet | 11.1 s | 10.6 s | 8528 ms | 8481 ms | 11.7 s |
| csvgz_to_parquet | 18.0 s | 20.4 s | 9654 ms | 14.8 s | 33.3 s |
| ndjson_to_parquet | 9711 ms | 13.0 s | 16.1 s | 15.5 s | 16.9 s |
| orders_transform | 288 ms | 354 ms | 314 ms | 175 ms | 639 ms |
| parquet_to_iceberg | 6062 ms | n/a | n/a | 7584 ms | n/a |
| parquet_to_delta | 5974 ms | n/a | n/a | 6573 ms | n/a |

## Movement: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| parquet_to_csv | 588 / 451 | 5408 / 3960 | 5815 / 4571 | 990 / 415 | 3260 / 2054 |
| parquet_to_parquet | 42 / 38 | 5340 / 2974 | 7317 / 5854 | 766 / 563 | 2794 / 1669 |
| csv_to_parquet | 8249 / 6959 | 3093 / 2311 | 10396 / 6320 | 1338 / 1063 | 593 / 524 |
| csvgz_to_parquet | 326 / 250 | 1350 / 1012 | 3980 / 2743 | 13925 / 9848 | 453 / 379 |
| ndjson_to_parquet | 2265 / 1501 | 2126 / 1199 | 22456 / 11821 | 21412 / 9914 | 598 / 536 |
| orders_transform | 246 / 192 | 591 / 471 | 1082 / 783 | 360 / 220 | 646 / 439 |
| parquet_to_iceberg | 1143 / 972 | n/a | n/a | 17942 / 10861 | n/a |
| parquet_to_delta | 1144 / 975 | n/a | n/a | 13029 / 10345 | n/a |

## Database: time

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 467 ms | 397 ms | 1004 ms | 1048 ms | n/a |
| parquet_to_pg | 773 ms | 1437 ms | 2707 ms | 2361 ms | n/a |
| mysql_to_parquet | 770 ms | 3825 ms | 878 ms | 926 ms | n/a |
| parquet_to_mysql | 7704 ms | 16.9 s | 10.4 s | n/a | n/a |
| mssql_to_parquet | 1368 ms | n/a | n/a | 3099 ms | n/a |
| parquet_to_mssql | 1164 ms | n/a | n/a | n/a | n/a |
| pg_to_mysql | 8007 ms | 17.3 s | 11.1 s | n/a | n/a |

## Database: memory, peak / average MB

| task | basalt | duckdb | clickhouse | polars | datafusion |
|---|---|---|---|---|---|
| pg_to_parquet | 447 / 186 | 653 / 325 | 990 / 514 | 795 / 263 | n/a |
| parquet_to_pg | 271 / 225 | 337 / 259 | 846 / 790 | 880 / 717 | n/a |
| mysql_to_parquet | 149 / 116 | 193 / 172 | 993 / 496 | 791 / 272 | n/a |
| parquet_to_mysql | 272 / 248 | 333 / 257 | 1133 / 1000 | n/a | n/a |
| mssql_to_parquet | 140 / 115 | n/a | n/a | 784 / 192 | n/a |
| parquet_to_mssql | 274 / 233 | n/a | n/a | n/a | n/a |
| pg_to_mysql | 74 / 73 | 122 / 121 | 974 / 820 | n/a | n/a |
