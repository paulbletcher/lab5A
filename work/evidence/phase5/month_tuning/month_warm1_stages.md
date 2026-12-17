# Stage analysis: month_warm1_stages

Read from the Spark event logs `corrections=eventlog_v2_local-1797464902081`, `promo=eventlog_v2_local-1797464935804`.
Durations are stage wall time; task times are launch to finish; skew = max / median.
Record skew compares records read per task (input + shuffle). Stages that Spark
skipped (reused shuffle output) are not listed.

| app | job | stage | tasks | duration_s | input_mb | shuffle_read_mb | shuffle_write_mb | spill_memory_mb | spill_disk_mb | gc_s | task_s_median | task_s_p95 | task_s_max | time_skew | record_skew | operators |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| corrections | 0 | 0 | 4 | 2.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 1.73 | 2.12 | 2.12 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| corrections | 1 | 1 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.14 | 0.14 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| corrections | 2 | 2 | 1 | 0.2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.17 | 0.17 | 0.17 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| corrections | 3 | 4 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| corrections | 4 | 5 | 8 | 4.7 | 0.2 | 0.0 | 72.6 | 0.0 | 0.0 | 1.4 | 2.28 | 3.58 | 3.58 | 1.6 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (2) > Exchange |
| corrections | 5 | 6 | 1 | 4.6 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.38 | 0.38 | 0.38 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| corrections | 6 | 9 | 5 | 3.2 | 0.0 | 72.7 | 0.0 | 0.0 | 0.0 | 0.3 | 3.17 | 3.18 | 3.18 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > mapPartitionsInternal |
| corrections | 7 | 10 | 4 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.3 | 0.3 | 0.3 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) > Exchange |
| corrections | 8 | 12 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| corrections | 9 | 13 | 8 | 3.6 | 0.2 | 0.0 | 47.4 | 0.0 | 0.0 | 0.8 | 1.7 | 2.04 | 2.04 | 1.2 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| corrections | 10 | 14 | 4 | 3.3 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.25 | 0.31 | 0.31 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| corrections | 11 | 16 | 1 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| corrections | 12 | 18 | 4 | 1.0 | 0.0 | 47.4 | 0.0 | 0.0 | 0.0 | 0.1 | 0.84 | 0.96 | 0.96 | 1.1 | 1.1 | AQEShuffleRead > WholeStageCodegen (3) > Exchange |
| corrections | 13 | 21 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (4) > mapPartitionsInternal |
| corrections | 14 | 22 | 4 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.27 | 0.27 | 0.27 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| corrections | 15 | 23 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.12 | 0.12 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| promo | 0 | 0 | 4 | 2.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 2.08 | 2.31 | 2.31 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| promo | 1 | 1 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| promo | 2 | 2 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| promo | 3 | 3 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| promo | 4 | 5 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| promo | 5 | 6 | 1 | 0.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.7 | 0.7 | 0.7 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| promo | 6 | 8 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.13 | 0.13 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > BroadcastExchange |
| promo | 7 | 9 | 1 | 0.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.43 | 0.43 | 0.43 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (5) > WindowGroupLimit > Exchange |
| promo | 8 | 10 | 1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.39 | 0.39 | 0.39 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (6) > WindowGroupLimit > Exchange |
| promo | 9 | 12 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.2 | 0.2 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (7) > WindowGroupLimit > Window > WholeStageCodegen (8) > Exchange |
| promo | 10 | 15 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (9) > BroadcastExchange |
| promo | 11 | 17 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.14 | 0.14 | 1.1 | 1.8 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 12 | 19 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 13 | 22 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| promo | 14 | 24 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 15 | 27 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| promo | 16 | 28 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| promo | 17 | 29 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | BatchScan lake.kloudkart.products > WholeStageCodegen (2) > BroadcastExchange |
| promo | 19 | 31 | 2 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.19 | 0.21 | 0.21 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 18 | 32 | 2 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.19 | 0.22 | 0.22 | 1.2 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 20 | 33 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.15 | 0.15 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 21 | 34 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.12 | 0.12 | 1.5 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 22 | 36 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 23 | 37 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 24 | 38 | 187 | 21.2 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 4.1 | 0.38 | 0.87 | 2.63 | 6.9 | 1.4 | BatchScan lake.kloudkart.events > WholeStageCodegen (12) > Exchange |
| promo | 25 | 39 | 187 | 38.7 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 3.5 | 0.35 | 0.62 | 1.31 | 3.7 | 1.4 | BatchScan lake.kloudkart.events > WholeStageCodegen (14) > Exchange |
| promo | 26 | 40 | 8 | 41.6 | 1.2 | 0.0 | 5.1 | 0.0 | 0.0 | 0.6 | 1.5 | 2.4 | 2.4 | 1.6 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (13) > Exchange |
| promo | 27 | 41 | 8 | 45.0 | 1.2 | 0.0 | 2.4 | 0.0 | 0.0 | 0.5 | 1.53 | 2.1 | 2.1 | 1.4 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (15) > Exchange |
| promo | 28 | 43 | 1 | 23.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (16) > BroadcastExchange |
| promo | 29 | 45 | 1 | 6.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.19 | 0.19 | 0.19 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (17) > BroadcastExchange |
| promo | 30 | 47 | 4 | 4.0 | 0.0 | 5.1 | 0.0 | 0.0 | 0.0 | 0.2 | 0.86 | 0.95 | 0.95 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (18) > Exchange |
| promo | 31 | 49 | 2 | 0.9 | 0.0 | 2.4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.46 | 0.52 | 0.52 | 1.1 | 1.2 | AQEShuffleRead > WholeStageCodegen (19) > Exchange |
| promo | 32 | 52 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (20) > BroadcastExchange |
| promo | 33 | 55 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (21) > Exchange |
| promo | 34 | 59 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| promo | 35 | 62 | 1 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (22) > BroadcastExchange |
| promo | 36 | 65 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.18 | 0.18 | 0.18 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (23) > ObjectHashAggregate > Exchange |
| promo | 37 | 69 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > ObjectHashAggregate > BroadcastExchange |
| promo | 38 | 71 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.14 | 0.14 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal |
| promo | 39 | 73 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| promo | 40 | 76 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| promo | 41 | 78 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| promo | 42 | 80 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| promo | 43 | 82 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| promo | 44 | 85 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| promo | 45 | 87 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| promo | 46 | 89 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| promo | 47 | 92 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.14 | 0.14 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (1) |
| promo | 48 | 93 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.08 | 0.08 | 1.3 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |

## Settings recorded at application start

| setting | corrections | promo |
|---|---|---|
| spark.sql.shuffle.partitions | (default) | (default) |
| spark.sql.adaptive.enabled | (default) | (default) |
| spark.sql.adaptive.coalescePartitions.enabled | (default) | (default) |
| spark.sql.adaptive.coalescePartitions.minPartitionSize | (default) | (default) |
| spark.sql.adaptive.advisoryPartitionSizeInBytes | (default) | (default) |
| spark.sql.adaptive.skewJoin.enabled | (default) | (default) |
| spark.sql.files.maxPartitionBytes | (default) | (default) |
| spark.sql.files.openCostInBytes | (default) | (default) |
| spark.sql.sources.parallelPartitionDiscovery.threshold | 100000 | 100000 |
| spark.sql.autoBroadcastJoinThreshold | (default) | (default) |
| spark.driver.memory | 4g | 4g |
| spark.master | local[*] | local[*] |
| spark.default.parallelism | (default) | (default) |

(default) = not set anywhere, so Spark's built-in default applies.
