# Stage analysis: promo_stages_history_before_after_b2

Read from the Spark event logs `before=eventlog_v2_local-1797496886509`, `after_b2=eventlog_v2_local-1797496967961`.
Durations are stage wall time; task times are launch to finish; skew = max / median.
Record skew compares records read per task (input + shuffle). Stages that Spark
skipped (reused shuffle output) are not listed.

| app | job | stage | tasks | duration_s | input_mb | shuffle_read_mb | shuffle_write_mb | spill_memory_mb | spill_disk_mb | gc_s | task_s_median | task_s_p95 | task_s_max | time_skew | record_skew | operators |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| before | 0 | 0 | 4 | 1.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 1.28 | 1.49 | 1.49 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| before | 1 | 1 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| before | 2 | 2 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| before | 3 | 3 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| before | 4 | 5 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| before | 5 | 6 | 1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.39 | 0.39 | 0.39 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| before | 6 | 8 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > BroadcastExchange |
| before | 7 | 9 | 1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.24 | 0.24 | 0.24 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (5) > WindowGroupLimit > Exchange |
| before | 8 | 10 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.21 | 0.21 | 0.21 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (6) > WindowGroupLimit > Exchange |
| before | 9 | 12 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.17 | 0.17 | 0.17 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (7) > WindowGroupLimit > Window > WholeStageCodegen (8) > Exchange |
| before | 10 | 15 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (9) > BroadcastExchange |
| before | 11 | 17 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.8 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 12 | 19 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 13 | 22 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| before | 14 | 24 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.08 | 0.08 | 1.2 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 15 | 27 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| before | 16 | 28 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| before | 17 | 29 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | BatchScan lake.kloudkart.products > WholeStageCodegen (2) > BroadcastExchange |
| before | 18 | 31 | 2 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.24 | 0.24 | 1.2 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 19 | 32 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.13 | 0.13 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 20 | 33 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.12 | 0.12 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 21 | 35 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 22 | 36 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | 0.16 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 23 | 37 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.2 | 0.2 | 0.2 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 25 | 38 | 187 | 35.2 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 1.9 | 0.27 | 0.63 | 1.87 | 6.9 | 1.4 | BatchScan lake.kloudkart.events > WholeStageCodegen (12) > Exchange |
| before | 24 | 39 | 187 | 21.6 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 3.5 | 0.38 | 0.75 | 1.51 | 4.0 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (14) > Exchange |
| before | 27 | 40 | 8 | 41.3 | 1.2 | 0.0 | 2.4 | 0.0 | 0.0 | 0.3 | 1.39 | 2.19 | 2.19 | 1.6 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (15) > Exchange |
| before | 26 | 41 | 8 | 38.0 | 1.2 | 0.0 | 5.1 | 0.0 | 0.0 | 0.2 | 1.48 | 2.39 | 2.39 | 1.6 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (13) > Exchange |
| before | 28 | 43 | 1 | 18.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (16) > BroadcastExchange |
| before | 29 | 45 | 1 | 5.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (17) > BroadcastExchange |
| before | 30 | 47 | 4 | 3.7 | 0.0 | 5.1 | 0.0 | 0.0 | 0.0 | 0.3 | 0.57 | 0.67 | 0.67 | 1.2 | 1.1 | AQEShuffleRead > WholeStageCodegen (18) > Exchange |
| before | 31 | 49 | 2 | 0.6 | 0.0 | 2.4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.44 | 0.48 | 0.48 | 1.1 | 1.2 | AQEShuffleRead > WholeStageCodegen (19) > Exchange |
| before | 32 | 52 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (20) > BroadcastExchange |
| before | 33 | 55 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (21) > Exchange |
| before | 34 | 59 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| before | 35 | 62 | 1 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (22) > BroadcastExchange |
| before | 36 | 65 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.15 | 0.15 | 0.15 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (23) > ObjectHashAggregate > Exchange |
| before | 37 | 69 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > ObjectHashAggregate > BroadcastExchange |
| before | 38 | 71 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal |
| before | 39 | 73 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| before | 40 | 76 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| before | 41 | 78 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| before | 42 | 80 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| before | 43 | 82 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| before | 44 | 85 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| before | 45 | 87 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| before | 46 | 89 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| before | 47 | 92 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | 0.16 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (1) |
| before | 48 | 93 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.1 | 0.1 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| after_b2 | 0 | 0 | 4 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 1.53 | 1.83 | 1.83 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| after_b2 | 1 | 1 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| after_b2 | 2 | 2 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| after_b2 | 3 | 3 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| after_b2 | 4 | 5 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| after_b2 | 5 | 6 | 1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.41 | 0.41 | 0.41 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| after_b2 | 6 | 8 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > BroadcastExchange |
| after_b2 | 7 | 9 | 1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.33 | 0.33 | 0.33 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (6) > WindowGroupLimit > Exchange |
| after_b2 | 8 | 10 | 1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.31 | 0.31 | 0.31 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (5) > WindowGroupLimit > Exchange |
| after_b2 | 9 | 12 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.18 | 0.18 | 0.18 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (7) > WindowGroupLimit > Window > WholeStageCodegen (8) > Exchange |
| after_b2 | 10 | 15 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (9) > BroadcastExchange |
| after_b2 | 11 | 17 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.17 | 0.17 | 1.1 | 1.8 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 12 | 19 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 13 | 22 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| after_b2 | 14 | 24 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 15 | 27 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| after_b2 | 16 | 29 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.13 | 0.13 | 1.2 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 17 | 32 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| after_b2 | 18 | 34 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 19 | 37 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| after_b2 | 20 | 38 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| after_b2 | 21 | 39 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | BatchScan lake.kloudkart.products > WholeStageCodegen (2) > BroadcastExchange |
| after_b2 | 22 | 41 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.19 | 0.21 | 0.21 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 23 | 42 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.14 | 0.14 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 24 | 44 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.13 | 0.13 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 25 | 45 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 26 | 46 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.08 | 0.08 | 1.2 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 27 | 47 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 28 | 48 | 81 | 149.1 | 2.4 | 0.0 | 0.0 | 0.0 | 0.0 | 2.9 | 7.1 | 10.01 | 14.21 | 2.0 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (12) > Exchange |
| after_b2 | 29 | 49 | 81 | 297.8 | 2.4 | 0.0 | 0.0 | 0.0 | 0.0 | 4.3 | 7.0 | 10.0 | 10.36 | 1.5 | 1.4 | BatchScan lake.kloudkart.events > WholeStageCodegen (14) > Exchange |
| after_b2 | 30 | 50 | 8 | 312.8 | 14.3 | 0.0 | 5.1 | 0.0 | 0.0 | 1.4 | 8.96 | 10.17 | 10.17 | 1.1 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (13) > Exchange |
| after_b2 | 31 | 51 | 8 | 327.2 | 14.3 | 0.0 | 2.4 | 0.0 | 0.0 | 0.5 | 7.72 | 10.0 | 10.0 | 1.3 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (15) > Exchange |
| after_b2 | 32 | 53 | 1 | 175.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (16) > BroadcastExchange |
| after_b2 | 33 | 55 | 1 | 26.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (17) > BroadcastExchange |
| after_b2 | 34 | 57 | 4 | 12.4 | 0.0 | 5.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.26 | 0.57 | 0.57 | 2.2 | 1.1 | AQEShuffleRead > WholeStageCodegen (18) > Exchange |
| after_b2 | 35 | 60 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (19) > BroadcastExchange |
| after_b2 | 36 | 63 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (20) > Exchange |
| after_b2 | 37 | 67 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| after_b2 | 38 | 69 | 2 | 0.3 | 0.0 | 2.4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.2 | 0.23 | 0.23 | 1.1 | 1.2 | AQEShuffleRead > WholeStageCodegen (21) > Exchange |
| after_b2 | 39 | 72 | 1 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (22) > BroadcastExchange |
| after_b2 | 40 | 75 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.14 | 0.14 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (23) > ObjectHashAggregate > Exchange |
| after_b2 | 41 | 79 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > ObjectHashAggregate > BroadcastExchange |
| after_b2 | 42 | 81 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal |
| after_b2 | 43 | 83 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| after_b2 | 44 | 86 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| after_b2 | 45 | 88 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| after_b2 | 46 | 90 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| after_b2 | 47 | 92 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| after_b2 | 48 | 95 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| after_b2 | 49 | 97 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| after_b2 | 50 | 99 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| after_b2 | 51 | 102 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (1) |
| after_b2 | 52 | 103 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.13 | 0.13 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |

## Settings recorded at application start

| setting | before | after_b2 |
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
