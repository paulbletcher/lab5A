# Stage analysis: asbuilt_stage_analysis

Read from the Spark event logs `ingest_events=eventlog_v2_local-1797433609071`, `ingest_orders=eventlog_v2_local-1797434625383`, `build_promo_performance=eventlog_v2_local-1797434796614`.
Durations are stage wall time; task times are launch to finish; skew = max / median.
Record skew compares records read per task (input + shuffle). Stages that Spark
skipped (reused shuffle output) are not listed.

| app | job | stage | tasks | duration_s | input_mb | shuffle_read_mb | shuffle_write_mb | spill_memory_mb | spill_disk_mb | gc_s | task_s_median | task_s_p95 | task_s_max | time_skew | record_skew | operators |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| ingest_events | 0 | 0 | 4 | 2.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 1.89 | 2.29 | 2.29 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| ingest_events | 1 | 1 | 9199 | 71.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 3.9 | 0.03 | 0.08 | 0.3 | 10.0 |  | parallelize > mapPartitions |
| ingest_events | 2 | 2 | 303 | 186.9 | 22.6 | 0.0 | 7865.9 | 0.0 | 0.0 | 36.0 | 0.44 | 17.98 | 39.78 | 90.2 | 123.5 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| ingest_events | 3 | 4 | 200 | 420.5 | 0.0 | 7865.9 | 0.0 | 0.0 | 0.0 | 96.2 | 7.99 | 11.67 | 13.77 | 1.7 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| ingest_events | 4 | 6 | 200 | 85.1 | 5809.3 | 0.0 | 7461.6 | 0.0 | 0.0 | 9.9 | 1.64 | 2.26 | 5.06 | 3.1 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| ingest_events | 5 | 9 | 24 | 175.1 | 0.0 | 7461.6 | 0.0 | 0.0 | 0.0 | 18.6 | 29.03 | 38.6 | 39.18 | 1.3 | 1.2 | AQEShuffleRead |
| ingest_events | 6 | 11 | 200 | 6.6 | 5809.3 | 0.0 | 0.0 | 0.0 | 0.0 | 1.2 | 0.14 | 0.26 | 0.29 | 2.1 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| ingest_events | 7 | 14 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | AQEShuffleRead |
| ingest_events | 8 | 16 | 200 | 18.8 | 5809.3 | 0.0 | 0.3 | 0.0 | 0.0 | 8.6 | 0.37 | 0.56 | 0.76 | 2.1 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (2) |
| ingest_events | 9 | 17 | 27 | 34.9 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 2.5 | 2.17 | 4.15 | 4.44 | 2.0 | 1.3 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| ingest_events | 10 | 21 | 1 | 0.3 | 0.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.26 | 0.26 | 0.26 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| ingest_events | 11 | 25 | 1 | 0.1 | 0.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| ingest_events | 12 | 30 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| ingest_events | 13 | 31 | 4 | 0.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.56 | 0.56 | 0.56 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| ingest_events | 14 | 32 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.08 | 0.08 | 1.3 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| ingest_orders | 0 | 0 | 4 | 2.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 1.85 | 2.11 | 2.11 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| ingest_orders | 1 | 1 | 26 | 11.5 | 1.9 | 0.0 | 40.6 | 0.0 | 0.0 | 1.8 | 1.43 | 4.41 | 4.41 | 3.1 | 1.3 | BatchScan lake.kloudkart.events > WholeStageCodegen (3) > Exchange |
| ingest_orders | 2 | 2 | 9 | 23.0 | 0.1 | 0.0 | 194.1 | 0.0 | 0.0 | 2.6 | 5.14 | 7.26 | 7.26 | 1.4 | 2.6 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| ingest_orders | 3 | 5 | 200 | 33.0 | 0.0 | 234.7 | 0.0 | 0.0 | 0.0 | 6.0 | 0.56 | 1.01 | 3.32 | 5.9 | 1.0 | Exchange > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal |
| ingest_orders | 4 | 8 | 200 | 2.9 | 409.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.07 | 0.1 | 0.23 | 3.6 | 1.0 | Exchange > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableScan >  |
| ingest_orders | 5 | 12 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| ingest_orders | 6 | 16 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| ingest_orders | 7 | 21 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > mapPartitionsInternal |
| ingest_orders | 8 | 24 | 200 | 3.9 | 409.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.6 | 0.08 | 0.14 | 0.32 | 4.1 | 1.0 | Exchange > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableScan >  |
| ingest_orders | 9 | 28 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| ingest_orders | 10 | 31 | 200 | 7.5 | 409.4 | 0.0 | 250.4 | 0.0 | 0.0 | 1.4 | 0.12 | 0.29 | 0.5 | 4.1 | 1.0 | Exchange > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableScan >  |
| ingest_orders | 11 | 35 | 5 | 14.5 | 0.0 | 250.4 | 0.0 | 0.0 | 0.0 | 3.9 | 13.63 | 13.97 | 13.97 | 1.0 | 1.1 | AQEShuffleRead |
| ingest_orders | 12 | 38 | 200 | 1.1 | 409.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.03 | 0.08 | 3.5 | 1.0 | Exchange > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableScan >  |
| ingest_orders | 13 | 42 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| ingest_orders | 14 | 43 | 8 | 1.8 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.5 | 0.89 | 1.25 | 1.25 | 1.4 | 1.0 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| ingest_orders | 15 | 46 | 200 | 3.8 | 409.4 | 0.0 | 0.3 | 0.0 | 0.0 | 0.1 | 0.04 | 0.08 | 0.16 | 4.1 | 1.0 | Exchange > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableScan >  |
| ingest_orders | 16 | 51 | 1 | 0.1 | 0.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| ingest_orders | 17 | 56 | 1 | 0.1 | 0.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| ingest_orders | 18 | 62 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| ingest_orders | 19 | 63 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.22 | 0.22 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| ingest_orders | 20 | 64 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| build_promo_performance | 0 | 0 | 4 | 2.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 1.72 | 2.04 | 2.04 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| build_promo_performance | 1 | 1 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| build_promo_performance | 2 | 2 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| build_promo_performance | 3 | 3 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.13 | 0.13 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| build_promo_performance | 4 | 5 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | 0.16 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| build_promo_performance | 5 | 6 | 1 | 0.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.5 | 0.5 | 0.5 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| build_promo_performance | 6 | 8 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > BroadcastExchange |
| build_promo_performance | 7 | 9 | 1 | 0.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.52 | 0.52 | 0.52 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (6) > WindowGroupLimit > Exchange |
| build_promo_performance | 8 | 10 | 1 | 0.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.48 | 0.48 | 0.48 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (5) > WindowGroupLimit > Exchange |
| build_promo_performance | 9 | 12 | 1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.26 | 0.26 | 0.26 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (7) > WindowGroupLimit > Window > WholeStageCodegen (8) > Exchange |
| build_promo_performance | 10 | 15 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (9) > BroadcastExchange |
| build_promo_performance | 11 | 17 | 201 | 4.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.4 | 0.09 | 0.13 | 0.21 | 2.4 | 37.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 12 | 19 | 201 | 2.5 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.5 | 0.06 | 0.1 | 0.13 | 2.3 |  | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 13 | 22 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| build_promo_performance | 14 | 24 | 201 | 2.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.04 | 0.1 | 0.17 | 3.9 |  | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 15 | 27 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| build_promo_performance | 16 | 28 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.17 | 0.17 | 0.17 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| build_promo_performance | 17 | 29 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | BatchScan lake.kloudkart.products > WholeStageCodegen (2) > BroadcastExchange |
| build_promo_performance | 18 | 31 | 201 | 2.5 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.5 | 0.05 | 0.11 | 0.22 | 4.5 |  | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 19 | 32 | 201 | 4.2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.04 | 0.08 | 0.1 | 2.7 |  | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 20 | 33 | 201 | 5.7 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.03 | 0.09 | 0.16 | 5.8 |  | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 21 | 34 | 201 | 7.3 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.04 | 0.08 | 0.1 | 2.6 |  | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 22 | 35 | 201 | 8.7 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.3 | 0.03 | 0.08 | 0.1 | 3.1 |  | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 23 | 36 | 201 | 10.2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.04 | 0.07 | 0.11 | 3.1 |  | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 24 | 37 | 27 | 20.8 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 1.4 | 2.02 | 4.25 | 4.43 | 2.2 | 1.3 | BatchScan lake.kloudkart.events > WholeStageCodegen (12) > Exchange |
| build_promo_performance | 25 | 38 | 8 | 21.9 | 1.2 | 0.0 | 5.4 | 0.0 | 0.0 | 0.4 | 1.53 | 2.26 | 2.26 | 1.5 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (13) > Exchange |
| build_promo_performance | 26 | 39 | 27 | 35.5 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 1.6 | 2.01 | 3.84 | 3.99 | 2.0 | 1.3 | BatchScan lake.kloudkart.events > WholeStageCodegen (14) > Exchange |
| build_promo_performance | 27 | 40 | 8 | 36.2 | 1.2 | 0.0 | 2.5 | 0.0 | 0.0 | 0.7 | 1.18 | 1.48 | 1.48 | 1.3 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (15) > Exchange |
| build_promo_performance | 28 | 42 | 1 | 18.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (16) > BroadcastExchange |
| build_promo_performance | 29 | 44 | 4 | 17.3 | 0.0 | 5.4 | 0.0 | 0.0 | 0.0 | 0.3 | 1.04 | 1.15 | 1.15 | 1.1 | 1.1 | AQEShuffleRead > WholeStageCodegen (17) > Exchange |
| build_promo_performance | 30 | 46 | 1 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (18) > BroadcastExchange |
| build_promo_performance | 31 | 48 | 2 | 0.5 | 0.0 | 2.5 | 0.1 | 0.0 | 0.0 | 0.0 | 0.46 | 0.52 | 0.52 | 1.1 | 1.2 | AQEShuffleRead > WholeStageCodegen (19) > Exchange |
| build_promo_performance | 32 | 51 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (20) > BroadcastExchange |
| build_promo_performance | 33 | 54 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (21) > Exchange |
| build_promo_performance | 34 | 57 | 1 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (22) > BroadcastExchange |
| build_promo_performance | 35 | 61 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| build_promo_performance | 36 | 64 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.19 | 0.19 | 0.19 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (23) > ObjectHashAggregate > Exchange |
| build_promo_performance | 37 | 68 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > ObjectHashAggregate > BroadcastExchange |
| build_promo_performance | 38 | 70 | 200 | 1.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.07 | 0.1 | 2.6 |  | Exchange > WholeStageCodegen (24) > mapPartitionsInternal |
| build_promo_performance | 39 | 72 | 200 | 1.3 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.07 | 0.13 | 4.3 |  | Exchange > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| build_promo_performance | 40 | 75 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| build_promo_performance | 41 | 77 | 200 | 1.3 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.07 | 0.1 | 2.7 |  | Exchange > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| build_promo_performance | 42 | 79 | 200 | 1.2 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.03 | 0.06 | 0.11 | 3.2 |  | Exchange > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| build_promo_performance | 43 | 81 | 201 | 1.4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.03 | 0.07 | 0.08 | 2.7 |  | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > Exchange > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Union >  |
| build_promo_performance | 44 | 84 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| build_promo_performance | 45 | 86 | 200 | 1.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.04 | 0.06 | 1.8 |  | Exchange > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan |
| build_promo_performance | 46 | 88 | 200 | 1.2 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.03 | 0.07 | 0.09 | 3.0 |  | Exchange > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan |
| build_promo_performance | 47 | 91 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.19 | 0.19 | 0.19 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (1) |
| build_promo_performance | 48 | 92 | 4 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.21 | 0.21 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |

## Settings recorded at application start

| setting | ingest_events | ingest_orders | build_promo_performance |
|---|---|---|---|
| spark.sql.shuffle.partitions | (default) | (default) | (default) |
| spark.sql.adaptive.enabled | (default) | (default) | (default) |
| spark.sql.adaptive.coalescePartitions.enabled | (default) | (default) | (default) |
| spark.sql.adaptive.coalescePartitions.minPartitionSize | (default) | (default) | (default) |
| spark.sql.adaptive.advisoryPartitionSizeInBytes | (default) | (default) | (default) |
| spark.sql.adaptive.skewJoin.enabled | (default) | (default) | (default) |
| spark.sql.files.maxPartitionBytes | (default) | (default) | (default) |
| spark.sql.files.openCostInBytes | (default) | (default) | (default) |
| spark.sql.sources.parallelPartitionDiscovery.threshold | (default) | (default) | (default) |
| spark.sql.autoBroadcastJoinThreshold | (default) | (default) | (default) |
| spark.driver.memory | 4g | 4g | 4g |
| spark.master | local[*] | local[*] | local[*] |
| spark.default.parallelism | (default) | (default) | (default) |

(default) = not set anywhere, so Spark's built-in default applies.

## Effective values (read with spark.conf.get from a session built by common.get_spark, 2026-12-16)

| setting | effective value |
|---|---|
| spark.sql.shuffle.partitions | 200 |
| spark.sql.adaptive.enabled | true |
| spark.sql.adaptive.coalescePartitions.enabled | true (parallelismFirst true, minPartitionSize 1 MB) |
| spark.sql.adaptive.advisoryPartitionSizeInBytes | 64 MB |
| spark.sql.adaptive.skewJoin.enabled | true (factor 5, threshold 256 MB; sort-merge joins only) |
| spark.sql.optimizer.canChangeCachedPlanOutputPartitioning | false (AQE does not coalesce inside cached plans) |
| spark.sql.files.maxPartitionBytes / openCostInBytes | 128 MB / 4 MB |
| spark.sql.sources.parallelPartitionDiscovery.threshold | 32 (more paths than this are listed by a Spark job) |
| spark.sql.autoBroadcastJoinThreshold | 10 MB |
| spark.sql.inMemoryColumnarStorage.compressed | true |
| spark.driver.memory (spark-defaults.conf) / master | 4g / local[*] (4 cores) |

Input bytes: the raw Parquet scan (ingest_events stage 2) reports only about 11 KB per task, so the
column understates it; the raw clickstream is 1,963 MB (old era 30 files, 693 MB; new era 9,199 files,
1,271 MB). Input on InMemoryTableScan stages is the cached DataFrame read back, not disk.

## Hypotheses checked against this evidence

| hypothesis | verdict | evidence |
|---|---|---|
| ingest_events reads the raw data twice | rejected | stage 2 is the only Parquet scan of the raw exports (operators "Scan parquet ... Exchange"); what is read repeatedly is the persisted `flagged` DataFrame: 3 times (stage 6 write, stage 11 rejects, stage 16 reconcile), plus the curated table once for reconciliation (stage 17) |
| the hot product (10846) causes task skew | rejected | no stage of the three jobs shuffles on product_id; products are broadcast-joined in build_promo_performance |
| the era imbalance in stage 2 (90x task time) costs wall time | rejected | 748 task-seconds in 186.9 s = 4.0 cores busy for the whole stage; the heavy old-era tasks start first |
