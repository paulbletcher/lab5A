# Stage analysis: full_ingest_events_stages

Read from the Spark event logs `p4_warm1_889s=eventlog_v2_local-1797461870056`, `p5_proof_852s=eventlog_v2_local-1797499179769`, `p5_cold_1041s=eventlog_v2_local-1797502501368`, `p5_warm1_1126s=eventlog_v2_local-1797503786417`, `p5_warm2_969s=eventlog_v2_local-1797505164429`.
Durations are stage wall time; task times are launch to finish; skew = max / median.
Record skew compares records read per task (input + shuffle). Stages that Spark
skipped (reused shuffle output) are not listed.

| app | job | stage | tasks | duration_s | input_mb | shuffle_read_mb | shuffle_write_mb | spill_memory_mb | spill_disk_mb | gc_s | task_s_median | task_s_p95 | task_s_max | time_skew | record_skew | operators |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| p4_warm1_889s | 0 | 0 | 4 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 1.55 | 1.78 | 1.78 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p4_warm1_889s | 1 | 1 | 303 | 158.6 | 22.6 | 0.0 | 7865.9 | 0.0 | 0.0 | 28.0 | 0.43 | 15.59 | 30.01 | 69.8 | 123.5 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| p4_warm1_889s | 2 | 3 | 200 | 353.9 | 0.0 | 7865.9 | 0.0 | 0.0 | 0.0 | 79.7 | 6.86 | 8.39 | 10.4 | 1.5 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| p4_warm1_889s | 3 | 5 | 200 | 95.5 | 5660.7 | 0.0 | 7477.1 | 0.0 | 0.0 | 10.4 | 1.78 | 2.62 | 4.6 | 2.6 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p4_warm1_889s | 4 | 8 | 22 | 219.3 | 0.0 | 7477.1 | 0.0 | 0.0 | 0.0 | 129.3 | 40.18 | 44.86 | 45.27 | 1.1 | 1.1 | AQEShuffleRead |
| p4_warm1_889s | 5 | 10 | 200 | 5.4 | 5660.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.9 | 0.12 | 0.24 | 0.29 | 2.5 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p4_warm1_889s | 6 | 13 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | AQEShuffleRead |
| p4_warm1_889s | 7 | 15 | 200 | 15.4 | 5660.7 | 0.0 | 0.3 | 0.0 | 0.0 | 7.3 | 0.29 | 0.46 | 0.77 | 2.7 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (2) |
| p4_warm1_889s | 8 | 16 | 187 | 31.3 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 2.6 | 0.31 | 0.51 | 1.59 | 5.1 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| p4_warm1_889s | 9 | 20 | 1 | 0.2 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.18 | 0.18 | 0.18 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p4_warm1_889s | 10 | 24 | 1 | 0.1 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p4_warm1_889s | 11 | 29 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| p4_warm1_889s | 12 | 30 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.15 | 0.17 | 0.17 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p4_warm1_889s | 13 | 31 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.08 | 0.08 | 1.4 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 0 | 0 | 4 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 1.54 | 1.82 | 1.82 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 1 | 1 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.17 | 0.17 | 0.17 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 2 | 3 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 3 | 4 | 1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.34 | 0.34 | 0.34 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 4 | 6 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 5 | 7 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 6 | 8 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 7 | 9 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.1 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 8 | 10 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 9 | 12 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 10 | 13 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 11 | 15 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 12 | 16 | 1 | 0.0 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 13 | 17 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 14 | 18 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.2 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 15 | 19 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.03 | 0.03 | 1.2 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 16 | 20 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 17 | 22 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 18 | 23 | 1 | 0.2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 19 | 25 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 20 | 26 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 21 | 27 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 22 | 28 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.02 | 0.02 | 1.1 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 23 | 29 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 24 | 30 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 25 | 31 | 1 | 0.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.7 | 0.7 | 0.7 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan |
| p5_proof_852s | 26 | 32 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_proof_852s | 27 | 34 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | AQEShuffleRead |
| p5_proof_852s | 28 | 35 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_proof_852s | 29 | 37 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 30 | 38 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 31 | 40 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 32 | 41 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.18 | 0.19 | 0.19 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 33 | 42 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | 0.16 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan |
| p5_proof_852s | 34 | 43 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_proof_852s | 35 | 45 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| p5_proof_852s | 36 | 46 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_proof_852s | 37 | 48 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 38 | 49 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 39 | 51 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 40 | 52 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.11 | 0.11 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 41 | 53 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.12 | 0.12 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 42 | 54 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.1 | 0.1 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 43 | 55 | 303 | 154.6 | 22.6 | 0.0 | 7865.9 | 0.0 | 0.0 | 31.4 | 0.43 | 16.57 | 30.23 | 69.8 | 123.5 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| p5_proof_852s | 44 | 57 | 200 | 356.5 | 0.0 | 7865.9 | 0.0 | 0.0 | 0.0 | 86.9 | 7.02 | 8.4 | 9.7 | 1.4 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| p5_proof_852s | 45 | 59 | 200 | 88.3 | 5182.8 | 0.0 | 7477.4 | 0.0 | 0.0 | 9.7 | 1.62 | 2.6 | 4.57 | 2.8 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p5_proof_852s | 46 | 62 | 22 | 205.1 | 0.0 | 7477.4 | 0.0 | 0.0 | 0.0 | 127.6 | 37.53 | 39.76 | 39.9 | 1.1 | 1.1 | AQEShuffleRead |
| p5_proof_852s | 47 | 64 | 200 | 5.7 | 5182.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.9 | 0.12 | 0.23 | 0.36 | 2.9 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p5_proof_852s | 48 | 67 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| p5_proof_852s | 49 | 69 | 200 | 16.0 | 5182.8 | 0.0 | 0.3 | 0.0 | 0.0 | 8.9 | 0.29 | 0.55 | 0.68 | 2.3 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (2) |
| p5_proof_852s | 50 | 70 | 187 | 33.2 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 3.3 | 0.33 | 0.56 | 1.13 | 3.4 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 51 | 74 | 1 | 0.2 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.18 | 0.18 | 0.18 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_proof_852s | 52 | 78 | 1 | 0.1 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_proof_852s | 53 | 83 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_proof_852s | 54 | 84 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | 0.16 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 55 | 85 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 56 | 86 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.11 | 0.11 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 57 | 87 | 187 | 10.0 | 53.9 | 0.0 | 43.3 | 0.0 | 0.0 | 2.3 | 0.19 | 0.46 | 0.89 | 4.7 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (3) > Exchange |
| p5_proof_852s | 58 | 88 | 9 | 19.8 | 0.1 | 0.0 | 194.1 | 0.0 | 0.0 | 3.2 | 4.38 | 6.05 | 6.05 | 1.4 | 2.6 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| p5_proof_852s | 59 | 91 | 5 | 30.8 | 0.0 | 237.4 | 0.0 | 1664.0 | 168.2 | 4.6 | 30.46 | 30.83 | 30.83 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal |
| p5_proof_852s | 60 | 94 | 5 | 0.3 | 258.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.19 | 0.19 | 0.19 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_proof_852s | 61 | 98 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| p5_proof_852s | 62 | 102 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| p5_proof_852s | 63 | 107 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > mapPartitionsInternal |
| p5_proof_852s | 64 | 110 | 5 | 1.4 | 258.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 1.34 | 1.34 | 1.34 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_proof_852s | 65 | 114 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 66 | 117 | 5 | 3.9 | 258.6 | 0.0 | 247.1 | 0.0 | 0.0 | 0.3 | 3.66 | 3.84 | 3.84 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_proof_852s | 67 | 121 | 5 | 11.5 | 0.0 | 247.1 | 0.0 | 0.0 | 0.0 | 2.7 | 9.9 | 10.41 | 10.41 | 1.1 | 1.1 | AQEShuffleRead |
| p5_proof_852s | 68 | 124 | 5 | 0.1 | 258.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_proof_852s | 69 | 128 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| p5_proof_852s | 70 | 129 | 8 | 0.7 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.34 | 0.45 | 0.45 | 1.3 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 71 | 132 | 5 | 1.0 | 258.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.26 | 0.27 | 0.27 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_proof_852s | 72 | 137 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_proof_852s | 73 | 142 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_proof_852s | 74 | 148 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_proof_852s | 75 | 149 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.19 | 0.2 | 0.2 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 76 | 150 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 77 | 151 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.08 | 0.08 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 78 | 152 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 79 | 153 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 80 | 155 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 81 | 156 | 8 | 2.6 | 0.2 | 0.0 | 72.5 | 0.0 | 0.0 | 0.6 | 1.21 | 1.79 | 1.79 | 1.5 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (2) > Exchange |
| p5_proof_852s | 82 | 157 | 1 | 2.2 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | 0.16 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 83 | 160 | 4 | 2.7 | 0.0 | 72.6 | 0.0 | 0.0 | 0.0 | 0.0 | 2.69 | 2.7 | 2.7 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_proof_852s | 84 | 161 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 85 | 163 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 86 | 164 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 87 | 166 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 88 | 167 | 4 | 0.2 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.1 | 0.13 | 0.14 | 0.14 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_proof_852s | 89 | 168 | 4 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.22 | 0.23 | 0.23 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_proof_852s | 90 | 169 | 8 | 1.7 | 0.2 | 0.0 | 51.9 | 0.0 | 0.0 | 0.0 | 0.65 | 0.94 | 0.94 | 1.4 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 91 | 171 | 1 | 1.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_proof_852s | 92 | 173 | 1 | 1.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_proof_852s | 93 | 175 | 4 | 0.8 | 0.0 | 51.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.81 | 0.82 | 0.82 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > Exchange |
| p5_proof_852s | 94 | 178 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > Exchange |
| p5_proof_852s | 95 | 179 | 1 | 0.7 | 0.0 | 0.0 | 18.0 | 0.0 | 0.0 | 0.0 | 0.67 | 0.67 | 0.67 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 96 | 181 | 4 | 0.9 | 0.0 | 18.0 | 16.9 | 0.0 | 0.0 | 0.1 | 0.9 | 0.9 | 0.9 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > MergeRows > Exchange |
| p5_proof_852s | 97 | 184 | 1 | 0.8 | 0.0 | 16.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.76 | 0.76 | 0.76 | 1.0 | 1.0 | AQEShuffleRead |
| p5_proof_852s | 98 | 185 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 99 | 186 | 4 | 0.1 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.1 | 0.11 | 0.11 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_proof_852s | 100 | 187 | 8 | 1.3 | 0.2 | 0.0 | 47.4 | 0.0 | 0.0 | 0.0 | 0.6 | 0.77 | 0.77 | 1.3 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 101 | 189 | 1 | 1.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_proof_852s | 102 | 191 | 4 | 0.8 | 0.0 | 47.4 | 0.0 | 0.0 | 0.0 | 0.2 | 0.67 | 0.76 | 0.76 | 1.1 | 1.1 | AQEShuffleRead > WholeStageCodegen (3) > Exchange |
| p5_proof_852s | 103 | 194 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (4) > mapPartitionsInternal |
| p5_proof_852s | 104 | 195 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 105 | 196 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 106 | 197 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 107 | 198 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 108 | 199 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_proof_852s | 109 | 200 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 110 | 202 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 111 | 203 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 112 | 205 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > BroadcastExchange |
| p5_proof_852s | 113 | 206 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (6) > WindowGroupLimit > Exchange |
| p5_proof_852s | 114 | 207 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (5) > WindowGroupLimit > Exchange |
| p5_proof_852s | 115 | 209 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (7) > WindowGroupLimit > Window > WholeStageCodegen (8) > Exchange |
| p5_proof_852s | 116 | 212 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (9) > BroadcastExchange |
| p5_proof_852s | 117 | 214 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.05 | 0.05 | 1.3 | 1.8 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 118 | 216 | 2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 119 | 219 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 120 | 221 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 121 | 224 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 122 | 225 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 123 | 226 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.products > WholeStageCodegen (2) > BroadcastExchange |
| p5_proof_852s | 124 | 228 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 125 | 229 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.08 | 0.08 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 126 | 230 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 127 | 231 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 128 | 233 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 129 | 234 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 130 | 235 | 187 | 18.7 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 3.9 | 0.35 | 0.66 | 1.6 | 4.6 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (12) > Exchange |
| p5_proof_852s | 131 | 236 | 187 | 36.3 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 3.3 | 0.34 | 0.69 | 1.23 | 3.6 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (14) > Exchange |
| p5_proof_852s | 133 | 237 | 8 | 40.8 | 1.2 | 0.0 | 2.4 | 0.0 | 0.0 | 0.7 | 1.23 | 1.51 | 1.51 | 1.2 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (15) > Exchange |
| p5_proof_852s | 132 | 238 | 8 | 38.4 | 1.2 | 0.0 | 5.1 | 0.0 | 0.0 | 0.5 | 1.1 | 1.62 | 1.62 | 1.5 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (13) > Exchange |
| p5_proof_852s | 134 | 240 | 1 | 21.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (16) > BroadcastExchange |
| p5_proof_852s | 135 | 242 | 1 | 4.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (17) > BroadcastExchange |
| p5_proof_852s | 136 | 244 | 4 | 2.8 | 0.0 | 5.1 | 0.0 | 0.0 | 0.0 | 0.2 | 0.79 | 1.02 | 1.02 | 1.3 | 1.0 | AQEShuffleRead > WholeStageCodegen (18) > Exchange |
| p5_proof_852s | 137 | 246 | 2 | 0.6 | 0.0 | 2.4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.32 | 0.35 | 0.35 | 1.1 | 1.2 | AQEShuffleRead > WholeStageCodegen (19) > Exchange |
| p5_proof_852s | 138 | 249 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (20) > BroadcastExchange |
| p5_proof_852s | 139 | 252 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (21) > Exchange |
| p5_proof_852s | 140 | 256 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_proof_852s | 141 | 259 | 1 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (22) > BroadcastExchange |
| p5_proof_852s | 142 | 262 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.14 | 0.14 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (23) > ObjectHashAggregate > Exchange |
| p5_proof_852s | 143 | 266 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | AQEShuffleRead > ObjectHashAggregate > BroadcastExchange |
| p5_proof_852s | 144 | 268 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal |
| p5_proof_852s | 145 | 270 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| p5_proof_852s | 146 | 273 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 147 | 275 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| p5_proof_852s | 148 | 277 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| p5_proof_852s | 149 | 279 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_proof_852s | 150 | 282 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_proof_852s | 151 | 284 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| p5_proof_852s | 152 | 286 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| p5_proof_852s | 153 | 289 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (1) |
| p5_proof_852s | 154 | 290 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_proof_852s | 155 | 291 | 31 | 0.8 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.18 | 0.18 | 1.9 | 11.5 | BatchScan lake.kloudkart.run_log > WholeStageCodegen (1) > SortAggregate > Exchange |
| p5_proof_852s | 156 | 293 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > SortAggregate > TakeOrderedAndProject |
| p5_cold_1041s | 0 | 0 | 4 | 2.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 2.19 | 2.62 | 2.62 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 1 | 1 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.19 | 0.19 | 0.19 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 2 | 3 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 3 | 4 | 1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.31 | 0.31 | 0.31 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 4 | 6 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 5 | 7 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 6 | 8 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 7 | 9 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.2 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 8 | 10 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 9 | 12 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 10 | 13 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 11 | 15 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 12 | 16 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 13 | 17 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 14 | 18 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.1 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 15 | 19 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.1 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 16 | 20 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 17 | 22 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 18 | 23 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 19 | 25 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 20 | 26 | 1 | 0.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 21 | 27 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 22 | 28 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.2 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 23 | 29 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.12 | 0.12 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 24 | 30 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.16 | 0.16 | 1.3 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 25 | 31 | 1 | 0.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.88 | 0.88 | 0.88 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan |
| p5_cold_1041s | 26 | 32 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_cold_1041s | 27 | 34 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 |  | AQEShuffleRead |
| p5_cold_1041s | 28 | 35 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_cold_1041s | 29 | 37 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 30 | 38 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 31 | 40 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 32 | 41 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.13 | 0.13 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 33 | 42 | 1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.23 | 0.23 | 0.23 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan |
| p5_cold_1041s | 34 | 43 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_cold_1041s | 35 | 45 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| p5_cold_1041s | 36 | 46 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_cold_1041s | 37 | 48 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 38 | 49 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 39 | 51 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 40 | 52 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.1 | 0.1 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 41 | 53 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.11 | 0.11 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 42 | 54 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 43 | 55 | 303 | 172.4 | 22.6 | 0.0 | 7865.9 | 0.0 | 0.0 | 31.6 | 0.55 | 16.8 | 30.38 | 55.4 | 123.5 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| p5_cold_1041s | 44 | 57 | 200 | 388.7 | 0.0 | 7865.9 | 0.0 | 0.0 | 0.0 | 88.6 | 7.35 | 9.7 | 12.53 | 1.7 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| p5_cold_1041s | 45 | 59 | 200 | 97.8 | 5298.2 | 0.0 | 7477.1 | 0.0 | 0.0 | 13.9 | 1.89 | 2.96 | 4.49 | 2.4 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p5_cold_1041s | 46 | 62 | 22 | 317.0 | 0.0 | 7477.1 | 0.0 | 0.0 | 0.0 | 185.5 | 57.35 | 64.92 | 65.06 | 1.1 | 1.1 | AQEShuffleRead |
| p5_cold_1041s | 47 | 64 | 200 | 9.7 | 5298.2 | 0.0 | 0.0 | 0.0 | 0.0 | 2.4 | 0.18 | 0.42 | 0.63 | 3.5 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p5_cold_1041s | 48 | 67 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 |  | AQEShuffleRead |
| p5_cold_1041s | 49 | 68 | 187 | 22.8 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 3.4 | 0.41 | 0.83 | 1.84 | 4.5 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 50 | 70 | 200 | 45.3 | 5298.2 | 0.0 | 0.3 | 0.0 | 0.0 | 12.1 | 0.43 | 0.7 | 1.47 | 3.4 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (2) |
| p5_cold_1041s | 51 | 74 | 1 | 0.5 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.46 | 0.46 | 0.46 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_cold_1041s | 52 | 78 | 1 | 0.1 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_cold_1041s | 53 | 83 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_cold_1041s | 54 | 84 | 4 | 0.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.41 | 0.41 | 0.41 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 55 | 85 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.12 | 0.12 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 56 | 86 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.17 | 0.18 | 0.18 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 57 | 87 | 187 | 13.9 | 53.9 | 0.0 | 43.3 | 0.0 | 0.0 | 1.6 | 0.24 | 0.64 | 0.98 | 4.2 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (3) > Exchange |
| p5_cold_1041s | 58 | 88 | 9 | 28.2 | 0.1 | 0.0 | 194.1 | 0.0 | 0.0 | 4.0 | 6.45 | 9.02 | 9.02 | 1.4 | 2.6 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| p5_cold_1041s | 59 | 91 | 5 | 41.6 | 0.0 | 237.4 | 0.0 | 1664.0 | 168.2 | 6.3 | 40.69 | 41.19 | 41.19 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal |
| p5_cold_1041s | 60 | 94 | 5 | 0.3 | 259.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.23 | 0.24 | 0.24 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_cold_1041s | 61 | 98 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| p5_cold_1041s | 62 | 102 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| p5_cold_1041s | 63 | 107 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > mapPartitionsInternal |
| p5_cold_1041s | 64 | 110 | 5 | 2.1 | 259.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 2.05 | 2.05 | 2.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_cold_1041s | 65 | 114 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 66 | 117 | 5 | 4.9 | 259.5 | 0.0 | 247.1 | 0.0 | 0.0 | 0.5 | 4.64 | 4.87 | 4.87 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_cold_1041s | 67 | 121 | 5 | 16.2 | 0.0 | 247.1 | 0.0 | 0.0 | 0.0 | 4.4 | 13.95 | 14.57 | 14.57 | 1.0 | 1.1 | AQEShuffleRead |
| p5_cold_1041s | 68 | 124 | 5 | 0.1 | 259.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_cold_1041s | 69 | 128 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| p5_cold_1041s | 70 | 129 | 8 | 0.8 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.38 | 0.52 | 0.52 | 1.3 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 71 | 132 | 5 | 1.4 | 259.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.48 | 0.58 | 0.58 | 1.2 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_cold_1041s | 72 | 137 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_cold_1041s | 73 | 142 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_cold_1041s | 74 | 148 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_cold_1041s | 75 | 149 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.15 | 0.15 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 76 | 150 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 77 | 151 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 78 | 152 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 79 | 153 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 80 | 155 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 81 | 156 | 8 | 4.4 | 0.2 | 0.0 | 72.5 | 0.0 | 0.0 | 1.1 | 2.21 | 3.35 | 3.35 | 1.5 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (2) > Exchange |
| p5_cold_1041s | 82 | 157 | 1 | 4.1 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.26 | 0.26 | 0.26 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 83 | 160 | 4 | 2.7 | 0.0 | 72.6 | 0.0 | 0.0 | 0.0 | 0.0 | 2.7 | 2.72 | 2.72 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_cold_1041s | 84 | 161 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | 0.16 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 85 | 163 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 86 | 164 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 87 | 166 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 88 | 167 | 4 | 0.3 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.21 | 0.23 | 0.23 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_cold_1041s | 89 | 168 | 4 | 0.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.22 | 0.23 | 0.23 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_cold_1041s | 90 | 169 | 8 | 3.5 | 0.2 | 0.0 | 51.9 | 0.0 | 0.0 | 0.8 | 1.53 | 2.4 | 2.4 | 1.6 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 91 | 171 | 1 | 2.5 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_cold_1041s | 92 | 173 | 1 | 2.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_cold_1041s | 93 | 175 | 4 | 1.3 | 0.0 | 51.9 | 0.0 | 0.0 | 0.0 | 0.0 | 1.28 | 1.29 | 1.29 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > Exchange |
| p5_cold_1041s | 94 | 178 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > Exchange |
| p5_cold_1041s | 95 | 179 | 1 | 0.8 | 0.0 | 0.0 | 18.0 | 0.0 | 0.0 | 0.0 | 0.78 | 0.78 | 0.78 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 96 | 181 | 4 | 1.5 | 0.0 | 18.0 | 16.9 | 0.0 | 0.0 | 0.2 | 1.43 | 1.43 | 1.43 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > MergeRows > Exchange |
| p5_cold_1041s | 97 | 184 | 1 | 1.1 | 0.0 | 16.9 | 0.0 | 0.0 | 0.0 | 0.0 | 1.04 | 1.04 | 1.04 | 1.0 | 1.0 | AQEShuffleRead |
| p5_cold_1041s | 98 | 185 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 99 | 186 | 4 | 0.3 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.21 | 0.22 | 0.22 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_cold_1041s | 100 | 187 | 8 | 3.3 | 0.2 | 0.0 | 47.4 | 0.0 | 0.0 | 0.5 | 1.54 | 2.25 | 2.25 | 1.5 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 101 | 189 | 1 | 2.6 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_cold_1041s | 102 | 191 | 4 | 0.5 | 0.0 | 47.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.51 | 0.53 | 0.53 | 1.1 | 1.1 | AQEShuffleRead > WholeStageCodegen (3) > Exchange |
| p5_cold_1041s | 103 | 194 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (4) > mapPartitionsInternal |
| p5_cold_1041s | 104 | 195 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.15 | 0.15 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 105 | 196 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.12 | 0.12 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 106 | 197 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.14 | 0.14 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 107 | 198 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 108 | 199 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_cold_1041s | 109 | 200 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 110 | 202 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 111 | 203 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 112 | 205 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > BroadcastExchange |
| p5_cold_1041s | 113 | 206 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (6) > WindowGroupLimit > Exchange |
| p5_cold_1041s | 114 | 207 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.14 | 0.14 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (5) > WindowGroupLimit > Exchange |
| p5_cold_1041s | 115 | 209 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (7) > WindowGroupLimit > Window > WholeStageCodegen (8) > Exchange |
| p5_cold_1041s | 116 | 212 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (9) > BroadcastExchange |
| p5_cold_1041s | 117 | 214 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.07 | 0.07 | 1.3 | 1.8 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 118 | 216 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 119 | 219 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 120 | 221 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 121 | 224 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 122 | 225 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 123 | 226 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.products > WholeStageCodegen (2) > BroadcastExchange |
| p5_cold_1041s | 124 | 228 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.12 | 0.12 | 1.2 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 125 | 229 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 126 | 230 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 127 | 232 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.13 | 0.13 | 1.2 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 128 | 233 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 129 | 234 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.07 | 0.07 | 1.2 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 130 | 235 | 187 | 27.3 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 7.1 | 0.49 | 1.14 | 3.46 | 7.0 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (12) > Exchange |
| p5_cold_1041s | 131 | 236 | 8 | 31.4 | 1.2 | 0.0 | 5.1 | 0.0 | 0.0 | 1.7 | 2.26 | 3.58 | 3.58 | 1.6 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (13) > Exchange |
| p5_cold_1041s | 132 | 237 | 8 | 36.5 | 1.2 | 0.0 | 2.4 | 0.0 | 0.0 | 1.1 | 2.27 | 3.26 | 3.26 | 1.4 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (15) > Exchange |
| p5_cold_1041s | 133 | 238 | 187 | 61.1 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 5.0 | 0.4 | 1.23 | 2.1 | 5.3 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (14) > Exchange |
| p5_cold_1041s | 134 | 240 | 1 | 32.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (16) > BroadcastExchange |
| p5_cold_1041s | 135 | 242 | 4 | 30.6 | 0.0 | 5.1 | 0.0 | 0.0 | 0.0 | 0.2 | 1.27 | 1.31 | 1.31 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (17) > Exchange |
| p5_cold_1041s | 136 | 244 | 2 | 26.1 | 0.0 | 2.4 | 0.1 | 0.0 | 0.0 | 0.2 | 0.86 | 0.91 | 0.91 | 1.1 | 1.2 | AQEShuffleRead > WholeStageCodegen (18) > Exchange |
| p5_cold_1041s | 137 | 246 | 1 | 0.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.36 | 0.36 | 0.36 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (19) > BroadcastExchange |
| p5_cold_1041s | 138 | 249 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (20) > BroadcastExchange |
| p5_cold_1041s | 139 | 252 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (21) > Exchange |
| p5_cold_1041s | 140 | 255 | 1 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (22) > BroadcastExchange |
| p5_cold_1041s | 141 | 259 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_cold_1041s | 142 | 262 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.2 | 0.2 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (23) > ObjectHashAggregate > Exchange |
| p5_cold_1041s | 143 | 266 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > ObjectHashAggregate > BroadcastExchange |
| p5_cold_1041s | 144 | 268 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | 0.16 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal |
| p5_cold_1041s | 145 | 270 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| p5_cold_1041s | 146 | 273 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 147 | 275 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| p5_cold_1041s | 148 | 277 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| p5_cold_1041s | 149 | 279 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_cold_1041s | 150 | 282 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_cold_1041s | 151 | 284 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| p5_cold_1041s | 152 | 286 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| p5_cold_1041s | 153 | 289 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.15 | 0.15 | 0.15 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (1) |
| p5_cold_1041s | 154 | 290 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.14 | 0.14 | 1.3 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_cold_1041s | 155 | 291 | 48 | 1.2 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.19 | 0.2 | 2.1 | 11.5 | BatchScan lake.kloudkart.run_log > WholeStageCodegen (1) > SortAggregate > Exchange |
| p5_cold_1041s | 156 | 293 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > SortAggregate > TakeOrderedAndProject |
| p5_warm1_1126s | 0 | 0 | 4 | 2.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 2.16 | 2.5 | 2.5 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 1 | 1 | 1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.26 | 0.26 | 0.26 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 2 | 3 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 3 | 4 | 1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.27 | 0.27 | 0.27 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 4 | 6 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 5 | 7 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 6 | 8 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 7 | 9 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.09 | 0.09 | 1.3 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 8 | 10 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 9 | 12 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 10 | 13 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 11 | 15 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 12 | 16 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 13 | 17 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 14 | 18 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.2 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 15 | 19 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.03 | 0.03 | 1.3 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 16 | 20 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 17 | 22 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 18 | 23 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 19 | 25 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 20 | 26 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 21 | 27 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 22 | 28 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.2 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 23 | 29 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.13 | 0.13 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 24 | 30 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.16 | 0.16 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 25 | 31 | 1 | 1.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.97 | 0.97 | 0.97 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan |
| p5_warm1_1126s | 26 | 32 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_warm1_1126s | 27 | 34 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 |  | AQEShuffleRead |
| p5_warm1_1126s | 28 | 35 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_warm1_1126s | 29 | 37 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 30 | 38 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 31 | 40 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 32 | 41 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.13 | 0.13 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 33 | 42 | 1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.23 | 0.23 | 0.23 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan |
| p5_warm1_1126s | 34 | 43 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_warm1_1126s | 35 | 45 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | AQEShuffleRead |
| p5_warm1_1126s | 36 | 46 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_warm1_1126s | 37 | 48 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 38 | 49 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 39 | 51 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 40 | 52 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.17 | 0.17 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 41 | 53 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.14 | 0.14 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 42 | 54 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 43 | 55 | 303 | 197.7 | 22.6 | 0.0 | 7865.9 | 0.0 | 0.0 | 36.5 | 0.51 | 18.84 | 37.17 | 72.5 | 123.5 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| p5_warm1_1126s | 44 | 57 | 200 | 440.6 | 0.0 | 7865.9 | 0.0 | 0.0 | 0.0 | 104.3 | 8.33 | 11.68 | 18.08 | 2.2 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| p5_warm1_1126s | 45 | 59 | 200 | 94.3 | 5232.3 | 0.0 | 7480.8 | 0.0 | 0.0 | 12.0 | 1.75 | 2.82 | 5.35 | 3.1 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p5_warm1_1126s | 46 | 62 | 22 | 328.5 | 0.0 | 7480.8 | 0.0 | 0.0 | 0.0 | 175.9 | 60.67 | 66.54 | 66.55 | 1.1 | 1.1 | AQEShuffleRead |
| p5_warm1_1126s | 47 | 64 | 200 | 7.4 | 5232.3 | 0.0 | 0.0 | 0.0 | 0.0 | 1.0 | 0.14 | 0.34 | 0.88 | 6.1 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p5_warm1_1126s | 48 | 67 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| p5_warm1_1126s | 50 | 69 | 200 | 46.0 | 5232.3 | 0.0 | 0.3 | 0.0 | 0.0 | 10.3 | 0.34 | 0.83 | 3.21 | 9.3 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (2) |
| p5_warm1_1126s | 49 | 70 | 187 | 27.6 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 3.8 | 0.46 | 1.04 | 1.7 | 3.7 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 51 | 74 | 1 | 0.5 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.44 | 0.44 | 0.44 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_warm1_1126s | 52 | 78 | 1 | 0.1 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_warm1_1126s | 53 | 83 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_warm1_1126s | 54 | 84 | 4 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.23 | 0.25 | 0.25 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 55 | 85 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.1 | 0.1 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 56 | 86 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 57 | 87 | 187 | 14.3 | 53.9 | 0.0 | 43.3 | 0.0 | 0.0 | 1.8 | 0.22 | 0.81 | 1.76 | 8.0 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (3) > Exchange |
| p5_warm1_1126s | 58 | 88 | 9 | 34.5 | 0.1 | 0.0 | 194.1 | 0.0 | 0.0 | 5.0 | 9.46 | 12.77 | 12.77 | 1.3 | 2.6 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| p5_warm1_1126s | 59 | 91 | 5 | 42.7 | 0.0 | 237.4 | 0.0 | 1664.0 | 168.2 | 5.8 | 42.15 | 42.55 | 42.55 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal |
| p5_warm1_1126s | 60 | 94 | 5 | 0.7 | 259.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.68 | 0.68 | 0.68 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm1_1126s | 61 | 98 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| p5_warm1_1126s | 62 | 102 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| p5_warm1_1126s | 63 | 107 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > mapPartitionsInternal |
| p5_warm1_1126s | 64 | 110 | 5 | 3.2 | 259.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.8 | 3.15 | 3.15 | 3.15 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm1_1126s | 65 | 114 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 66 | 117 | 5 | 5.8 | 259.4 | 0.0 | 247.1 | 0.0 | 0.0 | 0.3 | 5.44 | 5.65 | 5.65 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm1_1126s | 67 | 121 | 5 | 16.9 | 0.0 | 247.1 | 0.0 | 0.0 | 0.0 | 3.6 | 14.32 | 15.22 | 15.22 | 1.1 | 1.1 | AQEShuffleRead |
| p5_warm1_1126s | 68 | 124 | 5 | 0.1 | 259.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm1_1126s | 69 | 128 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| p5_warm1_1126s | 70 | 129 | 8 | 1.2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.5 | 0.54 | 0.68 | 0.68 | 1.3 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 71 | 132 | 5 | 1.5 | 259.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.33 | 0.61 | 0.61 | 1.8 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm1_1126s | 72 | 137 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_warm1_1126s | 73 | 142 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_warm1_1126s | 74 | 148 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_warm1_1126s | 75 | 149 | 4 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.25 | 0.29 | 0.29 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 76 | 150 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 77 | 151 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.11 | 0.11 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 78 | 152 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 79 | 153 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 80 | 155 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 81 | 156 | 8 | 4.0 | 0.2 | 0.0 | 72.5 | 0.0 | 0.0 | 0.7 | 1.98 | 2.42 | 2.42 | 1.2 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (2) > Exchange |
| p5_warm1_1126s | 82 | 157 | 1 | 3.7 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.1 | 0.65 | 0.65 | 0.65 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 83 | 160 | 4 | 3.6 | 0.0 | 72.6 | 0.0 | 0.0 | 0.0 | 0.3 | 3.61 | 3.62 | 3.62 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_warm1_1126s | 84 | 161 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.21 | 0.22 | 0.22 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 85 | 163 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 86 | 164 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 87 | 166 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 88 | 167 | 4 | 0.8 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.53 | 0.68 | 0.68 | 1.3 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_warm1_1126s | 89 | 168 | 4 | 0.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.57 | 0.73 | 0.73 | 1.3 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_warm1_1126s | 90 | 169 | 8 | 3.3 | 0.2 | 0.0 | 51.9 | 0.0 | 0.0 | 1.1 | 1.25 | 1.65 | 1.65 | 1.3 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 91 | 171 | 1 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_warm1_1126s | 92 | 173 | 1 | 1.9 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_warm1_1126s | 93 | 175 | 4 | 0.8 | 0.0 | 51.9 | 0.0 | 0.0 | 0.0 | 0.1 | 0.7 | 0.75 | 0.75 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > Exchange |
| p5_warm1_1126s | 94 | 178 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > Exchange |
| p5_warm1_1126s | 95 | 179 | 1 | 0.8 | 0.0 | 0.0 | 18.0 | 0.0 | 0.0 | 0.0 | 0.81 | 0.81 | 0.81 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 96 | 181 | 4 | 1.1 | 0.0 | 18.0 | 16.9 | 0.0 | 0.0 | 0.0 | 1.02 | 1.03 | 1.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > MergeRows > Exchange |
| p5_warm1_1126s | 97 | 184 | 1 | 1.2 | 0.0 | 16.9 | 0.0 | 0.0 | 0.0 | 0.0 | 1.17 | 1.17 | 1.17 | 1.0 | 1.0 | AQEShuffleRead |
| p5_warm1_1126s | 98 | 185 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 99 | 186 | 4 | 0.2 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.17 | 0.18 | 0.18 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_warm1_1126s | 100 | 187 | 8 | 3.0 | 0.2 | 0.0 | 47.4 | 0.0 | 0.0 | 0.6 | 1.4 | 1.6 | 1.6 | 1.1 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 101 | 189 | 1 | 2.5 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_warm1_1126s | 102 | 191 | 4 | 0.7 | 0.0 | 47.4 | 0.0 | 0.0 | 0.0 | 0.1 | 0.68 | 0.73 | 0.73 | 1.1 | 1.1 | AQEShuffleRead > WholeStageCodegen (3) > Exchange |
| p5_warm1_1126s | 103 | 194 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (4) > mapPartitionsInternal |
| p5_warm1_1126s | 104 | 195 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | 0.16 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 105 | 196 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.12 | 0.12 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 106 | 197 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.13 | 0.13 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 107 | 198 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 108 | 199 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm1_1126s | 109 | 200 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 110 | 202 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 111 | 203 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 112 | 205 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > BroadcastExchange |
| p5_warm1_1126s | 114 | 206 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (5) > WindowGroupLimit > Exchange |
| p5_warm1_1126s | 113 | 207 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (6) > WindowGroupLimit > Exchange |
| p5_warm1_1126s | 115 | 209 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (7) > WindowGroupLimit > Window > WholeStageCodegen (8) > Exchange |
| p5_warm1_1126s | 116 | 212 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (9) > BroadcastExchange |
| p5_warm1_1126s | 117 | 214 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.07 | 0.07 | 1.3 | 1.8 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 118 | 216 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 119 | 219 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 120 | 221 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 121 | 224 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 122 | 225 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 123 | 226 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.products > WholeStageCodegen (2) > BroadcastExchange |
| p5_warm1_1126s | 125 | 228 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.18 | 0.18 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 124 | 229 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 126 | 230 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 127 | 231 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.07 | 0.07 | 0.07 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 128 | 233 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 129 | 234 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 130 | 235 | 187 | 26.9 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 7.7 | 0.46 | 1.15 | 2.88 | 6.2 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (12) > Exchange |
| p5_warm1_1126s | 131 | 236 | 8 | 31.0 | 1.2 | 0.0 | 5.1 | 0.0 | 0.0 | 1.4 | 2.17 | 3.42 | 3.42 | 1.6 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (13) > Exchange |
| p5_warm1_1126s | 133 | 237 | 187 | 60.6 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 5.5 | 0.44 | 1.12 | 2.12 | 4.8 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (14) > Exchange |
| p5_warm1_1126s | 132 | 238 | 8 | 35.5 | 1.2 | 0.0 | 2.4 | 0.0 | 0.0 | 1.4 | 2.55 | 3.13 | 3.13 | 1.2 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (15) > Exchange |
| p5_warm1_1126s | 134 | 240 | 1 | 33.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.13 | 0.13 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (16) > BroadcastExchange |
| p5_warm1_1126s | 135 | 242 | 4 | 30.0 | 0.0 | 5.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.71 | 0.78 | 0.78 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (17) > Exchange |
| p5_warm1_1126s | 136 | 244 | 2 | 26.2 | 0.0 | 2.4 | 0.1 | 0.0 | 0.0 | 0.7 | 1.16 | 1.22 | 1.22 | 1.1 | 1.2 | AQEShuffleRead > WholeStageCodegen (18) > Exchange |
| p5_warm1_1126s | 137 | 246 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (19) > BroadcastExchange |
| p5_warm1_1126s | 138 | 249 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (20) > BroadcastExchange |
| p5_warm1_1126s | 139 | 252 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.14 | 0.14 | 0.14 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (21) > Exchange |
| p5_warm1_1126s | 140 | 255 | 1 | 0.2 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (22) > BroadcastExchange |
| p5_warm1_1126s | 141 | 259 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_warm1_1126s | 142 | 262 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.23 | 0.23 | 0.23 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (23) > ObjectHashAggregate > Exchange |
| p5_warm1_1126s | 143 | 266 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > ObjectHashAggregate > BroadcastExchange |
| p5_warm1_1126s | 144 | 268 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal |
| p5_warm1_1126s | 145 | 270 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| p5_warm1_1126s | 146 | 273 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 147 | 275 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| p5_warm1_1126s | 148 | 277 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| p5_warm1_1126s | 149 | 279 | 2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm1_1126s | 150 | 282 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm1_1126s | 151 | 284 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| p5_warm1_1126s | 152 | 286 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| p5_warm1_1126s | 153 | 289 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (1) |
| p5_warm1_1126s | 154 | 290 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.12 | 0.12 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm1_1126s | 155 | 291 | 51 | 1.0 | 0.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.13 | 0.14 | 1.7 | 11.5 | BatchScan lake.kloudkart.run_log > WholeStageCodegen (1) > SortAggregate > Exchange |
| p5_warm1_1126s | 156 | 293 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > SortAggregate > TakeOrderedAndProject |
| p5_warm2_969s | 0 | 0 | 4 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 1.52 | 1.79 | 1.79 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 1 | 1 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.2 | 0.2 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 2 | 3 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 3 | 4 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.17 | 0.17 | 0.17 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 4 | 6 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 5 | 7 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 6 | 8 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 7 | 9 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.05 | 0.05 | 1.1 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 8 | 10 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 9 | 12 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 10 | 13 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 11 | 15 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 12 | 16 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 13 | 17 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 14 | 18 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.2 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 15 | 19 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.1 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 16 | 20 | 1 | 0.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 17 | 22 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 18 | 23 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 19 | 25 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 20 | 26 | 1 | 0.1 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.files > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 21 | 27 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 22 | 28 | 4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.4 |  | WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 23 | 29 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.12 | 0.12 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 24 | 30 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 25 | 31 | 1 | 0.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.77 | 0.77 | 0.77 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan |
| p5_warm2_969s | 26 | 32 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_warm2_969s | 27 | 34 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | AQEShuffleRead |
| p5_warm2_969s | 28 | 35 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | Scan parquet  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_warm2_969s | 29 | 37 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 30 | 38 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 31 | 40 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 32 | 41 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.18 | 0.18 | 1.3 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 33 | 42 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.18 | 0.18 | 0.18 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan |
| p5_warm2_969s | 34 | 43 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_warm2_969s | 35 | 45 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | AQEShuffleRead |
| p5_warm2_969s | 36 | 46 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > InMemoryTableScan > Exchange |
| p5_warm2_969s | 37 | 48 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 38 | 49 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 39 | 51 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 40 | 52 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.11 | 0.11 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 41 | 53 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.14 | 0.14 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 42 | 54 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.16 | 0.16 | 0.16 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 43 | 55 | 303 | 177.9 | 22.6 | 0.0 | 7865.9 | 0.0 | 0.0 | 36.0 | 0.51 | 19.67 | 29.95 | 59.0 | 123.5 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| p5_warm2_969s | 44 | 57 | 200 | 411.3 | 0.0 | 7865.9 | 0.0 | 0.0 | 0.0 | 104.3 | 7.91 | 10.11 | 11.11 | 1.4 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| p5_warm2_969s | 45 | 59 | 200 | 89.5 | 5149.8 | 0.0 | 7477.2 | 0.0 | 0.0 | 12.9 | 1.71 | 2.31 | 3.63 | 2.1 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p5_warm2_969s | 46 | 62 | 22 | 238.7 | 0.0 | 7477.2 | 0.0 | 0.0 | 0.0 | 145.5 | 43.59 | 47.16 | 49.89 | 1.1 | 1.1 | AQEShuffleRead |
| p5_warm2_969s | 47 | 64 | 200 | 6.6 | 5149.8 | 0.0 | 0.0 | 0.0 | 0.0 | 1.2 | 0.14 | 0.26 | 0.51 | 3.5 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) |
| p5_warm2_969s | 48 | 67 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| p5_warm2_969s | 49 | 69 | 200 | 16.9 | 5149.8 | 0.0 | 0.3 | 0.0 | 0.0 | 9.3 | 0.33 | 0.51 | 0.57 | 1.7 | 1.0 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (2) |
| p5_warm2_969s | 50 | 70 | 187 | 36.0 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 3.1 | 0.38 | 0.58 | 1.72 | 4.5 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 51 | 74 | 1 | 0.2 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.23 | 0.23 | 0.23 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_warm2_969s | 52 | 78 | 1 | 0.1 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_warm2_969s | 53 | 83 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_warm2_969s | 54 | 84 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.21 | 0.21 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 55 | 85 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 56 | 86 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 57 | 87 | 187 | 12.2 | 53.9 | 0.0 | 43.3 | 0.0 | 0.0 | 2.9 | 0.22 | 0.52 | 0.9 | 4.0 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (3) > Exchange |
| p5_warm2_969s | 58 | 88 | 9 | 24.7 | 0.1 | 0.0 | 194.1 | 0.0 | 0.0 | 3.3 | 5.3 | 7.55 | 7.55 | 1.4 | 2.6 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| p5_warm2_969s | 59 | 91 | 5 | 34.4 | 0.0 | 237.4 | 0.0 | 1664.0 | 168.2 | 5.6 | 33.87 | 34.35 | 34.35 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal |
| p5_warm2_969s | 60 | 94 | 5 | 0.2 | 259.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.15 | 0.16 | 0.16 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm2_969s | 61 | 98 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| p5_warm2_969s | 62 | 102 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| p5_warm2_969s | 63 | 107 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > mapPartitionsInternal |
| p5_warm2_969s | 64 | 110 | 5 | 1.4 | 259.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 1.39 | 1.4 | 1.4 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm2_969s | 65 | 114 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 66 | 117 | 5 | 4.2 | 259.5 | 0.0 | 247.3 | 0.0 | 0.0 | 0.3 | 4.14 | 4.21 | 4.21 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm2_969s | 67 | 121 | 5 | 12.2 | 0.0 | 247.3 | 0.0 | 0.0 | 0.0 | 2.9 | 10.28 | 10.93 | 10.93 | 1.1 | 1.1 | AQEShuffleRead |
| p5_warm2_969s | 68 | 124 | 5 | 0.1 | 259.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm2_969s | 69 | 128 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| p5_warm2_969s | 70 | 129 | 8 | 1.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.49 | 0.55 | 0.55 | 1.1 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 71 | 132 | 5 | 1.4 | 259.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.45 | 0.52 | 0.52 | 1.2 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > Window > WholeStageCodegen (7) > mapPartitionsInternal > InMemoryTableS |
| p5_warm2_969s | 72 | 137 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_warm2_969s | 73 | 142 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| p5_warm2_969s | 74 | 148 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_warm2_969s | 75 | 149 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.18 | 0.18 | 0.18 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 76 | 150 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 77 | 151 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 78 | 152 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 79 | 153 | 1 | 0.1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 80 | 155 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 81 | 156 | 8 | 3.4 | 0.2 | 0.0 | 72.5 | 0.0 | 0.0 | 0.4 | 1.65 | 2.44 | 2.44 | 1.5 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (2) > Exchange |
| p5_warm2_969s | 82 | 157 | 1 | 3.1 | 0.1 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.24 | 0.24 | 0.24 | 1.0 | 1.0 | Scan csv  > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 83 | 160 | 4 | 2.5 | 0.0 | 72.6 | 0.0 | 0.0 | 0.0 | 0.0 | 2.49 | 2.51 | 2.51 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > WholeStageCodegen (5) > WholeStageCodegen (6) > mapPartitionsInternal |
| p5_warm2_969s | 84 | 161 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.15 | 0.15 | 0.15 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 85 | 163 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 86 | 164 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.13 | 0.13 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 87 | 166 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 88 | 167 | 4 | 0.2 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.14 | 0.15 | 0.15 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_warm2_969s | 89 | 168 | 4 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.26 | 0.3 | 0.3 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_warm2_969s | 90 | 169 | 8 | 2.7 | 0.2 | 0.0 | 51.9 | 0.0 | 0.0 | 0.6 | 1.14 | 1.54 | 1.54 | 1.3 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 91 | 171 | 1 | 1.9 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_warm2_969s | 92 | 173 | 1 | 1.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_warm2_969s | 93 | 175 | 4 | 0.6 | 0.0 | 51.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.63 | 0.63 | 0.63 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > Exchange |
| p5_warm2_969s | 94 | 178 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > Exchange |
| p5_warm2_969s | 95 | 179 | 1 | 0.7 | 0.0 | 0.0 | 17.9 | 0.0 | 0.0 | 0.0 | 0.67 | 0.67 | 0.67 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 96 | 181 | 4 | 0.9 | 0.0 | 17.9 | 16.8 | 0.0 | 0.0 | 0.1 | 0.84 | 0.85 | 0.85 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > MergeRows > Exchange |
| p5_warm2_969s | 97 | 184 | 1 | 0.9 | 0.0 | 16.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.84 | 0.84 | 0.84 | 1.0 | 1.0 | AQEShuffleRead |
| p5_warm2_969s | 98 | 185 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 99 | 186 | 4 | 0.1 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.12 | 0.13 | 0.13 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (2) > Exchange |
| p5_warm2_969s | 100 | 187 | 8 | 2.1 | 0.2 | 0.0 | 47.4 | 0.0 | 0.0 | 0.8 | 1.0 | 1.33 | 1.33 | 1.3 | 1.2 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 101 | 189 | 1 | 1.7 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_warm2_969s | 102 | 191 | 4 | 0.6 | 0.0 | 47.4 | 0.0 | 0.0 | 0.0 | 0.1 | 0.54 | 0.6 | 0.6 | 1.1 | 1.1 | AQEShuffleRead > WholeStageCodegen (3) > Exchange |
| p5_warm2_969s | 103 | 194 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (4) > mapPartitionsInternal |
| p5_warm2_969s | 104 | 195 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 105 | 196 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 106 | 197 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 107 | 198 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.events.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 108 | 199 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | BatchScan lake.kloudkart.order_lines.refs > WholeStageCodegen (1) > mapPartitionsInternal |
| p5_warm2_969s | 109 | 200 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 110 | 202 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 111 | 203 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 112 | 205 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > BroadcastExchange |
| p5_warm2_969s | 113 | 206 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (5) > WindowGroupLimit > Exchange |
| p5_warm2_969s | 114 | 207 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (6) > WindowGroupLimit > Exchange |
| p5_warm2_969s | 115 | 209 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (7) > WindowGroupLimit > Window > WholeStageCodegen (8) > Exchange |
| p5_warm2_969s | 116 | 212 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (9) > BroadcastExchange |
| p5_warm2_969s | 117 | 214 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.07 | 0.07 | 1.2 | 1.8 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 118 | 216 | 2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 119 | 219 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 120 | 221 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 121 | 224 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 122 | 225 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 123 | 226 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | BatchScan lake.kloudkart.products > WholeStageCodegen (2) > BroadcastExchange |
| p5_warm2_969s | 124 | 228 | 2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 125 | 229 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.09 | 0.09 | 1.2 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 126 | 230 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | 0.09 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 127 | 231 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.06 | 0.06 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 128 | 232 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.1 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 129 | 234 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 130 | 235 | 187 | 22.3 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 5.7 | 0.44 | 0.82 | 1.69 | 3.9 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (12) > Exchange |
| p5_warm2_969s | 131 | 236 | 187 | 42.8 | 5.6 | 0.0 | 0.0 | 0.0 | 0.0 | 4.7 | 0.41 | 0.63 | 1.62 | 4.0 | 1.5 | BatchScan lake.kloudkart.events > WholeStageCodegen (14) > Exchange |
| p5_warm2_969s | 132 | 237 | 8 | 45.3 | 1.2 | 0.0 | 2.4 | 0.0 | 0.0 | 0.6 | 1.25 | 1.59 | 1.59 | 1.3 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (15) > Exchange |
| p5_warm2_969s | 133 | 238 | 8 | 47.9 | 1.2 | 0.0 | 5.1 | 0.0 | 0.0 | 0.4 | 1.34 | 1.55 | 1.55 | 1.2 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (13) > Exchange |
| p5_warm2_969s | 134 | 240 | 1 | 25.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (16) > BroadcastExchange |
| p5_warm2_969s | 135 | 242 | 1 | 4.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (17) > BroadcastExchange |
| p5_warm2_969s | 136 | 244 | 2 | 2.5 | 0.0 | 2.4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.38 | 0.39 | 0.39 | 1.0 | 1.2 | AQEShuffleRead > WholeStageCodegen (18) > Exchange |
| p5_warm2_969s | 137 | 246 | 4 | 1.0 | 0.0 | 5.1 | 0.0 | 0.0 | 0.0 | 0.1 | 0.86 | 0.86 | 0.86 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (19) > Exchange |
| p5_warm2_969s | 138 | 249 | 1 | 0.8 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.1 | 0.13 | 0.13 | 0.13 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (20) > BroadcastExchange |
| p5_warm2_969s | 139 | 252 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (21) > BroadcastExchange |
| p5_warm2_969s | 140 | 255 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.17 | 0.17 | 0.17 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (22) > ObjectHashAggregate > Exchange |
| p5_warm2_969s | 141 | 257 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (23) > Exchange |
| p5_warm2_969s | 142 | 260 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > BroadcastExchange |
| p5_warm2_969s | 143 | 264 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > ObjectHashAggregate > BroadcastExchange |
| p5_warm2_969s | 144 | 266 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | 0.08 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal |
| p5_warm2_969s | 145 | 268 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| p5_warm2_969s | 146 | 271 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 147 | 273 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | 0.05 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| p5_warm2_969s | 148 | 275 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) |
| p5_warm2_969s | 149 | 277 | 2 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | BatchScan lake.kloudkart.promotions > WholeStageCodegen (10) > AQEShuffleRead > WholeStageCodegen (11) > WindowGroupLimit > Window > WholeStageCodegen (12) > Un |
| p5_warm2_969s | 150 | 280 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| p5_warm2_969s | 151 | 282 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| p5_warm2_969s | 152 | 284 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (24) > mapPartitionsInternal > InMemoryTableScan > Exchange |
| p5_warm2_969s | 153 | 287 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.15 | 0.15 | 0.15 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (1) |
| p5_warm2_969s | 154 | 288 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| p5_warm2_969s | 155 | 289 | 54 | 1.0 | 0.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.12 | 0.13 | 1.7 | 11.5 | BatchScan lake.kloudkart.run_log > WholeStageCodegen (1) > SortAggregate > Exchange |
| p5_warm2_969s | 156 | 291 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.07 | 0.07 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > SortAggregate > TakeOrderedAndProject |

## Settings recorded at application start

| setting | p4_warm1_889s | p5_proof_852s | p5_cold_1041s | p5_warm1_1126s | p5_warm2_969s |
|---|---|---|---|---|---|
| spark.sql.shuffle.partitions | (default) | (default) | (default) | (default) | (default) |
| spark.sql.adaptive.enabled | (default) | (default) | (default) | (default) | (default) |
| spark.sql.adaptive.coalescePartitions.enabled | (default) | (default) | (default) | (default) | (default) |
| spark.sql.adaptive.coalescePartitions.minPartitionSize | (default) | (default) | (default) | (default) | (default) |
| spark.sql.adaptive.advisoryPartitionSizeInBytes | (default) | (default) | (default) | (default) | (default) |
| spark.sql.adaptive.skewJoin.enabled | (default) | (default) | (default) | (default) | (default) |
| spark.sql.files.maxPartitionBytes | (default) | (default) | (default) | (default) | (default) |
| spark.sql.files.openCostInBytes | (default) | (default) | (default) | (default) | (default) |
| spark.sql.sources.parallelPartitionDiscovery.threshold | 100000 | 100000 | 100000 | 100000 | 100000 |
| spark.sql.autoBroadcastJoinThreshold | (default) | (default) | (default) | (default) | (default) |
| spark.driver.memory | 4g | 4g | 4g | 4g | 4g |
| spark.master | local[*] | local[*] | local[*] | local[*] | local[*] |
| spark.default.parallelism | (default) | (default) | (default) | (default) | (default) |

(default) = not set anywhere, so Spark's built-in default applies.
