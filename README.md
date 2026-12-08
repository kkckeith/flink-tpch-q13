# flink-tpch-q13

Continuous evaluation of **TPC-H Q13 (Customer Distribution)** over a stream of insertions and deletions, implemented as an Apache Flink DataStream job using only custom `ProcessFunction`s.

This is the artefact for the MSBD 6910 independent project *Real-Time Evaluation of TPC-H Q13 over Streaming Updates with Apache Flink* (HKUST, 2026 Fall).

## What the project does

Q13 is a **left outer join** followed by a **two-level `COUNT` aggregation**. Instead of re-running the query, the job maintains its answer incrementally: a keyed operator keeps a per-customer order count, a single-parallelism operator keeps the global histogram, and every state change is published as a retract/assert pair of `(bucket, ±1)` deltas, so the answer is valid after **every** update.

The outer join is encoded by one convention — *a customer enters bucket 0 the moment it is inserted* — which is why an unmatched customer survives to the final result with `c_count = 0`.

## Results

Correctness is checked against two independent implementations (a MySQL replay of the same event sequence, and a brute-force Python oracle over the raw `.tbl` files). All three agree bucket-for-bucket at three checkpoints.

| p | Throughput (delta/s) | Speedup | Latency (ms) | Compute window (ms) |
|---|---|---|---|---|
| 1 | 1,790,555 | 1.00× | 3.89 | 2,570 |
| 2 | 2,122,567 | 1.19× | **1.16** | 2,168 |
| 4 | **2,155,375** | 1.20× | 1.76 | 2,135 |
| 8 | 2,149,335 | 1.20× | 3.22 | 2,141 |

SF = 1 (2.4 M update events, 4,601,726 deltas), median of three runs, 4 vCPU.

Throughput saturates at parallelism 2. A dedicated ingestion-only benchmark (`--mode source`) shows why: single-threaded parsing consumes **80 %** of the compute window and caps the pipeline at **2.69 M deltas/s**, leaving at most 24.6 % headroom for any downstream optimisation.

## Repository layout

```
code/
  flink-q13/            Maven project (Flink 1.18.1, Java 17)
    src/main/java/ip/q13/
      Q13Job.java       all operators, metrics, CLI
      UpdateEvent.java  POJO for one update event
  gen_update_log.py     .tbl -> two-phase update log
verify/
  replay.py             replay a log on MySQL, snapshot at checkpoints
  extract_snapshot.py   Flink output -> per-checkpoint histograms
  compare.py            bucket-wise comparison
  run_correctness.py    orchestrates the three verification steps
  analyze_perf.py       performance tables, charts, bottleneck attribution
mysql/
  schema.sql            minimal schema for the reference database
  q13.sql               canonical Q13 SQL
docs/
  setup_wsl.sh          JDK 17, build tools, unzip
  build_dbgen.sh        compile TPC-H dbgen 2.14.0
  gen_data.sh           generate base tables at a given scale factor
  run_q13.sh            run the job in correctness mode
  run_perf.sh           throughput / latency sweep
  run_bench_source.sh   ingestion-only micro-benchmark
  env.md, runbook.md    environment notes and operating procedure
experiments/
  perf/                 raw metrics, summaries, charts, analysis
  checkpoints/          per-checkpoint histograms and comparison summary
  run-log.md            chronological log, including failed attempts
report/
  final-report.md       report source
  figs/                 figures used in the report
  build_report.py       Markdown -> DOCX renderer
  build_appendix.py     signed meeting record -> appendix
```

## Quick start

Requires Linux or WSL 2, JDK 17, Maven, Python 3.11, and MySQL 8 (only for the reference replay).

```bash
# 1. environment and TPC-H generator
bash docs/setup_wsl.sh
bash docs/build_dbgen.sh
bash docs/gen_data.sh 1              # SF = 1 -> data/sf1/*.tbl

# 2. workload: two-phase update log (2,400,000 events, 178 MB)
python code/gen_update_log.py \
  --customer data/sf1/customer.tbl --orders data/sf1/orders.tbl \
  --out data/sf1/update-log.csv

# 3. build and run
cd code/flink-q13 && mvn -q package && cd ../..
flink run -c ip.q13.Q13Job code/flink-q13/target/flink-q13-0.1.0.jar \
  --input data/sf1/update-log.csv --outdir /tmp/out \
  --parallelism 1 --checkpoints 90001,165000,240000 --mode correctness

# 4. verify against MySQL and the oracle
python verify/run_correctness.py --log data/sf1/update-log.csv \
  --flink /tmp/out/deltas.csv --outdir /tmp/checkpoints

# 5. performance sweep
SF=1 bash docs/run_perf.sh 1 2 4 8
bash docs/run_bench_source.sh
```

## Job options

| Option | Meaning |
|---|---|
| `--input` | update log (CSV, one event per line) |
| `--outdir` | output directory for deltas and snapshots |
| `--parallelism` | parallelism of the keyed stage |
| `--checkpoints` | comma-separated `seq` values at which to dump a snapshot (sound only at parallelism 1) |
| `--mode` | `correctness` (log every delta + snapshots), `perf` (metrics only), `source` (ingestion-only benchmark) |

## Notes

- The 1.4 GB generated data set is **not** committed; `docs/gen_data.sh` rebuilds it in about a minute.
- Raw per-delta logs (`experiments/checkpoints/*.csv`, 8 MB) are regenerable and excluded; summaries and per-checkpoint histograms are included.
- The signed meeting record is submitted with the report and is not part of this repository.

## Reference

Q. Wang, C. Zhang, D. Alsayed, K. Yi, B. Wu, F. Li, C. Zhan. *Cquirrel: Continuous Query Processing over Acyclic Relational Schemas.* PVLDB 14(12), 2021.
