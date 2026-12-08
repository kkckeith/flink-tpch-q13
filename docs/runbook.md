# 运行手册（Runbook）

> 本文件是执行层的操作说明：按顺序复制命令即可跑通一遍 Q13 的完整验证。
> 环境记录见 `docs/env.md`，实际运行结果见 `experiments/run-log.md`。

## 0. 目录约定

| 路径 | 作用 | 归属 |
|---|---|---|
| `file/` | Proposal、TPC-H 规范、Cquirrel 论文、任务清单（只读输入） | 文档 |
| `docs/` | 环境记录、运行手册、各类安装/启动脚本 | 文档 |
| `code/` | Flink 作业源码（Maven 工程）与日志生成脚本 | 代码 |
| `data/` | dbgen 原始数据与两阶段更新日志 | 数据 |
| `tools/` | 第三方工具源码（tpch-dbgen） | 工具 |
| `mysql/` | 建表 SQL 与 Q13 查询 | 代码 |
| `verify/` | MySQL 重放、快照提取、比对脚本 | 代码 |
| `experiments/` | 运行日志、各检查点输出与汇总报告 | 记录 |

## 1. 一次性准备（已完成）

| 步骤 | 命令 | 状态 |
|---|---|---|
| WSL 依赖 | `bash docs/setup_wsl.sh`（网络不通时先 `docs/fix_apt_mirror.sh`） | ✅ |
| 编译 dbgen | `bash docs/build_dbgen.sh` | ✅ |
| 生成数据 | `bash docs/gen_data.sh 0.1` 与 `... 1` | ✅ SF=0.1 103 MB / SF=1 1.04 GB |
| 编译作业 | `mvn -DskipTests package`（目录 `code/flink-q13`） | ✅ |
| Python 驱动 | `python -m pip install mysql-connector-python` | ✅ |
| MySQL 建库 | `mysql -u root -p < mysql/schema.sql` | ✅ `tpch_q13` 空表就绪 |
| 更新日志 | `python code/gen_update_log.py ...` | ✅ SF=0.1 240,000 / SF=1 2,400,000 事件 |
| MySQL 基准 | `python verify/replay.py ...` | ✅ 61.5 s，3 个检查点 |
| Flink 正确性 | `bash docs/run_q13.sh 1 correctness` | ✅ 3 检查点全部 MATCH |
| 摄入基准 | `bash docs/run_bench_source.sh` | ✅ 1,401,051 ev/s |
| Flink 性能 | `SF=1 bash docs/run_perf.sh 1 2 4 8` | ✅ p=1/2/4/8，每档 3 轮 |
| 性能分析 | `python verify/analyze_perf.py --chart ... --bottleneck ...` | ✅ 表 + 两张图 + 分析文档 |

## 2. 生成两阶段更新日志

```powershell
cd E:\course_file\ip
python code\gen_update_log.py `
  --customer data\sf0.1\customer.tbl `
  --orders   data\sf0.1\orders.tbl `
  --out      data\sf0.1\update-log.csv
```

SF=0.1 实际：15,000 客户 + 150,000 订单，
日志 **240,000** 行（Phase1 90,000 全插入；Phase2 150,000 = 75,000 插入 + 75,000 删除）。

事件分布可直接核对：

```bash
awk -F, '{print $2","$3}' data/sf0.1/update-log.csv | sort | uniq -c
# 15000 +,CUSTOMER   150000 +,ORDERS   75000 -,ORDERS
```

## 3. 启动 Flink 并提交作业

```bash
# 启动集群（只需一次）
cd /mnt/e/course_file/flink-1.18.1
./bin/start-cluster.sh

# Web UI: http://localhost:8081

# 提交作业
bash /mnt/e/course_file/ip/docs/run_q13.sh 1 correctness
```

`run_q13.sh` 会自动按日志结构推导三个检查点（Phase1 结束、Phase2 中点、流结束），
输出写入 `experiments/checkpoints/`。

| 参数 | 说明 |
|---|---|
| `parallelism` | 算子 1 的并行度；检查点快照仅在 `1` 时有效 |
| `mode` | `correctness` 写 delta+快照；`perf` 只统计吞吐/延迟 |

## 4. 正确性验证

```powershell
cd E:\course_file\ip
$env:Q13_MYSQL_PASSWORD="你的root密码"
python verify\run_correctness.py `
  --log    data\sf0.1\update-log.csv `
  --flink  experiments\checkpoints\q13-p1-correctness.csv `
  --outdir experiments\checkpoints
```

流程：提取 Flink 快照 → MySQL 重放同一日志 → 逐检查点比对 → 生成
`experiments/checkpoints/correctness-summary.md`。

`replay.py` 每次运行会先 `TRUNCATE ORDERS / CUSTOMER`（并临时关闭外键检查），
所以可以反复执行而不会主键冲突。若想保留表内数据，加 `--keep-tables`。

## 5. 并行度实验

**前提：集群 slot 总数必须 ≥ 最大并行度**，否则作业直接抛
`NoResourceAvailableException: Could not acquire the minimum required resources`。
本项目已把 `flink-conf.yaml` 的 `taskmanager.numberOfTaskSlots` 从 1 改为 **8**。
改完必须**重启集群**才生效：

```bash
/mnt/e/course_file/flink-1.18.1/bin/stop-cluster.sh
```

然后：

```bash
bash /mnt/e/course_file/ip/docs/run_perf.sh                 # 并行度 1 2 4，每档 3 轮
bash /mnt/e/course_file/ip/docs/run_perf.sh 1 2 4 8         # 含 p=8（4 核，会超订）
REPS=5 bash /mnt/e/course_file/ip/docs/run_perf.sh 1 2      # 自定义轮数
SF=0.5 bash /mnt/e/course_file/ip/docs/run_perf.sh 1 2 4    # 其他 SF
```

**不要**直接用 `run_q13.sh $p perf` 做性能对比：它从 `/mnt/e` 读数据，
drvfs 的 I/O 开销会掩盖算子的真实扩展性。`run_perf.sh` 会先把日志和 jar
复制到 `~/q13-run`（WSL 原生 ext4），输出也在本地。

脚本会做四件事：slot 数自检（不够就报错并给修复命令）、按并行度×轮次
重复运行、结果写入 `experiments/perf/perf-summary-sf<SF>.csv`、末尾打印中位数。

**为什么要多轮取中位数**：SF=0.1 单轮作业仅约 0.5~1 s，单次测量受 JVM 预热
影响极大，单点数值不可信。用 `REPS` 控制轮数。

### 分析结果

```bash
python verify/analyze_perf.py                              # 所有 SF 的汇总表
python verify/analyze_perf.py --chart experiments/perf/p.png  # 附带曲线图
python verify/analyze_perf.py --bottleneck experiments/perf/b.png  # 源上限归因图
```

`--bottleneck` 需要先跑过 `run_bench_source.sh`（读取 `source-bench-sf<SF>.csv`，
并从 `raw-sf<SF>-p*-r*.txt` 取作业内计算窗口），画的是"计算窗口按
source 下限 + 其余开销堆叠"与"延迟随并行度"两张子图。

输出吞吐中位数、离散度 CV、加速比、并行效率，并强调一点：
**吞吐只统计"首个 delta 到流结束"的计算窗口**，端到端 wall clock 还包含
JVM 启动与作业提交，两者差值就是固定开销。数据规模小的时候这部分占比极高，
会让加速比看起来很差——这不是算子的问题，是测量窗口太短。

SF=0.1 实测（240k 事件，每档 3 轮）：

| p | 吞吐中位数 (delta/s) | CV | 加速比 | 并行效率 | 端到端 (ms) |
|---|---|---|---|---|---|
| 1 | 1,373,033 | 24.5% | 1.00× | 100% | 4,040 |
| 2 | 1,660,527 | 4.7% | 1.21× | 60% | 3,551 |
| 4 | 1,803,788 | 8.0% | 1.31× | 33% | 3,512 |

端到端约 3.5~4.0 s，而计算窗口只有 255~335 ms，固定开销占 **92%**。
所以性能章节以 **SF=1（240 万事件）** 为准。

SF=1 实测（240 万事件 / 4,601,726 delta，4 档 × 3 轮，2026-11-24 最终版）：

| p | 吞吐中位数 (delta/s) | CV | 加速比 | 并行效率 | Amdahl 串行占比 | 平均延迟 (ms) | 计算窗 (ms) | 占源上限 |
|---|---|---|---|---|---|---|---|---|
| 1 | 1,790,555 | 4.7% | 1.00× | 100% | — | 3.89 | 2,570 | 66.7% |
| 2 | 2,122,567 | 1.3% | 1.19× | 59% | 69% | 1.16 | 2,168 | 79.0% |
| 4 | 2,155,375 | 0.2% | 1.20× | 30% | 77% | 1.76 | 2,135 | 80.2% |
| 8 | 2,149,335 | 3.5% | 1.20× | 15% | 81% | 3.22 | 2,141 | 80.0% |

**吞吐在 p=2 后封顶，p=4 仅再挀 1.5%，p=8 超订（4 vCPU）反而回落、
延迟涨 83%**。CV 只有 0.2%~4.7%，说明是硬性上限而非噪声。
完整分析见 `experiments/perf/perf-analysis.md`。

### 定位串行瓶颈：纯摄入基准

```bash
bash /mnt/e/course_file/ip/docs/run_bench_source.sh        # 默认 SF=1，3 轮
```

只跑 `source -> map -> 计数 sink`，量出纯"读取+解析"速率。实测：

| 指标 | 中位数（3 轮） |
|---|---|
| 纯摄入速率 | **1,401,051 事件/s** |
| 纯摄入窗口（240 万事件） | 1,713 ms |
| 换算 delta 上限（×1.9174） | **2,686,355 delta/s** |

判读结论：主链路 p=2/p=4 平台值约 2.15M delta/s（即约 1.12M 事件/s），
**已达源上限的 80%**；源窗口 1,713 ms 占 p=4 计算窗口 2,135 ms 的 **80%**。
所以瓶颈在**单线程 source**，并且下游即使做到零开销，最多也只能再提升 24.6%。

这两个环节都是**设计上的强制串行**，不是实现缺陷：
source 要保证客户先于其订单到达、删除能定位到原桶；
直方图要给出完整全局视图，天然不可分割。
要突破只能改架构（分区摄入 + 每分区局部直方图 + 末态归并），
属报告的 future work。

## 6. 已验证的基线数据（SF=0.1，可用于回归核对）

终态 Q13 直方图（23 个桶，合计 15,000 客户，校验和 Σ(c_count×custdist)=74,153）：

| c_count | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 11 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| custdist | 5035 | 171 | 444 | 744 | 1033 | 1110 | 1074 | 944 | 896 | 801 | 660 | 583 |

| c_count | 12 | 13 | 14 | 15 | 16 | 17 | 18 | 19 | 20 | 21 | 23 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| custdist | 470 | 359 | 259 | 145 | 118 | 86 | 38 | 16 | 8 | 3 | 3 |

该值由三条独立路径产出且完全相同：MySQL 重放 `update-log.csv`、
Python 直接从 `.tbl` 推导、Flink 作业实际运行。**三方一致，正确性已验收。**

检查点位置：`90001`（Phase2 第一个插入，此前尚无任何删除）、`165000`（Phase2 中点）、
`240000`（流结束），另有一份流结束终态快照（内部标记 `seq=-1`，与 240000 内容相同）。
各点桶数分别为 25 / 24 / 23。

Flink 侧 delta 总数 = **459,966**，与日志推导值严格相等：
`15000`（客户插入）+ `2×(148318 可计数插入 + 74165 可计数删除)`。
改动算子逻辑后用这个数字做快速回归，不一致就说明有事件被漏算或重复算。

## 7. 关键约束

0. **集群 slot 数 ≥ 并行度**：`taskmanager.numberOfTaskSlots` 默认 1，
   直接跑 p>1 会因拿不到 slot 失败。本项目已改为 8，改后需重启集群。
1. **检查点快照必须 `parallelism=1`**：并行度 >1 时上游多个 subtask 会打乱 seq 顺序，
   快照可能早于同 seq 的其余 delta 完成。并行度 >1 只输出流结束的终态快照。
2. **客户必须先于其订单到达**：当前实现依赖日志顺序保证；乱序场景需加 `MapState` 缓冲。
3. **读 `/mnt/e` 会显著拖慢 I/O**：吞吐实验建议把日志复制到 WSL 原生盘后再跑，
   否则测到的是跨文件系统开销而非算子开销。
4. **删除事件必须携带完整字段**（`o_custkey` + `o_comment`），否则无法定位原桶。
