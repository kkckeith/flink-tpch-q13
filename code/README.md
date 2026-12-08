# 代码目录

## 结构

```
code/
├── gen_update_log.py          # TPC-H .tbl -> 两阶段 update 日志
└── flink-q13/                 # Maven 工程（Java 17 + Flink 1.18）
    ├── pom.xml
    ├── src/main/java/ip/q13/
    │   ├── Q13Job.java        # 主作业：算子1 计数 + 算子2 直方图
    │   └── UpdateEvent.java   # 统一事件（seq/op/table/custKey/orderKey/comment/ingestTs）
    └── target/flink-q13-0.1.0.jar
```

## Q13Job 拓扑

```
readTextFile(p=1) -> map(parse) -> filter -> keyBy(custKey)
    -> CustomerCount(p=N)   每个客户维护订单数 count[c]
    -> Histogram(p=1)       全局直方图 hist[c_count]
    -> DiscardingSink
```

算子 1 的一次订单变化会发出两条 delta：`(旧桶,-1)` 与 `(新桶,+1)`。
算子 2 维护 `hist`，桶归零即移除，与 SQL `GROUP BY` 只输出存在的桶一致。

## 参数

```bash
flink run -c ip.q13.Q13Job flink-q13-0.1.0.jar \
  --input <update-log.csv> \
  --outdir <输出目录> \
  --parallelism 1 \
  --checkpoints 90000,165000,240000 \
  --mode correctness        # correctness | perf
```

| 参数 | 说明 |
|---|---|
| `--parallelism` | 仅作用于算子 1；算子 2 固定为 1（保证直方图是全局视图） |
| `--checkpoints` | 这些 seq 处理完成后输出完整快照 |
| `--mode` | `correctness` 写 delta 与快照；`perf` 只统计不落盘 |

## 输出格式

`q13-p<N>-<mode>.csv`：

```
type,c_count,custdist,seq,latency_ms
D,3,17,42,0                 # delta：桶 3 当前值 17
SNAP_BEGIN,90000
S,3,17,90000                # 快照：每个桶一行
SNAP_END,90000
```

`metrics-p<N>-<mode>.txt`：并行度、delta 数、wall time、吞吐、平均/最小/最大延迟。

## 日志生成规则

| 阶段 | 内容 |
|---|---|
| Phase 1 | 全部 CUSTOMER 插入 + 按 `o_orderdate` 排序的前一半 ORDERS 插入 |
| Phase 2 | 后一半 ORDERS 插入，与最旧 ORDERS 删除**逐条交替**（对应 RF1/RF2） |

注释字段中的 `,` 会被替换为 `;`，避免破坏 CSV 解析；两侧（Flink / MySQL）读到的是同一份数据。
