# 运行与实验记录（每次运行追加一行/一段）

模板：`| 日期 | 阶段 | 输入日志hash | 并行度/SF | 命令 | 结果(耗时/吞吐/检查点) | 输出路径 | 备注/问题 |`

| 日期 | 阶段 | 输入 | 配置 | 结果 | 输出 | 备注 |
|---|---|---|---|---|---|---|
| | 环境 | | | | `docs/env.md` | Java1.8需升级17、缺Maven |
| 2026-11-24 | 环境自检 | `docs/check_env_wsl.sh` | Ubuntu 26.04.1 LTS / 用户 lenovo | Windows 侧全通过；WSL 缺 JDK、gcc/g++/make、unzip | `docs/env.md` | 有 localhost 代理未镜像告警；可用内存仅 2.8G；/mnt/e 挂载正常 |
| 2026-11-24 | 环境搭建 | `docs/setup_wsl.sh` | Ubuntu 26.04 resolute | 失败：apt 卡在 archive.ubuntu.com | `docs/env.md` | security 源正常、archive 被拦；改用 `fix_apt_mirror.sh` 换国内镜像 |
| 2026-11-24 | 环境搭建 | `docs/fix_apt_mirror.sh` + `setup_wsl.sh` | 同上 | 成功：JDK17.0.21.1 / gcc15.2 / make4.4.1 / unzip | `docs/env.md` | 自检第 2/3 节全 OK |
| 2026-11-24 | 工具准备 | `tools/tpch-dbgen-master` | dbgen 2.13 | 源码就位（未编译） | `tools/` | makefile 默认 MACHINE=MAC，需在 WSL 用 gnu89 构建 |
| 2026-11-24 | 代码修复 | `code/gen_update_log.py` | 合成数据 3 customer / 4 orders | 通过：注释取 p[8]、按 orderdate 排序、Phase2 交替增删 | `/tmp/q13smoke` | 修掉 p[7]（O_SHIPPRIORITY）误当注释的致命 bug |
| 2026-11-24 | 作业实现 | `Q13Job.java` v2 | Flink 1.18.1 / Java 17 | 编译成功，产物 12.4 KB 瘦 jar | `code/flink-q13/target/` | 新增：检查点快照、吞吐/延迟统计、并行度与 mode 参数 |
| 2026-11-24 | 算法验证 | 随机 200 客户 / 1200 订单 | 复刻算子逻辑 vs 暴力 Q13 | 3 个检查点全部一致，custdist 求和=客户数 | 临时脚本 | 验证左外连接"零订单客户保留"语义正确 |
| 2026-11-24 | 缺陷修复 | `Q13Job.CustomerCountProcess` | — | 修复：检查点事件无 delta 时栅栏不发送→漏快照 | — | 改为栅栏无条件发送 |
| 2026-11-24 | 环境补全 | pip | Python 3.11.7 | mysql-connector-python 26.10.0 安装成功 | — | 首次直连 PyPI 失败，改用清华镜像 |
| 2026-11-24 | dbgen 构建 | `docs/build_dbgen.sh` | gcc 15.2 / Ubuntu 26.04 | 编译成功（dbgen 2.14.0） | `~/tpch-dbgen/dbgen` | gnu89 + -fcommon 包装器生效 |
| 2026-11-24 | 数据生成 | `docs/gen_data.sh` | SF=0.1 | **失败**：`invalid open64 call: O_CREAT ... without mode`，进程 Aborted | `data/sf0.1/` | glibc 新版校验触发；仅生成 customer/supplier 两个表 |
| 2026-11-24 | 缺陷修复 | `tools/tpch-dbgen-master/bm_utils.c` | — | 修复：`struct stat fstats = {0}` + `open(...,0666)` | — | 根因：stat 失败后 fstats 未初始化，误判 S_ISFIFO |
| 2026-11-24 | 数据生成 | `docs/gen_data.sh` | SF=0.1 | **成功**：8 张表全部生成，customer 15000 / orders 150000，共 103 MB | `data/sf0.1/` | 补丁生效，见上一条 |
| 2026-11-24 | 日志生成 | `code/gen_update_log.py` | SF=0.1 / 15000 客户 150000 订单 | 240000 事件（Phase1 90000 全插入 + Phase2 150000 交替增删），耗时 1.45 s | `data/sf0.1/update-log.csv` | 事件分布 15000 `+,CUSTOMER` / 150000 `+,ORDERS` / 75000 `-,ORDERS` |
| 2026-11-24 | 日志自洽性校验 | 独立脚本 vs `customer.tbl`+`orders.tbl` | 回放 240000 事件 | PASS：0 错误、0 孤儿订单、终态 15000 客户/75000 订单 | 临时脚本 | 直方图 23 桶、校验和 74153；`special...requests` 命中 1682/150000=1.12% |
| 2026-11-24 | MySQL 基准 | `verify/replay.py` | MySQL 8.0.35 / tpch_q13 | 重放 240000 事件耗时 61.5 s，导出 3 个检查点 | `experiments/checkpoints/mysql-seq*.csv` | 修复：原脚本不清表导致重跑主键冲突；改为 TRUNCATE + 关闭外键检查 |
| 2026-11-24 | 交叉验证 | MySQL 终态 vs 独立 Python 基准 | 检查点 240000 | **完全一致**：23 桶、15000 客户，逐桶数值相同 | 同上 | 两条独立实现互证，日志与 SQL 语义均无误 |
| 2026-11-24 | Flink 正确性 | `docs/run_q13.sh 1 correctness` | Flink 1.18.1 / p=1 / SF=0.1 | 完成：459966 deltas，4 个快照（90001/165000/240000/终态），作业耗时 1076 ms | `experiments/checkpoints/q13-p1-correctness.csv` | 首次真实运行 |
| 2026-11-24 | delta 数校验 | 独立脚本从日志推导 | 240000 事件 | 理论 459966 = Flink 实测 459966 | — | 证明算子产出与日志语义严格对应 |
| 2026-11-24 | **正确性验收** | `verify/run_correctness.py` | 3 个检查点 | **全部 MATCH**：90001(25桶) / 165000(24桶) / 240000(23桶)；终态与独立基准一致，校验和 74153 | `experiments/checkpoints/correctness-summary.md` | Flink / MySQL / Python 三方一致 |
| 2026-11-24 | 并行实验失败 | `docs/run_perf.sh` | p=2 / p=4 | **失败**：`NoResourceAvailableException: Could not acquire the minimum required resources` | `experiments/perf/` | 根因：`taskmanager.numberOfTaskSlots: 1`，集群仅 1 个 slot |
| 2026-11-24 | 配置修复 | `flink-1.18.1/conf/flink-conf.yaml` | 槽位 1 → 8 | 已改（备份 `flink-conf.yaml.bak.20261124`） | — | 需 `stop-cluster.sh` 后重启才生效 |
| 2026-11-24 | 脚本修复 | `docs/run_perf.sh` | — | 修复：`wall_clock_ms=3656910929`（42 天）计时错误 | — | `date +%s%3N` 在本机 WSL 返回值错误，改用 python3 取 epoch 毫秒；同时加 REPS 多轮取中位数、slot 数自检、按 SF 分目录 |
| 2026-11-24 | 脚本修复 | `docs/run_perf.sh` | — | 修复：启动集群后立即读 `slots-total` 得到 0，误判为槽位不足 | — | `start-cluster.sh` 返回时 TaskManager 尚未注册，改为轮询等待最多 40 s 再判定 |
| 2026-11-24 | 性能实验 SF=0.1 | `docs/run_perf.sh 1 2 4` | 240000 事件 / 每档 3 轮 | p=1 1,373,033 / p=2 1,660,527 / p=4 1,803,788 delta·s⁻¹；加速比 1.21× / 1.31× | `experiments/perf/perf-summary-sf0.1.csv` | 端到端 3.5~4.0 s，计算窗口仅 0.3 s，固定开销占 85%+；p=1 CV=24.5% 说明规模过小 |
| 2026-11-24 | 脚本重构 | `code/gen_update_log.py` | — | 订单由 dict 改为四元组，内存降约 400 MB | — | 用 SF=0.1 重新生成后与原文件**逐字节一致**，确认无回归 |
| 2026-11-24 | 大数据集 | `data/sf1/` | SF=1 | customer 150000 / orders 1500000；日志 2,400,000 事件 / 178 MB，生成 8.8 s | `data/sf1/update-log.csv` | 自洽性 PASS：0 错误、0 孤儿、终态 150000 客户 / 750000 订单、27 桶 |
| 2026-11-24 | 回归断言 | 独立脚本 | SF=1 | 预期 Flink delta 总数 = **4,601,726** | — | 150000 + 2×(1483918 + 741945)，用于校验全量事件无遗漏 |
| 2026-11-24 | 分析工具 | `verify/analyze_perf.py` | — | 输出 markdown 表 + 双panel图（吞吐/加速比） | `experiments/perf/chart-sf0.1.png` | 计算离散度 CV、加速比、并行效率 |
| 2026-11-24 | 性能实验 SF=1 | `SF=1 docs/run_perf.sh 1 2 4` | 2400000 事件 / 每档 3 轮 | p=1 1,910,222 / p=2 2,165,518 / p=4 2,138,349 delta·s⁻¹；加速比 1.13× / **1.12×** | `experiments/perf/perf-summary-sf1.csv` | **吞吐在 p=2 封顶**，p=4 反而下降且延迟 1.18→1.77 ms；CV 0.1~0.7% 说明是硬上限 |
| 2026-11-24 | delta 不变量校验 | 9 轮 raw 指标 | SF=1 | 全部 9 轮 events_deltas = **4,601,726**，与理论值严格相等 | `experiments/perf/raw-sf1-*.txt` | 240 万事件无遗漏、无重复计数 |
| 2026-11-24 | Amdahl 分析 | 同上 | SF=1 | 反解串行占比：p=2 为 76%，p=4 为 86% | `verify/analyze_perf.py` | 定量说明扩展性受强制串行环节限制 |
| 2026-11-24 | 新增基准模式 | `Q13Job --mode source` | Flink 1.18.1 | 已编译（新增 CountingSink，只测 source→map 摄入速率） | `docs/run_bench_source.sh` | 用于区分"单线程 source"与"p=1 直方图"哪个是瓶颈 |
| 2026-11-24 | 摄入基准 | `docs/run_bench_source.sh` | SF=1 / 3 轮 | source→map 纯摄入 **1,401,051 事件/s**（窗口 1,713 ms），换算上限 2,686,355 delta·s⁻¹ | `experiments/perf/source-bench-sf1.csv` | 单线程 CSV 解析占 p=4 计算窗口的 80%，是硬天花板 |
| 2026-11-24 | 性能实验 SF=1（扩展档） | `SF=1 docs/run_perf.sh 1 2 4 8` | 2400000 事件 / 4 档 × 3 轮 | p=1 1,790,555 / p=2 2,122,567 / p=4 **2,155,375** / p=8 2,149,335 delta·s⁻¹；加速比 1.19/1.20/1.20× | `experiments/perf/perf-summary-sf1.csv` | p=4 封顶，p=8 超订（4 vCPU）吞吐回落、延迟 1.76→3.22 ms |
| 2026-11-24 | 可复现性 | 与上一轮 1/2/4 对比 | SF=1 | p=1 -6.3%、p=2 -2.0%、p=4 +0.8%，形态一致 | — | 两轮独立运行结论相同，p=2 封顶不是偶发 |
| 2026-11-24 | delta 不变量校验 | 12 轮 raw 指标 | SF=1 | 全部 12 轮 events_deltas = **4,601,726** | `experiments/perf/raw-sf1-*.txt` | 240 万事件无遗漏、无重复计数 |
| 2026-11-24 | 瓶颈归因 | `Q13Job --mode source` + 窗口分解 | SF=1 | 源上限占总窗口 80%；当前最好已达源上限 80.2%，剩余最大提升 24.6% | `experiments/perf/chart-bottleneck.png` | 定量证明"不是并行度不够，是串行链封顶" |
| 2026-11-24 | 分析结论 | `verify/analyze_perf.py` | SF=0.1 + SF=1 | 输出报告级分析文档 | `experiments/perf/perf-analysis.md` | 含实验设置、主结果、归因、讨论、future work |
| 2026-11-24 | 交付：最终报告 | `report/final-report.md` + `build_docx.py` | 全部实验数据 | 英文报告 6,035 词 / 16 张编号表 / 3 幅图，转 DOCX 285 KB | `report/final-report.docx` | 新增自绘拓扑图 `fig1-topology.png`；表格统一编号并与正文交叉引用对齐 |
| 2026-11-24 | 交付：工作概览 | `report/工作概览.md` | 同上 | 中文两页概览，6 表 2 图 | `report/工作概览.docx` | 供导师快速汇报，含"三个关键判断"与"踩过的坑" |
| 2026-11-24 | 交付：提交包 | `submission/` | 报告+概览+代码+验证+SQL+实验记录+dbgen 源码 | 211 文件 / 12 MB，压缩后 2.8 MB | `submission-2026-11-24.zip` | 含 `00-START-HERE.md` 索引与数据样例；未含 1.3 GB 生成数据（可一分钟重建） |
