# 环境记录（边搭建边填）

- 日期：2026-11-12（2026-11-24 复核更新）
- Windows 版本：Windows 11 (10.0, amd64)，Build 26200，Home 中文版
- CPU / 内存 / 磁盘：AMD64 Family 25 Model 80 ~3.2GHz，1 物理 CPU；物理内存 16,236 MB（检查时可用仅 2,817 MB）；页面文件在 `E:\pagefile.sys`
- Java：openjdk 17.0.21 Temurin-17.0.21+9（`C:\Program Files\Eclipse Adoptium\jdk-17.0.21.9-hotspot`）✅ 已验证
- Maven：Apache Maven 3.9.16（`D:\maven\apache-maven-3.9.16`）✅ 已验证
- WSL：Ubuntu 26.04.1 LTS，默认版本 2，用户 `lenovo` ✅ 可登录
- Flink：1.18.1，`E:\course_file\flink-1.18.1` ✅ 已解压，仅含 `.sh`（无 `.bat`），须在 WSL 内启动
- MySQL：8.0.35（`D:\mysql-8.0.35-winx64\bin\mysql.exe`）待建库验证
- dbgen：待在 WSL/Ubuntu 编译（步骤5），SF=0.1 起步
- Python：3.11.7（用于数据生成与比对脚本）

## 2026-11-24 环境复核

Windows 侧实测（已通过）：
- Java 17.0.21 Temurin ✅（`JAVA_HOME=C:\Program Files\Eclipse Adoptium\jdk-17.0.21.9-hotspot`）
- Maven 3.9.16 ✅（Java 17 runtime）
- MySQL 8.0.35 安装路径存在 ✅（`D:\mysql-8.0.35-winx64\bin\mysql.exe`）；服务/建库待验证
- Flink 1.18.1 ✅（`E:\course_file\flink-1.18.1\bin\start-cluster.sh` 存在，无 .bat，需在 WSL 启动）
- Python 3.11.7 ✅

WSL 侧：用户已修复"灾难性故障"，可打开 Ubuntu 并创建/登录 `lenovo` 用户。
当前 Agent 运行环境禁止调用 `wsl.exe`（程序黑名单），WSL 内部状态由用户执行
`docs/check_env_wsl.sh` 采集，结果见下一节。

## 2026-11-24 WSL 实测结果（check_env_wsl.sh 输出）

- 用户：`lenovo`；系统：Ubuntu 26.04.1 LTS
- ✅ `/mnt/e`、`/mnt/e/course_file/ip`、Flink 目录全部可访问
- ✅ `bin/start-cluster.sh` 可执行，`conf/flink-conf.yaml` 存在
- ✅ git 2.53.0、curl 8.18.0、python3 3.14.4
- ❌ JDK / javac 未安装（跑 Flink 必需）
- ❌ gcc / g++ / make 未安装（编译 dbgen 必需）
- ❌ unzip 未安装（辅助）
- ⚠️ WSL→Windows 3306 不通（`10.255.255.254`）；但当前架构下 Python 对照脚本在 Windows 侧连 localhost，**不影响**
- ⚠️ 启动告警："检测到 localhost 代理配置，但未镜像到 WSL"——apt 可能受代理影响
- ⚠️ 物理内存可用仅约 2.8 GB，Flink 启动前需配置 WSL 内存上限
- 待执行：`bash /mnt/e/course_file/ip/docs/setup_wsl.sh` 补齐依赖

## 2026-11-24 apt 源问题与处理

执行 `setup_wsl.sh` 时 `apt update` 卡在 `Connecting to archive.ubuntu.com`（0%）；
同时 `security.ubuntu.com` 可正常下载，说明**并非全断网，而是 archive 主机被代理/网络拦截**。
- 现象：`Get:1..14 http://security.ubuntu.com/...` 正常，随后 `0% [Connecting to archive.ubuntu.com]` 挂起
- 处理：`docs/fix_apt_mirror.sh` —— 自动测速国内镜像（阿里/清华/中科大/华为），备份并改写 `/etc/apt/sources.list.d/ubuntu.sources`，再刷新索引
- 回滚：脚本会打印 `sudo cp <源文件>.bak.<时间戳> <源文件>`
- 版本信息：Ubuntu 26.04 LTS，代号 `resolute`（源自 `resolute-security` 套件名）

## 2026-11-24 依赖安装完成

换源后 `setup_wsl.sh` 安装成功，`check_env_wsl.sh` 第 2/3 节全部 `[OK]`：

| 组件 | 版本 | 用途 |
|---|---|---|
| OpenJDK | 17.0.21.1+2-1-26.04.1-Ubuntu | 在 WSL 内运行 Flink |
| javac | 17.0.21.1 | — |
| gcc | 15.2.0 | 编译 dbgen |
| g++ | 15.2.0 | — |
| make | GNU Make 4.4.1 | 编译 dbgen |
| unzip | 已装 | 辅助 |

其他确认项：
- `.wslconfig` 已配置：`memory=6GB`、`processors=4`、`swap=4GB`
- Windows MySQL 服务名 `mysql`，状态 **Running**，`127.0.0.1:3306` 已监听
- 第 7 节 WSL→Windows 3306 仍不通，属预期（架构上不需要）

## 2026-11-24 工具与源码

- TPC-H dbgen 源码已放入 `tools/tpch-dbgen-master/`（来源 `github.com/electrum/tpch-dbgen`，TPC-H 2.13 镜像，下载于 2026-11-24）
- 原始归档：`tools/tpch-dbgen.tar.gz`
- 注意：源码 `makefile` 默认 `MACHINE = MAC`，且 gcc 15 默认 gnu23 会判定老代码报错；
  统一用 `docs/build_dbgen.sh` 在 WSL 内以 `-std=gnu89 -fcommon` 构建，不改原始文件


## 2026-11-24 Flink 集群配置调整

`flink-1.18.1/conf/flink-conf.yaml` 改动（原文件备份为 `flink-conf.yaml.bak.20261124`）：

| 配置项 | 原值 | 新值 | 原因 |
|---|---|---|---|
| `taskmanager.numberOfTaskSlots` | 1 | 8 | 默认 1 个 slot 时，作业并行度 >1 直接抛 `NoResourceAvailableException` |

其余保持默认：`jobmanager.memory.process.size: 1600m`、
`taskmanager.memory.process.size: 1728m`、`parallelism.default: 1`。

改后必须重启集群（`stop-cluster.sh` → `start-cluster.sh` / `run_q13.sh` 自动拉起）才生效。

注意：WSL 限 4 个 vCPU（`.wslconfig` 中 `processors=4`），
并行度超过 4 属于 CPU 超订，p=8 的数据只作为"超订后收益衰减"的参考点。
