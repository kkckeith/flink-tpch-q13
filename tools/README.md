# tools/ —— 第三方工具

## tpch-dbgen

TPC-H 数据生成器（dbgen / qgen）源码。

- 来源：https://github.com/electrum/tpch-dbgen （TPC-H 2.13 的社区镜像）
- 版本：master 分支，下载于 2026-11-24
- 原始归档：`tpch-dbgen.tar.gz`（保留用于校验/复现）
- 用途：生成 CUSTOMER / ORDERS 等 8 张表的 `.tbl` 测试数据

### 为什么不直接在 Windows 上编译

`makefile` 默认 `MACHINE = MAC`，且这份 2009 年的 C 代码在 gcc 14+ 下会因
C23 默认行为（隐式函数声明为错误）编译失败。因此统一在 WSL Ubuntu 中编译：

```bash
bash /mnt/e/course_file/ip/docs/build_dbgen.sh   # 编译
bash /mnt/e/course_file/ip/docs/gen_data.sh 0.1  # 生成 SF=0.1 数据
```

编译脚本会把源码复制到 `~/tpch-dbgen` 后用 gnu89 + `-fcommon` 构建，
不改动本目录下的原始文件。

### 本地补丁（必须保留）

`bm_utils.c` 的 `tbl_open()` 在目标文件不存在时，`stat()` 失败但没有初始化
`fstats`，随后 `S_ISFIFO(fstats.st_mode)` 读到栈上垃圾值，可能误判为管道，
进入 `open(path, O_CREAT)` 分支——该调用缺少 `mode` 参数，新版 glibc 会直接
`abort()`，报错：

```
*** invalid open64 call: O_CREAT or O_TMPFILE without mode ***: terminated
```

已做两处修改：

| 位置 | 修改 |
|---|---|
| `struct stat fstats;` | → `struct stat fstats = {0};`（消除未初始化读） |
| `open(..., O_CREAT)` | → `open(..., O_CREAT|O_TRUNC, 0666)`（补齐 mode） |

升级或重新下载源码后需要重新打补丁，否则 `gen_data.sh` 会失败。

### 使用声明

TPC-H 规范与 dbgen 的使用需遵守 TPC 的学术使用条款，报告中应注明数据来源
（TPC-H v3.0.1 / dbgen 2.13）。本项目仅用于课程独立项目的学术研究。
