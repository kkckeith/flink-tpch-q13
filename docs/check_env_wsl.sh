#!/usr/bin/env bash
# ============================================================
# MSBD6910 独立项目 —— WSL / Ubuntu 环境自检脚本
# 用法（在 Ubuntu 终端中）：
#   bash /mnt/e/course_file/ip/docs/check_env_wsl.sh
# 说明：只检查、不修改系统；[MISS] 项按提示手动安装后重跑。
# ============================================================

OK(){   printf '  [OK]   %s\n' "$*"; }
MISS(){ printf '  [MISS] %s\n' "$*"; }
WARN(){ printf '  [WARN] %s\n' "$*"; }

echo "============================================================"
echo " 1. 身份与系统"
echo "============================================================"
printf '  用户: %s\n' "$(whoami)"
if [ -r /etc/os-release ]; then
  . /etc/os-release
  printf '  系统: %s\n' "$PRETTY_NAME"
else
  MISS "无法读取 /etc/os-release"
fi
echo

echo "============================================================"
echo " 2. Java 运行时（在 WSL 内跑 Flink 必需）"
echo "============================================================"
if command -v java >/dev/null 2>&1; then
  java -version 2>&1 | sed 's/^/       /'
  OK "java 已安装"
else
  MISS "java 未安装 → sudo apt update && sudo apt install -y openjdk-17-jdk"
fi
if command -v javac >/dev/null 2>&1; then
  javac -version 2>&1 | sed 's/^/       /'
  OK "javac 已安装"
else
  MISS "javac 未安装 → sudo apt install -y openjdk-17-jdk"
fi
echo

echo "============================================================"
echo " 3. C/C++ 编译工具链（编译 TPC-H dbgen 必需）"
echo "============================================================"
for t in gcc g++ make; do
  if command -v "$t" >/dev/null 2>&1; then
    printf '       %s: %s\n' "$t" "$("$t" --version 2>&1 | head -1)"
    OK "$t 已安装"
  else
    MISS "$t 未安装 → sudo apt update && sudo apt install -y build-essential"
  fi
done
echo

echo "============================================================"
echo " 4. 辅助工具"
echo "============================================================"
for t in git curl unzip python3; do
  if command -v "$t" >/dev/null 2>&1; then
    printf '       %s: %s\n' "$t" "$("$t" --version 2>&1 | head -1)"
    OK "$t 已安装"
  else
    MISS "$t 未安装 → sudo apt install -y $t"
  fi
done
echo

echo "============================================================"
echo " 5. Windows 磁盘挂载（项目代码在 E 盘）"
echo "============================================================"
for d in /mnt/e /mnt/e/course_file /mnt/e/course_file/ip \
         /mnt/e/course_file/ip/code/flink-q13 \
         /mnt/e/course_file/flink-1.18.1; do
  if [ -e "$d" ]; then
    OK "$d 可访问"
  else
    MISS "$d 不存在"
  fi
done
echo

echo "============================================================"
echo " 6. Flink 启动脚本（本机只有 .sh，需在 WSL 中启动）"
echo "============================================================"
FLINK=/mnt/e/course_file/flink-1.18.1
if [ -x "$FLINK/bin/start-cluster.sh" ]; then
  OK "$FLINK/bin/start-cluster.sh 可执行"
elif [ -f "$FLINK/bin/start-cluster.sh" ]; then
  MISS "脚本存在但不可执行 → chmod +x $FLINK/bin/*.sh"
else
  MISS "未找到 $FLINK/bin/start-cluster.sh，请确认 Flink 解压路径"
fi
if [ -f "$FLINK/conf/flink-conf.yaml" ]; then
  OK "flink-conf.yaml 存在"
else
  MISS "flink-conf.yaml 缺失"
fi
echo

echo "============================================================"
echo " 7. 从 WSL 到 Windows MySQL 的连通性【可选】"
echo "============================================================"
GW=$(awk '/^nameserver/{print $2; exit}' /etc/resolv.conf 2>/dev/null)
if [ -n "$GW" ]; then
  printf '       Windows 侧网关: %s\n' "$GW"
  if (echo > "/dev/tcp/$GW/3306") >/dev/null 2>&1; then
    OK "$GW:3306 可连通"
  else
    MISS "$GW:3306 不通 → 检查 MySQL 是否监听 0.0.0.0 及 Windows 防火墙"
  fi
else
  WARN "无法从 /etc/resolv.conf 取得网关，跳过端口检测"
fi
echo

echo "============================================================"
echo " 检查完毕"
echo "============================================================"
echo " 判定标准：第 2/3/5/6 节无 [MISS] 即满足本项目环境要求。"
echo " 第 4 节 git/curl/unzip 为辅助项，非硬性要求。"
echo " 第 7 节为【可选】：当前架构下 Flink 读 update-log.csv，"
echo "   MySQL 对照由 Windows 侧 Python 脚本连 localhost 完成，"
echo "   Flink 不需要直连 MySQL；仅当将来要在 WSL 内直连时才需要。"
echo " 如有 [MISS]，按提示安装后重新运行："
echo "   bash /mnt/e/course_file/ip/docs/check_env_wsl.sh"
