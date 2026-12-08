#!/usr/bin/env bash
# ============================================================
# 生成 TPC-H 测试数据（SF=0.1）
# 用法：bash /mnt/e/course_file/ip/docs/gen_data.sh [SF]
#
# 输出：/mnt/e/course_file/ip/data/sf<SF>/*.tbl
# 项目只需 customer.tbl 与 orders.tbl，其余表一并生成便于将来扩展
# ============================================================
set -u

SF="${1:-0.1}"
DBGEN="$HOME/tpch-dbgen/dbgen"
DISTS="$HOME/tpch-dbgen/dists.dss"
OUT="/mnt/e/course_file/ip/data/sf${SF}"

if [ ! -x "$DBGEN" ]; then
  echo "[FAIL] 未找到 dbgen，请先运行：bash /mnt/e/course_file/ip/docs/build_dbgen.sh"
  exit 1
fi
if [ ! -f "$DISTS" ]; then
  echo "[FAIL] 未找到 dists.dss：$DISTS"
  exit 1
fi

mkdir -p "$OUT"
cd "$OUT" || exit 1

echo ">>> 生成 SF=${SF} 数据到 $OUT"
"$DBGEN" -b "$DISTS" -s "$SF" -f || {
  echo "[FAIL] dbgen 执行失败"
  exit 1
}

echo
echo ">>> 生成结果"
ls -lh ./*.tbl
echo
echo ">>> 关键表行数"
wc -l customer.tbl orders.tbl
echo
echo "完成。下一步生成两阶段更新日志："
echo "  python code/gen_update_log.py --customer data/sf${SF}/customer.tbl \\"
echo "         --orders data/sf${SF}/orders.tbl --out data/sf${SF}/update-log.csv"
