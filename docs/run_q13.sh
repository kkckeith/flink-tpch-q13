#!/usr/bin/env bash
# ============================================================
# 在 WSL 中向 Flink 集群提交 Q13 作业
# 用法：
#   bash /mnt/e/course_file/ip/docs/run_q13.sh [parallelism] [mode]
# 例：
#   bash /mnt/e/course_file/ip/docs/run_q13.sh 1 correctness
#   bash /mnt/e/course_file/ip/docs/run_q13.sh 4 perf
# ============================================================
set -u

P="${1:-1}"
MODE="${2:-correctness}"

FLINK=/mnt/e/course_file/flink-1.18.1
JAR=/mnt/e/course_file/ip/code/flink-q13/target/flink-q13-0.1.0.jar
LOG=/mnt/e/course_file/ip/data/sf0.1/update-log.csv
OUT=/mnt/e/course_file/ip/experiments/checkpoints

[ -f "$JAR" ] || {
  echo "[FAIL] 未找到 jar：$JAR"
  echo "       请先构建：cd /mnt/e/course_file/ip/code/flink-q13 && mvn -DskipTests package"
  exit 1
}
[ -f "$LOG" ] || {
  echo "[FAIL] 未找到更新日志：$LOG"
  echo "       请先运行 gen_data.sh 并用 gen_update_log.py 生成日志"
  exit 1
}

# 集群存活检查
if ! curl -fs --max-time 3 http://localhost:8081/overview >/dev/null 2>&1; then
  echo "[WARN] Flink 集群未响应，尝试启动..."
  "$FLINK/bin/start-cluster.sh" || {
    echo "[FAIL] 集群启动失败，请检查 $FLINK/log/"
    exit 1
  }
  for _ in $(seq 1 30); do
    curl -fs --max-time 2 http://localhost:8081/overview >/dev/null 2>&1 && break
    sleep 1
  done
fi

# 按日志结构推导检查点：Phase1 结束、Phase2 中点、流结束
TOTAL=$(awk 'END{print NR}' "$LOG")
P1=$(awk -F, '$2=="-"{print NR-1; exit}' "$LOG")
P1="${P1:-$TOTAL}"
MID=$(( P1 + (TOTAL - P1) / 2 ))
CPS="$P1,$MID,$TOTAL"

mkdir -p "$OUT"

echo "并行度=$P  模式=$MODE"
echo "日志行数=$TOTAL  Phase1结束=$P1  检查点=$CPS"
echo "提交作业..."

"$FLINK/bin/flink" run -c ip.q13.Q13Job "$JAR" \
  --input "$LOG" \
  --outdir "$OUT" \
  --parallelism "$P" \
  --checkpoints "$CPS" \
  --mode "$MODE"

echo
echo "完成。输出目录：$OUT"
ls -lh "$OUT" 2>/dev/null | tail -n +2
