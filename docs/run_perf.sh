#!/usr/bin/env bash
# ============================================================
# Q13 并行度性能实验（在 WSL 中运行）
#
# 三个设计要点：
# 1) 数据放 WSL 原生盘（~/q13-run）。/mnt/e 是 drvfs 跨文件系统挂载，
#    读写比原生 ext4 慢 5~10 倍，直接读会让 I/O 开销掩盖算子的扩展性。
# 2) 每个并行度重复 REPS 轮，取中位数。SF=0.1 单轮仅约 0.5 s，
#    单次测量受 JVM 预热影响极大，必须重复。
# 3) 端到端耗时用 python3 取 epoch 毫秒，不用 date +%s%3N
#    （该格式在本机 WSL 上返回错误值）。
#
# 用法：
#   bash /mnt/e/course_file/ip/docs/run_perf.sh              # 并行度 1 2 4，每档 3 轮
#   bash /mnt/e/course_file/ip/docs/run_perf.sh 1 2 4 8      # 自定义并行度
#   REPS=5 bash /mnt/e/course_file/ip/docs/run_perf.sh 1 2   # 自定义轮数
# ============================================================
set -u

FLINK=/mnt/e/course_file/flink-1.18.1
JAR=/mnt/e/course_file/ip/code/flink-q13/target/flink-q13-0.1.0.jar
SF=${SF:-0.1}
SRC_LOG=/mnt/e/course_file/ip/data/sf$SF/update-log.csv
PROJ_OUT=/mnt/e/course_file/ip/experiments/perf
WORK=$HOME/q13-run
REPS=${REPS:-3}

PS=${*:-1 2 4}

[ -f "$JAR" ]     || { echo "[FAIL] 未找到 jar：$JAR"; exit 1; }
[ -f "$SRC_LOG" ] || { echo "[FAIL] 未找到日志：$SRC_LOG"; exit 1; }

# ---- 计时工具：epoch 毫秒（不依赖 date 的 %N） ----
now_ms() {
  if command -v python3 >/dev/null 2>&1; then
    python3 -c 'import time; print(int(time.time() * 1000))'
  else
    echo $(( $(date +%s) * 1000 ))
  fi
}

mkdir -p "$WORK/in" "$WORK/out" "$PROJ_OUT"

# 每个 SF 用独立目录，避免换 SF 时复用到旧的输入文件
IN_FILE="$WORK/in/update-log-sf$SF.csv"
if [ ! -f "$IN_FILE" ]; then
  echo ">>> 拷贝输入到 WSL 原生盘（避免 /mnt/e 的 I/O 干扰）"
  cp "$SRC_LOG" "$IN_FILE"
fi
cp "$JAR" "$WORK/q13.jar"

# 读取集群当前可用 slot 总数（TaskManager 未注册时返回 0 或空）
slots_total() {
  curl -fs --max-time 3 http://localhost:8081/overview 2>/dev/null \
    | sed -n 's/.*"slots-total":\([0-9]*\).*/\1/p'
}

# 槽位自检：等 TaskManager 注册完成，再确认总 slot 数 >= 最大并行度。
# 注意：start-cluster.sh 返回时只有 JobManager 起来，TaskManager 还要几秒才注册，
# 此刻 /overview 的 slots-total 仍是 0，不能立即判定失败。
wait_slots() {
  local need=$1 have i
  for i in $(seq 1 40); do
    have=$(slots_total)
    if [ -n "$have" ] && [ "$have" -ge "$need" ] 2>/dev/null; then
      echo "集群 slot 数: $have（本次需要 $need）"
      return 0
    fi
    sleep 1
  done

  have=${have:-0}
  if [ "$have" -eq 0 ] 2>/dev/null; then
    echo "[FAIL] 等待 40 秒后仍没有可用 slot（slots-total=0）。"
    echo "       TaskManager 可能启动失败，检查："
    echo "       tail -n 40 $FLINK/log/flink-*-taskexecutor-*.log"
  else
    echo "[FAIL] 集群只有 $have 个 slot，但需要 $need 个。"
    echo "       修改 $FLINK/conf/flink-conf.yaml 中"
    echo "       taskmanager.numberOfTaskSlots: $need 后重启集群："
    echo "       $FLINK/bin/stop-cluster.sh && $FLINK/bin/start-cluster.sh"
  fi
  return 1
}

# 集群存活检查：先等 JobManager 的 REST 接口响应，再等 TaskManager 注册
if ! curl -fs --max-time 3 http://localhost:8081/overview >/dev/null 2>&1; then
  echo ">>> 启动 Flink 集群"
  "$FLINK/bin/start-cluster.sh" || { echo "[FAIL] 集群启动失败"; exit 1; }
  for _ in $(seq 1 30); do
    curl -fs --max-time 2 http://localhost:8081/overview >/dev/null 2>&1 && break
    sleep 1
  done
fi

MAXP=0
for P in $PS; do [ "$P" -gt "$MAXP" ] && MAXP=$P; done
echo ">>> 等待 TaskManager 注册..."
wait_slots "$MAXP" || exit 1

echo
echo "=============================================="
echo " 输入: $IN_FILE ($(wc -l < "$IN_FILE") 事件)"
echo " 并行度序列: $PS   每档轮数: $REPS"
echo " 结果目录: $PROJ_OUT"
echo "=============================================="

SUMMARY="$PROJ_OUT/perf-summary-sf$SF.csv"
echo "parallelism,rep,throughput_delta_per_sec,latency_avg_ms,latency_max_ms,wall_clock_ms" > "$SUMMARY"

for P in $PS; do
  echo
  echo ">>> 并行度 p=$P"
  for R in $(seq 1 "$REPS"); do
    rm -f "$WORK/out/metrics-p$P-perf.txt"

    START=$(now_ms)
    "$FLINK/bin/flink" run -c ip.q13.Q13Job "$WORK/q13.jar" \
      --input "$IN_FILE" \
      --outdir "$WORK/out" \
      --parallelism "$P" \
      --mode perf >"$WORK/out/run-p$P-r$R.log" 2>&1
    RC=$?
    END=$(now_ms)
    WALL=$(( END - START ))

    if [ $RC -ne 0 ] || [ ! -f "$WORK/out/metrics-p$P-perf.txt" ]; then
      echo "  [FAIL] p=$P r=$R 退出码=$RC，日志尾部："
      tail -n 20 "$WORK/out/run-p$P-r$R.log" | sed 's/^/    /'
      continue
    fi

    M="$WORK/out/metrics-p$P-perf.txt"
    cp "$M" "$PROJ_OUT/raw-sf$SF-p$P-r$R.txt"
    { echo "wall_clock_ms=$WALL"; echo "rep=$R"; } >> "$PROJ_OUT/raw-sf$SF-p$P-r$R.txt"

    TP=$(grep '^throughput_delta_per_sec=' "$M" | cut -d= -f2)
    LA=$(grep '^latency_avg_ms=' "$M" | cut -d= -f2)
    LM=$(grep '^latency_max_ms=' "$M" | cut -d= -f2)
    echo "$P,$R,$TP,$LA,$LM,$WALL" >> "$SUMMARY"
    echo "  r=$R: throughput=$TP delta/s  avg_latency=${LA}ms  wall=${WALL}ms"
    sleep 2
  done
done

echo
echo "=============================================="
echo " 汇总（中位数）"
echo "=============================================="
printf "%-6s %-16s\n" "p" "throughput(delta/s)"
for P in $PS; do
  grep "^$P," "$SUMMARY" | cut -d, -f3 | sort -n | awk -v p="$P" '
    {v[NR]=$1}
    END{
      if (NR==0) { printf "%-6s %-16s\n", p, "(无数据)"; exit }
      med = (NR%2) ? v[(NR+1)/2] : (v[NR/2]+v[NR/2+1])/2
      printf "%-6s %-16.2f\n", p, med
    }'
done
echo
echo "原始数据: $SUMMARY"
echo "逐轮明细: $PROJ_OUT/raw-sf$SF-p*-r*.txt"
