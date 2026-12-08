#!/usr/bin/env bash
# ============================================================
# 纯摄入吞吐基准（在 WSL 中运行）
#
# 目的：主链路里有两个串行环节——
#   (a) 单线程 source（为保证全局 seq 顺序，readTextFile 与 map 都是 p=1）
#   (b) parallelism=1 的全局直方图（为保证得到完整的全局视图）
# 端到端吞吐饱和时，光看数字无法判断是哪一个封顶。
# 本脚本只跑 source -> map -> 计数 sink，量出纯"读取+解析"速率，
# 与 run_perf.sh 的结果对比即可定位瓶颈：
#   若摄入速率 ≈ 主链路 p=2/p=4 的平台值 → 瓶颈在 source
#   若摄入速率明显更高            → 瓶颈在下游直方图
#
# 用法：
#   bash /mnt/e/course_file/ip/docs/run_bench_source.sh
#   SF=1 bash /mnt/e/course_file/ip/docs/run_bench_source.sh
# ============================================================
set -u

FLINK=/mnt/e/course_file/flink-1.18.1
JAR=/mnt/e/course_file/ip/code/flink-q13/target/flink-q13-0.1.0.jar
SF=${SF:-1}
SRC_LOG=/mnt/e/course_file/ip/data/sf$SF/update-log.csv
PROJ_OUT=/mnt/e/course_file/ip/experiments/perf
WORK=$HOME/q13-run
REPS=${REPS:-3}

[ -f "$JAR" ]     || { echo "[FAIL] 未找到 jar：$JAR"; exit 1; }
[ -f "$SRC_LOG" ] || { echo "[FAIL] 未找到日志：$SRC_LOG"; exit 1; }

mkdir -p "$WORK/in" "$WORK/out" "$PROJ_OUT"
IN_FILE="$WORK/in/update-log-sf$SF.csv"
[ -f "$IN_FILE" ] || cp "$SRC_LOG" "$IN_FILE"
cp "$JAR" "$WORK/q13.jar"

if ! curl -fs --max-time 3 http://localhost:8081/overview >/dev/null 2>&1; then
  echo ">>> 启动 Flink 集群"
  "$FLINK/bin/start-cluster.sh" || { echo "[FAIL] 集群启动失败"; exit 1; }
  for _ in $(seq 1 30); do
    curl -fs --max-time 2 http://localhost:8081/overview >/dev/null 2>&1 && break
    sleep 1
  done
  sleep 3
fi

echo "=============================================="
echo " 纯摄入基准  SF=$SF  文件: $IN_FILE"
echo " 事件数: $(wc -l < "$IN_FILE")"
echo "=============================================="

OUT="$PROJ_OUT/source-bench-sf$SF.csv"
echo "sf,rep,events,window_ms,events_per_sec" > "$OUT"

for R in $(seq 1 "$REPS"); do
  rm -f "$WORK/out/metrics-source.txt"
  "$FLINK/bin/flink" run -c ip.q13.Q13Job "$WORK/q13.jar" \
    --input "$IN_FILE" \
    --outdir "$WORK/out" \
    --mode source >"$WORK/out/srcbench-r$R.log" 2>&1
  RC=$?

  if [ $RC -ne 0 ] || [ ! -f "$WORK/out/metrics-source.txt" ]; then
    echo "  [FAIL] r=$R 退出码=$RC，日志尾部："
    tail -n 15 "$WORK/out/srcbench-r$R.log" | sed 's/^/    /'
    continue
  fi

  M="$WORK/out/metrics-source.txt"
  cp "$M" "$PROJ_OUT/raw-source-sf$SF-r$R.txt"
  EV=$(grep '^events=' "$M" | cut -d= -f2)
  WIN=$(grep '^window_ms=' "$M" | cut -d= -f2)
  EPS=$(grep '^events_per_sec=' "$M" | cut -d= -f2)
  echo "$SF,$R,$EV,$WIN,$EPS" >> "$OUT"
  echo "  r=$R: events=$EV  window=${WIN}ms  rate=${EPS} events/s"
  sleep 2
done

echo
echo "结果: $OUT"
