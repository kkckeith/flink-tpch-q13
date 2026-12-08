package ip.q13;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.util.Collector;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.Serializable;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * TPC-H Q13 (Customer Distribution) 的流式增量维护实现。
 *
 * <pre>
 * Source(readTextFile, p=1) -> map(parse) -> keyBy(custKey) -> CustomerCount(p=N)
 *      -> Histogram(p=1) -> DiscardingSink
 * </pre>
 *
 * 算子 1 按客户维护订单计数，任何变化都向算子 2 发送 (bucket, delta)；
 * 算子 2 维护全局直方图 hist[c_count] = 拥有该订单数的客户数。
 *
 * 用法：
 * <pre>
 * flink run -c ip.q13.Q13Job flink-q13-0.1.0.jar \
 *   --input /path/update-log.csv --outdir /path/out \
 *   --parallelism 1 --checkpoints 15000,112500,240000 --mode correctness
 * </pre>
 *
 * 参数：
 *   --input        更新日志 CSV（seq,op,table,custKey,orderKey,comment）
 *   --outdir       输出目录
 *   --parallelism  算子 1 的并行度（默认 1）
 *   --checkpoints  逗号分隔的 seq 检查点，在这些位置输出完整快照
 *   --mode         correctness（写 delta + 快照）| perf（只统计，不写明细）
 *
 * 注意：检查点快照要求 --parallelism 1，否则上游多 subtask 会打乱 seq 顺序，
 *       快照可能早于同 seq 的其余 delta 完成；并行度 >1 时只输出流结束时的终态。
 */
public class Q13Job {

  // ---------------------------------------------------------------- 消息类型

  /** 算子 1 -> 算子 2 的消息。barrier=true 表示"该 seq 已处理完毕"的栅栏。 */
  public static class HistDelta implements Serializable {
    public long bucket;   // c_count
    public long delta;    // +1 / -1
    public long seq;      // 触发该变化的更新序号
    public long ingestTs; // 进入管道的时间戳（毫秒）
    public boolean barrier;

    public HistDelta() {}

    public HistDelta(long bucket, long delta, long seq, long ingestTs, boolean barrier) {
      this.bucket = bucket;
      this.delta = delta;
      this.seq = seq;
      this.ingestTs = ingestTs;
      this.barrier = barrier;
    }
  }

  // ---------------------------------------------------------------- Q13 谓词

  /**
   * 判断订单是否应被计入客户订单数。
   * SQL 条件为 o_comment NOT LIKE '%special%requests%'：
   * 即"存在 special 且其后还有 requests"时不计数。
   */
  public static boolean matchesComment(String c) {
    if (c == null) return true;
    int i = c.indexOf("special");
    if (i < 0) return true;
    return c.indexOf("requests", i + "special".length()) < 0;
  }

  // ---------------------------------------------------------------- 算子 1

  /** 按 c_custkey 维护订单计数，变化时向下游发送 (旧桶 -1) 与 (新桶 +1)。 */
  public static class CustomerCountProcess
      extends KeyedProcessFunction<Long, UpdateEvent, HistDelta> {

    private final Set<Long> checkpoints;

    private transient ValueState<Long> count;
    private transient ValueState<Boolean> exists;

    public CustomerCountProcess(Set<Long> checkpoints) {
      this.checkpoints = checkpoints;
    }

    @Override
    public void open(Configuration p) {
      count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Long.class));
      exists = getRuntimeContext().getState(new ValueStateDescriptor<>("exists", Boolean.class));
    }

    @Override
    public void processElement(UpdateEvent e, Context ctx, Collector<HistDelta> out)
        throws Exception {
      Long v = count.value();
      long cur = (v == null) ? 0L : v;
      boolean ex = Boolean.TRUE.equals(exists.value());

      if ("CUSTOMER".equals(e.table)) {
        if ("+".equals(e.op)) {
          // 左外连接的保留语义：客户一出现就落入 0 号桶
          if (!ex) {
            exists.update(true);
            count.update(0L);
            out.collect(new HistDelta(0L, 1L, e.seq, e.ingestTs, false));
          }
        } else {
          if (ex) {
            out.collect(new HistDelta(cur, -1L, e.seq, e.ingestTs, false));
            exists.clear();
            count.clear();
          }
        }
      } else if ("ORDERS".equals(e.table)) {
        // 依赖"客户先于其订单到达"的有序保证；未计入的订单不计也不减
        boolean countable = ex && matchesComment(e.comment);
        if (countable && "+".equals(e.op)) {
          out.collect(new HistDelta(cur, -1L, e.seq, e.ingestTs, false));
          out.collect(new HistDelta(cur + 1, 1L, e.seq, e.ingestTs, false));
          count.update(cur + 1);
        } else if (countable && "-".equals(e.op) && cur > 0L) {
          // cur<=0 说明该订单从未被计入（客户缺失等异常），跳过以免出现负桶
          out.collect(new HistDelta(cur, -1L, e.seq, e.ingestTs, false));
          out.collect(new HistDelta(cur - 1, 1L, e.seq, e.ingestTs, false));
          count.update(cur - 1);
        }
      }

      // 栅栏必须无条件发送：即使该事件没产生任何 delta，
      // 检查点也要能取到"此刻的完整状态"。
      if (checkpoints.contains(e.seq)) {
        out.collect(new HistDelta(-1L, 0L, e.seq, e.ingestTs, true));
      }
    }
  }

  // ---------------------------------------------------------------- 算子 2

  /** 维护全局直方图；parallelism 固定为 1，保证直方图是完整的全局视图。 */
  public static class HistogramProcess extends ProcessFunction<HistDelta, String> {

    private final String outPath;
    private final String metricsPath;
    private final boolean writeDeltas;
    private final int parallelism;
    private final boolean checkpointsUsable;

    private transient Map<Long, Long> hist;
    private transient BufferedWriter bw;
    private transient long deltaCount;
    private transient long snapshotCount;
    private transient long firstTs;
    private transient long lastTs;
    private transient long minLatency;
    private transient long maxLatency;
    private transient long latencySum;

    public HistogramProcess(String outPath, String metricsPath, boolean writeDeltas,
                            int parallelism, boolean checkpointsUsable) {
      this.outPath = outPath;
      this.metricsPath = metricsPath;
      this.writeDeltas = writeDeltas;
      this.parallelism = parallelism;
      this.checkpointsUsable = checkpointsUsable;
    }

    @Override
    public void open(Configuration p) throws IOException {
      hist = new HashMap<>();
      deltaCount = 0L;
      snapshotCount = 0L;
      firstTs = 0L;
      lastTs = 0L;
      minLatency = Long.MAX_VALUE;
      maxLatency = 0L;
      latencySum = 0L;
      if (writeDeltas) {
        bw = new BufferedWriter(new FileWriter(outPath, false), 1 << 20);
        bw.write("type,c_count,custdist,seq,latency_ms\n");
      }
    }

    @Override
    public void processElement(HistDelta d, Context ctx, Collector<String> out)
        throws Exception {
      if (d.barrier) {
        if (writeDeltas && checkpointsUsable) {
          dumpSnapshot(d.seq);
        }
        return;
      }

      long now = System.currentTimeMillis();
      if (firstTs == 0L) firstTs = now;
      lastTs = now;

      long v = hist.getOrDefault(d.bucket, 0L) + d.delta;
      if (v == 0L) {
        hist.remove(d.bucket);   // 空桶不出现，与 SQL 的 GROUP BY 语义一致
      } else {
        hist.put(d.bucket, v);
      }

      deltaCount++;
      long lat = Math.max(0L, now - d.ingestTs);
      latencySum += lat;
      if (lat < minLatency) minLatency = lat;
      if (lat > maxLatency) maxLatency = lat;

      if (writeDeltas) {
        bw.write("D," + d.bucket + "," + v + "," + d.seq + "," + lat + "\n");
      }
    }

    private void dumpSnapshot(long seq) throws IOException {
      bw.write("SNAP_BEGIN," + seq + "\n");
      for (Map.Entry<Long, Long> e : hist.entrySet()) {
        bw.write("S," + e.getKey() + "," + e.getValue() + "," + seq + "\n");
      }
      bw.write("SNAP_END," + seq + "\n");
      snapshotCount++;
    }

    @Override
    public void close() throws Exception {
      long now = System.currentTimeMillis();
      long wall = (firstTs == 0L) ? 0L : Math.max(1L, now - firstTs);

      if (writeDeltas && bw != null) {
        // 流结束时的终态快照（并行度 >1 时这是唯一可靠的快照）
        dumpSnapshot(-1L);
        bw.flush();
        bw.close();
      }

      double avgLat = deltaCount == 0 ? 0.0 : (double) latencySum / deltaCount;
      String m = String.format(
          "parallelism=%d%nevents_deltas=%d%nsnapshots=%d%nwall_ms=%d%n"
              + "throughput_delta_per_sec=%.2f%nlatency_avg_ms=%.3f%n"
              + "latency_min_ms=%d%nlatency_max_ms=%d%n",
          parallelism, deltaCount, snapshotCount, wall,
          deltaCount * 1000.0 / wall, avgLat,
          minLatency == Long.MAX_VALUE ? 0L : minLatency, maxLatency);

      System.out.println("=== Q13 METRICS ===");
      System.out.println(m);
      try (FileWriter fw = new FileWriter(metricsPath, false)) {
        fw.write(m);
      }
    }
  }

  // ---------------------------------------------------------------- 基准测量

  /**
   * 只统计事件数与耗时的 sink，用于隔离"读取 + 解析"这一段的吞吐。
   *
   * 用途：主链路里有两个串行环节（单线程 source 和 parallelism=1 的全局直方图），
   * 从端到端吞吐无法区分是哪一个封顶。用 --mode source 只跑
   * source -> map -> 本 sink，量出的就是纯摄入速率，可与主链路结果对比定位瓶颈。
   */
  public static class CountingSink extends RichSinkFunction<UpdateEvent> {

    private final String metricsPath;
    private transient long n;
    private transient long firstTs;
    private transient long lastTs;

    public CountingSink(String metricsPath) {
      this.metricsPath = metricsPath;
    }

    @Override
    public void open(Configuration p) {
      n = 0L;
      firstTs = 0L;
      lastTs = 0L;
    }

    @Override
    public void invoke(UpdateEvent e, Context ctx) {
      long now = System.currentTimeMillis();
      if (firstTs == 0L) firstTs = now;
      lastTs = now;
      n++;
    }

    @Override
    public void close() throws IOException {
      long span = Math.max(1L, lastTs - firstTs);
      String m = String.format(
          "mode=source%nevents=%d%nwindow_ms=%d%n"
              + "events_per_sec=%.2f%n",
          n, span, n * 1000.0 / span);
      System.out.println("=== SOURCE BENCH ===");
      System.out.println(m);
      try (FileWriter fw = new FileWriter(metricsPath, false)) {
        fw.write(m);
      }
    }
  }

  // ---------------------------------------------------------------- 参数解析

  private static Map<String, String> parseArgs(String[] args) {
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      if (args[i].startsWith("--") && i + 1 < args.length && !args[i + 1].startsWith("--")) {
        m.put(args[i].substring(2), args[i + 1]);
        i++;
      }
    }
    return m;
  }

  private static Set<Long> parseCheckpoints(String s) {
    Set<Long> set = new HashSet<>();
    if (s == null || s.trim().isEmpty()) return set;
    for (String x : s.split(",")) {
      String t = x.trim();
      if (!t.isEmpty()) set.add(Long.parseLong(t));
    }
    return set;
  }

  // ---------------------------------------------------------------- main

  public static void main(String[] args) throws Exception {
    Map<String, String> a = parseArgs(args);
    String input = a.get("input");
    if (input == null) {
      System.err.println("必须提供 --input <update-log.csv>");
      System.exit(2);
    }
    String outdir = a.getOrDefault("outdir", "out");
    int parallelism = Integer.parseInt(a.getOrDefault("parallelism", "1"));
    String mode = a.getOrDefault("mode", "correctness");
    Set<Long> checkpoints = parseCheckpoints(a.get("checkpoints"));
    boolean writeDeltas = !"perf".equals(mode);

    File dir = new File(outdir);
    if (!dir.exists() && !dir.mkdirs()) {
      throw new IOException("无法创建输出目录: " + outdir);
    }
    String tag = "p" + parallelism + "-" + mode;
    String outPath = new File(dir, "q13-" + tag + ".csv").getPath();
    String metricsPath = new File(dir, "metrics-" + tag + ".txt").getPath();

    // 检查点快照只有在单并行度下才有序可靠
    boolean checkpointsUsable = (parallelism == 1) && !checkpoints.isEmpty();
    if (!checkpoints.isEmpty() && parallelism > 1) {
      System.err.println("[WARN] parallelism>1 时 seq 顺序无法保证，"
          + "跳过检查点快照，仅输出终态快照。正确性验证请用 parallelism=1。");
    }

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);

    DataStream<UpdateEvent> events = env
        .readTextFile(input)
        .setParallelism(1)                       // 单线程读，保证 seq 顺序
        .map((MapFunction<String, UpdateEvent>) line -> {
          String s = line.trim();
          if (s.isEmpty() || s.startsWith("#") || s.startsWith("seq,")) return null;
          String[] p = s.split(",", 6);
          if (p.length < 5) return null;
          UpdateEvent e = new UpdateEvent();
          try {
            e.seq = Long.parseLong(p[0].trim());
          } catch (NumberFormatException ex) {
            return null;
          }
          e.op = p[1];
          e.table = p[2];
          e.custKey = Long.parseLong(p[3]);
          e.orderKey = p[4].isEmpty() ? -1L : Long.parseLong(p[4]);
          e.comment = p.length > 5 ? p[5] : "";
          e.ingestTs = System.currentTimeMillis();
          return e;
        })
        .setParallelism(1)
        .filter(e -> e != null)
        .setParallelism(1);

    // 基准模式：只测 source -> map 的摄入吞吐，用于定位串行瓶颈。
    // 必须在构建下游算子之前返回，否则 execute() 会把整条链路都跑起来。
    if ("source".equals(mode)) {
      String srcMetrics = new File(dir, "metrics-source.txt").getPath();
      events.addSink(new CountingSink(srcMetrics)).setParallelism(1);
      env.execute("Q13-source-bench");
      return;
    }

    DataStream<HistDelta> deltas = events
        .keyBy((KeySelector<UpdateEvent, Long>) e -> e.custKey)
        .process(new CustomerCountProcess(checkpoints))
        .setParallelism(parallelism);

    deltas
        .process(new HistogramProcess(outPath, metricsPath, writeDeltas,
            parallelism, checkpointsUsable))
        .setParallelism(1)
        .addSink(new DiscardingSink<String>())
        .setParallelism(1);

    env.execute("Q13-p" + parallelism + "-" + mode);
  }
}
