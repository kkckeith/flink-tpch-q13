# 正确性验证汇总

- 更新日志：`data\sf0.1\update-log.csv`
- Flink 输出：`experiments\checkpoints\q13-p1-correctness.csv`
- 检查点数：3
- 总体结论：**全部一致**

| 检查点 seq | 结果    | 说明               |
| ------- | ----- | ---------------- |
| 90001   | MATCH | MATCH buckets=25 |
| 165000  | MATCH | MATCH buckets=24 |
| 240000  | MATCH | MATCH buckets=23 |

