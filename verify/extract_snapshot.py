"""从 Flink 作业输出中提取指定检查点的完整快照。

Flink 输出格式（q13-pN-mode.csv）：
    type,c_count,custdist,seq,latency_ms
    D,<bucket>,<val>,<seq>,<lat>          每行一个 delta（该桶的最新值）
    SNAP_BEGIN,<seq>
    S,<bucket>,<val>,<seq>                完整快照的每个桶
    SNAP_END,<seq>

用法：
    python extract_snapshot.py --flink out/q13-p1-correctness.csv --seq 90000 --out flink-seq90000.csv
    python extract_snapshot.py --flink out/q13-p1-correctness.csv --seq -1    --out flink-end.csv
"""
import argparse
import csv
import sys


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--flink', required=True, help='Flink 输出 CSV')
    ap.add_argument('--seq', type=int, required=True, help='检查点序号；-1 表示流结束终态')
    ap.add_argument('--out', required=True, help='输出 CSV（c_count,custdist）')
    a = ap.parse_args()

    rows = []
    inside = False
    found = False

    with open(a.flink, encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            parts = line.split(',')
            tag = parts[0]

            if tag == 'SNAP_BEGIN':
                inside = (len(parts) > 1 and int(parts[1]) == a.seq)
                found = found or inside
                continue
            if tag == 'SNAP_END':
                if inside:
                    break
                inside = False
                continue
            if inside and tag == 'S':
                rows.append((int(parts[1]), int(parts[2])))

    if not found:
        print(f'ERROR: 未找到 seq={a.seq} 的快照（文件={a.flink}）', file=sys.stderr)
        sys.exit(1)

    rows.sort()
    with open(a.out, 'w', newline='', encoding='utf-8') as o:
        w = csv.writer(o)
        w.writerow(['c_count', 'custdist'])
        w.writerows(rows)

    print(f'seq={a.seq}: {len(rows)} buckets -> {a.out}')


if __name__ == '__main__':
    main()
