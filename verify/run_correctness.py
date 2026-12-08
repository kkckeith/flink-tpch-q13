"""一键正确性验证：Flink 快照提取 → MySQL 重放 → 逐检查点比对 → 汇总报告。

前置条件：
    1. Flink 作业已经用 --mode correctness --parallelism 1 跑完，
       输出在 experiments/checkpoints/q13-p1-correctness.csv
    2. MySQL 已建库建表（mysql/schema.sql），且已 `pip install mysql-connector-python`

用法：
    python verify/run_correctness.py --log data/sf0.1/update-log.csv \
        --flink experiments/checkpoints/q13-p1-correctness.csv \
        --outdir experiments/checkpoints --password <你的root密码>

检查点默认取三个：Phase1 结束、Phase2 中点、流结束。
"""
import argparse
import csv
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))


def compute_checkpoints(log_path, phase2_parts=2):
    """按日志结构推导检查点：Phase1 结束 = 第一条删除事件的前一行。"""
    total = 0
    phase1_end = None
    with open(log_path, encoding='utf-8') as f:
        for i, line in enumerate(f, 1):
            if not line.strip():
                continue
            total = i
            if phase1_end is None:
                p = line.split(',')
                if len(p) > 1 and p[1] == '-':
                    phase1_end = i - 1
    if phase1_end is None:
        phase1_end = total
    cps = [phase1_end]
    step = max(1, (total - phase1_end) // phase2_parts)
    for k in range(1, phase2_parts):
        cps.append(phase1_end + step * k)
    cps.append(total)
    return sorted({c for c in cps if 0 < c <= total})


def run(cmd):
    print('  $ ' + ' '.join(str(c) for c in cmd))
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.stdout.strip():
        print('    ' + r.stdout.strip().replace('\n', '\n    '))
    if r.returncode != 0:
        if r.stderr.strip():
            print('    ' + r.stderr.strip().replace('\n', '\n    '))
    return r.returncode


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--log', required=True)
    ap.add_argument('--flink', required=True)
    ap.add_argument('--outdir', required=True)
    ap.add_argument('--host', default='localhost')
    ap.add_argument('--user', default='root')
    ap.add_argument('--password', default=os.environ.get('Q13_MYSQL_PASSWORD', ''),
                    help='未指定时读取环境变量 Q13_MYSQL_PASSWORD')
    ap.add_argument('--database', default='tpch_q13')
    ap.add_argument('--checkpoints', default='', help='手动指定，如 90000,165000,240000')
    a = ap.parse_args()

    os.makedirs(a.outdir, exist_ok=True)
    if a.checkpoints:
        cps = [int(x) for x in a.checkpoints.split(',') if x.strip()]
    else:
        cps = compute_checkpoints(a.log)
    print(f'检查点: {cps}')

    # 1) 提取 Flink 各检查点快照
    print('\n[1/3] 提取 Flink 快照')
    flink_files = {}
    for cp in cps:
        out = os.path.join(a.outdir, f'flink-seq{cp}.csv')
        if run([sys.executable, os.path.join(HERE, 'extract_snapshot.py'),
                '--flink', a.flink, '--seq', str(cp), '--out', out]) != 0:
            print(f'[FAIL] 检查点 {cp} 提取失败')
            sys.exit(1)
        flink_files[cp] = out

    # 2) MySQL 重放
    print('\n[2/3] MySQL 重放同一份日志')
    rc = run([sys.executable, os.path.join(HERE, 'replay.py'),
              '--log', a.log, '--outdir', a.outdir,
              '--checkpoints', ','.join(str(c) for c in cps) + ',END',
              '--host', a.host, '--user', a.user, '--password', a.password,
              '--database', a.database])
    if rc != 0:
        print('[FAIL] MySQL 重放失败')
        sys.exit(1)

    # 3) 比对
    print('\n[3/3] 逐检查点比对')
    results = []
    ok_all = True
    for cp in cps:
        mysql_file = os.path.join(a.outdir, f'mysql-seq{cp}.csv')
        if not os.path.exists(mysql_file):
            results.append((cp, 'MISSING', 'MySQL 结果缺失'))
            ok_all = False
            continue
        r = subprocess.run([sys.executable, os.path.join(HERE, 'compare.py'),
                            '--flink', flink_files[cp], '--mysql', mysql_file],
                           capture_output=True, text=True)
        msg = (r.stdout + r.stderr).strip()
        status = 'MATCH' if r.returncode == 0 else 'MISMATCH'
        if r.returncode != 0:
            ok_all = False
        results.append((cp, status, msg))
        print(f'  seq={cp}: {status}')
        if status != 'MATCH':
            print('    ' + msg.replace('\n', '\n    '))

    # 汇总
    summary = os.path.join(a.outdir, 'correctness-summary.md')
    with open(summary, 'w', encoding='utf-8') as f:
        f.write('# 正确性验证汇总\n\n')
        f.write(f'- 更新日志：`{a.log}`\n')
        f.write(f'- Flink 输出：`{a.flink}`\n')
        f.write(f'- 检查点数：{len(cps)}\n')
        f.write(f'- 总体结论：**{"全部一致" if ok_all else "存在差异"}**\n\n')
        f.write('| 检查点 seq | 结果 | 说明 |\n|---|---|---|\n')
        for cp, st, msg in results:
            first = msg.splitlines()[0] if msg else ''
            f.write(f'| {cp} | {st} | {first} |\n')
    print(f'\n汇总报告: {summary}')
    print('结论:', '全部一致' if ok_all else '存在差异')
    sys.exit(0 if ok_all else 1)


if __name__ == '__main__':
    main()
