"""汇总并行度性能实验，输出可直接写进报告的表与图。

读取 experiments/perf/perf-summary-sf<SF>.csv，计算：
  - 吞吐中位数与四分位（多轮重复是为了抵消 JVM 预热噪声）
  - 相对 p=1 的加速比与并行效率（speedup/p）
  - 端到端 wall clock 中位数，以及其中"固定开销"占比
    （作业内部只统计首个 delta 到 close 的计算窗口，与 wall clock 的差值
     即 JVM 启动 + 作业提交 + 集群通信的开销）

若同目录下存在 source-bench-sf<SF>.csv（纯摄入基准，见 docs/run_bench_source.sh），
还会反解"源上限"：单线程 CSV 解析能到的最高事件速率，从而给出
   下游并行度无穷大时的理论吞吐天花板
用来把"扩展性被封顶"归因到具体的串行环节，而不是笼统地说"有瓶颈"。

用法：
    python verify/analyze_perf.py                       # 自动扫描所有 SF
    python verify/analyze_perf.py --sf 1                # 只看某个 SF
    python verify/analyze_perf.py --chart out.png       # 需要 matplotlib
    python verify/analyze_perf.py --bottleneck b.png    # 源上限归因图
"""
import argparse
import csv
import glob
import os
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
PERF_DIR = os.path.join(HERE, '..', 'experiments', 'perf')


def load(path):
    rows = list(csv.DictReader(open(path, encoding='utf-8')))
    by_p = {}
    for r in rows:
        p = int(r['parallelism'])
        by_p.setdefault(p, []).append({
            'tp': float(r['throughput_delta_per_sec']),
            'lat': float(r['latency_avg_ms']),
            'lmax': float(r['latency_max_ms']),
            'wall': int(r['wall_clock_ms']),
        })
    return by_p


def load_window(sf):
    """读取逐轮 raw 文件里的作业内计算窗口（wall_ms）与 delta 总数。

    返回 (per_p_window_ms, deltas)，deltas 用于换算 delta/事件比：
    每轮必须相同（2016 回归断言），不同说明有事件被漏计。
    """
    win = {}
    deltas = set()
    for f in glob.glob(os.path.join(PERF_DIR, f'raw-sf{sf}-p*-r*.txt')):
        base = os.path.basename(f)[len(f'raw-sf{sf}-'):-len('.txt')]
        try:
            p = int(base.split('-')[0][1:])
        except ValueError:
            continue
        d = {}
        for line in open(f, encoding='utf-8'):
            if '=' in line:
                k, v = line.strip().split('=', 1)
                d[k] = v
        if 'wall_ms' in d:
            win.setdefault(p, []).append(int(d['wall_ms']))
        if 'events_deltas' in d:
            deltas.add(int(d['events_deltas']))
    return {p: statistics.median(v) for p, v in win.items()}, (deltas.pop() if len(deltas) == 1 else None)


def load_source_bench(sf):
    """纯摄入基准：单线程 source -> map 的速率上限。"""
    path = os.path.join(PERF_DIR, f'source-bench-sf{sf}.csv')
    if not os.path.exists(path):
        return None
    rows = list(csv.DictReader(open(path, encoding='utf-8')))
    if not rows:
        return None
    return {
        'rate': statistics.median(float(r['events_per_sec']) for r in rows),
        'window': statistics.median(int(r['window_ms']) for r in rows),
        'n': len(rows),
        'events': int(rows[0]['events']),
    }


def summarize(by_p):
    out = []
    base = None
    for p in sorted(by_p):
        rs = by_p[p]
        tp = [x['tp'] for x in rs]
        wall = [x['wall'] for x in rs]
        lat = [x['lat'] for x in rs]
        med_tp = statistics.median(tp)
        med_wall = statistics.median(wall)
        if base is None:
            base = med_tp
        out.append({
            'p': p, 'n': len(rs), 'tp_med': med_tp,
            'tp_min': min(tp), 'tp_max': max(tp),
            'cv': (statistics.pstdev(tp) / med_tp * 100) if len(tp) > 1 and med_tp else 0.0,
            'lat_med': statistics.median(lat),
            'wall_med': med_wall,
            'speedup': med_tp / base if base else 0.0,
        })
    # Amdahl 反解串行比例：S(p) = 1 / (s + (1-s)/p)
    #   => s = (1/S - 1/p) / (1 - 1/p)
    for r in out:
        p, sp = r['p'], r['speedup']
        if p > 1 and sp > 0:
            r['serial'] = (1.0 / sp - 1.0 / p) / (1.0 - 1.0 / p)
        else:
            r['serial'] = None
    return out


def attach_bottleneck(rows, win, src, deltas):
    """把"源上限"归因挂到每一行上。

    源上限 = 单线程 source 的事件速率 × (delta/事件)。这是下游并行度趋于
    无穷大时也不可能突破的天花板：直方图必须等 source 把事件解析出来。
    """
    if not src or not deltas or not src.get('events'):
        return None
    ratio = deltas / src['events']
    ceiling = src['rate'] * ratio
    for r in rows:
        r['win_ms'] = win.get(r['p'])
        r['ceiling_pct'] = r['tp_med'] / ceiling * 100
        r['ev_per_sec'] = r['tp_med'] / ratio
    return {'ratio': ratio, 'ceiling': ceiling, 'src': src, 'deltas': deltas}


def md_table(rows, info=None):
    head = ('| 并行度 | 轮数 | 吞吐中位数 (delta/s) | 最小 | 最大 | 离散度 CV | 加速比 | 并行效率 '
            '| Amdahl 串行占比 | 平均延迟 (ms) | 端到端 (ms) |')
    sep = '|---|---|---|---|---|---|---|---|---|---|---|'
    if info:
        head = head[:-1].rstrip() + ' | 计算窗口 (ms) | 事件速率 (ev/s) | 占源上限 |'
        sep = sep[:-1].rstrip() + '|---|---|---|'
    lines = [head, sep]
    for r in rows:
        s = '—' if r['serial'] is None else f"{r['serial']*100:.0f}%"
        line = (
            f"| {r['p']} | {r['n']} | {r['tp_med']:,.0f} | {r['tp_min']:,.0f} | {r['tp_max']:,.0f} "
            f"| {r['cv']:.1f}% | {r['speedup']:.2f}× | {r['speedup']/r['p']*100:.0f}% "
            f"| {s} | {r['lat_med']:.2f} | {r['wall_med']:,} |"
        )
        if info:
            line += (f" {r['win_ms']:,} | {r['ev_per_sec']:,.0f} | {r['ceiling_pct']:.1f}% |")
        lines.append(line)
    return '\n'.join(lines)


def md_attribution(info):
    """源上限归因的文字结论，直接可贴进报告。"""
    src, ceiling = info['src'], info['ceiling']
    lines = [
        f"纯摄入基准（source → map → 计数 sink，{src['n']} 轮中位数）："
        f"**{src['rate']:,.0f} 事件/s**，窗口 {src['window']:,} ms。",
        f"按 delta/事件 = {info['ratio']:.4f} 换算，单线程摄入的吞吐上限为 "
        f"**{ceiling:,.0f} delta/s**。",
        "",
        "该上限是硬约束：直方图必须等 source 解析出事件才能更新，两者串行。"
        "所以无论下游并行度加到多少，都不可能超过这个数。",
    ]
    return '\n'.join(lines)


def try_chart(all_rows, path):
    try:
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt
    except Exception as e:
        print(f'[跳过绘图] 未安装 matplotlib：{e}')
        return False

    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    all_p = sorted({r['p'] for rows in all_rows.values() for r in rows})
    for sf, rows in all_rows.items():
        ps = [r['p'] for r in rows]
        ax[0].plot(ps, [r['tp_med'] / 1000 for r in rows], marker='o', label=f'SF={sf}')
        ax[1].plot(ps, [r['speedup'] for r in rows], marker='o', label=f'SF={sf}')
    ax[1].plot(all_p, all_p, 'k--', alpha=0.4, label='linear (p)')
    ax[0].set_xticks(all_p)
    ax[1].set_xticks(all_p)
    ax[0].set_xlabel('parallelism')
    ax[0].set_ylabel('throughput (k delta/s)')
    ax[0].set_title('Throughput vs parallelism')
    ax[0].legend()
    ax[0].grid(alpha=0.3)
    ax[1].set_xlabel('parallelism')
    ax[1].set_ylabel('speedup vs p=1')
    ax[1].set_title('Speedup vs parallelism')
    ax[1].legend()
    ax[1].grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    print(f'图表已保存: {path}')
    return True


def try_bottleneck_chart(sf, rows, info, path):
    """左边：计算窗口按"source 下限 + 其余"堆叠；右边：延迟随并行度变化。"""
    try:
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt
    except Exception as e:
        print(f'[跳过绘图] 未安装 matplotlib：{e}')
        return False
    if not info:
        print('[跳过绘图] 缺少 source-bench 数据，先跑 docs/run_bench_source.sh')
        return False

    src_win = info['src']['window']
    ps = [r['p'] for r in rows]
    wins = [r['win_ms'] for r in rows]
    extra = [max(0, w - src_win) for w in wins]

    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    y = range(len(ps))
    ax[0].barh(y, [src_win] * len(ps), color='#c44e52',
               label=f'source lower bound ({src_win} ms)')
    ax[0].barh(y, extra, left=[src_win] * len(ps), color='#4c72b0',
               label='histogram + shuffle')
    for i, w in enumerate(wins):
        ax[0].text(w + 22, i, f'{w} ms', va='center', fontsize=9)
    ax[0].set_yticks(list(y))
    ax[0].set_yticklabels([f'p={p}' for p in ps])
    ax[0].set_xlabel('in-job compute window (ms)')
    ax[0].set_title(f'SF={sf}: serial source dominates the window')
    ax[0].set_xlim(0, max(wins) * 1.22)
    ax[0].legend(loc='upper center', bbox_to_anchor=(0.5, -0.16), ncol=2,
                 fontsize=8, frameon=False)
    ax[0].grid(axis='x', alpha=0.3)

    ax[1].plot(ps, [r['lat_med'] for r in rows], marker='o', color='#dd8452')
    for r in rows:
        ax[1].annotate(f"{r['lat_med']:.2f}", (r['p'], r['lat_med']),
                       textcoords='offset points', xytext=(0, 7),
                       ha='center', fontsize=8)
    ax[1].set_xticks(ps)
    ax[1].set_xlabel('parallelism')
    ax[1].set_ylabel('avg latency (ms)')
    ax[1].set_title('Latency: p>4 only adds shuffle cost')
    ax[1].grid(alpha=0.3)

    fig.tight_layout()
    fig.savefig(path, dpi=150, bbox_inches='tight')
    print(f'归因图已保存: {path}')
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--sf', default='', help='只分析指定 SF，如 0.1 / 1')
    ap.add_argument('--chart', default='', help='输出 PNG 图表路径')
    ap.add_argument('--bottleneck', default='', help='输出源上限归因图路径')
    a = ap.parse_args()

    files = sorted(glob.glob(os.path.join(PERF_DIR, 'perf-summary-sf*.csv')))
    if a.sf:
        files = [f for f in files if f.endswith(f'sf{a.sf}.csv')]
    if not files:
        print(f'[FAIL] 在 {PERF_DIR} 下没找到 perf-summary-sf*.csv')
        sys.exit(1)

    all_rows = {}
    infos = {}
    for f in files:
        sf = os.path.basename(f)[len('perf-summary-sf'):-len('.csv')]
        rows = summarize(load(f))
        win, deltas = load_window(sf)
        info = attach_bottleneck(rows, win, load_source_bench(sf), deltas)
        all_rows[sf] = rows
        infos[sf] = info
        print(f'\n## SF={sf}  ({len(load(f))} 档并行度)\n')
        print(md_table(rows, info))
        if info:
            print('\n' + md_attribution(info) + '\n')
            best = max(rows, key=lambda r: r['tp_med'])
            print(f"当前最好（p={best['p']}，{best['tp_med']:,.0f} delta/s）已达源上限的 "
                  f"{best['ceiling_pct']:.1f}%，即下游做到零开销最多还能提升 "
                  f"{info['ceiling']/best['tp_med']*100-100:.1f}%。")

    if a.chart:
        try_chart(all_rows, a.chart)

    if a.bottleneck:
        sf = a.sf or max(infos, key=lambda k: len(all_rows[k]))
        if sf in infos:
            try_bottleneck_chart(sf, all_rows[sf], infos[sf], a.bottleneck)

    print('\n注：吞吐只统计"首个 delta 到流结束"的计算窗口，'
          '端到端还包含 JVM 启动与作业提交，二者差值即固定开销。')
    print('并行效率 = 加速比 / p，100% 为线性扩展。')


if __name__ == '__main__':
    main()
