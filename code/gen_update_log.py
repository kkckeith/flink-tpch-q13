"""Generate two-phase update log from TPC-H dbgen .tbl files.

Phase1: all CUSTOMER inserts + first-half ORDERS inserts (sorted by o_orderdate).
Phase2: alternating insert(new ORDER) / delete(oldest ORDER)，FIFO 滑动窗口，
        与 TPC-H RF1(New Sales) / RF2(Old Sales) 的语义对应。
Output CSV: seq,op,table,custKey,orderKey,comment
Usage: python gen_update_log.py --customer customer.tbl --orders orders.tbl --out update-log.csv

内存说明：订单用 (orderdate, orderkey, custkey, comment) 四元组存储而非字典。
SF=1 有 150 万订单，用字典每行要多出约 250 字节开销（约 400 MB 额外占用），
而且元组按默认顺序排序的结果就是 (orderdate, orderkey)，与需求一致。
"""
import argparse
import csv


def parse_customer(path):
    rows = []
    with open(path, encoding='utf-8') as f:
        for line in f:
            p = line.rstrip('|\n').split('|')
            if p and p[0]:
                rows.append(int(p[0]))
    return rows


def clean(s):
    """把注释字段压成单行无逗号，避免破坏 CSV 解析（两端语义保持一致）。"""
    return s.replace(',', ';').replace('\r', ' ').replace('\n', ' ').strip()


def parse_orders(path):
    """返回按 (orderdate, orderkey) 升序的元组列表。

    元组顺序即排序顺序，故无需额外 key：默认比较先比 orderdate 再比 orderkey。
    """
    rows = []
    with open(path, encoding='utf-8') as f:
        for line in f:
            p = line.rstrip('|\n').split('|')
            if len(p) < 9:
                continue
            # orders.tbl 共 9 列：
            # 0 O_ORDERKEY | 1 O_CUSTKEY | 2 STATUS | 3 TOTALPRICE | 4 O_ORDERDATE
            # 5 PRIORITY | 6 CLERK | 7 O_SHIPPRIORITY | 8 O_COMMENT
            # 注意：O_COMMENT 在下标 8，不是 7（7 是 O_SHIPPRIORITY，恒为 0）
            rows.append((p[4], int(p[0]), int(p[1]), clean(p[8])))
    rows.sort()
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--customer', required=True)
    ap.add_argument('--orders', required=True)
    ap.add_argument('--out', required=True)
    a = ap.parse_args()

    cust = parse_customer(a.customer)
    orders = parse_orders(a.orders)
    half = len(orders) // 2
    seq = 0
    with open(a.out, 'w', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        # Phase1：全部客户 + 较早的一半订单
        for c in cust:
            seq += 1
            w.writerow([seq, '+', 'CUSTOMER', c, '', ''])
        for _date, okey, ckey, cmt in orders[:half]:
            seq += 1
            w.writerow([seq, '+', 'ORDERS', ckey, okey, cmt])
        # Phase2：插入新订单与删除最旧订单交替出现，模拟 RF1 + RF2 的稳态维护
        for i, (_d, okey, ckey, cmt) in enumerate(orders[half:]):
            seq += 1
            w.writerow([seq, '+', 'ORDERS', ckey, okey, cmt])
            if i < half:
                _od, dkey, dckey, dcmt = orders[i]
                seq += 1
                w.writerow([seq, '-', 'ORDERS', dckey, dkey, dcmt])

    phase1 = len(cust) + half
    print(f'wrote {seq} events -> {a.out}')
    print(f'  phase1 (insert-only)   : {phase1} events')
    print(f'  phase2 (insert-delete) : {seq - phase1} events')
    print(f'  customers={len(cust)} orders={len(orders)} half={half}')


if __name__ == '__main__':
    main()
