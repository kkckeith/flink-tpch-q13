"""Replay update-log.csv on MySQL and dump Q13 at checkpoints.
Usage: python replay.py --log update-log.csv --checkpoints 1000,5000,END --outdir experiments/checkpoints
Requires: pip install mysql-connector-python
"""
import argparse, csv, os
import mysql.connector

Q13 = open(os.path.join(os.path.dirname(__file__), '..', 'mysql', 'q13.sql'), encoding='utf-8').read()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--log', required=True); ap.add_argument('--outdir', required=True)
    ap.add_argument('--checkpoints', default='END')
    ap.add_argument('--host', default='localhost'); ap.add_argument('--user', default='root')
    ap.add_argument('--password', default=os.environ.get('Q13_MYSQL_PASSWORD', ''),
                    help='未指定时读取环境变量 Q13_MYSQL_PASSWORD')
    ap.add_argument('--database', default='tpch_q13')
    ap.add_argument('--keep-tables', action='store_true',
                    help='不从空表开始（默认会清空 CUSTOMER/ORDERS，保证可重复执行）')
    a = ap.parse_args()
    os.makedirs(a.outdir, exist_ok=True)
    cps = set(a.checkpoints.split(','))
    con = mysql.connector.connect(host=a.host, user=a.user, password=a.password, database=a.database)
    cur = con.cursor()

    # 清空表：否则重跑时主键冲突（ORDERS 批量 INSERT 会直接失败）。
    # 先删子表 ORDERS 再删父表 CUSTOMER，避免外键约束报错。
    if not a.keep_tables:
        cur.execute('SET FOREIGN_KEY_CHECKS=0')
        cur.execute('TRUNCATE TABLE ORDERS')
        cur.execute('TRUNCATE TABLE CUSTOMER')
        cur.execute('SET FOREIGN_KEY_CHECKS=1')
        con.commit()
        print('已清空 CUSTOMER / ORDERS')

    # 关闭外键检查：日志中订单必然晚于其客户插入，但关闭后批量插入不受逐行校验拖慢
    cur.execute('SET FOREIGN_KEY_CHECKS=0')

    seq = 0
    with open(a.log, encoding='utf-8') as f:
        for row in csv.reader(f):
            seq += 1
            _, op, table, cust, order, comment = row[0], row[1], row[2], row[3], row[4], (row[5] if len(row) > 5 else '')
            if table == 'CUSTOMER':
                if op == '+': cur.execute('INSERT IGNORE INTO CUSTOMER VALUES (%s)', (int(cust),))
                else: cur.execute('DELETE FROM CUSTOMER WHERE C_CUSTKEY=%s', (int(cust),))
            else:
                if op == '+': cur.execute('INSERT IGNORE INTO ORDERS VALUES (%s,%s,%s)', (int(order), int(cust), comment))
                else: cur.execute('DELETE FROM ORDERS WHERE O_ORDERKEY=%s', (int(order),))
            if str(seq) in cps:
                cur.execute(Q13)
                with open(os.path.join(a.outdir, f'mysql-seq{seq}.csv'), 'w', newline='') as o:
                    w = csv.writer(o); w.writerow(['c_count', 'custdist']); w.writerows(cur.fetchall())
                print(f'  checkpoint seq={seq} 已导出')
    con.commit()
    # final dump
    if 'END' in cps:
        cur.execute(Q13)
        with open(os.path.join(a.outdir, f'mysql-seq{seq}-END.csv'), 'w', newline='') as o:
            w = csv.writer(o); w.writerow(['c_count', 'custdist']); w.writerows(cur.fetchall())
    cur.close(); con.close()
    print(f'replayed {seq} events')

if __name__ == '__main__':
    main()
