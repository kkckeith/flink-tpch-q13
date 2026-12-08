"""Compare Flink full snapshot vs MySQL Q13 result at a checkpoint.
Usage: python compare.py --flink flink-snap.csv --mysql mysql-seqN.csv
Both CSVs: c_count,custdist (header). Exit 0 if identical buckets+values.
"""
import argparse, csv, sys

def load(p):
    d = {}
    with open(p, encoding='utf-8') as f:
        r = csv.DictReader(f)
        for row in r:
            d[int(row['c_count'])] = int(row['custdist'])
    return d

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--flink', required=True); ap.add_argument('--mysql', required=True)
    a = ap.parse_args()
    f, m = load(a.flink), load(a.mysql)
    if f == m:
        print(f'MATCH buckets={len(m)}'); return
    print('MISMATCH')
    for k in sorted(set(f) | set(m)):
        if f.get(k) != m.get(k):
            print(f'  bucket {k}: flink={f.get(k)} mysql={m.get(k)}')
    sys.exit(1)

if __name__ == '__main__':
    main()
