"""Object-count reference LRU miss curves from exact distinct reuse distance.

This model intentionally ignores payload bytes, expiry, purge, origin state and
the production cache policy. Tenant boundaries are preserved.
"""
from collections import Counter, defaultdict
from pathlib import Path
import argparse
import csv
import json

from fixtures import HEADER

LIMIT = 2_000_000


def profile(keys, capacities):
    if not capacities or any(type(c) is not int or c < 1 for c in capacities):
        raise ValueError("capacities must be positive integers")
    n=len(keys)
    if n>LIMIT:
        raise ValueError("trace exceeds request budget")
    # Fenwick tree has a one at each key's most recent position. The number
    # of ones after the previous touch is the distinct reuse distance.
    bit=[0]*(n+1)
    def update(i,delta):
        while i<=n:
            bit[i]+=delta
            i+=i & -i
    def prefix(i):
        total=0
        while i:
            total+=bit[i]
            i-=i & -i
        return total
    last={}
    distances=Counter()
    cold=0
    for i,key in enumerate(keys,1):
        previous=last.get(key)
        if previous is None:
            cold+=1
        else:
            distances[prefix(i-1)-prefix(previous)]+=1
            update(previous,-1)
        last[key]=i
        update(i,1)
    # Sorted histogram permits one increasing scan for all capacities.
    ordered=sorted(distances.items())
    misses={}
    hits=0
    cursor=0
    for cap in sorted(set(capacities)):
        while cursor<len(ordered) and ordered[cursor][0]<cap:
            hits+=ordered[cursor][1]
            cursor+=1
        misses[str(cap)]=n-hits
    return {"requests":n,"cold":cold,"reuse_distance":{str(d):v for d,v in ordered},
            "misses":misses}


def report(entries, capacities):
    groups=defaultdict(list)
    total=0
    for tenant,key in entries:
        total+=1
        if total>LIMIT:
            raise ValueError("trace exceeds request budget")
        groups[tenant].append(key)
    per={tenant:profile(keys,capacities) for tenant,keys in sorted(groups.items())}
    return {"model":"fully-associative-object-count-lru-per-tenant","requests":total,
            "per_tenant":per,
            "total_misses":{str(c):sum(p["misses"][str(c)] for p in per.values())
                            for c in sorted(set(capacities))}}


def trace(path):
    with path.open(newline="", encoding="utf-8") as stream:
        rows=csv.reader(stream)
        if tuple(next(rows, ()))!=HEADER:
            raise ValueError("unexpected replay header")
        for row in rows:
            if len(row)!=len(HEADER) or not row[1] or not row[2]:
                raise ValueError("invalid replay identity")
            yield row[1],row[2]


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input",type=Path)
    parser.add_argument("--capacities",nargs="+",type=int,default=[1,4,16,64,256])
    args=parser.parse_args()
    print(json.dumps(report(trace(args.input),args.capacities),sort_keys=True))
