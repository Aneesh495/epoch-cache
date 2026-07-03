"""Independent LRU oracle for the trace's per-tenant locality profile."""
from collections import OrderedDict
import random
import unittest
from locality import profile, report


def simulate(keys, capacity):
    entries=OrderedDict()
    misses=0
    for key in keys:
        if key in entries:
            entries.move_to_end(key)
        else:
            misses+=1
            entries[key]=None
            if len(entries)>capacity:
                entries.popitem(last=False)
    return misses


class LocalityTests(unittest.TestCase):
    def test_same_popularity_different_locality(self):
        grouped=[k for k in range(8) for _ in range(20)]
        cyclic=list(range(8))*20
        self.assertEqual(profile(grouped,[4])["misses"]["4"],8)
        self.assertEqual(profile(cyclic,[4])["misses"]["4"],160)

    def test_seeded_oracle_and_tenant_isolation(self):
        rng=random.Random(1035)
        for _ in range(40):
            trace=[rng.randrange(12) for _ in range(rng.randrange(80))]
            caps=[1,2,4,8,16]
            p=profile(trace,caps)
            for cap in caps:
                self.assertEqual(p["misses"][str(cap)],simulate(trace,cap))
        x=report([("alpha","same"),("beta","same"),("alpha","same")],[1])
        self.assertEqual(x["per_tenant"]["alpha"]["misses"]["1"],1)
        self.assertEqual(x["per_tenant"]["beta"]["misses"]["1"],1)
        self.assertEqual(x["total_misses"]["1"],2)
