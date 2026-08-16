"""Independent replay and evidence checks. Requires only Python's standard library."""
from dataclasses import dataclass
from functools import lru_cache
from itertools import zip_longest
from pathlib import Path
import argparse
import csv
import gzip
import hashlib
import json
import math

from fixtures import WORKLOADS, fingerprint, rows, workload_budget
from live import verify as verify_live

from recovery import verify as verify_recovery
from repetitions import POLICIES, SLO_NS, plan, summarize
FIELDS = (
    "requests", "misses", "origin_requests", "origin_work", "uncached_work",
    "served_bytes", "requested_bytes", "freshness_violations", "slo_violations",
    "allocations", "allocated_bytes", "max_charged_bytes", "active_ns",
)
EVENT_FIELDS = (
    "at", "tenant", "key", "class", "generation", "version", "completion",
    "origin_work", "served_bytes", "latency_ns", "allocations", "allocated_bytes", "charged_bytes",
)
MASK = (1 << 64) - 1


def check(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def load(path):
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def verify_paths(directory, checksums, limit=1_000_000_000):
    consumed = 0
    for name, expected in checksums.items():
        relative = Path(name)
        check(not relative.is_absolute() and ".." not in relative.parts, "invalid checksum path")
        path = directory / relative
        check(path.is_file() and path.resolve().is_relative_to(directory.resolve()), "missing or external checksum path")
        consumed += path.stat().st_size
        check(consumed <= limit, "evidence exceeds the byte bound")
        check(digest(path) == expected, f"checksum mismatch for {name}")


@lru_cache(maxsize=32768)
def coordinates(key):
    hashed = 0xCBF29CE484222325
    for byte in key.encode("utf-8"):
        hashed = ((hashed ^ byte) * 0x100000001B3) & MASK
    hashed ^= hashed >> 33
    hashed = (hashed * 0x9E3779B185EBCA87) & MASK
    hashed ^= hashed >> 29
    return tuple((hashed >> offset) & 511 for offset in (0, 16, 32, 48))


@dataclass
class Copy:
    revision: int
    size: int
    cost: int
    validated: int
    missing: bool
    charged: int
    last: int
    hits: int = 1
    window: bool = False


class Reference:
    def __init__(self, policy, budget):
        self.policy = policy
        self.budget = budget
        self.copies = {}
        self.backoffs = {}
        self.identities = {}
        self.serial = 0
        self.frequency = [bytearray(512) for _ in range(4)]
        self.samples = 0
        self.windowed = policy in ("window", "cost_aware")
        self.charge = 0
        self.window_charge = 0

    def evict(self, key):
        prior = self.copies.pop(key, None)
        if prior:
            self.charge -= prior.charged
            if prior.window:
                self.window_charge -= prior.charged

    def record(self, key):
        if self.samples == 4096:
            self.frequency = [bytearray(count // 2 for count in row) for row in self.frequency]
            self.samples //= 2
        self.samples += 1
        for row, index in zip(self.frequency, coordinates(key)):
            row[index] = min(255, row[index] + 1)

    def worth(self, key):
        count = max(1, min(row[index] for row, index in zip(self.frequency, coordinates(key))))
        return count * (self.copies[key].cost if self.policy == "cost_aware" else 1)

    def rank(self, key):
        copy = self.copies[key]
        if copy.window or self.policy == "lru":
            score = 0
        elif self.policy in ("lfu", "window"):
            score = copy.hits
        elif self.policy == "cost_baseline":
            score = (copy.cost << 32) // copy.charged
        else:
            score = (copy.cost * copy.hits << 32) // copy.charged
        return score, copy.last

    def insert(self, key, revision, size, cost, at, missing):
        self.evict(key)
        weight = ((size + 2 * len(key.encode("utf-8")) + 256 + 63) // 64) * 64
        if weight > self.budget:
            return False
        self.copies[key] = Copy(revision, size, cost, at, missing, weight, self.serial, window=self.windowed)
        self.charge += weight
        self.window_charge += weight if self.windowed else 0

        while self.window_charge > self.budget // 10:
            trial = min((key for key, copy in self.copies.items() if copy.window), key=self.rank)
            candidate = self.copies[trial]
            deficit = max(0, self.charge - self.budget)
            displaced = []
            freed = 0
            if self.window_charge > self.budget:
                self.evict(trial)
                continue
            if deficit:
                for victim in sorted((key for key, copy in self.copies.items() if not copy.window), key=self.rank):
                    displaced.append(victim)
                    freed += self.copies[victim].charged
                    if freed >= deficit:
                        break
            if freed < deficit or (displaced and self.worth(trial) <= sum(self.worth(key) for key in displaced)):
                self.evict(trial)
            else:
                for victim in displaced:
                    self.evict(victim)
                candidate.window = False
                self.window_charge -= candidate.charged

        while self.charge > self.budget:
            main = [key for key, copy in self.copies.items() if not copy.window]
            self.evict(min(main or self.copies, key=self.rank))
        return key in self.copies

    def step(self, tick, key, size, cost, source, purge, allow_stale, request_number):
        revision = self.identities.setdefault(key, request_number)
        if purge:
            self.serial += 1
            revision = self.identities[key] = request_number
            self.evict(key)
            self.backoffs.pop(key, None)
        self.serial += 1
        if self.windowed:
            self.record(key)

        copy = self.copies.get(key)
        backed_off = self.backoffs.get(key, 0) > tick
        classification = "backoff" if backed_off else "loading"
        reply = None
        if copy:
            age = tick - copy.validated
            if age < 500:
                classification = "negative" if copy.missing else "fresh"
                reply = copy
            elif not copy.missing and allow_stale:
                if backed_off and age < 900:
                    classification, reply = "outage_stale", copy
                elif not backed_off and age < 600:
                    classification, reply = "revalidating", copy
            if reply:
                copy.last, copy.hits = self.serial, min(0xFFFFFFFF, copy.hits + 1)

        completion, generation, origin_work = "none", 0, 0
        if not backed_off and classification not in ("fresh", "negative"):
            generation = self.serial
            origin_work = cost
            if source == "down":
                self.backoffs = {name: end for name, end in self.backoffs.items() if end > tick}
                if len(self.backoffs) == 16 and key not in self.backoffs:
                    self.backoffs.pop(min(self.backoffs, key=lambda name: (self.backoffs[name], name)))
                self.backoffs[key] = tick + 100
                completion = "origin_failed"
            else:
                missing = source == "missing"
                old_cost = cost
                if copy and copy.revision == revision:
                    origin_work = max(1, cost // 8)
                    old_cost = copy.cost
                self.serial += 1
                self.backoffs.pop(key, None)
                stored = self.insert(key, revision, size, old_cost, tick, missing)
                completion = "stored" if stored else "rejected"

        if reply:
            check(reply.revision == revision and reply.size == size, "reference returned obsolete identity or payload")
        return classification, generation, reply.revision if reply else 0, completion, origin_work, reply.size if reply else 0


def verify_run(run_dir, spec):
    report = load(run_dir / "report.json")
    check(report["schema"] == 1, "report schema")
    for field in ("name", "policy", "bytes_per_tenant", "slo_ns"):
        check(report[field] == spec[field], f"mismatched run config {field}")
    budget, policy = report["bytes_per_tenant"], report["policy"]
    check(policy in POLICIES and 256 <= budget <= 16_777_216, "invalid run configuration")
    check(0 < spec["count"] <= 2_000_000 and spec["slo_ns"] > 0, "invalid run dimensions")
    models = {tenant: Reference(policy, budget) for tenant in ("alpha", "beta")}
    totals = {field: 0 for field in FIELDS}
    per_tenant = {tenant: dict(totals) for tenant in models}
    timings = []
    origin = rows(spec["name"], spec["count"])
    with gzip.open(run_dir / "ledger.csv.gz", "rt", newline="") as stream:
        ledger = csv.reader(stream)
        check(tuple(next(ledger)) == EVENT_FIELDS, "ledger schema")
        for index, (request, row) in enumerate(zip_longest(origin, ledger), start=1):
            check(request is not None and row is not None and len(row) == len(EVENT_FIELDS), f"missing or malformed request {index}")
            at, tenant, key, size, cost, availability, purge, stale = request
            check(row[:3] == [str(at), tenant, key], f"clock, tenant or key diverged at row {index}")
            model = models[tenant]
            expected = model.step(at, key, size, cost, availability, purge, stale, index)
            actual = row[3], int(row[4]), int(row[5]), row[6], int(row[7]), int(row[8])
            if actual != expected:
                raise ValueError(f"event diverged at row {index}: observed {actual}, expected {expected}")
            timing, allocations, allocated, charge = map(int, row[9:])
            check(timing > 0 and allocations >= 0 and allocated >= 0, "invalid measurement domain")
            check(charge == model.charge <= budget, f"quota drift at row {index}")
            timings.append(timing)
            deltas = (1, int(not expected[2]), int(bool(expected[1])), expected[4], cost,
                      expected[5], size, 0, int(timing > spec["slo_ns"]), allocations, allocated, charge, timing)
            for summary in (totals, per_tenant[tenant]):
                for name, value in zip(FIELDS, deltas):
                    summary[name] = max(summary[name], value) if name == "max_charged_bytes" else summary[name] + value
    check(totals == report["totals"] and per_tenant == report["tenants"], "recomputed counters differ")
    check(report["active_rate_milli"] == len(timings) * 1_000_000_000_000 // sum(timings), "forged throughput")
    check(report["origin_work_saved"] == totals["uncached_work"] - totals["origin_work"], "origin work saved differs")
    hits = [row["served_bytes"] / row["requested_bytes"] for row in per_tenant.values() if row["requested_bytes"]]
    squares = sum(hit * hit for hit in hits)
    fairness = None if not squares else sum(hits) ** 2 / (len(hits) * squares)
    check(report["jain_byte_hit"] is None if fairness is None else math.isclose(report["jain_byte_hit"], fairness), "tenant fairness differs")
    timings.sort()
    for percentile in (95, 99):
        check(report[f"p{percentile}_ns"] == timings[(len(timings) * percentile + 99) // 100 - 1], "latency percentile differs")
    return report


def verify_bundle(directory, source_tree, expected_source):
    catalog = load(directory / "evidence.json")
    check(catalog["schema"] == 1 and catalog["source"] == expected_source, "wrong source revision")
    required = {"live.json", "negative-controls.json", "repetitions.json", "recovery.log"}
    for name in WORKLOADS:
        for policy in POLICIES:
            prefix = f"runs/{name}-{policy}/"
            required.update({prefix + "ledger.csv.gz", prefix + "report.json"})
    mutation_names = {"wrong_generation", "altered_clock", "absent_origin_work", "forged_throughput"}
    for name in mutation_names:
        prefix = f"negative-cases/{name}/"
        required.update({prefix + "ledger.csv.gz", prefix + "report.json"})
    repetition_plan = list(plan(catalog["campaign"]))
    for spec in repetition_plan:
        prefix = f"repetitions/{spec['id']}/"
        required.update({prefix + "ledger.csv.gz", prefix + "report.json"})
    check(required.issubset(catalog["files"]), "required evidence is missing from the digest catalog")
    verify_paths(directory, catalog["files"])
    verify_paths(source_tree, catalog["source_files"])
    inputs = catalog["inputs"]
    check(set(inputs) == set(WORKLOADS), "missing input identities")
    for name, item in inputs.items():
        check(0 < item["requests"] <= 2_000_000, "input row count out of bounds")
        check(item == fingerprint(name, item["requests"]), f"regenerated input checksum differs for {name}")
    expected_runs = {(name, policy) for name in WORKLOADS for policy in POLICIES}
    declared_runs = [(spec["name"], spec["policy"]) for spec in catalog["runs"]]
    check(set(declared_runs) == expected_runs and len(declared_runs) == len(expected_runs), "missing or repeated policy run")
    verified = []
    for spec in catalog["runs"]:
        run_id = f"{spec['name']}-{spec['policy']}"
        check(spec["id"] == run_id, "malformed run identifier")
        check(spec["count"] == inputs[spec["name"]]["requests"], "run changed the matched input length")
        check(spec["bytes_per_tenant"] == workload_budget(spec["name"]) and spec["slo_ns"] == SLO_NS, "run changed matched budget or SLO")
        report = verify_run(directory / "runs" / run_id, spec)
        check(spec["wall_ns"] >= report["totals"]["active_ns"], "active time exceeds outer elapsed time")
        verified.append(report)
    check(verified == catalog["comparison"], "comparison differs from verified runs")
    check(sum(row["totals"]["requests"] for row in verified) == catalog["executed_requests"], "total replay count differs")
    if catalog["campaign"] == "full":
        check(catalog["executed_requests"] >= 1_000_000, "full campaign ran fewer than a million requests")
    repeated = load(directory / "repetitions.json")
    check(repeated["schema"] == 1 and len(repeated["runs"]) == len(repetition_plan), "repeated run shape differs")
    expected_input_sizes = {spec["name"]: spec["count"] for spec in repetition_plan}
    check(set(repeated["inputs"]) == set(expected_input_sizes), "repeated input names differ")
    for name, count in expected_input_sizes.items():
        check(repeated["inputs"][name] == fingerprint(name, count), f"repeated trace fingerprint differs for {name}")
    pairs = []
    for expected, recorded in zip(repetition_plan, repeated["runs"]):
        check({key: value for key, value in recorded.items() if key != "wall_ns"} == expected,
              "repeated run order or settings differ")
        report = verify_run(directory / "repetitions" / expected["id"], recorded)
        check(recorded["wall_ns"] >= report["totals"]["active_ns"], "repeated active time exceeds outer timer")
        pairs.append((recorded, report))
    check(sum(spec["count"] for spec, _ in pairs) == catalog["repetition_requests"], "repeated request count differs")
    check(summarize(pairs) == repeated["summary"] == catalog["repetitions"], "repeated timing summary differs")
    check(verify_recovery(directory / "recovery.log") == catalog["recovery"], "disk recovery summary differs")
    live = load(directory / "live.json")
    check("deadline" in live, "origin timeout experiment missing")
    check(verify_live(live) == live["verification"], "loopback summary differs")
    mutations = load(directory / "negative-controls.json")
    check(set(mutations) == mutation_names, "missing semantic negative")
    control = dict(name=WORKLOADS[0], policy="lru", bytes_per_tenant=12_288, slo_ns=100_000, count=128)
    for name, record in mutations.items():
        target = directory / "negative-cases" / name
        verify_paths(target, record["modified_checksums"])
        try:
            verify_run(target, control)
        except ValueError as failure:
            check(record["result"] == "rejected" and record["reason"] == str(failure), f"changed negative result {name}")
        else:
            raise ValueError(f"negative control unexpectedly accepted: {name}")
    return catalog


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("--source-tree", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--expect-source", required=True)
    args = parser.parse_args()
    result = verify_bundle(args.evidence, args.source_tree, args.expect_source)
    print(json.dumps({"source": result["source"], "verified_requests": result["executed_requests"] + result["repetition_requests"]}, sort_keys=True))
