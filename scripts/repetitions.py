"""Balanced matched cold-start timing trials for the release evidence."""
from statistics import median
import os
import platform
import subprocess

from fixtures import workload_budget

TRACES = ("expensive-scan", "large-obsolete", "wikimedia-cdn", "meta-cdn")
# Each of five full rounds places every policy in a different position.
POLICIES = ("lru", "lfu", "window", "cost_baseline", "cost_aware")
SLO_NS = 100_000


def plan(campaign):
    if campaign not in ("quick", "full"):
        raise ValueError("unknown campaign")
    rounds, count = (5, 16_000) if campaign == "full" else (2, 500)
    for index, workload in enumerate(TRACES):
        for trial in range(rounds):
            offset = (trial + index) % len(POLICIES)
            order = POLICIES[offset:] + POLICIES[:offset]
            for slot, policy in enumerate(order):
                yield {
                    "id": f"{workload}-trial-{trial + 1:02}-{policy}", "name": workload,
                    "policy": policy, "round": trial + 1, "slot": slot + 1, "count": count,
                    "bytes_per_tenant": workload_budget(workload), "slo_ns": SLO_NS,
                }


def hardware():
    model = platform.processor() or platform.machine()
    if platform.system() == "Linux":
        with open("/proc/cpuinfo", encoding="utf-8") as stream:
            for line in stream:
                if line.startswith(("model name", "Hardware")):
                    model = line.split(":", 1)[1].strip()
                    break
    if platform.system() == "Darwin":
        model = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
    if platform.system() == "Windows":
        model = os.environ.get("PROCESSOR_IDENTIFIER", model)
    return {"model": model, "logical_cpus": os.cpu_count(), "runner": os.environ.get("RUNNER_ENVIRONMENT", "local")}


def spread(values):
    return {"min": min(values), "median": median(values), "max": max(values)}


def summarize(pairs):
    groups = {}
    for spec, report in pairs:
        pair = (spec["name"], spec["policy"])
        groups.setdefault(pair, []).append((spec, report))
    result = []
    for (name, policy), items in groups.items():
        first = items[0][1]["totals"]
        invariant = ("requests", "misses", "origin_requests", "origin_work", "served_bytes", "freshness_violations")
        for _, report in items:
            if any(report["totals"][key] != first[key] for key in invariant):
                raise ValueError(f"decision counts varied between {name} {policy} repetitions")
        result.append({
            "name": name, "policy": policy, "trials": len(items),
            "p95_ns": spread([report["p95_ns"] for _, report in items]),
            "p99_ns": spread([report["p99_ns"] for _, report in items]),
            "process_wall_ns": spread([spec["wall_ns"] for spec, _ in items]),
        })
    return sorted(result, key=lambda row: (row["name"], row["policy"]))
