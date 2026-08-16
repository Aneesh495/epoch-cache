"""Capture matched policy runs, source hashes and semantic negative controls."""
from datetime import datetime, timezone
from pathlib import Path
import argparse
import csv
import gzip
import json
import platform
import shutil
import subprocess
import tempfile
import time

from fixtures import WORKLOADS, generate, workload_budget
from live import demo
from recovery import capture as capture_recovery
from repetitions import POLICIES, SLO_NS, hardware, plan, summarize
from verify import check, digest, load, verify_bundle, verify_paths, verify_run

ROOT = Path(__file__).resolve().parents[1]
BUDGET = 12_288


def git(*arguments):
    return subprocess.check_output(["git", "-C", ROOT, *arguments], text=True).strip()


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def pack(raw, compressed):
    with raw.open("rb") as source, compressed.open("xb") as target:
        with gzip.GzipFile(filename="", fileobj=target, mode="wb", compresslevel=3, mtime=0) as stream:
            shutil.copyfileobj(source, stream)
    raw.unlink()


def run(binary, trace, destination, spec):
    started = time.monotonic_ns()
    subprocess.run([
        binary, "replay", "--input", trace, "--out", destination, "--name", spec["name"],
        "--policy", spec["policy"].replace("_", "-"), "--bytes-per-tenant", str(spec["bytes_per_tenant"]),
        "--slo-ns", str(spec["slo_ns"]),
    ], check=True, timeout=120)
    wall_ns = time.monotonic_ns() - started
    pack(destination / "ledger.csv", destination / "ledger.csv.gz")
    return wall_ns


def negatives(binary, artifacts):
    with tempfile.TemporaryDirectory(prefix="epoch-negative-") as scratch:
        directory = Path(scratch)
        trace = directory / "input.csv"
        spec = dict(name=WORKLOADS[0], policy="lru", bytes_per_tenant=BUDGET, slo_ns=SLO_NS, count=128)
        generate(trace, spec["name"], spec["count"])
        clean = directory / "clean"
        run(binary, trace, clean, spec)
        verify_run(clean, spec)
        report = load(clean / "report.json")
        with gzip.open(clean / "ledger.csv.gz", "rt", newline="") as handle:
            rows = list(csv.reader(handle))
        first = next(index for index, row in enumerate(rows[1:], start=1) if int(row[7]) > 0)
        results = {}
        for name in ("wrong_generation", "altered_clock", "absent_origin_work", "forged_throughput"):
            target = artifacts / name
            target.mkdir(parents=True)
            modified = [row[:] for row in rows]
            changed_report = dict(report)
            if name == "wrong_generation":
                modified[first][4] = str(int(modified[first][4]) + 100)
            if name == "altered_clock":
                modified[first][0] = str(int(modified[first][0]) + 1)
            if name == "absent_origin_work":
                modified[first][7] = "0"
            if name == "forged_throughput":
                changed_report["active_rate_milli"] *= 10
            save(target / "report.json", changed_report)
            with gzip.open(target / "ledger.csv.gz", "wt", newline="") as stream:
                csv.writer(stream).writerows(modified)
            checksum_map = {name: digest(target / name) for name in ("report.json", "ledger.csv.gz")}
            verify_paths(target, checksum_map)
            try:
                verify_run(target, spec)
            except ValueError as failure:
                results[name] = {"result": "rejected", "reason": str(failure), "modified_checksums": checksum_map}
            else:
                raise ValueError(f"{name} escaped the independent verifier")
        return results


def campaign(binary, viewer, output, scale, require_clean):
    if require_clean:
        check(not git("status", "--porcelain"), "capture requires a clean source checkout")
    source = git("rev-parse", "HEAD")
    source_files = {path: digest(ROOT / path) for path in git("ls-files", "-z").split("\0") if path}
    output.parent.mkdir(parents=True, exist_ok=True)
    output.mkdir()
    (output / "runs").mkdir()
    limit = [400_000, 400_000, 200_000, 24_000, 64_000, 64_000] if scale == "full" else [2500, 2500, 1500, 1500, 1500, 1500]
    evidence = {
        "schema": 1, "campaign": scale, "source": source, "source_files": source_files,
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "toolchain": subprocess.check_output(["rustc", "-Vv"], text=True).strip(),
        "platform": platform.platform(),
        "cpu": platform.machine(),
        "hardware": hardware(),
        "python": platform.python_version(),
        "binary_sha256": digest(binary),
        "inputs": {}, "runs": [], "comparison": [],
    }
    with tempfile.TemporaryDirectory(prefix="epoch-traces-") as scratch:
        work = Path(scratch)
        for workload_index, (name, count) in enumerate(zip(WORKLOADS, limit)):
            trace = work / f"{name}.csv"
            generate(trace, name, count)
            evidence["inputs"][name] = {"sha256": digest(trace), "requests": count, "bytes": trace.stat().st_size}
            order = POLICIES[workload_index:] + POLICIES[:workload_index]
            for policy in order:
                run_id = f"{name}-{policy}"
                spec = dict(id=run_id, name=name, policy=policy, bytes_per_tenant=workload_budget(name), slo_ns=SLO_NS, count=count)
                destination = output / "runs" / run_id
                spec["wall_ns"] = run(binary, trace, destination, spec)
                evidence["runs"].append(spec)
                evidence["comparison"].append(load(destination / "report.json"))
            trace.unlink()
        (output / "repetitions").mkdir()
        repeated, captured_inputs = [], {}
        for spec in plan(scale):
            name = spec["name"]
            trace = work / f"{name}-timing.csv"
            if name not in captured_inputs:
                generate(trace, name, spec["count"])
                captured_inputs[name] = {"sha256": digest(trace), "requests": spec["count"], "bytes": trace.stat().st_size}
            destination = output / "repetitions" / spec["id"]
            spec["wall_ns"] = run(binary, trace, destination, spec)
            repeated.append((spec, load(destination / "report.json")))
        summary = summarize(repeated)
        save(output / "repetitions.json", {
            "schema": 1, "inputs": captured_inputs, "runs": [spec for spec, _ in repeated], "summary": summary,
        })
        evidence["repetitions"] = summary
        evidence["repetition_requests"] = sum(spec["count"] for spec, _ in repeated)
    evidence["recovery"] = capture_recovery(output / "recovery.log")
    save(output / "live.json", demo(binary, viewer))
    save(output / "negative-controls.json", negatives(binary, output / "negative-cases"))
    evidence["executed_requests"] = sum(spec["count"] for spec in evidence["runs"])
    evidence["files"] = {path.relative_to(output).as_posix(): digest(path) for path in sorted(output.rglob("*")) if path.is_file()}
    save(output / "evidence.json", evidence)
    verify_bundle(output, ROOT, source)
    return evidence


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--viewer", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--scale", choices=("quick", "full"), default="full")
    parser.add_argument("--allow-dirty", action="store_true", help="development run only")
    args = parser.parse_args()
    result = campaign(args.binary.resolve(), args.viewer, args.out, args.scale, not args.allow_dirty)
    print(json.dumps({"source": result["source"], "verified_requests": result["executed_requests"] + result["repetition_requests"]}, sort_keys=True))
