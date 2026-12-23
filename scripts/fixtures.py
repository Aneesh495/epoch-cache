"""Emit bounded, reproducible replay fixtures from a small pinned input."""
from bisect import bisect_right
from itertools import accumulate, chain
from pathlib import Path
import argparse
import csv
import hashlib
import json

ROOT = Path(__file__).resolve().parents[1]
HEADER = ("at", "tenant", "key", "bytes", "cost", "origin", "purge", "stale")
WIKI_SHA = "5bb252b40a71d5d3fbefbf405a7512d6ef56e67115c9c13f1bc3f71e7e7d9980"
TWITTER_SHA = "cbcb5a70ba39f24c17c905be4b4b0e25ee61a6bdc62778ab404c503f3fc9e0e1"
WORKLOADS = ("expensive-scan", "large-obsolete", "wikimedia-popularity", "twitter-chronological")
MASK = (1 << 64) - 1


class Random:
    def __init__(self, seed):
        self.state = seed

    def below(self, bound):
        self.state = (self.state + 0x9E3779B97F4A7C15) & MASK
        value = self.state
        value = ((value ^ (value >> 30)) * 0xBF58476D1CE4E5B9) & MASK
        value = ((value ^ (value >> 27)) * 0x94D049BB133111EB) & MASK
        return (value ^ (value >> 31)) % bound


def weights():
    raw = (ROOT / "fixtures/wikimedia-top-2025-10-01.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != WIKI_SHA:
        raise ValueError("Wikimedia input checksum differs")
    articles = json.loads(raw)["items"][0]["articles"][:512]
    return list(accumulate(row["views"] for row in articles))


def chronological(count):
    path = ROOT / "fixtures/twitter-cluster052-get-prefix.csv"
    with path.open("rb") as handle:
        if hashlib.file_digest(handle, "sha256").hexdigest() != TWITTER_SHA:
            raise ValueError("Twitter input checksum differs")
    if not 1 <= count <= 24_000:
        raise ValueError("Twitter excerpt contains 24,000 reads")
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        next(reader)
        for index, (seconds, key, size, changed) in enumerate(reader):
            if index == count:
                break
            number, payload = int(key), int(size)
            yield (int(seconds) * 1000, "beta" if number % 5 == 0 else "alpha", "object-" + key,
                   payload, 1 + payload // 128, "up" if payload else "missing", int(changed), 1)


def rows(workload, count):
    if workload == "twitter-chronological":
        yield from chronological(count)
        return
    rng = Random({"expensive-scan": 19029, "large-obsolete": 24071, "wikimedia-popularity": 2501001}[workload])
    cumulative = weights() if workload == "wikimedia-popularity" else []
    for index in range(count):
        tenant = "beta" if rng.below(5) == 0 else "alpha"
        selection = rng.below(100)
        if workload == "expensive-scan":
            key = rng.below(28) if selection < 68 else 128 + ((index // 2) % 510)
            size = 120 + (key % 5) * 72
            cost = 350 if key < 8 else 5 + key % 17
        elif workload == "large-obsolete":
            phase = (index // 4000) % 3
            key = phase * 40 + rng.below(38) if selection < 90 else 200 + rng.below(34)
            size = 2800 + (key % 4) * 300 if key >= 200 else 80 + key % 73
            cost = 1200 if key >= 200 else 7 + key % 4
        else:
            key = bisect_right(cumulative, rng.below(cumulative[-1]))
            size = 110 + key % 11 * 53
            cost = 4 + key % 19 * 3
        missing = key % 67 == 66
        down = 8_000 <= index % 12_000 < 8_480
        yield (index // 3, tenant, f"object-{key}", 0 if missing else size, cost,
               "missing" if missing else "down" if down else "up",
               int(index % 293 == 0), int(index % 7 != 0))


def fingerprint(workload, count):
    digest = hashlib.sha256()
    size = 0
    for row in chain((HEADER,), rows(workload, count)):
        line = (",".join(map(str, row)) + "\n").encode("utf-8")
        digest.update(line)
        size += len(line)
    return {"sha256": digest.hexdigest(), "requests": count, "bytes": size}


def generate(path, workload, count):
    if not 1 <= count <= 2_000_000:
        raise ValueError("request count out of range")
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(HEADER)
        writer.writerows(rows(workload, count))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workload", choices=WORKLOADS)
    parser.add_argument("count", type=int)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    generate(args.output, args.workload, args.count)
