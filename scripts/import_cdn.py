"""Reproduce the bounded Wikimedia and Meta CDN fixtures from pinned S3 byte ranges."""
import argparse
import csv
from decimal import Decimal
from pathlib import Path
import hashlib
import subprocess

ROWS = 64_000
INPUT_LIMIT = 8_388_608
MAX_PAYLOAD = 65_536
PROJECTIONS = {
    "wikimedia-cdn": ("wiki-cdn.csv", "98fcb0897251a37ee155eddd5940b2f74c038bd306dd5603f3d4e9c0d5f7c1e9"),
    "meta-cdn": ("meta-cdn.csv", "6aadd29e76e4579fc8df39bfea7d67e1fad5885ba7ab9850817ff88df7ee6cbd"),
}


def select(name, rows):
    if name == "wikimedia-cdn":
        for seconds, key, size, first_byte in rows:
            count = int(size)
            if 0 < count <= MAX_PAYLOAD:
                microseconds = Decimal(first_byte) * 1_000_000
                cost = min(500_000, max(1, int(microseconds)))
                yield int(seconds) * 1000, key, count, cost
    else:
        header = next(rows)
        expected = ["timestamp", "cacheKey", "OpType", "objectSize", "responseSize",
                    "responseHeaderSize", "rangeStart", "rangeEnd"]
        if header[:8] != expected:
            raise ValueError("unexpected CDN source header")
        for row in rows:
            stamp, key, operation, size, _, _, lower, upper = row[:8]
            count = int(size)
            if operation == "1" and lower == upper == "-1" and 0 < count <= MAX_PAYLOAD:
                yield int(stamp), key, count, 1 + count // 128


def project(name, compressed, output):
    if compressed.stat().st_size != INPUT_LIMIT:
        raise ValueError("expected the pinned eight MiB compressed prefix")
    with compressed.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != PROJECTIONS[name][1]:
            raise ValueError("compressed input checksum differs")
    with subprocess.Popen(["zstd", "-dc", compressed], stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, text=True) as child:
        try:
            rows = csv.reader(child.stdout, delimiter="\t" if name == "wikimedia-cdn" else ",")
            selected = select(name, rows)
            ids, sizes = {}, {}
            first, last = None, 0
            with output.open("x", newline="", encoding="utf-8") as stream:
                writer = csv.writer(stream, lineterminator="\n")
                writer.writerow(("at_ms", "object", "bytes", "cost", "changed"))
                for count, (at, key, size, cost) in enumerate(selected, 1):
                    if first is None:
                        first = at
                    if at < last:
                        raise ValueError("selected source timestamps regress")
                    last = at
                    identity = ids.setdefault(key, len(ids))
                    changed = sizes.get(identity, size) != size
                    sizes[identity] = size
                    writer.writerow((at - first, identity, size, cost, int(changed)))
                    if count == ROWS:
                        return
            raise ValueError("compressed prefix ended before the selected request count")
        finally:
            if child.poll() is None:
                child.terminate()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workload", choices=PROJECTIONS)
    parser.add_argument("compressed", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    project(args.workload, args.compressed, args.out)
