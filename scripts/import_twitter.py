"""Project an attributed Twitter sample to stable object IDs and bounded GET rows."""
from pathlib import Path
import argparse
import csv
import hashlib

SOURCE_SHA = "f3f47903f0aad7a83260f5df63910c694da94ec7eee91bbde98cc34d46dabfe6"
ROWS = 24_000


def normalize(source, destination):
    with source.open("rb") as handle:
        if hashlib.file_digest(handle, "sha256").hexdigest() != SOURCE_SHA:
            raise ValueError("unrecognized Twitter sample")
    selected = []
    with source.open(encoding="utf-8", newline="") as incoming:
        for timestamp, key, _key_bytes, payload, _client, operation, _ttl in csv.reader(incoming):
            size = int(payload)
            if operation == "get" and 0 <= size <= 16_384:
                selected.append((int(timestamp), key, size))
            if len(selected) == ROWS:
                break
    if len(selected) != ROWS:
        raise ValueError("source sample truncated")

    ids = {}
    latest = {}
    with destination.open("x", encoding="utf-8", newline="") as outgoing:
        writer = csv.writer(outgoing, lineterminator="\n")
        writer.writerow(("seconds", "object", "bytes", "changed"))
        for seconds, key, size in sorted(selected, key=lambda row: row[0]):
            object_id = ids.setdefault(key, len(ids))
            prior = latest.get(object_id, size)
            writer.writerow((seconds, object_id, size, int(prior != size)))
            latest[object_id] = size


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    normalize(args.source, args.destination)
