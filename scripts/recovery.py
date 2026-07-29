"""Collect and validate the disk recovery observations emitted by the Rust tests."""
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
STAGES = {
    "write": ("after_record", "after_trim", "after_watermark", "after_commit"),
    "purge": ("after_delete", "after_watermark", "after_commit"),
}
KILLS = {("replace", "after_trim"), ("purge", "after_delete"), ("purge", "after_commit")}


def capture(path):
    output = subprocess.check_output(
        ["cargo", "test", "--locked", "--lib", "disk::tests", "--", "--nocapture", "--test-threads=1"],
        cwd=ROOT, timeout=120, text=True,
    )
    path.write_text(output, encoding="utf-8")
    return verify(path)


def verify(path):
    text = path.read_text(encoding="utf-8")
    exits, kills = set(), set()
    for kind, mutation, stage, fields in re.findall(r"recovery (exit|kill) (\w+) (\w+) ((?:\d+ ?)+)", text):
        numbers = list(map(int, fields.split()))
        committed = stage == "after_commit"
        if kind == "exit":
            case, watermark, version, side, charge = numbers
            identity = mutation, stage, case
            expected_version = 1 if not committed else 2 if mutation == "write" else 0
            expected_side = not committed or mutation == "purge" and case % 2 == 0
            if identity in exits or watermark != (20 if committed else 10) or version != expected_version:
                raise ValueError(f"invalid disk recovery at {identity}")
            if side != int(expected_side) or not 0 <= charge <= 1_600:
                raise ValueError(f"invalid recovered quota or side record at {identity}")
            exits.add(identity)
        else:
            journal_bytes, alpha, beta = numbers
            identity = mutation, stage
            if identity in kills or alpha != (0 if committed else 16) or beta != 1:
                raise ValueError(f"invalid recovered tenant after kill at {identity}")
            if (journal_bytes == 0 if committed else journal_bytes > 512) is False:
                raise ValueError(f"unexpected rollback journal at {identity}")
            kills.add(identity)
    wanted = {(mutation, stage, case) for mutation, stages in STAGES.items() for stage in stages for case in range(6)}
    if exits != wanted or kills != KILLS or "test result: ok." not in text:
        raise ValueError("incomplete disk recovery campaign")
    return {"process_exits": len(exits), "forced_kills": len(kills)}
