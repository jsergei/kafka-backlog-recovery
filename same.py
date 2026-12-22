#!/usr/bin/env python3
"""Do cases run one at a time end the same way as cases run side by side?   ./same.py checks checks-alone

Exits with 1 if any case ended in a way it never ended in the first block.
"""
import collections, json, pathlib, sys

ROOT = pathlib.Path(__file__).resolve().parent


def outcomes(block):
    out = collections.defaultdict(set)
    for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
        r = json.loads(line)
        out[r["id"]].add(r["outcome"])
    return out


side_by_side, alone = outcomes(sys.argv[1]), outcomes(sys.argv[2])
different = [cid for cid, o in side_by_side.items() if not alone.get(cid) or not alone[cid] <= o]
print(f"{len(side_by_side) - len(different)} of {len(side_by_side)} cases end the same way. Different or missing: {different or 'none'}")
sys.exit(bool(different))
