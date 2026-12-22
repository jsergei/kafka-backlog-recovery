#!/usr/bin/env python3
"""Compare saved predictions with results.   ./compare.py steady"""
import collections, json, pathlib, sys

ROOT = pathlib.Path(__file__).resolve().parent


def main():
    block = sys.argv[1]
    pred = json.loads((ROOT / "predictions" / f"{block.split('-kafka-')[0]}.json").read_text())["cases"]
    runs = collections.defaultdict(list)
    for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
        r = json.loads(line)
        runs[r["id"]].append(r)
    good = checked = 0
    print(f"{'case':46s}{'predicted':>12s}{'expected':>10s}{'recovered':>11s}  agrees")
    for cid, p in pred.items():
        done = [r for r in runs.get(cid, []) if r["outcome"] in ("recovered", "stuck")]
        if not done or "expected_count" not in p:
            continue
        got = sum(r["outcome"] == "recovered" for r in done)
        whole = len(done) == p["repeats"]
        lo, hi = p["expected_count"]
        ok = lo <= got <= hi if whole else None
        if ok is not None and not p.get("near_limit"):
            checked, good = checked + 1, good + ok
        note = "" if whole else f" ({len(done)} of {p['repeats']} runs done)"
        print(f"{cid:46s}{p['recovery_rate']:12.0%}{f'{lo}-{hi}':>10s}{f'{got}/{len(done)}':>11s}  {'yes' if ok else 'NO' if ok is False else '?'}{' (within 5% of the limit)' if p.get('near_limit') else ''}{note}")
    errors = [r["id"] for rs in runs.values() for r in rs if r["outcome"] == "error"]
    print(f"\n{good} of {checked} cases agree, not counting cases within 5% of the limit. Failed runs: {len(errors)} {errors or ''}")


if __name__ == "__main__":
    main()
