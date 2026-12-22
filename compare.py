#!/usr/bin/env python3
"""Compare saved predictions with results.   ./compare.py steady"""
import collections, json, math, pathlib, statistics, sys

ROOT = pathlib.Path(__file__).resolve().parent


def interval(k, n, z=1.96):
    """95% Wilson interval for a rate of k out of n."""
    mid, half = (k + z * z / 2) / (n + z * z), z * math.sqrt(k * (n - k) / n + z * z / 4) / (n + z * z)
    return max(0.0, mid - half), min(1.0, mid + half)


def measured(name, predicted, values):
    """A measured quantity next to the predicted median and middle 90%."""
    v = [x for x in values if x is not None]
    if not predicted or not v:
        return ""
    return f"  {name}: {statistics.median(v):.1f} ({min(v):.1f} to {max(v):.1f}), predicted {predicted[0]} ({predicted[1]} to {predicted[2]})"


def main():
    block = sys.argv[1]
    pred = json.loads((ROOT / "predictions" / f"{block.split('-kafka-')[0]}.json").read_text())["cases"]
    runs = collections.defaultdict(list)
    for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
        r = json.loads(line)
        runs[r["id"]].append(r)
    good = checked = 0
    print(f"{'case':46s}{'predicted':>12s}{'expected':>10s}{'recovered':>11s}  {'95% interval':14s}agrees")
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
        low, high = interval(got, len(done))
        print(f"{cid:46s}{p['recovery_rate']:12.0%}{f'{lo}-{hi}':>10s}{f'{got}/{len(done)}':>11s}  {f'{low:.0%} to {high:.0%}':14s}{'yes' if ok else 'NO' if ok is False else '?'}{' (within 5% of the limit)' if p.get('near_limit') else ''}{note}")
        if "each_run" in p and all("stopped_place" in r for r in done):
            fit = sum(r["outcome"] == p["each_run"][r["stopped_place"]] for r in done)
            places = ", ".join(f"place {i}: {sum(r['outcome'] == 'recovered' for r in done if r['stopped_place'] == i)} of {sum(r['stopped_place'] == i for r in done)} recovered, predicted {x}" for i, x in enumerate(p["rate_by_stopped_place"]))
            print(f"      run by run, from the stopped member's place in the id order: {fit} of {len(done)} as predicted ({places})")
        ended = [r.get("recovered_after_slow_s", r["recovered_after_s"]) for r in done]
        extra = measured("seconds to recover", p.get("recovery_s"), ended) + measured("saved while slow", p.get("saved_while_slow"), [r.get("saved_while_slow") for r in done])
        if extra:
            print(f"    {extra}")
    for cid, p in pred.items():
        if p["outcome"] in ("noticed", "unnoticed"):
            for r in runs.get(cid, []):
                ok = r["outcome"] == p["outcome"]
                checked, good = checked + 1, good + ok
                print(f"{cid:46s}{p['outcome']:>12s}{'':>10s}{r['outcome']:>11s}  {'yes' if ok else 'NO'}  after {r.get('hang_noticed_s')} s, predicted {p.get('hang_noticed_s')}")
    errors = [r["id"] for rs in runs.values() for r in rs if r["outcome"] == "error"]
    print(f"\n{good} of {checked} cases agree, not counting cases within 5% of the limit. Failed runs: {len(errors)} {errors or ''}")


if __name__ == "__main__":
    main()
