#!/usr/bin/env python3
"""Added after the counted runs of the applications: tables, and why two cases of the line item application missed. Changes no prediction.   apps_after.py [--quick]"""
import bisect, collections, json, pathlib, random, statistics, sys
import apps, model
from compare import interval
from run_cases import read_events
mean, here = statistics.fmean, pathlib.Path(__file__).resolve().parent
load = lambda f: json.loads((here / f).read_text())
data, cases, predicted, inputs = load("results/apps-times.json"), load("cases/apps.json")["cases"], load("predictions/apps.json")["cases"], load("params-aws.json")["classic"]
runs = [json.loads(line) for line in open(here / "results/apps.jsonl")]
lines = {m: apps.connections("items", r) for m, r in data["times_ms"]["items"].items()}

print("| Case | Saved prediction | Saved range | Recovered | 95% interval | Inside |\n| --- | --- | --- | --- | --- | --- |")
count = {}
for c in cases:
    got, p = [r for r in runs if r["id"] == c["id"]], predicted.get(c["id"], {})
    k = count[c["id"]] = sum(r["outcome"] == "recovered" for r in got)
    if "recovery_rate" in p:
        (low, high), (a, b) = interval(k, len(got)), p["expected_count"]
        print(f"| {c['id']} | {p['recovery_rate']:.0%} | {a} to {b} of {c['repeats']} | {k}/{len(got)} | {low:.0%} to {high:.0%} | {'yes' if a <= k <= b else '**no**'} |")
gap = 100 * (count["items-batches2"] - count["items-batches50"]) / 30
print(f"\nLine items, gap between the smallest and the largest backlog: {gap:.0f} points (the rule asked for at least 30)\n")

# speed against the calibration of the same machine, from the raw logs
def ratio(batches, m):
    a, b, _ = lines[m]
    return sum(sum(e["record_ms"]) for e in batches) / sum(a + b * x for e in batches for x in e["line_items"])
speed = collections.defaultdict(list)
for r in runs:
    if "items" not in r["id"]: continue
    events = read_events(here / "runs/apps" / f"{r['id']}-{r['repeat']}", 0)
    starts, batches = [e["t"] for e in events if e["e"] == "start"], [e for e in events if e["e"] == "batch"]
    if len(starts) < 2:
        speed[r["id"], "whole run"].append(ratio(batches, r["machine"])); continue
    new = [e for e in batches if e["polled_at"] >= starts[1]]
    for name, part in (("before the kill", [e for e in batches if e["polled_at"] < starts[1]]), ("first batch after it", new[:1]), ("batches 2 to 5", new[1:5]), ("batch 20 on", new[19:])):
        if part: speed[r["id"], name].append(ratio(part, r["machine"]))
print("| Case | Part of the run | Runs | Time against the calibration, mean | Standard deviation |\n| --- | --- | --- | --- | --- |")
for (c, part), v in speed.items():
    print(f"| {c} | {part} | {len(v)} | {mean(v):.3f} | {statistics.pstdev(v):.3f} |")

# how slow the first records of a new process are, from the calibration only, and what a few percent of extra time would do
STEP, slow = 50, []
for i in range(0, 500, STEP):
    y = p = 0
    for m, calibration in data["times_ms"]["items"].items():
        a, b, _ = lines[m]
        for r in calibration:
            for j, (u, x) in enumerate(zip(r["members"][0][i:i + STEP], r["items"][i:i + STEP])):
                if i + j < 300 or (i + j) % 300 >= 20: y += u; p += a + b * x
    slow.append(y / p)
at = sorted((float(k), v) for k, v in data["startup_s"].items())
def startup(down):
    i = min(max(1, bisect.bisect(at, (down, []))), len(at) - 1); (a, x), (b, y) = at[i - 1], at[i]; w = min(1, max(0, (down - a) / (b - a)))
    return lambda rng: (1 - w) * rng.choice(x) + w * rng.choice(y)
def rate(case, m, extra, sims):
    a, b, found = lines[m]; speeds, left, k, back = [c[0] for c in found], [x for c in found for x in c[1]], case["by_machine"][m], 0
    down = k["disturbance"]["seconds"]
    for i in range(sims):
        rng, memo = random.Random(i), {}; v = rng.choice(speeds) * extra
        def one(rng, record, since, now):
            if record not in memo: memo[record] = v * (a + b * apps.line_items(rng))
            return memo[record] * rng.choice(left) / 1000 * (slow[since // STEP] if since < 500 else 1)
        back += apps.alone(rng, one=one, n=k["max_poll_records"], lam=k["rate_per_consumer"], limit=3.0, slack=model.classic_slack(*inputs["slack_s"]), r=inputs["rejoin_s"], down=down, startup=startup(down), observe=600, stall=65, guard=case["guard_share"]) is not None
    return back / sims
EXTRA = (1.0, 1.02, 1.03, 1.05)
print(f"\nFirst 50 records of a new process, against the later ones, in the calibration: {slow[0]:.3f}\n")
print("What the model gives when a new process starts slowly and all work takes a little longer than calibrated:\n\n| Case | Measured | Saved prediction | " + " | ".join("as calibrated" if x == 1 else f"{x - 1:.0%} longer" for x in EXTRA) + " |\n|" + " --- |" * (3 + len(EXTRA)))
for c in cases:
    if c["id"].startswith("items"):
        print(f"| {c['id']} | {count[c['id']] / c['repeats']:.0%} | {predicted[c['id']]['recovery_rate']:.0%} | " + " | ".join(f"{mean(rate(c, m, x, 25 if '--quick' in sys.argv else 250) for m in lines):.0%}" for x in EXTRA) + " |")
