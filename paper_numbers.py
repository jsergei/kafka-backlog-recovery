#!/usr/bin/env python3
"""Numbers in the paper that no other script prints: totals, pooled rates, the trend test, batch probabilities and the
table of safe batch sizes. Counts come from results/, never typed in.   ./paper_numbers.py

The trend test and the pooled rates were added after the runs. The safe batch sizes are model output, not measured.
"""
import collections, json, math, pathlib
import model
from compare import interval

ROOT = pathlib.Path(__file__).resolve().parent
GROUPS = {"A": "steady", "B": "uneven", "C": "slowdown", "D": "size", "E": "saving", "F": "fiveminutes", "G": "retry", "H": "remedies", "I": "service", "J": "three"}
S, LIMIT, LONGEST_SLACK = 0.02, 3.0, 0.11      # mean seconds a record, poll limit, longest slack of the older protocol


def load(block):
    f = ROOT / "results" / f"{block}.jsonl"
    return [json.loads(x) for x in f.read_text().splitlines()] if f.exists() else []


def trend(good, total, score=(0, 1, 2)):
    """Cochran-Armitage test for a trend in rates: z and the two-sided p-value."""
    pooled = sum(good) / sum(total)
    t = sum(x * (k - n * pooled) for x, k, n in zip(score, good, total))
    v = pooled * (1 - pooled) * (sum(n * x * x for x, n in zip(score, total)) - sum(n * x for x, n in zip(score, total)) ** 2 / sum(total))
    z = t / math.sqrt(v)
    return z, math.erfc(abs(z) / math.sqrt(2))


def rate(name, runs):
    k, n = sum(r["outcome"] == "recovered" for r in runs), len(runs)
    lo, hi = interval(k, n) if n else (0, 0)
    print(f"  {name:62s}{k:4d} of {n:3d}{k / n if n else 0:7.1%}  ({lo:.1%} to {hi:.1%})")
    return k, n


def main():
    print("Runs and cases")
    cases, controls, done = 0, 0, {}
    for g, block in GROUPS.items():
        control = [r for r in load(block) if r["case"]["disturbance"]["type"] == "none"]
        done[g] = [r for r in load(block) if r["case"]["disturbance"]["type"] != "none"]
        ids = {r["id"] for r in done[g]}
        cases, controls = cases + len(ids), controls + len(control)
        print(f"  {g}  {len(ids):3d} cases {len(done[g]):4d} runs {len(control):3d} control runs")
    print(f"  all{cases:4d} cases {sum(map(len, done.values())):4d} runs {controls:3d} control runs")

    share = lambda r: round(r["case"]["max_poll_records"] * S / LIMIT * 100)
    load_of = lambda r: round(r["case"]["rate_per_consumer"] * S * 100)
    older = lambda r: r["case"]["protocol"] == "classic"
    print("\nPooled rates, with 95% Wilson intervals")
    rate("B, older protocol, batch at 70% or 80% of the limit", [r for r in done["B"] if older(r) and share(r) <= 80])
    rate("B, older protocol, 80% load, batch at 100% of the limit", [r for r in done["B"] if older(r) and share(r) == 100 and load_of(r) == 80])
    rate("B, older protocol, 80% load, spread 2, batch at 90%", [r for r in done["B"] if older(r) and share(r) == 90 and load_of(r) == 80 and r["case"]["work"]["cv"] == 2])
    fixed = [r for r in done["G"] if r["case"]["work"]["times"] == "fixed"]
    rows = [rate(f"G, times the same on every retry, about {k} full batches", [r for r in fixed if r["id"].endswith(f"batches{k}")]) for k in (5, 20, 60)]
    rate("G, times redrawn on every retry", [r for r in done["G"] if r["case"]["work"]["times"] == "fresh"])
    z, p = trend(*zip(*rows))
    print(f"  trend over the three backlogs of G: z = {z:.2f}, two-sided p = {p:.1e}")

    print("\nChance that a full batch fits, without slack and with the longest slack (older protocol)")
    seen = collections.OrderedDict(((c, n), None) for c in (0.5, 1, 2) for n in (105, 120, 135, 150))
    for c, n in list(seen) + [(1, 132), (2, 112)]:
        a, b = (model.fits(n, S, c, x) for x in (LIMIT, LIMIT + LONGEST_SLACK))
        print(f"  spread {c:<4} {n:3d} records  {a:.3f} to {b:.3f}")

    print("\nLargest batch that clears a backlog with a 99% chance when slow records stay slow: records, share of the limit")
    print("20 ms a record, 3 s limit, no slack. Batches in brackets are the full batches needed by the formula.")
    for rho in (0.5, 0.8):
        for waiting in (500, 538, 1500, 5000, 50000):
            row = [(n := model.batch_for_backlog(waiting, S, c, rho, LIMIT), model.full_batches(waiting, n, rho)) for c in (0.5, 1, 2)]
            print(f"  load {rho:.0%} {waiting:6d} waiting  " + "  ".join(f"spread {c}: {n:3d} {n * S / LIMIT:4.0%} ({k:.0f})" for c, (n, k) in zip((0.5, 1, 2), row)))


if __name__ == "__main__":
    main()
