#!/usr/bin/env python3
"""Block G: is each batch that Kafka really handed out a separate bet?   ./retries.py [retry]

The formula p^K guesses how many full batches a backlog holds. This counts them instead. Every different batch, full or
not, either was saved in the end or is the one the run got stuck on. Its chance of never fitting follows from its size,
so the expected number of stuck runs is the sum over the batches really fetched.
"""
import collections, json, pathlib, sys
import model, predict
from compare import interval

ROOT = pathlib.Path(__file__).resolve().parent


def main():
    block = sys.argv[1] if len(sys.argv) > 1 else "retry"
    cases = collections.defaultdict(list)
    for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
        r = json.loads(line)
        if r["case"]["work"]["times"] == "fixed" and r["outcome"] in ("recovered", "stuck"):
            cases[r["id"]].append(r)
    print(f"{'case':30s}{'runs':>5s}{'full batches per run':>22s}{'formula':>9s}{'recovered':>11s}{'p^K, K counted':>16s}{'full: chance of fitting':>25s}{'expected':>10s}{'stuck runs':>12s}{'expected':>10s}")
    for cid, runs in sorted(cases.items()):
        c = runs[0]["case"]
        n, w, q = c["max_poll_records"], c["work"], predict.PARAMS[c["protocol"]]
        limit, s = c["poll_limit_ms"] / 1000 + q["slack_s"][1], w["mean_ms"] / 1000
        full, stuck_on_full, expected, clear_counts = 0, 0, 0.0, []
        for r in runs:
            sizes = [b[1] for b in r["batch_log"] if b[6]]          # saved in the end, so each batch counts once
            if r["outcome"] == "recovered":
                clear_counts.append(sum(x == n for x in sizes))
            else:
                sizes.append(r["batch_log"][-1][1])                 # the one it is stuck on
                stuck_on_full += sizes[-1] == n
            full += sum(x == n for x in sizes)
            expected += sum(1 - model.fits(x, s, w["cv"], limit) for x in sizes)
        p, stuck = model.fits(n, s, w["cv"], limit), sum(r["outcome"] == "stuck" for r in runs)
        k = sum(clear_counts) / len(clear_counts) if clear_counts else float("nan")
        lo, hi = interval(full - stuck_on_full, full) if full else (0, 1)
        guess = model.full_batches(c["disturbance"]["seconds"] * c["rate_per_consumer"], n, c["rate_per_consumer"] * s)
        print(f"{cid:30s}{len(runs):5d}{f'{k:.1f} when recovered':>22s}{guess:9.1f}{(len(runs) - stuck) / len(runs):11.0%}{p**k:16.0%}{f'{1 - stuck_on_full / max(full, 1):.1%} ({lo:.1%} to {hi:.1%})':>25s}{p:10.1%}{stuck:12d}{expected:10.1f}")


if __name__ == "__main__":
    main()
