#!/usr/bin/env python3
"""Does the checker agree with the runs?   ./checker_results.py

For every case the checker can judge (one consumer; a pause, restart or backlog; no guard, longer limit or second thread),
its answer is set against the saved results. Made after the runs, so it checks the tool, not the predictions. The checker
knows nothing of detection slack and is told nothing of KAFKA-21808.
"""
import collections, json, pathlib
import checker

ROOT = pathlib.Path(__file__).resolve().parent


def main():
    rows = collections.OrderedDict()
    for block in ("steady", "size", "fiveminutes", "uneven", "slowdown", "retry", "remedies", "aws"):
        for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
            r = json.loads(line)
            c, d = r["case"], r["case"]["disturbance"]
            if d["type"] in ("pause", "restart", "backlog") and not c["guard_share"] and not c.get("pause_poll") and c["consumers"] == 1:
                rows.setdefault((block, r["id"]), []).append(r)
    clear, right, wrong, odds = 0, 0, [], []
    for (block, cid), runs in rows.items():
        c = runs[0]["case"]
        d, w, k = c["disturbance"], c["work"], c["slowdown"]["factor"]
        s, lam = w["mean_ms"] / 1000 * k, c["rate_per_consumer"]
        cv, startup = 0 if w["times"] == "steady" else w["cv"], 0.48 if d["type"] == "restart" else 0
        waiting = d["records"] if d["type"] == "backlog" else (d["seconds"] + startup) * lam
        a = checker.check(c["poll_limit_ms"] / 1000, c["max_poll_records"], s, cv, lam, c["record_bytes"], rejoin=0.015, startup=startup,
                          backlog=round(waiting) if w["times"] == "fixed" else None)
        k, n = sum(r["outcome"] == "recovered" for r in runs), len(runs)
        if w["times"] == "fixed":
            odds.append((cid, a["chance_to_clear_if_slow_stays_slow"], a["verdict"], k, n))
            continue
        survives = a["verdict"] == "safe" or (d["seconds"] < a["survives_pause_s"] if "seconds" in d else waiting * s < a["usable_limit_s"])
        clear, ok = clear + 1, k > n / 2 if survives else k <= n / 2
        right += ok
        if not ok or 0 < k < n:
            wrong.append(f"  {'agrees' if ok else 'DIFFERS'}  {cid}: checker says {'recovers' if survives else 'stays stuck'} (a full batch fits {a['chance_full_batch_fits']:.0%}, load {a['load']:.0%}), {k} of {n} recovered")
    print(f"Steady times, and times drawn again on each retry: the checker's answer matches most runs in {right} of {clear} cases.")
    print("Cases that differ, or whose runs were split:")
    print("\n".join(wrong))
    print("\nSlow records that stay slow: chance to clear the backlog, against the runs")
    for cid, p, verdict, k, n in odds:
        print(f"  {cid:42s}{p:5.0%}  {verdict:8s} {k:3d} of {n}")


if __name__ == "__main__":
    main()
