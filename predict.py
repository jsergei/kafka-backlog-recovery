#!/usr/bin/env python3
"""Predict every case in a case file, before it is run.   ./predict.py cases/steady.json

Writes predictions/<name>.json. Commit it before the runs. Measured inputs (detection slack, rejoin time,
start-up time) come from params.json. A rate comes with the range of counts to expect, which covers both
chance and the uncertainty in the slack.
"""
import json, pathlib, sys
import model

ROOT = pathlib.Path(__file__).resolve().parent
PARAMS = json.loads((ROOT / "params.json").read_text())


def predict(case, runs=1500):
    q = PARAMS[case["protocol"]]
    limit, w = case["poll_limit_ms"] / 1000, case["work"]
    s, c = w["mean_ms"] / 1000 * case["slowdown"]["factor"], w.get("cv", 0) if w["times"] != "steady" else 0
    lam, d = case["rate_per_consumer"] / case["partitions_per_consumer"], case["disturbance"]
    n = min(case["max_poll_records"], case["partitions_per_consumer"] * model.most_records(10**9, case["record_bytes"], case["max_partition_fetch_bytes"]))
    lam *= case["partitions_per_consumer"]
    heartbeat = case["heartbeat_ms"] / 1000
    low, high = (0.0, heartbeat) if case["protocol"] == "consumer" else q["slack_s"]
    slack = model.newer_slack(limit, heartbeat) if case["protocol"] == "consumer" else model.classic_slack(low, high)
    waiting = d.get("records", 0) + lam * (d.get("seconds", 0) + (0 if d["type"] == "pause" else q["startup_s"]))
    out = {"n": n, "load": round(lam * s, 3), "waiting": round(waiting, 1), "full_batch_s": round(n * s, 3)}
    if d["type"] == "none":
        return {**out, "outcome": "control"}
    k = dict(n=n, s=s, c=c, lam=lam, limit=limit, r=q["rejoin_s"], backlog=waiting, observe=case["observe_s"], guard=case["guard_share"], missed_resets=q["missed_resets"])
    alone, names_offsets = case["consumers"] == 1 and not case["bystander"], case["save"] == "sync_offsets" or case["guard_share"] > 0
    if case["protocol"] == "consumer" and alone:
        if case["save"] == "auto" and case["listener"]:
            return {**out, "outcome": "not predicted"}  # the checks gave both outcomes; it depends on the auto-commit timer
        k["late_save_holds"] = names_offsets or case["listener"]
    rate = model.recovery_rate(runs, slack=slack, **k)
    # The heartbeat clock starts at the join, so every repeat of a case may see about the same slack. The range
    # therefore runs from "always the shortest" to "always the longest" slack for batches that follow a saved one.
    ends = [model.recovery_rate(runs, seed=2, slack=lambda rng, rejoined, x=x: slack(rng, True) if rejoined else x, **k) for x in (low, high)]
    out.update(recovery_rate=round(rate, 3), rate_range=[round(min(ends + [rate]), 3), round(max(ends + [rate]), 3)])
    if not c:
        out["first_batch_s"] = round(min(n, waiting) * s, 3)
        out["near_limit"] = 0.955 * (limit + low) < min(n, waiting) * s < 1.045 * (limit + high)  # the 5% band, less rounding to whole records
    out["outcome"] = "recovered" if rate > 0.95 else "stuck" if rate < 0.05 else "mixed"
    return out


def main():
    from run_cases import load
    path = pathlib.Path(sys.argv[1])
    rows = {}
    for case in load(path):
        p = predict(case)
        if "recovery_rate" in p:
            lo, hi = p["rate_range"]
            p["repeats"] = case["repeats"]
            p["expected_count"] = [model.binomial_range(lo, case["repeats"])[0], model.binomial_range(hi, case["repeats"])[1]]
        rows[case["id"]] = p
        print(f"{case['id']:45s} {p['outcome']:10s} rate={p.get('recovery_rate')} range={p.get('rate_range')} expect={p.get('expected_count')}")
    f = ROOT / "predictions" / f"{path.stem}.json"
    f.parent.mkdir(exist_ok=True)
    f.write_text(json.dumps({"params": PARAMS, "cases": rows}, indent=1) + "\n")


if __name__ == "__main__":
    main()
