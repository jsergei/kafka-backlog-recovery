#!/usr/bin/env python3
"""Predict every case in a case file, before it is run.   ./predict.py cases/steady.json

Writes predictions/<name>.json. Commit it before the runs. Measured inputs (detection slack, rejoin time,
start-up time) come from params.json. A rate comes with the range of counts to expect, which covers both
chance and the uncertainty in the slack.

With KAFKA_CLIENT set to another client than the released 4.3.2, its own inputs are read from params-<client>.json.
"""
import json, os, pathlib, random, statistics, sys
import model

ROOT = pathlib.Path(__file__).resolve().parent
CLIENT = os.environ.get("KAFKA_CLIENT", "4.3.2")
PARAMS = json.loads((ROOT / ("params.json" if CLIENT == "4.3.2" else f"params-{CLIENT}.json")).read_text())


def inputs(case):
    """The measured inputs for a case: from the file it names, or params.json. An entry like "consumer@4.3.2-kafka21808" is for one client only."""
    p = json.loads((ROOT / case["params"]).read_text()) if "params" in case else PARAMS
    return p.get(f"{case['protocol']}@{case.get('client', case.get('kafka', '4.3.2'))}", p[case["protocol"]])


def spread(values, digits=1):
    """Median and the middle 90%, or None."""
    v = sorted(values)
    return [round(x, digits) for x in (statistics.median(v), v[int(0.05 * len(v))], v[min(len(v) - 1, int(0.95 * len(v)))])] if v else None


def slack_for(case, q):
    """The slack as a random draw, its shortest and longest value, and a version fixed at one value for batches that follow a saved one."""
    limit, heartbeat = case["poll_limit_ms"] / 1000, case["heartbeat_ms"] / 1000
    newer = case["protocol"] == "consumer"
    low, high = (0.0, heartbeat) if newer else q["slack_s"]
    draw = model.newer_slack(limit, heartbeat) if newer else model.classic_slack(low, high)
    return draw, low, high, lambda x: lambda rng, rejoined: draw(rng, True) if rejoined else x


def outcome(rate):
    return "recovered" if rate > 0.95 else "stuck" if rate < 0.05 else "mixed"


def predict_group(case, runs=200, as_seen=False):
    """Group J: one of several members stops polling. as_seen: with the two corrections made after the runs."""
    q, d = inputs(case), case["disturbance"]
    draw, low, high, fixed_at = slack_for(case, q)
    k = dict(members=case["consumers"], n=case["max_poll_records"], s=case["work"]["mean_ms"] / 1000, lam=case["rate_per_consumer"], limit=case["poll_limit_ms"] / 1000,
             r=q["rejoin_s"], observe=case["observe_s"], heartbeat=case["heartbeat_ms"] / 1000, newer=case["protocol"] == "consumer", missed_resets=q["missed_resets"], guard=case["guard_share"], as_seen=as_seen)
    rate = lambda freeze, slack=draw, runs=runs, **more: sum(model.simulate_group(random.Random(i), freeze=freeze, slack=slack, **k, **more) is not None for i in range(runs)) / runs
    if d["type"] == "none":
        return rate
    got = rate(d["seconds"])
    ends = [got] + [rate(d["seconds"], fixed_at(x), 60) for x in (low, high)]
    out = {"n": k["n"], "load": round(k["lam"] * k["s"], 3), "recovery_rate": round(got, 3), "rate_range": [round(min(ends), 3), round(max(ends), 3)], "outcome": outcome(got)}
    if as_seen and not k["newer"]:  # one rate for each place the stopped member can have in the order of member ids
        out["rate_by_stopped_place"] = [round(rate(d["seconds"], runs=300, stops=i), 3) for i in range(k["members"])]
        out["each_run"] = ["recovered" if x > 0.5 else "stuck" for x in out["rate_by_stopped_place"]]  # what to expect of a run, by that place
    return out


def predict_records(case, runs=1000):
    """Groups G to I: times fixed per record, slowdowns that end, real calls, remedies that keep polling, workers that hang."""
    q, w, d = inputs(case), case["work"], case["disturbance"]
    draw, low, high, fixed_at = slack_for(case, q)
    limit, s, c, lam, n = case["poll_limit_ms"] / 1000, w["mean_ms"] / 1000, w.get("cv", 0) if w["times"] != "steady" else 0, case["rate_per_consumer"], case["max_poll_records"]
    call = PARAMS["service_call_s"] if case["service"] else 0
    out = {"n": n, "load": round(lam * (s + call), 3)}
    if d["type"] == "hang":
        return {**out, "outcome": "unnoticed"} if case["pause_poll"] else {**out, "outcome": "noticed", "hang_noticed_s": [round(limit + low, 2), round(limit + high, 2)]}
    slow = case["slowdown"]
    waiting = d.get("records", 0) + lam * (d.get("seconds", 0) + (q["startup_s"] if d["type"] in ("restart", "backlog") else 0))
    k = dict(n=n, s=s, c=c, lam=lam, limit=limit, r=q["rejoin_s"], backlog=waiting, observe=case["observe_s"], fixed=w["times"] == "fixed", stall=case["stall_s"],
             guard=case["guard_share"], missed_resets=q["missed_resets"], slow=slow["factor"], slow_until=slow.get("seconds"), keeps_polling=case["pause_poll"],
             late_save_holds=case["protocol"] == "consumer" and (case["guard_share"] > 0 or case["save"] == "sync_offsets" or case["listener"]),
             extra=0.01 if case["pause_poll"] else 0, call=call)
    batch = n * (s * slow["factor"] + call)
    out.update(waiting=round(waiting, 1), full_batch_s=round(batch, 3), chance_full_batch_fits=round(model.fits(n, s * slow["factor"], c, limit + (low + high) / 2 - n * call), 4))
    many = lambda slack, seed, runs: [model.simulate_records(random.Random(seed * 100003 + i), slack=slack, **k) for i in range(runs)]
    sims = many(draw, 1, runs)
    share = lambda x: sum(r["recovered"] is not None for r in x) / len(x)
    rate = share(sims)
    ends = [rate] + [share(many(fixed_at(x), 2 + j, runs // 2)) for j, x in enumerate((low, high))]
    times = [r["recovered"] - (slow.get("seconds") or 0) for r in sims if r["recovered"] is not None]
    out.update(recovery_rate=round(rate, 3), rate_range=[round(min(ends), 3), round(max(ends), 3)], outcome=outcome(rate), recovery_s=spread(times))
    if d["type"] == "slowdown":
        out["saved_while_slow"] = spread([r["saved_while_slow"] for r in sims], 0)
    if w["times"] == "fixed" and not (case["guard_share"] or case["pause_poll"]):  # formulas, to set against the simulation
        chance, full = model.fits(n, s, c, limit + high), model.full_batches(waiting, n, lam * s)
        out.update(chance_with_longest_slack=round(chance, 4), full_batches=round(full, 1), formula=round(chance**full, 3))
    if not c and d["type"] == "pause":
        first = min(n, waiting) * (s + call)
        out.update(first_batch_s=round(first, 3), near_limit=0.955 * (limit + low) < first < 1.045 * (limit + high))
    return out


def predict(case, runs=1500):
    if case["disturbance"]["type"] != "none":
        if case["consumers"] > 1:
            return predict_group(case, 1000, True) if case.get("corrected_model") else predict_group(case)
        if case["work"]["times"] == "fixed" or case["service"] or case["pause_poll"] or case["stall_s"] or case["disturbance"]["type"] in ("slowdown", "hang"):
            return predict_records(case)
    q = inputs(case)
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
    as_seen = "--as-seen" in sys.argv  # group J only: the model as corrected after its runs
    rows, used = {}, PARAMS
    for case in load(path):
        p = predict_group(case, 1000, True) if as_seen and case["disturbance"]["type"] == "freeze" else predict(case)
        if "recovery_rate" in p:
            lo, hi = p["rate_range"]
            p["repeats"] = case["repeats"]
            p["expected_count"] = [model.binomial_range(lo, case["repeats"])[0], model.binomial_range(hi, case["repeats"])[1]]
        rows[case["id"]] = p
        used = json.loads((ROOT / case["params"]).read_text()) if "params" in case else PARAMS
        print(f"{case['id']:45s} {p['outcome']:10s} rate={p.get('recovery_rate')} range={p.get('rate_range')} expect={p.get('expected_count')}")
    f = ROOT / "predictions" / f"{path.stem}{'-after-runs' if as_seen else ''}.json"
    f.parent.mkdir(exist_ok=True)
    note = {"about": "Written AFTER the runs, with a model corrected from their logs. An explanation, not a prediction. The predictions are in three.json."} if as_seen else {}
    f.write_text(json.dumps({**note, "params": used, "cases": rows}, indent=1) + "\n")


if __name__ == "__main__":
    main()
