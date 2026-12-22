#!/usr/bin/env python3
"""Write the case files for the test matrix, using the measured values in params.json. ./make_cases.py"""
import json, pathlib
import model, predict
from run_cases import DEFAULTS

ROOT = pathlib.Path(__file__).resolve().parent
I, S = 3.0, 0.02                     # scaled poll limit and mean work per record, seconds
NAMES = {"classic": "older", "consumer": "newer"}


def write(name, about, defaults, cases):
    for c in cases:
        c["id"] = c["id"].replace("classic", "older").replace("consumer", "newer")
    lines = ",\n".join("    " + json.dumps(c) for c in cases)
    (ROOT / "cases" / f"{name}.json").write_text(f'{{\n  "about": {json.dumps(about)},\n  "defaults": {json.dumps(defaults)},\n  "cases": [\n{lines}\n  ]\n}}\n')
    runs = sum(c.get("repeats", defaults.get("repeats", 1)) for c in cases)
    print(f"{name:10s} {len(cases):3d} cases {runs:4d} runs")


def control(protocol):
    return {"id": f"control-{protocol}", "protocol": protocol, "disturbance": {"type": "none"}, "observe_s": 10, "repeats": 1}


def main():
    params = predict.PARAMS
    # The limit is a band, from no slack to the longest one. Cases inside are placed from its lower edge, cases outside from its upper edge.
    edges = {"classic": (I, I + params["classic"]["slack_s"][1]), "consumer": (I, I + DEFAULTS["heartbeat_ms"] / 1000)}

    write("slack", "Step 3: when does removal take effect? One record per batch, wait drawn around the poll limit.",
          {"max_poll_records": 1, "rate_per_consumer": 0, "self_feed": True, "log_all": True, "observe_s": 120, "settle_s": -1, "repeats": 2},
          [{"id": f"slack-{p}-hb{hb}", "protocol": p, "heartbeat_ms": hb, "session_timeout_ms": st,
            "work": {"times": "range", "from_ms": 2900, "to_ms": 3300 if p == "classic" else 3200 + hb}}
           for p, hb, st in (("classic", 500, 6000), ("classic", 3000, 10000), ("consumer", 500, 6000), ("consumer", 5000, 45000))])

    a = [control(p) for p in NAMES]
    for p in NAMES:
        for load in (0.25, 0.5, 0.8):
            for share in (0.8, 0.95, 1.05, 1.2):
                pause = share * edges[p][share > 1] / load
                for kind in ("pause", "restart"):
                    a.append({"id": f"steady-{p}-load{load:.0%}-at{share:.0%}-{kind}".replace("%", ""), "protocol": p, "rate_per_consumer": load / S,
                              "disturbance": {"type": kind, "seconds": round(pause - (params[p]["startup_s"] if kind == "restart" else 0), 3)}})
    write("steady", "Block A. Steady times. The first batch takes 80% or 95% of the shortest predicted limit, or 105% or 120% of the longest.",
          {"max_poll_records": 225, "observe_s": 95, "repeats": 3}, a)

    b = []
    for cv in (0.5, 1, 2):
        for margin in (0.7, 0.8, 0.9, 1.0):
            for load in (0.5, 0.8):
                b.append({"id": f"uneven-classic-cv{cv}-batch{margin:.0%}-load{load:.0%}".replace("%", ""), "max_poll_records": round(margin * I / S),
                          "rate_per_consumer": load / S, "work": {"times": "fresh", "mean_ms": 20, "cv": cv}})
    common = {"observe_s": 150, "disturbance": {"type": "backlog", "records": 500}}
    rate = {c["id"]: predict.predict({**DEFAULTS, **common, **c})["recovery_rate"] for c in b}
    for c in sorted(b, key=lambda c: abs(rate[c["id"]] - 0.5))[:4]:
        b.append({**c, "id": c["id"].replace("classic", "consumer"), "protocol": "consumer"})
    for c in b:
        r = predict.predict({**DEFAULTS, **common, **c})["recovery_rate"]
        c["repeats"] = 30 if 0.05 <= r <= 0.95 else 3
    write("uneven", "Block B. Uneven times, drawn afresh on each attempt, from 500 waiting records.", common, [control(p) for p in NAMES] + b)

    c_ = [control(p) for p in NAMES]
    for p in NAMES:
        for k in (2, 3):
            for name, extra in (("normal-batch", {"max_poll_records": round(0.9 * I / S)}), ("slow-batch", {"max_poll_records": round(0.6 * I / S / k)}),
                                ("guard", {"max_poll_records": 500, "guard_share": 0.7})):
                c_.append({"id": f"slow-{p}-x{k}-{name}", "protocol": p, "rate_per_consumer": round(0.75 / (k * S), 3), "slowdown": {"factor": k}, **extra})
    write("slowdown", "Block C. Work slows by a factor while 300 records wait; 75% load once slowed.",
          {"observe_s": 125, "disturbance": {"type": "backlog", "records": 300}, "repeats": 3}, c_)

    write("size", "Block D. Record size limits the batch through max.partition.fetch.bytes.",
          {"observe_s": 95, "max_poll_records": 225, "disturbance": {"type": "pause", "seconds": 8}, "repeats": 3},
          [control(p) for p in NAMES] + [{"id": f"size-{p}-{kb}kb", "protocol": p, "record_bytes": kb * 1000} for p in NAMES for kb in (1, 20, 100)])

    ways = [{"id": f"save-classic-{s}", "save": s} for s in ("sync", "sync_offsets", "async", "auto")]
    ways += [{"id": f"save-consumer-{s}" + ("-listener" if listener else "") + ("-notalone" if by else ""), "protocol": "consumer", "save": s,
              "listener": listener, "bystander": by} for s in ("sync", "sync_offsets", "async", "auto") for listener in (False, True) for by in (False, True)]
    write("saving", "Block E. Ways of saving progress after an 8 s pause. 'notalone' has another member in the group.",
          {"observe_s": 95, "max_poll_records": 225, "disturbance": {"type": "pause", "seconds": 8}, "repeats": 3}, [control(p) for p in NAMES] + ways)

    write("fiveminutes", "Block F. The real five-minute limit, Kafka's default heartbeats, one second per record, 50% load.",
          {"poll_limit_ms": 300000, "heartbeat_ms": 3000, "session_timeout_ms": 45000, "auto_commit_interval_ms": 5000, "max_poll_records": 450,
           "work": {"times": "steady", "mean_ms": 1000}, "rate_per_consumer": 0.5, "warmup_s": 10, "observe_s": 2000, "repeats": 1},
          [{"id": f"five-min-at{share}", "disturbance": {"type": "pause", "seconds": round(share / 100 * 600, 1)}} for share in (85, 92, 97, 103, 108, 115)])


if __name__ == "__main__":
    main()
