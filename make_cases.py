#!/usr/bin/env python3
"""Write the case files for the test matrix, using the measured values in params.json.

./make_cases.py         groups A to F, exploratory stage
./make_cases.py added   groups G to J, exploratory stage
./make_cases.py aws     first round: cases of the groups above, repeated on separate machines
./make_cases.py fixed   laptop runs before the second round: newer protocol on the client with the KAFKA-21808 fix (set KAFKA_CLIENT)
./make_cases.py last    laptop runs before the second round: three consumers with the corrected model, and more repeats of groups D and H
./make_cases.py aws-inputs   second round: the inputs of the model
./make_cases.py aws-round    second round: all its cases, using params-aws.json

Some descriptions written into the case files use older names, such as "last round". README.md explains them under Terms.
"""
import json, pathlib, sys
import model, predict
from run_cases import DEFAULTS

ROOT = pathlib.Path(__file__).resolve().parent
I, S = 3.0, 0.02                     # scaled poll limit and mean work per record, seconds
NAMES = {"classic": "older", "consumer": "newer"}
FIXED = "4.3.2-kafka21808"              # the client with that one fix, see kafka/build_fixed_client.sh


def write(name, about, defaults, cases):
    for c in cases:
        c["id"] = c["id"].replace("classic", "older").replace("consumer", "newer")
    lines = ",\n".join("    " + json.dumps(c) for c in cases)
    (ROOT / "cases" / f"{name}.json").write_text(f'{{\n  "about": {json.dumps(about)},\n  "defaults": {json.dumps(defaults)},\n  "cases": [\n{lines}\n  ]\n}}\n')
    runs = sum(c.get("repeats", defaults.get("repeats", 1)) for c in cases)
    print(f"{name:10s} {len(cases):3d} cases {runs:4d} runs")


def control(protocol):
    return {"id": f"control-{protocol}", "protocol": protocol, "disturbance": {"type": "none"}, "observe_s": 10, "repeats": 1}


def added():
    """Groups G to J. They change nothing in groups A to F."""
    q = predict.PARAMS["classic"]

    # G: a full batch fits 97% of the time, counting the longest slack, because a batch that is only just too slow gets
    # through on some retry. The backlog holds this many full batches: one at the start, and one more for every
    # n (1 - load) records the backlog must shrink before a batch is no longer full.
    g = []
    for cv in (1, 2):
        n = next(n for n in range(round(I / S) + 20, 0, -1) if model.fits(n, S, cv, I + q["slack_s"][1]) >= 0.97)
        for full in (5, 20, 60):
            pause = (n + (full - 1) * n * 0.2) / (0.8 / S)
            for times in ("fixed", "fresh"):
                g.append({"id": f"retry-{times}-cv{cv}-batches{full}", "max_poll_records": n, "work": {"times": times, "mean_ms": 20, "cv": cv},
                          "disturbance": {"type": "pause", "seconds": round(pause, 2)}, "repeats": 30 if times == "fixed" else 3})
    g_defaults = {"rate_per_consumer": 0.8 / S, "observe_s": 600, "stall_s": 80}
    write("retry", "Block G. Records that are slow on every retry, 80% load. Stops once nothing was saved for 80 s, about 20 attempts.", g_defaults, [control("classic")] + g)

    # H: the longer limit is twice the normal one, so it should hold when work takes twice as long and fail at three times.
    # Remedies under a slowdown (group C's cases), on G's 20-batch case, and with a worker that hangs.
    longer, h = {"poll_limit_ms": 6000}, [control(p) for p in NAMES]
    for p in NAMES:
        for k in (2, 3):
            for name, extra in (("longer-limit", longer), ("keep-polling", {"pause_poll": True})):
                h.append({"id": f"remedy-{p}-x{k}-{name}", "protocol": p, "observe_s": 125, "disturbance": {"type": "backlog", "records": 300}, "max_poll_records": round(0.9 * I / S),
                          "rate_per_consumer": round(0.75 / (k * S), 3), "slowdown": {"factor": k}, **extra})
    base = next(c for c in g if c["id"] == "retry-fixed-cv2-batches20")
    # The smaller batch is what the checker gives for a 99% chance of clearing this backlog.
    small = model.batch_for_backlog(base["disturbance"]["seconds"] * 0.8 / S, S, 2, 0.8, I)
    remedies = (("smaller-batch", {"max_poll_records": small}), ("longer-limit", longer), ("keep-polling", {"pause_poll": True}), ("guard", {"max_poll_records": 500, "guard_share": 0.7}))
    h += [{**base, **g_defaults, **extra, "id": f"remedy-slow-records-{name}", "repeats": 3} for name, extra in remedies]
    h += [{"id": f"remedy-hang-{name}", "observe_s": 60, "disturbance": {"type": "hang"}, "repeats": 1, **extra} for name, extra in remedies]
    write("remedies", "Block H. Other remedies than the guard: a longer poll limit (6 s for 3 s), and pausing while a second thread works.", {"repeats": 3, "stall_s": 80}, h)

    # I: every record is a call to a stub service. The smaller batch leaves 30% spare at normal speed; nobody sized it for the slowdown.
    call = predict.PARAMS["service_call_s"]
    i_ = [{**control("classic"), "id": "control-older-service"}]
    for times in ({"times": "steady", "mean_ms": 20}, {"times": "fresh", "mean_ms": 20, "cv": 1}):
        for name, extra in (("normal-batch", {"max_poll_records": round(0.9 * I / S)}), ("smaller-batch", {"max_poll_records": round(0.7 * I / S)}), ("guard", {"max_poll_records": 500, "guard_share": 0.7})):
            i_.append({"id": f"service-{'steady' if times['times'] == 'steady' else 'uneven'}-{name}", "work": times, "observe_s": 240, "slowdown": {"factor": 3, "seconds": 60}, "disturbance": {"type": "slowdown"}, **extra})
    for share in (0.8, 0.95, 1.05, 1.2):
        pause = share * (I + q["slack_s"][share > 1]) / (0.5 / S * (S + call))
        i_.append({"id": f"service-pause-at{share:.0%}".replace("%", ""), "max_poll_records": 225, "observe_s": 95, "disturbance": {"type": "pause", "seconds": round(pause, 3)}})
    write("service", "Block I. Work is a real blocking call. The service slows by 3 for 60 s, or fetching pauses as in block A. 50% load.", {"service": True, "rate_per_consumer": 0.5 / S, "repeats": 3}, i_)

    # J: one of three members stops polling, so the others take over its partition.
    j = [control(p) for p in NAMES]
    common = {"consumers": 3, "max_poll_records": 225, "observe_s": 95}
    for p in NAMES:
        lone = model.longest_pause(I, S, 0.4 / S)
        for times in (2, 5):
            j.append({"id": f"three-{p}-load40-pause{times}x", "protocol": p, "rate_per_consumer": 0.4 / S, "disturbance": {"type": "freeze", "seconds": round(times * lone, 2)}})
        case = {**DEFAULTS, **common, "protocol": p, "rate_per_consumer": 0.8 / S}
        rate = predict.predict_group(case)
        found = next(x / 10 for x in range(5, 400) if rate(x / 10, runs=40) < 0.5)
        print(f"group limit at 80% load, {NAMES[p]} protocol: {found} s")
        for share in (0.8, 1.5):
            c = {"id": f"three-{p}-load80-at{share:.0%}".replace("%", ""), "protocol": p, "rate_per_consumer": 0.8 / S, "disturbance": {"type": "freeze", "seconds": round(share * found, 2)}}
            j.append(c)
        j.append({**c, "id": c["id"] + "-guard", "max_poll_records": 500, "guard_share": 0.7})
    for c in j[2:]:
        c["repeats"] = 30 if 0.05 <= predict.predict({**DEFAULTS, **common, **c})["recovery_rate"] <= 0.95 else 3
    write("three", "Block J. Three members, one partition each. Member 0 stops polling for a while.", common, j)


def aws():
    """First round: a subset of groups A, B, C, G and H for separate machines. New ids give every run a new seed."""
    from run_cases import load
    picks = {
        "steady": [(f"steady-{p}-load50-at{share}-pause", 5) for p in NAMES.values() for share in (95, 105)],
        "uneven": [("uneven-older-cv2-batch80-load80", 5), ("uneven-older-cv2-batch90-load80", 30), ("uneven-older-cv2-batch100-load80", 10)],
        "slowdown": [(f"slow-{p}-x3-{name}", 5) for p in NAMES.values() for name in ("normal-batch", "guard")],
        "retry": [(f"retry-{times}-cv{cv}-batches{full}", repeats) for times, repeats in (("fixed", 30), ("fresh", 3)) for cv in (1, 2) for full in (5, 20, 60)],
        "remedies": [(f"remedy-slow-records-{name}", 10) for name in ("smaller-batch", "longer-limit", "keep-polling", "guard")],
    }
    out = [{**control("classic"), "id": "aws-control-classic", "repeats": 10}]  # one for each client machine
    write("aws", "Cases from blocks A, B, C, G and H, repeated on AWS: three brokers, three copies of the data, one run at a time on each client machine.", {}, out + copies("aws", picks))


def copies(prefix, picks):
    """Cases of earlier case files under new ids, which give every run a new seed. picks: name of the case file -> [(id, repeats)]"""
    from run_cases import load
    out = []
    for block, wanted in picks.items():
        cases = {c["id"]: c for c in load(ROOT / "cases" / f"{block}.json")}
        out += [{**{k: v for k, v in cases[i].items() if v != DEFAULTS.get(k)}, "id": f"{prefix}-{i}", "repeats": n} for i, n in wanted]
    return out


def chance_repeats(case, other):
    """30 runs where the prediction is a chance, otherwise the given number."""
    return 30 if 0.05 <= predict.predict({**DEFAULTS, **case})["recovery_rate"] <= 0.95 else other


def fixed():
    """Newer protocol with the KAFKA-21808 fix, on the laptop before the second round. The run counts were fixed before any run."""
    b = copies("fixed", {"uneven": [(f"uneven-newer-{x}", 0) for x in ("cv2-batch90-load80", "cv2-batch100-load50", "cv0.5-batch100-load80", "cv1-batch100-load50")]})
    for c in b:
        c["repeats"] = chance_repeats(c, 5)
    out = [control("consumer")] + copies("fixed", {
        "remedies": [(f"remedy-newer-x{k}-{name}", n) for name, n in (("longer-limit", 10), ("keep-polling", 5)) for k in (2, 3)],
        "steady": [(f"steady-newer-load{load}-at{share}-pause", 5) for load in (25, 50, 80) for share in (95, 105)],
        "saving": [(f"save-newer-{x}", 5) for x in ("sync", "sync-notalone", "async", "async-notalone", "sync_offsets", "sync-listener")],
        "slowdown": [(f"slow-newer-{x}", 5) for x in ("x2-guard", "x3-guard", "x3-normal-batch")],
        "three": [("three-newer-load80-at150-guard", 5)]}) + b
    write("fixed", "Last round, part 3. Newer protocol, with the 4.3.2 client that has only the KAFKA-21808 fix added.", {"corrected_model": True}, out)


def last():
    """Three consumers with the corrected model, and more repeats of groups D and H, on the laptop before the second round. Released 4.3.2 unless said otherwise."""
    three = copies("again", {"three": [("three-older-load80-at150", 30), ("three-newer-load80-at150", 30)]})
    three.append({**three[0], "id": "again-three-older-load80-pause7s", "disturbance": {"type": "freeze", "seconds": 7}})
    write("again", "Last round, part 4. Three members with the corrected model: both cases missed before, and one never run.",
          {"corrected_model": True}, [control(p) for p in NAMES] + three)
    write("more", "Last round, part 2. More repeats of cases in blocks D and H.", {}, [control(p) for p in NAMES] + copies("more", {
        "remedies": [(f"remedy-older-x{k}-longer-limit", 7) for k in (2, 3)] + [(f"remedy-older-x{k}-keep-polling", 3) for k in (2, 3)]
                    + [(f"remedy-hang-{x}", 4) for x in ("smaller-batch", "longer-limit", "keep-polling", "guard")],
        "size": [(f"size-{p}-{kb}kb", 2) for p in NAMES.values() for kb in (1, 20, 100)]}))


def aws_inputs():
    """The model's inputs, measured on AWS for each client before anything is predicted."""
    slack = json.loads((ROOT / "cases/slack.json").read_text())["defaults"]
    out = [{**control(p), "id": f"inputs-control-{p}", "repeats": 20, **on} for p, on in (("classic", {}), ("consumer", {"client": FIXED}))]
    for c in copies("inputs", {"slack": [(f"slack-{p}", 2) for p in ("older-hb500", "older-hb3000", "newer-hb500", "newer-hb5000")]}):
        for client in ({}, {"kafka": "4.1.1"}) if "older" in c["id"] else ({}, {"client": FIXED}):
            out.append({**slack, **c, **client, "id": c["id"] + "-" + (client.get("kafka") or client.get("client") or "4.3.2")})
    startup = json.loads((ROOT / "cases/startup.json").read_text())["defaults"]
    out += [{**startup, **c, **({"client": FIXED} if "newer" in c["id"] else {})} for c in copies("inputs", {"startup": [("startup-older", 4), ("startup-newer", 4)]})]
    write("aws-inputs", "AWS: removal slack, rejoin time and start-up time for each client. Inputs of the model, not outcomes.", {}, out)


def aws_round():
    """The second round. The run counts were fixed before any run."""
    P, both, load80 = "aws2", list(NAMES.values()), "load80"
    params = json.loads((ROOT / "params-aws.json").read_text())
    grid = steady_grid({"classic": params["classic"], "consumer": params[f"consumer@{FIXED}"]})
    out = [{**c, "id": f"{P}-{c['id']}", "max_poll_records": 225, "observe_s": 95, "repeats": 3} for c in grid]
    out += copies(P, {
        "uneven": [(f"uneven-older-cv{cv}-batch{m}-load{load}", 3) for cv in (0.5, 1, 2) for m in (70, 80) for load in (50, 80)]
                  + [("uneven-older-cv2-batch100-load80", 20), ("uneven-older-cv1-batch100-load50", 30)],
        "slowdown": [(f"slow-{p}-{x}", n) for p in both for x, n in (("x2-guard", 5), ("x2-normal-batch", 10), ("x2-slow-batch", 5), ("x3-slow-batch", 5))],
        "size": [(f"size-{p}-{kb}kb", 5) for p in both for kb in (1, 20, 100)],
        "saving": [(f"save-older-{s}", 3) for s in ("sync", "sync_offsets", "async", "auto")]
                  + [(f"save-newer-{s}{a}{b}", 8 if s in ("sync", "async") and not a else 3) for s in ("sync", "sync_offsets", "async", "auto") for a in ("", "-listener") for b in ("", "-notalone")],
        "remedies": [(f"remedy-{p}-x{k}-longer-limit", 10) for p in both for k in (2, 3)] + [(f"remedy-{p}-x{k}-keep-polling", 5) for p in both for k in (2, 3)]
                    + [(f"remedy-hang-{x}", 5) for x in ("smaller-batch", "longer-limit", "keep-polling", "guard")],
        "three": [(f"three-{p}-load80-at150", 30) for p in both] + [(f"three-{p}-load40-pause{x}x", 8) for p in both for x in (2, 5)] + [(f"three-{p}-load80-at150-guard", 5) for p in both]})
    five = json.loads((ROOT / "cases/fiveminutes.json").read_text())["defaults"]
    out += [{**five, **c} for c in copies(P, {"fiveminutes": [("five-min-at85", 2), ("five-min-at97", 5), ("five-min-at103", 5), ("five-min-at115", 2)]})]
    nine = next(c for c in out if c["id"].endswith("three-older-load80-at150"))
    out.append({**nine, "id": f"{P}-three-older-load80-pause7s", "disturbance": {"type": "freeze", "seconds": 7}})
    base = copies(P, {"uneven": [("uneven-older-cv2-batch90-load80", 30)]})[0]
    out += [{**base, "id": f"{P}-uneven-older-cv2-n{n}-kafka{v}", "max_poll_records": n, "kafka": v} for n, v in ((130, "4.3.2"), (130, "4.1.1"), (135, "4.1.1"))]
    out += [{**c, "machine": "x86", "id": c["id"] + "-x86"} for c in copies(P, {"retry": [(f"retry-fixed-cv1-batches{full}", 30) for full in (5, 20, 60)]})]
    for c in out:  # the newer protocol runs on the client with the fix
        if c.get("protocol") == "consumer":
            c["client"] = FIXED
    released = [c for c in out if c["id"].endswith("remedy-newer-x2-longer-limit")] + [{**c, "repeats": 3} for c in out if c["id"].split("save-newer-")[-1] in ("sync", "sync-notalone", "async", "async-notalone")]
    b = copies(P, {"uneven": [(f"uneven-newer-{x}", 0) for x in ("cv2-batch90-load80", "cv2-batch100-load50", "cv0.5-batch100-load80", "cv1-batch100-load50")]})
    out += [{**c, "client": FIXED} for c in b]
    released += b
    out += [{**{k: v for k, v in c.items() if k != "client"}, "id": c["id"] + "-released"} for c in released]
    defaults = {"params": "params-aws.json", "corrected_model": True}
    for c in out:
        c["repeats"] = c["repeats"] or chance_repeats({**defaults, **c}, 5)
    controls = [{**control("classic"), "id": f"{P}-control-older", "repeats": 20}, {**control("consumer"), "id": f"{P}-control-newer", "client": FIXED, "repeats": 20},
                {**control("classic"), "id": f"{P}-control-older-kafka4.1.1", "kafka": "4.1.1", "repeats": 20},
                {**control("classic"), "id": f"{P}-control-older-x86", "machine": "x86", "repeats": 10}]
    write("aws2", "The last round on AWS, parts 2 to 5: earlier findings again, both clients for the newer protocol, three members with the corrected model, and batches of 130.", defaults, controls + out)


def steady_grid(params):
    """Group A's 48 cases. The limit is a band, from no slack to the longest one. Cases inside are placed from its lower edge, cases outside from its upper edge."""
    edges = {"classic": (I, I + params["classic"]["slack_s"][1]), "consumer": (I, I + DEFAULTS["heartbeat_ms"] / 1000)}
    out = []
    for p in NAMES:
        for load in (0.25, 0.5, 0.8):
            for share in (0.8, 0.95, 1.05, 1.2):
                pause = share * edges[p][share > 1] / load
                for kind in ("pause", "restart"):
                    out.append({"id": f"steady-{NAMES[p]}-load{load:.0%}-at{share:.0%}-{kind}".replace("%", ""), "protocol": p, "rate_per_consumer": load / S,
                                "disturbance": {"type": kind, "seconds": round(pause - (params[p]["startup_s"] if kind == "restart" else 0), 3)}})
    return out


def main():
    params = predict.PARAMS
    write("slack", "Step 3: when does removal take effect? One record per batch, wait drawn around the poll limit.",
          {"max_poll_records": 1, "rate_per_consumer": 0, "self_feed": True, "log_all": True, "observe_s": 120, "settle_s": -1, "repeats": 2},
          [{"id": f"slack-{p}-hb{hb}", "protocol": p, "heartbeat_ms": hb, "session_timeout_ms": st,
            "work": {"times": "range", "from_ms": 2900, "to_ms": 3300 if p == "classic" else 3200 + hb}}
           for p, hb, st in (("classic", 500, 6000), ("classic", 3000, 10000), ("consumer", 500, 6000), ("consumer", 5000, 45000))])

    a = [control(p) for p in NAMES] + steady_grid(params)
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
    {"aws": aws, "added": added, "fixed": fixed, "last": last, "aws-inputs": aws_inputs, "aws-round": aws_round}.get(sys.argv[1] if len(sys.argv) > 1 else "", main)()
