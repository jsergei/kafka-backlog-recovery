#!/usr/bin/env python3
"""The round built from public reports: whole consumer groups at Kafka's real defaults of 500 records and five minutes, with slow database lookups.

  ./reports.py sizing BIG SMALL ROWS ROWS   case file that measures the lookups on every AWS machine with a first guess of the table sizes
  ./reports.py calibration table sizes that give the planned times on each machine, and the case file that measures them again
  ./reports.py plan        settings and predictions from the measured times
  ./reports.py table       every case against its prediction
Case names: p1 slow records after downtime, p2 one stuck partition, p3 a deployment that slows every record.
"""
import bisect, collections, json, math, pathlib, random, re, statistics, sys

ROOT = pathlib.Path(__file__).resolve().parent
mean = statistics.fmean


def batches_of(case, folder, res):
    """Every batch of every consumer after the disturbance: end, member, size, handled, seconds, saved, partitions."""
    from run_cases import read_events
    start, out = res.get("observed_from", 0), []
    members = max([case["consumers"]] + [a["member"] + 1 for a in res["actions"]])
    at = [p[0] for p in res["positions"]]
    for m in range(members):
        for e in read_events(folder, m):
            if e["e"] != "batch" or e["save_to"] < start:
                continue
            end = (e["save_to"] - start) / 1000
            if e["save_result"] == "none":     # saved by the next poll(), so look at the broker's saved positions 3 s later
                i = bisect.bisect_left(at, end + 3)
                saved = all(res["positions"][i][1][int(p)] >= n for p, n in e["next"].items()) if i < len(at) else None
            else:
                saved = e["save_result"] == "ok"
            out.append([round(end, 1), m, e["size"], e["handled"], round((e["save_from"] - e["got_at"]) / 1000, 2), saved, sorted(map(int, e["next"]))])
    return sorted(out, key=lambda b: b[:2])


def deployment(batches, lags, removed, rebalances, full, watched, alert):
    """Verdicts on a deployment, the same for logs and for simulated runs. Times in seconds after its start; the names count in minutes from the alert, as the report does.
    lags: [(second, records waiting)]. Progress is saved in jumps of a batch from every consumer, so the lag is averaged over five minutes."""
    if watched < alert + 2700:                                       # a short trial of the machinery
        return {"stuck": False, "removed": len(removed)}
    lag = lambda a, b: round(mean(n for t, n in lags if alert + a * 60 <= t <= alert + b * 60))
    span = [b for b in batches if b[2] >= full and b[5] is not None and alert + 900 <= b[0] <= alert + 2700]
    out = {"full_batches": len(span), "full_batches_saved": sum(b[5] for b in span), "lag_15": lag(15, 20), "lag_45": lag(40, 45), "removed": len(removed)}
    out["stuck"] = bool(span) and out["full_batches_saved"] < len(span) / 10 and out["lag_45"] > out["lag_15"]
    if watched >= alert + 5400:
        out.update(lag_75=lag(75, 80), lag_90=lag(85, 90), rebalances_last_15=sum(alert + 4500 <= t <= alert + 5400 for t in rebalances))
        out["stable"] = out["rebalances_last_15"] == 0 and (out["lag_90"] < out["lag_75"] or out["lag_90"] < 600)
    return out


def summarise(case, folder):
    from run_cases import read_events
    res = json.loads((folder / "result.json").read_text())
    kind, start = case["disturbance"]["type"], res.get("observed_from", 0)
    row = {k: res.get(k) for k in ("started", "ended", "sent", "max_send_late_ms", "recovered_after_s", "gave_up_after_s", "group_empty_after_s", "sent_at_once", "errors")}
    batches = batches_of(case, folder, res)
    members = max([case["consumers"]] + [a["member"] + 1 for a in res["actions"]])
    removed, rebalances = [], []
    for m in range(members):
        log = folder / f"app-{m}.log"
        removed += [round((int(x) - start) / 1000, 1) for x in re.findall(r"(?m)^(\d{13}) \w+ .*poll timeout has expired", log.read_text())] if log.exists() else []
        rebalances += [round((e["t"] - start) / 1000, 1) for e in read_events(folder, m) if e["e"] == "holds" and e["t"] >= start]
    removed.sort(), rebalances.sort()
    times = [x for m in range(members) for e in read_events(folder, m) if e["e"] == "batch" for x in e.get("record_ms", [])]
    row.update(assignor=res.get("assignor"), lag=res["lag"][::10], removed_at_s=removed, holds_changed_at_s=rebalances, batches=len(batches), lost=sum(b[5] is False for b in batches),
               first_batch=batches[0][2] if batches else None, record_ms_mean=round(mean(times), 2) if times else None, records=len(times), batch_log=[b for b in batches if b[2] >= 50 or b[5] is False][:1500])
    if res["errors"]:
        row["outcome"] = "error"
    elif kind == "none":
        row["outcome"] = "control"
    elif kind == "deploy":
        row.update(deployment(batches, res["lag"], removed, rebalances, case["max_poll_records"], case["observe_s"], case["disturbance"]["alert_s"]))
        row["outcome"] = "stuck" if row["stuck"] else "not stuck"
    else:
        row["outcome"] = "recovered" if row["recovered_after_s"] is not None else "stuck" if row["gave_up_after_s"] is not None else "open"
    if kind == "spike":                        # what the other partitions lose: the most records waiting on any of them, and for how long more than 60 s of arrivals waited
        other = [[e - s for s, e in zip(p[1][1:], p[2][1:])] for p in res["positions"]]
        row["others_most_waiting"] = max(max(x) for x in other)
        row["others_behind_s"] = sum(max(x) > 60 * case["rate_per_partition"] for x in other)
    return row


# Settings. Times are for the full number of consumers. "Assumed" in the paper: everything here that no report states.
PLAN = {
    "statement_s": {"small": 0.375, "big": 0.2},          # one lookup: p1 and p2 do two of 0.375 s; p3 does two of 0.2 s, and the new version a third
    "third_s": {"fast": 0.25, "slow": 0.6},               # the third lookup of p3: 0.65 s or 1.0 s per record in all
    "p1": {"consumers": 3, "partitions": 3, "load": 0.5}, "p2": {"consumers": 3, "partitions": 6, "load": 0.1},
    "p3": {"consumers": 20, "partitions": 40, "rate_per_partition": 0.75, "scale_to": 40}, "start_gap_s": 10, "repeats": 10}
DEFAULTS = {"protocol": "classic", "save": "sync", "poll_limit_ms": 300000, "heartbeat_ms": 3000, "session_timeout_ms": 45000, "max_poll_records": 500, "auto_commit_interval_ms": 5000,
            "record_bytes": 200, "warmup_s": 120, "settle_s": 5, "recovered_lag_s": 10, "give_up": 3, "database": True}
TARGETS = {"small": {"p1": 0.75}, "big": {"old-20": 0.4, "fast-20": 0.65, "slow-20": 1.0}}
FIX = {"max_poll_records": 50, "poll_limit_ms": 1800000, "fixed_ids": True, "assignor": "org.apache.kafka.clients.consumer.CooperativeStickyAssignor"}


def lookups(*rows):
    return {"app": "lookup", "times": "measured", "lookup_rows": list(rows)}


def works(kind, unit):
    """The work of each version. unit: rows that take one planned statement time on this machine."""
    if kind == "small":
        return {"p1": lookups(unit, unit)}
    third = {k: round(unit * v / PLAN["statement_s"]["big"]) for k, v in PLAN["third_s"].items()}
    return {"old": lookups(unit, unit), "fast": lookups(unit, unit, third["fast"]), "slow": lookups(unit, unit, third["slow"])}


def save(name, about, cases):
    (ROOT / "cases" / f"{name}.json").write_text(json.dumps({"about": about, "defaults": DEFAULTS, "cases": cases}, indent=1) + "\n")
    print(f"{name}: {len(cases)} cases, {sum(c['repeats'] for c in cases)} runs")


def times_case(name, kind, consumers, records, machines, work=None, by_machine=None):
    """A backlog handled at full speed under a very long limit by a complete group. Repeat i runs on the i-th machine of its kind."""
    return {"id": f"{name}-control-{kind}", "machine": kind, "consumers": consumers, "partitions": 3 if kind == "small" else 40, "rate_per_partition": 0, "poll_limit_ms": 1800000, "recovered_lag_s": 0, "warmup_s": 0,
            "observe_s": 890, "disturbance": {"type": "none", "records": records}, "repeats": machines, "work": work or {}, **({"by_machine": by_machine} if by_machine else {})}


def sizing(big, small, unit_big, unit_small, name="reports-sizing"):
    out = [times_case("size-p1", "small", 3, 60, small, works("small", unit_small)["p1"])] if small else []
    out += [times_case("size-old-20", "big", 20, 40, big, works("big", unit_big)["old"])] if big else []
    save(name, "Lookup times with a first guess of the table sizes. Inputs, not outcomes.", out)


def measured(block):
    """{machine: {case: mean time of a record in seconds}} and the set of machines a calibration ran on."""
    out, sets = collections.defaultdict(dict), set()
    for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
        r = json.loads(line)
        out[r["machine"]][r["id"].split("-control-")[0]] = r["record_ms_mean"] / 1000
        sets.add(r["machines_started"])
    if len(sets) != 1:
        sys.exit("A calibration must come from one set of machines")
    return dict(out), sets.pop()


def units(block):
    """Rows per planned statement time for every machine, from the sizing runs: the time of a lookup grows with the rows it reads."""
    got, session = measured(block)
    rows = {r["machine"]: (r["case"]["machine"], r["case"]["work"]["lookup_rows"][0]) for r in map(json.loads, (ROOT / "results" / f"{block}.jsonl").read_text().splitlines())}
    return {m: (kind, round(n * 2 * PLAN["statement_s"][kind] / next(iter(got[m].values())))) for m, (kind, n) in rows.items()}, session


def calibration(sizing_block="reports-sizing", name="reports-calibration"):
    unit, session = units(sizing_block)
    count = collections.Counter(k for k, _ in unit.values())
    by = lambda kind, version: {m: {"work": works(kind, u)[version], "calibrated_on": session} for m, (k, u) in unit.items() if k == kind}
    out = [times_case("p1", "small", 3, 180, count["small"], by_machine=by("small", "p1"))] if count["small"] else []
    if count["big"]:
        out += [times_case(f"{v}-{k}", "big", k, n, count["big"], by_machine=by("big", v)) for v, k, n in (("old", 20, 40), ("fast", 20, 30), ("fast", 40, 30), ("slow", 20, 30), ("slow", 40, 30))]
    save(name, "Measured time per record with the final table sizes, on every machine. Inputs of the simulation, not outcomes.", out)


def trial(sizing_block, name):
    """Two short runs that test the machinery on AWS: a restart of a small group, and a deployment with everything that can happen in it, at a tenth of the real times. Not evidence."""
    unit, session = units(sizing_block)
    small = {"machine": "small", "consumers": 3, "partitions": 3, "rate_per_partition": 0.6667, "start_gap_s": 10, "observe_s": 900, "warmup_s": 20, "poll_limit_ms": 60000, "max_poll_records": 100, "disturbance": {"type": "down", "seconds": 180}}
    big = {"machine": "big", "consumers": 20, "partitions": 40, "rate_per_partition": 0.75, "session_timeout_ms": 10000, "recovered_lag_s": 0, "give_up": 0, "save": "auto", "warmup_s": 20, "observe_s": 660, "poll_limit_ms": 30000, "max_poll_records": 50,
           "disturbance": {"type": "deploy", "every_s": 4, "down_s": 2, "alert_s": 60, "scale_at_s": 120, "scale_to": 40, "fix_at_s": 330, "fix": {**FIX, "max_poll_records": 10}}}
    by = lambda kind, f: {m: {**f(works(kind, u)), "calibrated_on": session} for m, (k, u) in unit.items() if k == kind}
    save(name, "A trial of the machinery on AWS with short limits. Not evidence.", [c for c in (
        {"id": "trial-down", **small, "repeats": 2, "by_machine": by("small", lambda w: {"work": w["p1"]})},
        {"id": "trial-deploy", **big, "repeats": 1, "by_machine": by("big", lambda w: {"work": w["old"], "disturbance": {**big["disturbance"], "version": {"work": w["slow"]}}})}) if c["by_machine"]])


def outcome_cases(unit, got, session):
    """The counted cases. by_machine: the table sizes of the machine that does the run."""
    n, gap = PLAN["repeats"], PLAN["start_gap_s"]
    p1, p2, p3 = PLAN["p1"], PLAN["p2"], PLAN["p3"]
    out = [times_case("p1", "small", 3, 60, sum(k == "small" for k, _ in unit.values())), times_case("slow-20", "big", 20, 20, sum(k == "big" for k, _ in unit.values()))]
    s = 2 * PLAN["statement_s"]["small"]
    small1 = {"machine": "small", "consumers": p1["consumers"], "partitions": p1["partitions"], "rate_per_partition": round(p1["load"] / s, 4), "start_gap_s": gap, "observe_s": 5400, "repeats": n}
    for name, minutes, extra in (("p1-down1.5", 1.5, {}), ("p1-down5", 5, {}), ("p1-down5-together", 5, {"start_gap_s": 0}), ("p1-down15", 15, {}), ("p1-down15-limit8", 15, {"poll_limit_ms": 480000}),
                                 ("p1-down15-records100", 15, {"max_poll_records": 100, "poll_limit_ms": 900000}), ("p1-down15-guard", 15, {"guard_share": 0.7})):
        out.append({"id": name, **small1, **extra, "disturbance": {"type": "down", "seconds": minutes * 60}})
    small2 = {**small1, "partitions": p2["partitions"], "rate_per_partition": round(p2["load"] / s, 4)}
    small2.pop("start_gap_s")
    out += [{"id": f"p2-spike{k}{'-guard' if g else ''}", **small2, **({"guard_share": 0.7} if g else {}), "disturbance": {"type": "spike", "records": k}} for k, g in ((300, 0), (800, 0), (800, 1))]
    big = {"machine": "big", "consumers": p3["consumers"], "partitions": p3["partitions"], "rate_per_partition": p3["rate_per_partition"], "session_timeout_ms": 10000, "recovered_lag_s": 0, "give_up": 0, "save": "auto", "warmup_s": 60, "repeats": n}
    deploy = {"type": "deploy", "every_s": 20, "down_s": 10, "alert_s": 600, "scale_at_s": 1200, "scale_to": p3["scale_to"]}
    versions = [("p3-fast", "fast", {"observe_s": 3300}, {}), ("p3-slow", "slow", {"observe_s": 6000}, {"fix_at_s": 3300, "fix": FIX}), ("p3-slow-guard", "slow", {"observe_s": 3300, "guard_share": 0.7, "save": "sync"}, {})]
    out += [{"id": i, **big, **extra, "disturbance": {**deploy, **more, "version": v}} for i, v, extra, more in versions]
    for c in out:
        kind = c["machine"]
        c["by_machine"] = {}
        for m, (k, u) in unit.items():
            if k != kind:
                continue
            w, own = works(kind, u), {"calibrated_on": session}
            if c["id"].startswith("p3"):
                own.update(work=w["old"], disturbance={**c["disturbance"], "version": {"work": w[c["disturbance"]["version"]]}})
            else:
                own["work"] = w["slow" if c["id"].startswith("slow") else "p1"]
            if "-control-" in c["id"]:
                own["expect_mean_ms"] = round(1000 * got[m][c["id"].split("-control-")[0]], 2)
            c["by_machine"][m] = own
        c.setdefault("work", {})
    return out


# Simulation ----------------------------------------------------------------------------------------------------------------

def simulate(case, seed, got, startup, factor=1.0):
    """One run of a case on one of the measured machines, drawn at random. Returns its outcome in the same terms as summarise()."""
    from groupsim import Group
    rng = random.Random(f"{case['id']}#{seed}")
    machine = rng.choice(sorted(m for m, x in got.items() if ("p1" in x) == (case["machine"] == "small")))
    t, kind = {k: v * factor for k, v in got[machine].items()}, case["disturbance"]["type"]
    limit, n, k, parts, lam = case["poll_limit_ms"] / 1000, case["max_poll_records"], case["consumers"], case["partitions"], case["rate_per_partition"]
    first = set()

    def time_of(r, g, i):
        if case["machine"] == "small":
            return t["p1"]
        if i in first:
            return t["old-20"]
        v, on = case["disturbance"]["version"], sum(m["alive"] for m in g.members.values())
        a, b = t[f"{v}-20"], t[f"{v}-40"]
        return a + (b - a) * min(1, max(0, (on - 20) / 20))
    g = Group(rng, partitions=parts, lam=lam, limit=limit, session=case.get("session_timeout_ms", 45000) / 1000, slack=lambda r, x: r.uniform(0, 0.1), rejoin=0.1, heartbeat=3, n=n, time_of=time_of, guard=case.get("guard_share", 0))
    begin = lambda at: g.at(at + rng.choice(startup[case["machine"]]) + 0.5, g.start)         # 0.5 s: from the start of the program to its first poll()
    total, full = lam * parts, n

    def over(since):
        def f(g):
            row = collections.Counter()
            for b in g.batches:
                if b[0] >= since:
                    for p in b[5]:
                        row[p] = 0 if b[4] else row[p] + (b[2] >= full)
            if any(v >= DEFAULTS["give_up"] for v in row.values()):
                g.outcome = "stuck"
            elif g.t > since + 1 and sum(g.lag()) < DEFAULTS["recovered_lag_s"] * total:
                g.outcome = "recovered"
            return hasattr(g, "outcome")
        return f
    warm = case["warmup_s"]
    if kind == "down":
        g.extra, g.stopping = [lam * case["disturbance"]["seconds"]] * parts, True
        for i in range(k):
            begin(i * case["start_gap_s"])
        g.run(case["observe_s"], over(0), look=1)
        return {"outcome": getattr(g, "outcome", "open"), "minutes": g.t / 60, "removed": len(g.removed)}
    for _ in range(k):
        i = g.start()
        first.add(i)
    if kind == "spike":
        first.clear()
        g.run(warm)
        g.extra[0] += case["disturbance"]["records"]
        g.run(warm + case["observe_s"], over(warm), look=1)
        return {"outcome": getattr(g, "outcome", "open"), "minutes": (g.t - warm) / 60, "removed": len(g.removed)}
    d, grace, old = case["disturbance"], 30, sorted(first)
    g.run(warm)

    def step(j, due):
        if j < len(old):
            def gone():
                g.at(g.t + d["down_s"], lambda: (begin(g.t), step(j + 1, due + d["every_s"])))
            g.at(max(g.t, due), lambda: g.stop(old[j], grace, gone))
    step(0, warm)
    g.at(warm + d["scale_at_s"], lambda: [begin(g.t) for _ in range(d["scale_to"] - k)])

    def mend():
        left = [len(g.members)]

        def one():
            left[0] -= 1
            if not left[0]:
                def again():
                    g.n, g.limit = d["fix"]["max_poll_records"], d["fix"]["poll_limit_ms"] / 1000
                    for _ in range(d["scale_to"]):
                        begin(g.t)
                g.at(g.t + (g.session if any(m["inside"] for m in g.members.values()) else 0) + 0.2, again)
        for i in list(g.members):
            g.stop(i, grace, one)
    if "fix_at_s" in d:
        g.at(warm + d["fix_at_s"], mend)
    g.run(warm + case["observe_s"])
    batches = [[b[0] - warm, b[1], b[2], b[2], b[3], b[4], b[5]] for b in g.batches if b[0] >= warm]
    out = deployment(batches, [(t - warm, x) for t, x in g.lags], [r for r in g.removed if r[0] >= warm], [x - warm for x in g.rebalances if x >= warm], full, case["observe_s"], d["alert_s"])
    return {**out, "outcome": "stuck" if out["stuck"] else "not stuck", "minutes": case["observe_s"] / 60}


def _one(a):
    return simulate(*a)


CLAIMS = {  # what is counted in the runs of a case, besides its outcome
    "p3-slow": ("stable", lambda r: bool(r.get("stable"))),
    "p3-slow-guard": ("no consumer removed and lag falling", lambda r: r["removed"] == 0 and r["lag_45"] < r["lag_15"]),
}


def removed(r):
    return r["removed"] if "removed" in r else len(r["removed_at_s"])


def questions(case):
    """(name, function of a result) for everything that is predicted about a case."""
    out = [("stuck", lambda r: r["outcome"] == "stuck")]
    if not case["id"].startswith("p3"):
        out.append(("recovered", lambda r: r["outcome"] == "recovered"))
    if case["id"] in CLAIMS:
        out.append(CLAIMS[case["id"]])
    return out


def expected(share, n):
    """How many of n runs may say yes. At most one run against a clear prediction; otherwise the middle 95% of the binomial distribution."""
    if share >= 0.95:
        return [n - 1, n]
    if share <= 0.05:
        return [0, 1]
    pmf = [math.comb(n, k) * share**k * (1 - share) ** (n - k) for k in range(n + 1)]
    low = next(k for k in range(n + 1) if sum(pmf[:k + 1]) > 0.025)
    high = next(k for k in range(n, -1, -1) if sum(pmf[k:]) > 0.025)
    return [low, high]


def plan(sizing_block="reports-sizing", block="reports-calibration", name="reports", sims=1000, sims_p3=400):
    """Counted cases and their predictions from the calibration."""
    from concurrent.futures import ProcessPoolExecutor
    unit, session = units(sizing_block)
    got, again = measured(block)
    if session != again:
        sys.exit("Sizing and calibration must come from one set of machines")
    startup = startups(block)
    for m, x in sorted(got.items()):
        print(m, {k: round(v, 4) for k, v in x.items()})
        for k, want in TARGETS[unit[m][0]].items():
            if abs(x[k] / want - 1) > 0.05:
                sys.exit(f"{m}: {k} takes {x[k]:.3f} s, more than 5% away from {want} s. Measure again")
    cases = outcome_cases(unit, got, session)
    save(name, "Counted runs of the round from public reports.", cases)
    out = {}
    with ProcessPoolExecutor() as pool:
        for c in cases:
            if "-control-" in c["id"]:
                continue
            n = sims_p3 if c["id"].startswith("p3") else sims
            full = {**DEFAULTS, **c}
            runs = {f: list(pool.map(_one, [(full, i, got, startup, f) for i in range(n if f == 1 else n // 4)], chunksize=5)) for f in (1, 0.95, 1.05)}
            ms = sorted(r["minutes"] for r in runs[1])
            out[c["id"]] = {"runs": c["repeats"], "simulated": n, "minutes": [round(ms[int(len(ms) * q)], 1) for q in (0.05, 0.5, 0.95)], "questions": {
                q: {"share": sum(map(f, runs[1])) / n, "runs_that_agree": expected(sum(map(f, runs[1])) / n, c["repeats"]), "share_if_all_is_5%_faster": sum(map(f, runs[0.95])) / len(runs[0.95]), "share_if_all_is_5%_slower": sum(map(f, runs[1.05])) / len(runs[1.05])}
                for q, f in questions(c)}}
            print(c["id"], out[c["id"]], flush=True)
    (ROOT / "predictions" / f"{name}.json").write_text(json.dumps({"machines_started": session, "seconds_per_record": got, "startup_s": startup, "cases": out}, indent=1) + "\n")


def startups(block):
    """Seconds from the start of a consumer's process to the first line of its log, for each kind of machine, from the calibration, where all consumers start together."""
    from run_cases import read_events
    out = {"big": [], "small": []}
    for r in map(json.loads, (ROOT / "results" / f"{block}.jsonl").read_text().splitlines()):
        folder = ROOT / "runs" / block / f"{r['id']}-{r['repeat']}"
        for a in json.loads((folder / "result.json").read_text())["actions"]:
            if a["what"] == "start":
                out[r["case"]["machine"]] += [round((e["t"] - a["t"]) / 1000, 2) for e in read_events(folder, a["member"]) if e["e"] == "start"][:1]
    return {k: sorted(v) for k, v in out.items()}


def table(name="reports"):
    """Every case against its prediction."""
    said = json.loads((ROOT / "predictions" / f"{name}.json").read_text())["cases"]
    rows = collections.defaultdict(list)
    for r in map(json.loads, (ROOT / "results" / f"{name}.jsonl").read_text().splitlines()):
        rows[r["id"]].append(r)
    cases = {c["id"]: c for c in json.loads((ROOT / "cases" / f"{name}.json").read_text())["cases"]}
    for i, p in said.items():
        done = [r for r in rows[i] if r["outcome"] != "error"]
        print(f"{i}: {len(done)} of {p['runs']} runs, outcomes {dict(collections.Counter(r['outcome'] for r in done))}")
        if not done:
            continue
        for q, f in questions(cases[i]):
            yes, (low, high) = sum(f({**r, "removed": removed(r)}) for r in done), p["questions"][q]["runs_that_agree"]
            print(f"    {q}: {yes} of {len(done)}; simulated share {p['questions'][q]['share']:.1%}, so {low} to {high} of {p['runs']} expected: {'agrees' if low <= yes <= high else 'DOES NOT AGREE' if len(done) == p['runs'] or yes > high else 'not all runs are done'}")
        ends = sorted((r["recovered_after_s"] or r["gave_up_after_s"] or 0) / 60 for r in done)
        if not i.startswith("p3"):
            print(f"    minutes to the end: {ends[0]:.1f} to {ends[-1]:.1f}, middle {statistics.median(ends):.1f}; simulated {p['minutes'][0]} to {p['minutes'][2]}, middle {p['minutes'][1]}")
        else:
            lags = lambda k: sorted(r[k] for r in done if k in r)
            print("    " + "; ".join(f"{k.replace('_', ' ')} {v[0]} to {v[-1]}, middle {statistics.median(v):.0f}" for k in ("removed", "full_batches", "full_batches_saved", "lag_15", "lag_45", "lag_90") if (v := lags(k) if k != "removed" else sorted(map(removed, done)))))
        if i.startswith("p2"):
            print(f"    the other five partitions: most records waiting on one of them {min(r['others_most_waiting'] for r in done)} to {max(r['others_most_waiting'] for r in done)}; more than 60 s of arrivals waiting for {min(r['others_behind_s'] for r in done)} to {max(r['others_behind_s'] for r in done)} s")


if __name__ == "__main__":
    what = sys.argv[1] if len(sys.argv) > 1 else ""
    if what == "sizing":
        big, small, unit_big, unit_small = map(int, sys.argv[2:6])
        sizing(big, small, unit_big, unit_small, *sys.argv[6:])
    elif what in ("calibration", "trial", "plan", "table"):
        globals()[what](*sys.argv[2:])
    else:
        sys.exit(__doc__)
