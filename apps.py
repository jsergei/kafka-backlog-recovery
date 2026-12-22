#!/usr/bin/env python3
"""The three real applications: their calibration, settings and predictions. The rules here were fixed before the first outcome run.

  ./apps.py cases                writes cases/apps-calibration.json
  ./apps.py times                collects the measured times from the raw logs into results/apps-times.json
  ./apps.py plan                 sets limits, batches and lengths by rule, and writes cases/apps.json and predictions/apps.json

1 orders   three consumers, 60% load, one transaction per record. The table is locked. The limit is set so that 500 records take 120% of it.
2 notify   one consumer, 60% load, a service that allows 140 calls a second. The process is killed and started again later.
3 items    one consumer, 80% load, one row per line item. The batch is sized to fit the limit 97 times in 100.

Each client machine does a control run of every application before its outcome runs. If its time per record is more than 10%
off that machine's own calibration, the machine is not used. If that happens to three machines or more, everything starts again
from the calibration.

"Trapping length" is the shortest disturbance after which the simulation stays stuck in at least half of its runs.
"""
import bisect, collections, json, math, pathlib, random, statistics, sys
import model
from run_cases import read_events

ROOT = pathlib.Path(__file__).resolve().parent
LIMIT, CALLS, BURST, SIMS = 3.0, 140, 10, 1000
ORDERS = {"app": "orders", "times": "measured"}
NOTIFY = {"app": "notify", "times": "measured", "calls_per_s": CALLS, "burst": BURST}
ITEMS = {"app": "items", "times": "measured", "items_median": 6, "items_sigma": 1.2, "items_most": 400}
BASE = {"protocol": "classic", "record_bytes": 200, "database": True, "warmup_s": 10}
DOWN = (0.5, 1, 1.5, 2, 3, 4, 5, 6, 8, 20)


def write(name, about, cases):
    (ROOT / "cases" / f"{name}.json").write_text(json.dumps({"about": about, "defaults": BASE, "cases": cases}, indent=1) + "\n")
    print(f"{name}: {len(cases)} cases, {sum(c['repeats'] for c in cases)} runs")


def calibration():
    """Full speed against a backlog under a very long limit, once on every client machine; and the time from a start to the first batch after a kill."""
    fast = {"poll_limit_ms": 600000, "rate_per_consumer": 0.2, "observe_s": 240, "settle_s": 0, "repeats": 10}
    out = [{"id": f"apps-control-times-{w['app']}", "consumers": k, "work": w, "disturbance": {"type": "backlog", "records": n}, **fast} for w, k, n in ((ORDERS, 3, 5000), (NOTIFY, 1, 5000), (ITEMS, 1, 6000))]
    out += [{"id": f"startup-down{d}", "work": {"times": "steady", "mean_ms": 1}, "disturbance": {"type": "kill", "seconds": d}, "observe_s": 15, "repeats": 3} for d in DOWN]
    write("apps-calibration", "Calibration of the three applications on AWS. Inputs of the model, not outcomes.", out)


def collect(block="apps-calibration"):
    """Time of every record in the order it was handled, per application and machine, and the start-up times."""
    times, start = collections.defaultdict(dict), collections.defaultdict(list)
    for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
        r = json.loads(line)
        folder = ROOT / "runs" / block / f"{r['id']}-{r['repeat']}"
        if "-times-" in r["id"]:
            times[r["case"]["work"]["app"]][r["machine"]] = {"seed": r["seed"], "members": [[x for e in read_events(folder, m) if e["e"] == "batch" for x in e["record_ms"]] for m in range(r["case"]["consumers"])],
                                                            "items": [x for e in read_events(folder, 0) if e["e"] == "batch" for x in e.get("line_items", [])]}
        else:
            start[r["case"]["disturbance"]["seconds"]].append(r["batch_log"][0][0])
    (ROOT / "results/apps-times.json").write_text(json.dumps({"times_ms": times, "startup_s": {str(k): sorted(v) for k, v in sorted(start.items())}}, separators=(",", ":")) + "\n")
    for a, by in times.items():
        v = [statistics.fmean(sum(x["members"], [])[500:]) for x in by.values()]
        print(f"{a}: {sum(len(sum(x['members'], [])) for x in by.values())} records on {len(by)} machines, mean {statistics.fmean(v):.3f} ms, by machine {min(v):.3f} to {max(v):.3f}")
    print("start-up:", {k: statistics.median(v) for k, v in sorted(start.items())})


def line_items(rng):
    return min(ITEMS["items_most"], max(1, round(ITEMS["items_median"] * math.exp(ITEMS["items_sigma"] * rng.gauss(0, 1)))))


def alone(rng, *, one, n, lam, limit, slack, r, down, startup, observe, stall, guard=0.0):
    """One consumer that was killed and started again. one(rng, record, since start, seconds now) is the time of one record. The rest is as in model.simulate_records."""
    wait = startup(rng)
    backlog = lam * (down + wait)
    t, done, progress_at, held, handled_ever = 0.0, 0, 0.0, None, 0
    arrived = lambda at: int(backlog + lam * at + 1e-9)
    while t + wait < observe:
        if arrived(t) - done < max(lam, 1):
            return t + wait
        if t - progress_at > stall:
            return None
        if held is None:
            held = arrived(t) - done
        if held < 1:
            t, held = max(t, (done + 1 - backlog) / lam), 1
        size, work, handled = min(n, held), 0.0, 0
        while handled < size and not (guard and work >= guard * limit):
            work += one(rng, done + handled, handled_ever, t + work)
            handled += 1
            handled_ever += 1
        held -= size
        if held == 0:
            held = max(1, arrived(t) - done - size)
        ok = work <= limit + slack(rng, False)
        t += work + (0 if ok else r)
        if ok:
            done, progress_at = done + handled, t
        if not ok or handled < size:
            held = None
    return None


class Limiter:
    """The notification service's token bucket, with the caller's own time per call."""
    def __init__(self, call):
        self.tokens, self.at, self.call = BURST, 0.0, call

    def __call__(self, rng, record, since, now):
        start = now
        now += self.call
        self.tokens, self.at = min(BURST, self.tokens + max(0, now - self.at) * CALLS), now
        if self.tokens < 1:
            now += math.ceil((1 - self.tokens) / CALLS * 1000) / 1000 + self.call
            self.tokens, self.at = min(BURST, self.tokens + (now - self.at) * CALLS), now
        self.tokens -= 1
        return now - start


def plan():
    data, q = json.loads((ROOT / "results/apps-times.json").read_text()), json.loads((ROOT / "params-aws.json").read_text())["classic"]
    draw = model.classic_slack(*q["slack_s"])
    at = sorted((float(k), v) for k, v in data["startup_s"].items())

    def startup(down):
        """A measured time to the first batch, between the two nearest down times."""
        i = min(max(1, bisect.bisect(at, (down, []))), len(at) - 1)
        (a, x), (b, y) = at[i - 1], at[i]
        w = min(1, max(0, (down - a) / (b - a)))
        return lambda rng: (1 - w) * rng.choice(x) + w * rng.choice(y)

    warm = lambda app: {m: [v[500:] for v in x["members"]] for m, x in data["times_ms"][app].items()}
    share = lambda sims: sum(x is not None for x in sims) / len(sims)
    cases, rows = [], {}
    for w, k, n in ((ORDERS, 3, 1500), (NOTIFY, 1, 1500), (ITEMS, 1, 2000)):
        cases.append({"id": f"apps-control-{w['app']}", "consumers": k, "work": w, "disturbance": {"type": "backlog", "records": n}, "poll_limit_ms": 600000, "rate_per_consumer": 0.2, "observe_s": 120, "settle_s": 0,
                      "repeats": 10, "expect_ms": {m: round(statistics.fmean(sum(v, [])), 4) for m, v in warm(w["app"]).items()}})

    def add(case, sims, **more):
        rate, n = share(sims), case["repeats"]
        low, high = model.binomial_range(rate, n)
        if n == 10 and not 0.05 <= rate <= 0.95:                   # agreement as fixed in the plan: at least 9 of 10 as predicted
            low, high = (9, 10) if rate > 0.95 else (0, 1)
        rows[case["id"]] = {"outcome": "recovered" if rate > 0.95 else "stuck" if rate < 0.05 else "mixed", "recovery_rate": round(rate, 3), "repeats": n, "expected_count": [low, high], **more}
        cases.append(case)
        print(f"{case['id']:28s} rate {rate:.3f}, {low} to {high} of {n}", more)

    def trap(rate_at, high):
        """Shortest length with a rate of at most one half, to 0.02 s."""
        x = 0.0
        while rate_at(x) > 0.5:
            x += 0.1
            if x > high:
                sys.exit("no trapping length found")
        x = max(0, x - 0.1)
        while rate_at(x) > 0.5:
            x += 0.02
        return round(x, 2)

    # 1 orders
    by = warm("orders")
    s = statistics.fmean(statistics.fmean(sum(v, [])) for v in by.values()) / 1000
    limit = round(500 * s / 1.2, 3)
    factors = [statistics.fmean(v[i:i + 250]) / 1000 / s for m in by.values() for v in m for i in range(0, len(v) - 249, 250)]
    lam = 0.6 / s
    group = lambda lock, n, guard, runs: [model.simulate_group(random.Random(i), members=3, n=n, s=s, lam=lam, limit=limit, slack=draw, r=q["rejoin_s"], freeze=0, observe=40 * limit + 20, heartbeat=0.5,
                                                               guard=guard, as_seen=True, lock=lock, noise=lambda rng: rng.choice(factors)) for i in range(runs)]
    length = trap(lambda x: share(group(x, 500, 0, 60)), 20 * limit)
    small = int(0.8 * limit / s)
    base = {"consumers": 3, "work": ORDERS, "poll_limit_ms": round(limit * 1000), "rate_per_consumer": round(lam, 2), "observe_s": round(40 * limit + 20), "repeats": 10}
    for name, k, n, guard in (("half", 0.5, 500, 0), ("twice", 2, 500, 0), ("twice-smaller-batch", 2, small, 0), ("twice-guard", 2, 500, 0.7)):
        add({"id": f"orders-lock-{name}", **base, "max_poll_records": n, "guard_share": guard, "disturbance": {"type": "lock", "seconds": round(k * length, 2)}}, group(k * length, n, guard, 300),
            mean_ms=round(s * 1000, 3), trapping_length_s=length)

    # 2 notify
    call = statistics.median(x for m in warm("notify").values() for v in m for x in v if x < 1000 / CALLS / 2) / 1000 if any(x < 1000 / CALLS / 2 for m in warm("notify").values() for v in m for x in v) else 0.0005
    lam, observe = 0.6 * CALLS, 100
    notify = lambda down, guard, runs: [alone(random.Random(i), one=Limiter(call), n=500, lam=lam, limit=LIMIT, slack=draw, r=q["rejoin_s"], down=down, startup=startup(down), observe=observe, stall=1e9, guard=guard) for i in range(runs)]
    length = trap(lambda x: share(notify(x, 0, 200)), 30)
    for name, k, guard in (("half", 0.5, 0), ("twice", 2, 0), ("twice-guard", 2, 0.7)):
        add({"id": f"notify-down-{name}", "work": NOTIFY, "poll_limit_ms": 3000, "rate_per_consumer": lam, "observe_s": observe, "repeats": 10, "guard_share": guard,
             "disturbance": {"type": "kill", "seconds": round(k * length, 2)}}, notify(k * length, guard, SIMS), call_ms=round(call * 1000, 3), trapping_length_s=length)

    # 3 items: time of a record = a + b x its line items, times what is left over as measured
    xs, ys = [], []
    for m in data["times_ms"]["items"].values():
        xs += m["items"][500:]
        ys += m["members"][0][500:]
    mx, my = statistics.fmean(xs), statistics.fmean(ys)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs)
    a = my - b * mx
    left = [y / (a + b * x) for x, y in zip(xs, ys)]
    rng = random.Random(1)
    size = lambda rng: (a + b * line_items(rng)) / 1000
    s = statistics.fmean(size(rng) * rng.choice(left) for _ in range(200000))
    one = [size(rng) * rng.choice(left) for _ in range(200000)]

    def fits(n):
        r = random.Random(2)
        return statistics.fmean(sum(r.choices(one, k=n)) <= LIMIT + q["slack_s"][1] for _ in range(4000))
    low, high = 10, 500
    while high - low > 1:
        mid = (low + high) // 2
        low, high = (mid, high) if fits(mid) >= 0.97 else (low, mid)
    n, lam = low, 0.8 / s

    def items_run(down, guard, runs):
        out = []
        for i in range(runs):
            memo = {}

            def time_of(rng, record, since, now):
                if record not in memo:
                    memo[record] = size(rng)
                return memo[record] * rng.choice(left)
            out.append(alone(random.Random(i), one=time_of, n=n, lam=lam, limit=LIMIT, slack=draw, r=q["rejoin_s"], down=down, startup=startup(down), observe=600, stall=65, guard=guard))
        return out
    for full, guard, repeats in ((2, 0, 30), (15, 0, 30), (50, 0, 30), (50, 0.7, 10)):
        waiting = n * (1 + (full - 1) * 0.2)                       # full batches needed while new records keep coming, model.full_batches turned round
        down = waiting / lam
        down = round(max(0.1, down - statistics.median(startup(down)(random.Random(i)) for i in range(50))), 2)
        add({"id": f"items-batches{full}" + ("-guard" if guard else ""), "work": ITEMS, "poll_limit_ms": 3000, "max_poll_records": n, "rate_per_consumer": round(lam, 3), "observe_s": 600, "stall_s": 65, "repeats": repeats,
             "guard_share": guard, "disturbance": {"type": "kill", "seconds": down}}, items_run(down, guard, SIMS), mean_ms=round(s * 1000, 3), base_ms=round(a, 3), per_item_ms=round(b, 4), batch=n, chance_full_batch_fits=round(fits(n), 3))
    write("apps", "The three real applications on AWS. Settings follow from the calibration by the rules in apps.py.", cases)
    (ROOT / "predictions/apps.json").write_text(json.dumps({"inputs": "results/apps-times.json and params-aws.json", "cases": rows}, indent=1) + "\n")


if __name__ == "__main__":
    {"cases": calibration, "times": collect, "plan": plan}[sys.argv[1]]()
