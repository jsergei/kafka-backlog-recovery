#!/usr/bin/env python3
"""The three real applications: their calibration, settings and predictions. The rules here were fixed before the first outcome run.

  ./apps.py cases                writes cases/apps-calibration.json
  ./apps.py times                collects the measured times from the raw logs into results/apps-times.json
  ./apps.py plan                 sets limits, batches and lengths by rule, and writes cases/apps.json and predictions/apps.json

1 orders   three consumers, 60% load, one transaction per record. The table is locked. The limit is set so that 500 records take 120% of it.
2 notify   one consumer, 60% load, a service that allows 140 calls a second. The process is killed and started again later.
3 items    one consumer, 80% load, one row per line item. The batch is sized to fit the limit 97 times in 100.

A database connection keeps its speed, but the next one can be faster or slower. So the calibration opens a new one every few
hundred records, and a simulated run draws the speed of each consumer from the connections measured on that machine.

Each client machine does a control run of every application before its outcome runs. If its time for the same records is more
than 5% outside the range of that machine's calibrated connections, the machine is not used. If that happens to three machines or more, everything starts again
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
ITEMS = {"app": "items", "times": "measured", "items_median": 20, "items_sigma": 1.2, "items_most": 1200}
BASE = {"protocol": "classic", "record_bytes": 200, "database": True, "warmup_s": 10}
EVERY, SKIP = {"orders": 500, "items": 300}, 20                     # records per connection in the calibration, and how many of them are left out
DOWN = (0.5, 1, 1.5, 2, 3, 4, 5, 6, 8, 20)


def write(name, about, cases):
    (ROOT / "cases" / f"{name}.json").write_text(json.dumps({"about": about, "defaults": BASE, "cases": cases}, indent=1) + "\n")
    print(f"{name}: {len(cases)} cases, {sum(c['repeats'] for c in cases)} runs")


def calibration():
    """Full speed against a backlog under a very long limit, three times on every client machine; and the time from a start to the first batch after a kill."""
    fast = {"poll_limit_ms": 600000, "rate_per_consumer": 0.2, "observe_s": 240, "settle_s": 0, "repeats": 30}
    out = [{"id": f"apps-control-times-{w['app']}", "consumers": k, "work": {**w, **({"reconnect_every": EVERY[w["app"]]} if w["app"] in EVERY else {})}, "disturbance": {"type": "backlog", "records": n}, **fast} for w, k, n in ((ORDERS, 3, 5000), (NOTIFY, 1, 5000), (ITEMS, 1, 6000))]
    out += [{"id": f"startup-down{d}", "work": {"times": "steady", "mean_ms": 1}, "disturbance": {"type": "kill", "seconds": d}, "observe_s": 15, "repeats": 3} for d in DOWN]
    write("apps-calibration", "Calibration of the three applications on AWS. Inputs of the model, not outcomes.", out)


def collect(block="apps-calibration"):
    """Time of every record in the order it was handled, per application and machine, and the start-up times."""
    times, start = collections.defaultdict(lambda: collections.defaultdict(list)), collections.defaultdict(list)
    sets = set()
    for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
        r = json.loads(line)
        folder = ROOT / "runs" / block / f"{r['id']}-{r['repeat']}"
        sets.add(r["machines_started"])
        if "-times-" in r["id"]:
            times[r["case"]["work"]["app"]][r["machine"]].append({"members": [[x for e in read_events(folder, m) if e["e"] == "batch" for x in e["record_ms"]] for m in range(r["case"]["consumers"])],
                                                            "items": [x for e in read_events(folder, 0) if e["e"] == "batch" for x in e.get("line_items", [])]})
        else:
            start[r["case"]["disturbance"]["seconds"]].append(r["batch_log"][0][0])
    if len(sets) != 1:
        sys.exit("The calibration must come from one set of machines")
    (ROOT / "results/apps-times.json").write_text(json.dumps({"machines_started": sets.pop(), "times_ms": times, "startup_s": {str(k): sorted(v) for k, v in sorted(start.items())}}, separators=(",", ":")) + "\n")
    for a, by in times.items():
        print(f"{a}: {sum(len(x) for runs in by.values() for r in runs for x in r['members'])} records")
        for m, runs in sorted(by.items()):
            fixed, per_item, conns = connections(a, runs)
            v = sorted(c[0] for c in conns)
            print(f"  {m:10s} {fixed:.3f} ms + {per_item:.4f} ms per line item; {len(v)} connections, speed {v[0]:.3f} to {v[-1]:.3f}, middle half {v[len(v) // 4]:.3f} to {v[3 * len(v) // 4]:.3f}")
    print("start-up:", {k: statistics.median(v) for k, v in sorted(start.items())})


def line(xs, ys):
    """Least squares: fixed time and time per line item. Without line items the fixed time is the mean."""
    mx, my = statistics.fmean(xs), statistics.fmean(ys)
    spread = sum((x - mx) ** 2 for x in xs)
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / spread if spread else 0.0
    return my - b * mx, b


def connections(app, runs):
    """One machine's fixed time and time per line item, and for each of its connections (speed, what is left over per record).
    speed: the connection's time as a multiple of the machine's mean time for the same records."""
    every, parts = EVERY.get(app), []
    for r in runs:
        for ys in r["members"]:
            xs = r["items"] or [0] * len(ys)
            first = 500 // every if every else 0                    # the first 500 records are left out
            for i in range(first, len(ys) // every if every else 1):
                a, b = (i * every + SKIP, (i + 1) * every) if every else (500, len(ys))
                parts.append((xs[a:b], ys[a:b]))
    fixed, per_item = line([x for xs, _ in parts for x in xs], [y for _, ys in parts for y in ys])
    out = []
    for xs, ys in parts:
        plan = [fixed + per_item * x for x in xs]
        speed = sum(ys) / sum(plan)
        out.append((speed, [y / (p * speed) for y, p in zip(ys, plan)]))
    return fixed, per_item, out


def against(folder, consumers, fixed, per_item):
    """Measured time of a control run after each consumer's first 500 records, and the calibrated time for the same records."""
    took = planned = 0.0
    for m in range(consumers):
        batches = [e for e in read_events(folder, m) if e["e"] == "batch"]
        ys = [y for e in batches for y in e["record_ms"]][500:]
        xs = [x for e in batches for x in e["line_items"]][500:] if per_item else [0] * len(ys)
        took, planned = took + sum(ys), planned + sum(fixed + per_item * x for x in xs)
    return took, planned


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
    """Every machine gets its limit, batch, rate and length from its own calibration, and is simulated by itself. A case's
    prediction is the mean over the machines. In each simulated run the consumers get the speed of one calibration run
    drawn at random, because every new connection to the database can be a little faster or slower."""
    data, q = json.loads((ROOT / "results/apps-times.json").read_text()), json.loads((ROOT / "params-aws.json").read_text())["classic"]
    draw, longest = model.classic_slack(*q["slack_s"]), q["slack_s"][1]
    at = sorted((float(k), v) for k, v in data["startup_s"].items())
    mean = statistics.fmean

    def startup(down):
        """A measured time to the first batch, between the two nearest down times."""
        i = min(max(1, bisect.bisect(at, (down, []))), len(at) - 1)
        (a, x), (b, y) = at[i - 1], at[i]
        w = min(1, max(0, (down - a) / (b - a)))
        return lambda rng: (1 - w) * rng.choice(x) + w * rng.choice(y)

    machine = {app: {m: connections(app, runs) for m, runs in by.items()} for app, by in data["times_ms"].items()}
    share = lambda sims: sum(x is not None for x in sims) / len(sims)
    cases, rows = [], {}
    for w, k, n in ((ORDERS, 3, 1500), (NOTIFY, 1, 1500), (ITEMS, 1, 2000)):
        cases.append({"id": f"apps-control-{w['app']}", "consumers": k, "work": w, "disturbance": {"type": "backlog", "records": n}, "poll_limit_ms": 600000, "rate_per_consumer": 0.2, "observe_s": 120, "settle_s": 0,
                      "repeats": 10, "by_machine": {m: {"expect_ms": {"fixed": round(a, 5), "per_item": round(b, 6), "low": round(min(c[0] for c in conns), 3), "high": round(max(c[0] for c in conns), 3), "connections": len(conns)}} for m, (a, b, conns) in machine[w["app"]].items()}})

    def add(case, by, rates, **more):
        """by: settings per machine. rates: the simulated recovery rate per machine."""
        rate, n = mean(rates.values()), case["repeats"]
        low, high = model.binomial_range(rate, n)
        if n == 10 and not 0.05 <= rate <= 0.95:                   # agreement as fixed before the runs: at least 9 of 10 as predicted
            low, high = (9, 10) if rate > 0.95 else (0, 1)
        rows[case["id"]] = {"outcome": "recovered" if rate > 0.95 else "stuck" if rate < 0.05 else "mixed", "recovery_rate": round(rate, 3), "rate_by_machine": {m: round(x, 3) for m, x in rates.items()},
                            "repeats": n, "expected_count": [low, high], **more}
        cases.append({**case, "by_machine": by} if by else case)
        print(f"{case['id']:32s} rate {rate:.3f} ({min(rates.values()):.2f} to {max(rates.values()):.2f} by machine), {low} to {high} of {n}", more)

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
    shapes = (("half", 0.5, 1, 0), ("twice", 2, 1, 0), ("twice-smaller-batch", 2, 0.8, 0), ("twice-guard", 2, 1, 0.7))
    settings, rates = {n: {} for n, *_ in shapes}, {n: {} for n, *_ in shapes}
    for m, (fixed, _, conns) in machine["orders"].items():
        s = fixed / 1000
        limit, lam = round(500 * s / 1.2, 3), 0.6 / s
        speeds = [[speed * mean(left[i:i + 240]) for i in range(0, len(left) - 239, 240)] for speed, left in conns]

        def group(lock, n, guard, count):
            out = []
            for i in range(count):
                rng = random.Random(i)
                three = [rng.choice(speeds) for _ in range(3)]
                out.append(model.simulate_group(rng, members=3, n=n, s=s, lam=lam, limit=limit, slack=draw, r=q["rejoin_s"], freeze=0, observe=60 * limit, heartbeat=0.5, guard=guard, as_seen=True, lock=lock,
                                                noise=lambda rng, member: rng.choice(three[member])))
            return out
        length = trap(lambda x: share(group(x, 500, 0, 40)), 20 * limit)
        for name, k, part, guard in shapes:
            n = 500 if part == 1 else int(part * limit / s)
            settings[name][m] = {"poll_limit_ms": round(limit * 1000), "rate_per_consumer": round(lam, 2), "observe_s": round(60 * limit), "max_poll_records": n, "disturbance": {"type": "lock", "seconds": round(k * length, 2)}}
            rates[name][m] = share(group(k * length, n, guard, 100))
    for name, _, _, guard in shapes:
        add({"id": f"orders-lock-{name}", "consumers": 3, "work": ORDERS, "repeats": 10, "guard_share": guard}, settings[name], rates[name])

    # 2 notify: the service sets the speed, so all machines share one setting
    own = [x for runs in data["times_ms"]["notify"].values() for r in runs for v in r["members"] for x in v[500:] if x < 500 / CALLS]
    call = statistics.median(own) / 1000 if own else 0.0005
    lam, observe = 0.6 * CALLS, 100
    notify = lambda down, guard, runs: [alone(random.Random(i), one=Limiter(call), n=500, lam=lam, limit=LIMIT, slack=draw, r=q["rejoin_s"], down=down, startup=startup(down), observe=observe, stall=1e9, guard=guard) for i in range(runs)]
    length = trap(lambda x: share(notify(x, 0, 200)), 30)
    for name, k, guard in (("half", 0.5, 0), ("twice", 2, 0), ("twice-guard", 2, 0.7)):
        add({"id": f"notify-down-{name}", "work": NOTIFY, "poll_limit_ms": 3000, "rate_per_consumer": lam, "observe_s": observe, "repeats": 10, "guard_share": guard,
             "disturbance": {"type": "kill", "seconds": round(k * length, 2)}}, None, {"all": share(notify(k * length, guard, SIMS))}, call_ms=round(call * 1000, 3), trapping_length_s=length)

    # 3 items: time of a record = a + b x its line items, times the speed of the connection, times what is left over as measured; a and b per machine
    shapes = ((2, 0, 30), (15, 0, 30), (50, 0, 30), (50, 0.7, 10))
    settings, rates, lines = {x: {} for x in shapes}, {x: {} for x in shapes}, {}
    for m, (a, b, conns) in machine["items"].items():
        rng, r2, speeds, left = random.Random(1), random.Random(2), [c[0] for c in conns], [x for c in conns for x in c[1]]
        pool = [(a + b * line_items(rng)) * rng.choice(left) / 1000 for _ in range(200000)]
        s = mean(pool)
        fit = lambda n: mean(sum(r2.choices(pool, k=n)) * r2.choice(speeds) <= LIMIT + longest for _ in range(4000))
        low, high = 10, 3001
        while high - low > 1:
            mid = (low + high) // 2
            low, high = (mid, high) if fit(mid) >= 0.97 else (low, mid)
        n, lam = low, 0.8 / s
        lines[m] = {"mean_ms": round(s * 1000, 3), "batch": n, "fixed_ms": round(a, 3), "per_item_ms": round(b, 4), "connections": len(speeds), "speeds": [round(x, 3) for x in sorted(speeds)], "chance_full_batch_fits": round(fit(n), 3)}
        for shape in shapes:
            full, guard, repeats = shape
            down = n * (1 + (full - 1) * 0.2) / lam                 # full batches needed while new records keep coming, model.full_batches turned round
            down = round(max(0.1, down - statistics.median(startup(down)(random.Random(i)) for i in range(50))), 2)
            out = []
            for i in range(SIMS // 4):
                rng, memo = random.Random(i), {}
                speed = rng.choice(speeds)

                def time_of(rng, record, since, now):
                    if record not in memo:
                        memo[record] = speed * (a + b * line_items(rng))
                    return memo[record] * rng.choice(left) / 1000
                out.append(alone(rng, one=time_of, n=n, lam=lam, limit=LIMIT, slack=draw, r=q["rejoin_s"], down=down, startup=startup(down), observe=600, stall=65, guard=guard))
            settings[shape][m] = {"max_poll_records": n, "rate_per_consumer": round(lam, 3), "disturbance": {"type": "kill", "seconds": down}}
            rates[shape][m] = share(out)
    for shape in shapes:
        full, guard, repeats = shape
        add({"id": f"items-batches{full}" + ("-guard" if guard else ""), "work": ITEMS, "poll_limit_ms": 3000, "observe_s": 600, "stall_s": 65, "repeats": repeats, "guard_share": guard}, settings[shape], rates[shape],
            **({"calibration": lines} if shape == shapes[0] else {}))
    for c in cases:
        for x in c.get("by_machine", {}).values():
            x["calibrated_on"] = data["machines_started"]
    write("apps", "The three real applications on AWS. Settings follow from each machine's own calibration by the rules in apps.py.", cases)
    (ROOT / "predictions/apps.json").write_text(json.dumps({"inputs": "results/apps-times.json and params-aws.json", "cases": rows}, indent=1) + "\n")


if __name__ == "__main__":
    {"cases": calibration, "times": collect, "plan": plan}[sys.argv[1]]()
