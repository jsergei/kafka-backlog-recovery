#!/usr/bin/env python3
"""Tables from the AWS runs alone, each AWS round by itself and then pooled.   ./aws_tables.py

Pooling, by the rule in predictions/aws-rules.md: two rounds are added up only when every setting that can change the
outcome is the same, and so are the Kafka client, the broker version and the machine type. Nothing is left out because of its result.
"""
import collections, json, math, pathlib, re, statistics
import checker, model
from compare import interval

ROOT = pathlib.Path(__file__).resolve().parent
ROUNDS = [("first", "aws", "params.json"), ("last", "aws2", "params-aws.json")]
GROUPS = {"steady": "A", "uneven": "B", "slow": "C", "size": "D", "save": "E", "five": "F", "retry": "G", "remedy": "H", "three": "J"}
AWS_INPUTS = json.loads((ROOT / "params-aws.json").read_text())       # the start-up time measured on AWS; restart cases ran in the second round only
NOT_SETTINGS = ("id", "repeats", "seed", "params", "corrected_model", "machine", "client", "kafka", "about")


def load(block):
    f = ROOT / "results" / f"{block}.jsonl"
    return [json.loads(x) for x in f.read_text().splitlines()] if f.exists() else []


def key(r):
    """What has to be equal for two runs to be runs of the same case."""
    return (json.dumps({k: v for k, v in r["case"].items() if k not in NOT_SETTINGS}, sort_keys=True), r.get("client", r["kafka"]), r["kafka"], r.get("machine_type", "m7g.large"))


def name(r):
    return re.sub(r"^aws2?-|-released$|-x86$|-kafka[\d.]+$", "", r["id"])


def label(r):
    client = r.get("client", r["kafka"])
    return name(r) + (" [fix]" if "21808" in client else f" [{client}]") + ("" if r.get("machine_type", "m7g.large").startswith("m7g") else " x86")


def group(r):
    return GROUPS.get(name(r).split("-")[0])


def fisher(a, n, b, m):
    """Two-sided Fisher exact test of a out of n against b out of m."""
    p = lambda x: math.comb(n, x) * math.comb(m, a + b - x) / math.comb(n + m, a + b)
    return min(1.0, sum(p(x) for x in range(max(0, a + b - m), min(n, a + b) + 1) if p(x) <= p(a) * (1 + 1e-9)))


def show(k, n):
    if not n:
        return "-"
    lo, hi = interval(k, n)
    return f"{k} of {n} ({lo:.0%} to {hi:.0%})"


def slack(r, params):
    p, client = json.loads((ROOT / params).read_text()), r.get("client", r["kafka"])
    q = p.get(f"{r['case']['protocol']}@{client}", p[r["case"]["protocol"]])
    return max(q["slack_s"][1], r["case"]["heartbeat_ms"] / 1000 if q["slack_follows_heartbeat"] else 0)


def full_batches(runs, params):
    """Batches of the full size that Kafka handed out, each counted once however often it was retried."""
    c = runs[0]["case"]
    n, recovered, stuck, total, bad = c["max_poll_records"], [], [], 0, 0
    for r in runs:
        k = sum(b[1] == n for b in r["batch_log"] if b[6])
        if r["outcome"] == "stuck":
            last = r["batch_log"][-1][1] == n       # the batch it is stuck on
            stuck.append(k + last)
            bad += last
        else:
            recovered.append(k)
        total += (stuck if r["outcome"] == "stuck" else recovered)[-1]
    q = lambda v: f"{statistics.median(v):g} ({min(v)} to {max(v)})" if v else "-"
    fit = model.fits(n, c["work"]["mean_ms"] / 1000, c["work"]["cv"], c["poll_limit_ms"] / 1000 + slack(runs[0], params))
    return q(recovered), q(stuck), total, bad, fit


def judge(runs):
    """The checker's answer for a case, as in checker_results.py. None if it can't judge the case."""
    c = runs[0]["case"]
    d, w, k = c["disturbance"], c["work"], c["slowdown"]["factor"]
    if d["type"] not in ("pause", "restart", "backlog") or c["guard_share"] or c.get("pause_poll") or c["consumers"] != 1:
        return None
    s, lam, cv, startup = w["mean_ms"] / 1000 * k, c["rate_per_consumer"], 0 if w["times"] == "steady" else w["cv"], AWS_INPUTS[c["protocol"]]["startup_s"] if d["type"] == "restart" else 0
    waiting = d["records"] if d["type"] == "backlog" else (d["seconds"] + startup) * lam
    a = checker.check(c["poll_limit_ms"] / 1000, c["max_poll_records"], s, cv, lam, c["record_bytes"], rejoin=0.015, startup=startup,
                      backlog=round(waiting) if w["times"] == "fixed" else None)
    if w["times"] == "fixed":
        return "clears with a chance of", a["chance_to_clear_if_slow_stays_slow"]
    ok = a["verdict"] == "safe" or (d["seconds"] < a["survives_pause_s"] if "seconds" in d else waiting * s < a["usable_limit_s"])
    return ("recovers" if ok else "stays stuck"), None


def main():
    rounds = [(n, load(b), p) for n, b, p in ROUNDS]
    rounds = [(n, [r for r in rows if group(r)], p) for n, rows, p in rounds if rows]
    pooled = collections.OrderedDict()
    for n, rows, p in rounds:
        for r in rows:
            pooled.setdefault(key(r), collections.OrderedDict()).setdefault(n, []).append(r)
    good = lambda rows: sum(r["outcome"] == "recovered" for r in rows)
    order = sorted(pooled, key=lambda k: (group(next(iter(pooled[k].values()))[0]), label(next(iter(pooled[k].values()))[0])))

    print("1. Recovered runs per case. [fix] is 4.3.2 with the fix for KAFKA-21808. p compares the rounds (Fisher).")
    print(f"   {'case':62s}" + "".join(f"{n + ' round':>24s}" for n, _, _ in rounds) + f"{'pooled':>24s}{'p':>7s}")
    for k in order:
        by = pooled[k]
        every = [r for v in by.values() for r in v]
        if any(r["outcome"] in ("noticed", "unnoticed") for r in every):
            continue
        two = [(good(by[n]), len(by[n])) for n in by]
        print(f" {group(every[0])} {label(every[0]):62s}" + "".join(f"{show(good(by.get(n, [])), len(by.get(n, []))):>24s}" for n, _, _ in rounds)
              + f"{show(good(every), len(every)) if len(by) > 1 else '-':>24s}" + (f"{fisher(*two[0], *two[1]):7.2f}" if len(by) > 1 else f"{'-':>7s}"))

    print("\n2. Group G: full batches really fetched per run (each batch once, retries not counted), median and range")
    print(f"   {'case':44s}{'round':8s}{'runs':>5s}{'recovered runs':>18s}{'stuck runs':>18s}{'all full':>10s}{'never fitted':>14s}{'model':>8s}")
    for k in order:
        for n, _, p in rounds:
            runs = pooled[k].get(n)
            if runs and group(runs[0]) == "G" and runs[0]["case"]["work"]["times"] == "fixed":
                a, b, total, bad, fit = full_batches(runs, p)
                print(f"   {label(runs[0]):44s}{n:8s}{len(runs):5d}{a:>18s}{b:>18s}{total:10d}{f'{bad} ({bad / max(total, 1):.1%})':>14s}{1 - fit:8.1%}")

    print("\n3. Batches lost per stuck run, by group, median and range")
    for n, rows, _ in rounds:
        for g, client in sorted({(group(r), r.get("client", r["kafka"])) for r in rows if r["outcome"] == "stuck"}):
            lost = [r["lost"] for r in rows if group(r) == g and r.get("client", r["kafka"]) == client and r["outcome"] == "stuck"]
            print(f"   {n:8s}{g}  {client:20s}{len(lost):4d} stuck runs, {statistics.median(lost):g} lost ({min(lost)} to {max(lost)}), {sum(lost)} in all")

    print("\n4. The checker against AWS cases. It knows nothing of detection slack and is not told of KAFKA-21808.")
    right, clear, misses, odds = 0, 0, [], []
    for k in order:
        every = [r for v in pooled[k].values() for r in v]
        a = judge(every)
        if a is None:
            continue
        g, n = good(every), len(every)
        if a[1] is not None:
            lo, hi = interval(g, n)
            odds.append(f"   {label(every[0]):62s}{a[1]:5.0%}  measured {show(g, n)}{'' if lo <= a[1] <= hi else '   OUTSIDE'}")
            continue
        ok = g * 2 > n if a[0] == "recovers" else g * 2 <= n
        clear, right = clear + 1, right + ok
        if not ok:
            misses.append(f"   MISS  {label(every[0]):56s} checker: {a[0]}; {show(g, n)} recovered")
        elif 0 < g < n:
            misses.append(f"   split {label(every[0]):56s} checker: {a[0]}; {show(g, n)} recovered")
    print(f"   Matches most runs in {right} of {clear} cases. Every miss, and every case whose runs were split:")
    print("\n".join(misses) or "   none")
    print("   Slow records that stay slow: the checker's chance to clear the backlog")
    print("\n".join(odds))


if __name__ == "__main__":
    main()
