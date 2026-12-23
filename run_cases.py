#!/usr/bin/env python3
"""Run a case file against the local broker and save one result line per run.

  ./run_cases.py cases/checks.json                 every case, one at a time, in random order
  ./run_cases.py cases/uneven.json --jobs 4        outcome-only cases, four at a time
  ./run_cases.py cases/checks.json --only NAME     only cases whose id starts with NAME

Result lines go to results/<case file name>.jsonl, raw logs to runs/ (not in git).
A run already in the result file is skipped, so an interrupted block can be continued.
"""
import argparse, concurrent.futures, fcntl, json, math, os, pathlib, random, re, shutil, statistics, subprocess, sys, threading, time, zlib
import pilot

ROOT = pathlib.Path(__file__).resolve().parent
DEFAULTS = {
    "protocol": "classic",            # classic | consumer (the newer one)
    "save": "sync",                   # sync | sync_offsets | async | auto
    "max_poll_records": 500, "poll_limit_ms": 3000, "heartbeat_ms": 500, "session_timeout_ms": 6000,
    "max_partition_fetch_bytes": 1048576, "auto_commit_interval_ms": 1000,
    "record_bytes": 100, "partitions_per_consumer": 1, "consumers": 1, "rate_per_consumer": 25,
    "work": {"times": "steady", "mean_ms": 20},
    "slowdown": {"factor": 1},        # and "seconds", if it ends
    # none | pause (stop fetching), restart, freeze (member 0 stops polling), each with "seconds" | backlog ("records" already waiting)
    # | kill (the process dies, a new one starts "seconds" later) | lock (a table is locked for "seconds") | slowdown (the slow work itself makes the backlog) | hang (a record that never finishes)
    "disturbance": {"type": "none"},
    # "work" can also name an "app", one of the real applications in src/RealWork.java; "database": the case needs one
    "service": False,                 # work is a blocking call to a local stub service, not a timed wait
    "pause_poll": False,              # Kafka's documented pattern: pause, work on a second thread, keep polling
    "stall_s": 0,                     # stop once nothing was saved for this long; 0 = observe to the end
    "guard_share": 0,                 # 0 = no guard, 0.7 = end each batch at 70% of the poll limit
    "listener": False,                # register a ConsumerRebalanceListener
    "bystander": False,               # keep the group non-empty with a member that reads another topic
    "warmup_s": 3, "observe_s": 60, "settle_s": 5, "repeats": 1,
}


def load(path):
    spec = json.loads(pathlib.Path(path).read_text())
    cases = [{**DEFAULTS, **spec.get("defaults", {}), **c} for c in spec["cases"]]
    for c in cases:
        if "partitions" in c:  # whole groups name their partitions and rates themselves
            c.pop("partitions_per_consumer"), c.pop("rate_per_consumer")
    if len({c["id"] for c in cases}) != len(cases):
        sys.exit("Case ids must be unique")
    return cases


def seed_for(case_id, repeat):
    return zlib.crc32(f"{case_id}#{repeat}".encode())  # its own seed for every run, the same on every machine


def read_events(folder, member):
    f = folder / f"events-{member}.jsonl"
    out = []
    for line in f.read_text().splitlines() if f.exists() else []:
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            pass  # the last line can be cut short when the process is stopped
    return out


def summarise(case, folder):
    if "partitions" in case:  # the round from public reports
        import reports
        return reports.summarise(case, folder)
    res = json.loads((folder / "result.json").read_text())
    limit, start = case["poll_limit_ms"], res.get("observed_from", 0)
    row = {k: res.get(k) for k in ("started", "ended", "sent", "max_send_late_ms", "recovered_after_s", "stopped_after_s", "errors")}
    row["outcome"] = "error" if res["errors"] else "control" if case["disturbance"]["type"] == "none" else \
        ("noticed" if res.get("group_empty_at") else "unnoticed") if case["disturbance"]["type"] == "hang" else "stuck" if res.get("recovered_after_s") is None else "recovered"
    row["lag"] = res["lag"]
    row.update({k: res[k] for k in ("saved_while_slow", "stopped_early") if k in res})
    if "slow_ended" in res and row["recovered_after_s"] is not None:
        row["recovered_after_slow_s"] = round(row["recovered_after_s"] - (res["slow_ended"] - start) / 1000, 3)
    hung = [e["t"] for e in read_events(folder, 0) if e["e"] == "hung"]
    if hung:
        row["hang_noticed_s"] = round((res["group_empty_at"] - hung[0]) / 1000, 3) if res.get("group_empty_at") else None
    if "members" in res:  # several members: which one stopped, by its place in the order of member ids (0 is first)
        ids = [m["id"] for m in res["members"]]
        own = [e["member_id"] for e in read_events(folder, 0) if e["e"] == "holds" and e["count"] and e["t"] < res["disturbed_at"]]
        row.update(assignor=res["assignor"], members=[[m["id"][-36:], m["partitions"], m["fixed_id"]] for m in res["members"]], stopped_place=ids.index(own[-1]))
    batches, changes, noticed = [], [], []
    for m in range(case["consumers"]):
        ev = read_events(folder, m)
        moved = {}
        for e in ev:
            if e["e"] == "checked":
                moved[e["batch"], e["t"]] = e["moved"]
        # batch numbers restart with each process, so match a check to the nearest earlier batch with its number
        mine = [e for e in ev if e["e"] == "batch"]
        answers = [e for e in ev if e["e"] == "async_result"]  # commitAsync() reports later, inside a poll()
        if answers:
            for e in mine:
                e["save_result"] = next((x["result"] for x in answers if x["batch"] == e["batch"] and x["t"] >= e["save_from"]), "none")
        for i, e in enumerate(mine):
            later = [(t, ok) for (b, t), ok in moved.items() if b == e["batch"] and t >= e["save_to"]]
            e["moved"] = min(later)[1] if later else None
            e["member"] = m
            e["next_got_at"] = mine[i + 1]["got_at"] if i + 1 < len(mine) else None
        if case["disturbance"]["type"] == "pause":
            resumed = [e["t"] for e in ev if e["e"] == "resumed"]
            mine = [e for e in mine if resumed and e["polled_at"] >= resumed[0] - 1]
        elif case["disturbance"]["type"] == "kill":  # only what the new process did
            again = [e["t"] for e in ev if e["e"] == "start" and e["start_no"] == 2]
            mine = [e for e in mine if again and e["polled_at"] >= again[0]]
        elif case["disturbance"]["type"] == "freeze":  # the other members' troubles start while one is frozen
            mine = [e for e in mine if e["polled_at"] >= res["disturbed_at"] - 1500]
        else:
            mine = [e for e in mine if e["polled_at"] >= start - 1500]
        batches += mine
        changes += [[round((e["t"] - start) / 1000, 3), m, e["e"], e["count"] if e["e"] == "holds" else len(e["partitions"])]
                    for e in ev if e["e"] in ("assigned", "revoked", "lost", "holds")]
        polls = [(e["polled_at"], e["save_to"]) for e in ev if e["e"] == "batch"]
        log = folder / f"app-{m}.log"
        for line in log.read_text().splitlines():
            hit = re.match(r"(\d{13}) \w+ .*poll timeout has expired", line)
            if hit:
                during = [p for p, end in polls if p <= int(hit[1]) <= end + 100]  # the batch cut off by the end of the run is left out
                if during:
                    noticed.append(round(int(hit[1]) - during[-1] - limit))
    batches.sort(key=lambda e: e["got_at"])
    # A batch is lost if its records came back later, to any consumer. For the last batches, go by the broker's saved progress.
    soonest = {}  # partition -> lowest offset delivered after this point
    immediate = case["save"].startswith("sync") or case["guard_share"] > 0 or case.get("pause_poll", False)
    for e in reversed(batches):
        e["came_back"] = any(soonest.get(p, math.inf) < nxt for p, nxt in e["next"].items())
        e["lost"] = e["came_back"] or (immediate and e["moved"] is False)
        for p, first in e["first"].items():
            soonest[p] = min(soonest.get(p, math.inf), first)
    lost = [e for e in batches if e["lost"]]
    rejoin = [round(e["next_got_at"] - e["save_to"]) for e in lost if e["next_got_at"]]
    late = [e for e in batches if e["save_from"] - e["polled_at"] > limit]
    row.update(
        first_batch=batches[0]["size"] if batches else None,
        largest_of_first_3=max((e["size"] for e in batches[:3]), default=None),
        batches=len(batches), lost=len(lost),
        lost_with_error=sum(e["save_result"] not in ("ok", "none") for e in lost),
        lost_but_save_returned_ok=sum(e["save_result"] == "ok" for e in lost),
        over_limit=len(late),
        over_limit_but_saved=sum(not e["lost"] for e in late),
        lost_under_limit=sum(e["save_to"] - e["polled_at"] < limit for e in lost),
        errors_seen=sorted({e["save_result"] for e in batches} - {"ok", "none"}),
        rejoin_ms=statistics.median(rejoin) if rejoin else None,
        noticed_after_limit_ms=noticed,
        work_over_plan_ms=round(max((e["work_ms"] - e["planned_ms"] for e in batches), default=0), 2),
        work_over_plan_share=round(sum(e["work_ms"] for e in batches) / max(sum(e["planned_ms"] for e in batches), 1e-9) - 1, 5),
        assignment_changes=changes[:60],
        # [seconds after the disturbance, size, handled, ms from poll to save, ms of work, save result, saved, partitions held]
        batch_log=[[round((e["got_at"] - start) / 1000, 3), e["size"], e["handled"], round(e["save_from"] - e["polled_at"], 1), round(e["work_ms"], 1),
                    e["save_result"], not e["lost"], e["assigned_at_save"]] for e in batches if e["size"] >= 5 or e["lost"] or case.get("log_all")][:400],
    )
    return row


def run_one(case, repeat, block, version, code):
    seed = seed_for(case["id"], repeat)
    folder = ROOT / "runs" / block / f"{case['id']}-{repeat}"
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    full = {**case, "seed": seed}
    (folder / "case.json").write_text(json.dumps(full, indent=1))
    load_before = os.getloadavg()[0]
    (folder / "run.json").write_text(json.dumps({"id": case["id"], "repeat": repeat, "seed": seed, "broker": version, "client": pilot.CLIENT, "code": code, "block": block}, indent=1))
    with open(folder / "runner.log", "w") as log:
        subprocess.run([str(pilot.JAVA / "java"), "-Xmx256m", f"-Dlog4j2.configurationFile={ROOT}/src/log4j2.properties", "-cp",
                        f"{pilot.BUILD}:{pilot.LIBS}/*", "RunReport" if "partitions" in case else "RunCase", str(folder / "case.json"), str(folder)], env=pilot.ENV, stdout=log, stderr=log)
    row = {"id": case["id"], "repeat": repeat, "seed": seed, "kafka": version, **({"client": pilot.CLIENT} if pilot.CLIENT != version else {}), "code": code, "load_before": round(load_before, 2)}
    try:
        row.update(summarise(full, folder))
    except Exception as e:
        row.update(outcome="error", errors=[f"summary: {e!r}"])
    row["case"] = full
    return row


def redo(block):
    f = ROOT / "results" / f"{block}.jsonl"
    rows = [json.loads(line) for line in f.read_text().splitlines()]
    for r in rows:
        folder = ROOT / "runs" / block / f"{r['id']}-{r['repeat']}"
        if (folder / "result.json").exists():
            r.update(summarise(r["case"], folder))
    f.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows))
    print(f"{len(rows)} result lines rebuilt")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("cases")
    p.add_argument("--jobs", type=int, default=1)
    p.add_argument("--only")
    p.add_argument("--repeats", type=int, help="override the repeats in the case file")
    p.add_argument("--block", help="name for the result file, if not the case file's")
    p.add_argument("--order-seed", type=int, default=0)
    p.add_argument("--redo-summaries", action="store_true", help="rebuild the result lines from the raw logs in runs/, without running anything")
    a = p.parse_args()
    if a.redo_summaries:
        return redo(a.block or pathlib.Path(a.cases).stem)
    lock = open(ROOT / ".lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit("Another block is running. Blocks go one at a time.")
    if pilot.sh("docker", "inspect", "-f", "{{.State.Health.Status}}", pilot.CONTAINER, check=False) != "healthy":
        sys.exit("The broker is not running. Start it with ./pilot.py up")
    pilot.build()
    block = a.block or pathlib.Path(a.cases).stem + ("" if pilot.CLIENT == "4.3.2" else f"-kafka-{pilot.CLIENT}")
    version = pilot.VERSION
    if pilot.sh("docker", "inspect", "-f", "{{.Config.Image}}", pilot.CONTAINER) != pilot.IMAGE:
        sys.exit(f"The running broker is not Kafka {version}. Run ./pilot.py down, then up, with the same KAFKA_VERSION")
    code = pilot.sh("git", "-C", ROOT, "describe", "--always", "--dirty")
    results = ROOT / "results" / f"{block}.jsonl"
    results.parent.mkdir(exist_ok=True)
    done = {(r["id"], r["repeat"]) for r in map(json.loads, results.read_text().splitlines()) if r["outcome"] != "error"} if results.exists() else set()
    todo = [(c, r) for c in load(a.cases) if not a.only or c["id"].startswith(a.only) for r in range(a.repeats or c["repeats"]) if (c["id"], r) not in done]
    random.Random(a.order_seed).shuffle(todo)
    (ROOT / "results" / f"{block}.environment.json").write_text(json.dumps({**pilot.environment(), "jobs": a.jobs}, indent=2) + "\n")
    print(f"{len(todo)} runs, {a.jobs} at a time, {len(done)} already done", flush=True)
    write, bad, t0, since = threading.Lock(), 0, time.time(), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    controls, rest = [x for x in todo if x[0]["disturbance"]["type"] == "none"], [x for x in todo if x[0]["disturbance"]["type"] != "none"]
    with concurrent.futures.ThreadPoolExecutor(a.jobs) as pool, open(results, "a") as f:
        def all_runs():  # controls first, then the rest, unless a control's work took more than 5% too long or too short
            for part in (controls, rest):
                for job in concurrent.futures.as_completed([pool.submit(run_one, c, r, block, version, code) for c, r in part]):
                    row = job.result()
                    off = row.get("work_over_plan_share", 0)
                    if part is controls and (row["outcome"] == "error" or abs(off) > 0.05):
                        dropped.append(f"{row['id']}: {row['errors'] or f'work took {off:+.1%} of the plan'}")
                    yield row
                if dropped:
                    return
        dropped = []
        for i, row in enumerate(all_runs(), 1):
            with write:
                f.write(json.dumps(row, separators=(",", ":")) + "\n")
                f.flush()
            bad += row["outcome"] == "error"
            print(f"{i}/{len(todo)} {time.time() - t0:5.0f}s {row['id']} #{row['repeat']}: {row['outcome']} first={row.get('first_batch')} "
                  f"batches={row.get('batches')} lost={row.get('lost')} silent={row.get('lost_but_save_returned_ok')} {row['errors'] or ''}", flush=True)
    if (ROOT / "runs" / block).exists():
        with open(ROOT / "runs" / block / "broker.log", "a") as f:
            f.write(pilot.sh("docker", "logs", "--timestamps", "--since", since, pilot.CONTAINER) + "\n")
    if dropped:
        with open(ROOT / "results" / "dropped_blocks.md", "a") as f:
            f.write(f"- {time.strftime('%Y-%m-%d')} `{block}`: {'; '.join(dropped)}\n")
        sys.exit("Block dropped, its control was off: " + "; ".join(dropped))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
