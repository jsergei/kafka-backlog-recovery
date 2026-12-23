#!/usr/bin/env python3
"""The round from public reports, looked at after the runs: why a case missed its prediction, and the main numbers of p3. Added after the runs; changes no prediction.

The simulation fills a batch from all partitions of a consumer. A real poll() returns what has arrived from the brokers so far, often the
records of one partition only. That matters when a consumer holds several partitions with fewer records on each than a full batch.
"""
import json, pathlib, statistics
import reports
from run_cases import read_events

ROOT = pathlib.Path(__file__).resolve().parent


def main():
    rows = [json.loads(x) for x in (ROOT / "results/reports.jsonl").read_text().splitlines()]
    print("First batch of the first consumer after the restart: records by partition, seconds of work, saved or not, how the run ended")
    for case in ("p1-down1.5", "p1-down5", "p1-down5-together", "p1-down15"):
        for r in sorted((r for r in rows if r["id"] == case), key=lambda r: r["repeat"]):
            folder = ROOT / "runs/reports" / f"{case}-{r['repeat']}"
            start = json.loads((folder / "result.json").read_text())["observed_from"]
            e = min((e for m in range(3) for e in read_events(folder, m) if e["e"] == "batch" and e["got_at"] > start and e["size"] > 5), key=lambda e: e["got_at"])
            parts = sorted((e["next"][p] - e["first"][p] for p in e["next"]), reverse=True)
            print(f"  {case:18s} #{r['repeat']}  {' + '.join(map(str, parts)):16s} {e['work_ms'] / 1000:6.1f} s  {'saved' if e['save_result'] == 'ok' else 'not saved':9s} {r['outcome']} after {(r['recovered_after_s'] or r['gave_up_after_s']) / 60:.1f} min")
    print("Deployment, p3: each value is the lowest, middle and highest of the runs")
    for case in ("p3-fast", "p3-slow", "p3-slow-guard"):
        mine = [r for r in rows if r["id"] == case]
        if not mine:
            continue
        values = {"consumers removed": [len(r["removed_at_s"]) for r in mine], "first removal, min after the deployment began": [r["removed_at_s"][0] / 60 for r in mine if r["removed_at_s"]]}
        values.update({k: [r[k] for r in mine if k in r] for k in ("full_batches", "full_batches_saved", "lag_15", "lag_45", "lag_75", "lag_90")})
        print(f"  {case}, {len(mine)} runs: " + "; ".join(f"{k} {min(v):.4g} / {statistics.median(v):.4g} / {max(v):.4g}" if max(v) < 1000 else f"{k} {min(v):.0f} / {statistics.median(v):.0f} / {max(v):.0f}" for k, v in values.items() if v))

    said, cases = json.loads((ROOT / "predictions/reports.json").read_text()), json.loads((ROOT / "cases/reports.json").read_text())["cases"]
    case = {**reports.DEFAULTS, **next(c for c in cases if c["id"] == "p3-fast")}
    print("Mild deployment, p3-fast: has the group caught up, so that at most 10 s of arrivals (300 records) wait from minute 40 to 45 after the alert? No rule asked this before the runs.")
    for r in sorted((r for r in rows if r["id"] == "p3-fast"), key=lambda r: r["repeat"]):
        behind = json.loads((ROOT / "runs/reports" / f"p3-fast-{r['repeat']}" / "result.json").read_text())["positions"][-1]
        waiting = sorted((e - s for s, e in zip(*behind[1:])), reverse=True)
        print(f"  #{r['repeat']}  {'yes' if r['lag_45'] <= 300 else 'NO ':3s} consumers removed {len(r['removed_at_s']):2d}, full batches saved {r['full_batches_saved']} of {r['full_batches']}, mean lag then {r['lag_45']}; at the end {sum(w > 375 for w in waiting)} of 40 partitions have over 375 records waiting, more than 40 consumers can do in 5 minutes at 0.8 s each")
    sims = [reports.simulate(case, i, said["seconds_per_record"], said["startup_s"])["lag_45"] for i in range(100)]
    print(f"  simulated: yes in {sum(x <= 300 for x in sims)} of {len(sims)}")


if __name__ == "__main__":
    main()
