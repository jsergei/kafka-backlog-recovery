#!/usr/bin/env python3
"""The model's inputs as measured on AWS, by rules fixed before the measurement.   ./aws_params.py [block] > params-aws.json

slack, older protocol   from 0 to the latest save after the poll limit that still held, over all slack runs of that Kafka version, rounded up to 0.01 s
slack, newer protocol   from 0 to one heartbeat, because removal waits for the next heartbeat; the longest one measured is noted beside it
rejoin                  median time from a lost save to the next batch, over the slack runs
start-up                median time from a restart to the first batch, over the start-up runs
"""
import json, math, pathlib, statistics, sys

ROOT = pathlib.Path(__file__).resolve().parent
FIXED = "4.3.2-kafka21808"


def measure(rows, protocol, client):
    slack = [r for r in rows if r["case"]["work"]["times"] == "range" and r["case"]["protocol"] == protocol and r.get("client", r["kafka"]) == client]
    start = [r["batch_log"][0][0] for r in rows if r["case"]["disturbance"]["type"] == "restart" and r["case"]["protocol"] == protocol and r["batch_log"]]
    limit = lambda r: r["case"]["poll_limit_ms"]
    held = max([b[3] - limit(r) for r in slack for b in r["batch_log"][:-1] if b[6]] + [0])
    noticed = max((x for r in slack for x in r["noticed_after_limit_ms"]), default=None)
    rejoin = statistics.median(r["rejoin_ms"] for r in slack if r["rejoin_ms"] is not None)
    newer = protocol == "consumer"
    return {"slack_s": [0.0, 0.5 if newer else math.ceil(held / 10) / 100], "slack_follows_heartbeat": newer, "rejoin_s": round(rejoin / 1000, 3),
            "startup_s": round(statistics.median(start), 2), "missed_resets": newer and client != FIXED,
            "measured": {"slack_runs": len(slack), "latest_save_that_held_ms": round(held, 1), "latest_removal_ms": noticed, "startup_runs": len(start)}}


def main():
    blocks = sys.argv[1:] or ["aws-inputs"]
    rows = [json.loads(x) for b in blocks for x in (ROOT / "results" / f"{b}.jsonl").read_text().splitlines()]
    out = {"about": f"Measured inputs for the model, from results/{', '.join(blocks)}.jsonl by aws_params.py. An entry with @ is for that client. missed_resets is KAFKA-21808, present in the released 4.3.2 client under the newer protocol. The calls to the stub service are not used on AWS."}
    out["classic"], out["consumer"] = measure(rows, "classic", "4.3.2"), measure(rows, "consumer", "4.3.2")
    for protocol, client in (("classic", "4.1.1"), ("consumer", FIXED)):
        if any(r.get("client", r["kafka"]) == client and r["case"]["work"]["times"] == "range" for r in rows):
            out[f"{protocol}@{client}"] = measure(rows, protocol, client)
    out["service_call_s"] = json.loads((ROOT / "params.json").read_text())["service_call_s"]
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
