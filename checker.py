#!/usr/bin/env python3
"""How large a disturbance can a consumer group survive?

  ./checker.py --mean-ms 600 --rate 0.8
  ./checker.py --poll-limit-s 300 --max-poll-records 500 --times times.txt --rate 12

Give the settings of one consumer and either its mean time per record (and spread) or a file with one measured
time in milliseconds per line. --rate is records arriving per second for that consumer. When times vary, the answer
depends on whether a slow record is slow again on the next try. SAFE then covers only times that change on each retry.
Give the largest backlog to survive with --backlog to get the answer for records that stay slow.
"""
import argparse, json, math, statistics
import model


def check(limit, n, s, c, lam, record_bytes=100, fetch_bytes=1048576, partitions=1, rejoin=3.0, startup=5.0, missed_resets=False, backlog=None):
    """All times in seconds. Returns a dict of findings; survives_* are None if there is no limit.

    verdict: "safe" and "at risk" assume that times are drawn again on each retry. With a backlog it also needs records
    that stay slow to clear it with a 99% chance; if only that fails, the verdict is "depends"."""
    rho, real_n = lam * s, min(n, partitions * model.most_records(10**9, record_bytes, fetch_bytes))
    usable = limit / 2 if missed_resets else limit  # KAFKA-21808: two batches can share one poll limit
    p = model.fits(real_n, s, c, usable)
    out = {"load": rho, "batch_limit": real_n, "full_batch_s": real_n * s, "usable_limit_s": usable, "chance_full_batch_fits": p,
           "largest_safe_batch": model.largest_safe_batch(s, c, min(rho, 0.999), usable), "survives_pause_s": None, "survives_slowdown": min(usable / (real_n * s), 1 / rho)}
    if rho >= 1:
        out["verdict"] = "overloaded"
    elif model.shrinks(p, rho, real_n, s, rejoin) and (c or p == 1):
        out["verdict"] = "safe"
    else:
        out["verdict"] = "at risk"
        out["survives_pause_s"] = max(0.0, model.longest_pause(usable, s, lam, startup))
    if backlog and rho < 1:
        out["batch_for_backlog"] = model.batch_for_backlog(backlog, s, c, rho, usable)
        out["chance_to_clear_if_slow_stays_slow"] = p ** model.full_batches(backlog, real_n, rho)
        if out["verdict"] == "safe" and out["chance_to_clear_if_slow_stays_slow"] < 0.99:
            out["verdict"] = "depends"
    return out


def main():
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("--poll-limit-s", type=float, default=300, help="max.poll.interval.ms, in seconds (300)")
    a.add_argument("--max-poll-records", type=int, default=500)
    a.add_argument("--max-partition-fetch-bytes", type=int, default=1048576)
    a.add_argument("--record-bytes", type=int, default=100)
    a.add_argument("--partitions", type=int, default=1, help="partitions held by this consumer")
    a.add_argument("--rate", type=float, required=True)
    a.add_argument("--mean-ms", type=float)
    a.add_argument("--spread", type=float, default=0, help="standard deviation divided by the mean")
    a.add_argument("--times", help="file with measured times in ms, one per line")
    a.add_argument("--rejoin-s", type=float, default=3)
    a.add_argument("--startup-s", type=float, default=5)
    a.add_argument("--kafka-21808", action="store_true", help="newer group protocol with a Kafka client from 4.2.0 to 4.4.0")
    a.add_argument("--backlog", type=int, help="records waiting; also give the batch that clears them with a 99%% chance if slow records stay slow")
    a.add_argument("--json", action="store_true")
    o = a.parse_args()
    if o.times:
        t = [float(x) for x in open(o.times).read().split()]
        mean, spread = statistics.fmean(t) / 1000, (statistics.pstdev(t) / statistics.fmean(t))
    elif o.mean_ms:
        mean, spread = o.mean_ms / 1000, o.spread
    else:
        a.error("give --mean-ms or --times")
    r = check(o.poll_limit_s, o.max_poll_records, mean, spread, o.rate, o.record_bytes, o.max_partition_fetch_bytes, o.partitions, o.rejoin_s, o.startup_s, o.kafka_21808, o.backlog)
    if o.json:
        return print(json.dumps(r, indent=2))
    print(f"Load {r['load']:.0%}. A full batch is {r['batch_limit']} records and takes {r['full_batch_s']:.3g} s on average; {r['usable_limit_s']:.3g} s is allowed.")
    if r["verdict"] == "overloaded":
        print("OVERLOADED: records arrive faster than they are processed, so a backlog grows whatever the batch size.")
    elif r["verdict"] in ("safe", "depends"):
        if r["verdict"] == "depends":
            print("DEPENDS: safe only if a slow record can be fast on the next try. Then a backlog of any size shrinks on average.")
        elif spread and not o.backlog:
            print("SAFE if a slow record can be fast on the next try: a backlog of any size then shrinks on average. If slow records stay slow, check again with --backlog.")
        else:
            print("SAFE: a backlog of any size shrinks on average." if not o.backlog or not spread else "SAFE: a backlog of any size shrinks on average, and this one clears even if slow records stay slow.")
        print(f"That stops being true once processing slows by a factor of about {r['survives_slowdown']:.1f}.")
    else:
        print(f"AT RISK: a full batch finishes in time {r['chance_full_batch_fits']:.0%} of the time, too rarely to clear a backlog.")
        print(f"Longest pause it survives: about {r['survives_pause_s']:.0f} s (not counting {o.startup_s:.0f} s of start-up).")
        print(f"Set max.poll.records to {r['largest_safe_batch']} or less, or end batches by time (BatchGuard).")
    if "batch_for_backlog" in r:
        print(f"If slow records are slow on every retry, {o.backlog} waiting records clear with a chance of about {r['chance_to_clear_if_slow_stays_slow']:.0%}. For 99%, set max.poll.records to {r['batch_for_backlog']} or less.")


if __name__ == "__main__":
    main()
