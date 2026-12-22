#!/usr/bin/env python3
"""Detection slack and rejoin time, from the slack block.   ./slack.py [block]"""
import json, pathlib, statistics, sys

ROOT = pathlib.Path(__file__).resolve().parent


def main():
    block = sys.argv[1] if len(sys.argv) > 1 else "slack"
    cases = {}
    for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
        r = json.loads(line)
        c = cases.setdefault(r["id"], {"tries": [], "noticed": [], "rejoin": []})
        limit = r["case"]["poll_limit_ms"]
        c["tries"] += [(b[3] - limit, b[6]) for b in r["batch_log"][:-1]]  # the last try has no outcome yet
        c["noticed"] += r["noticed_after_limit_ms"]
        c["rejoin"] += [r["rejoin_ms"]] if r["rejoin_ms"] is not None else []
    for cid, c in sorted(cases.items()):
        saved, lost = [x for x, ok in c["tries"] if ok], [x for x, ok in c["tries"] if not ok]
        q = lambda v: f"{min(v):.0f} / {statistics.median(v):.0f} / {max(v):.0f}" if v else "-"
        print(f"{cid:20s} tries {len(c['tries'])}, lost {len(lost)}\n"
              f"  removal noticed after the limit, ms (min / median / max): {q(c['noticed'])}, {len(c['noticed'])} times\n"
              f"  latest save that held: {max(saved, default=0):.0f} ms after the limit; earliest that was lost: {min(lost, default=0):.0f} ms\n"
              f"  over the limit but saved: {sum(x > 0 for x in saved)} of {sum(x > 0 for x, _ in c['tries'])}; median rejoin {q(c['rejoin'])} ms")


if __name__ == "__main__":
    main()
