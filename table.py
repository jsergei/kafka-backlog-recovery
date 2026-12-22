#!/usr/bin/env python3
"""Summary table of a block: outcomes and how the lost batches were reported.   ./table.py checks"""
import collections, json, pathlib, sys

ROOT = pathlib.Path(__file__).resolve().parent
runs = collections.defaultdict(list)
for line in (ROOT / "results" / f"{sys.argv[1]}.jsonl").read_text().splitlines():
    r = json.loads(line)
    runs[r["id"]].append(r)
print(f"{'case':42s}{'recovered':>10s}{'batches':>9s}{'lost':>6s}{'error':>7s}{'silent':>8s}{'over limit, saved':>19s}{'lost under limit':>18s}  errors seen")
for cid, rs in sorted(runs.items()):
    add = lambda k: sum(r.get(k) or 0 for r in rs)
    ended = sum(r["outcome"] == "recovered" for r in rs)
    over = f"{add('over_limit_but_saved')} of {add('over_limit')}"
    print(f"{cid:42s}{f'{ended}/{len(rs)}':>10s}{add('batches'):9d}{add('lost'):6d}{add('lost_with_error'):7d}{add('lost_but_save_returned_ok'):8d}{over:>19s}{add('lost_under_limit'):18d}  "
          + ", ".join(sorted({e for r in rs for e in r.get('errors_seen', []) + (r['errors'] or [])})))
