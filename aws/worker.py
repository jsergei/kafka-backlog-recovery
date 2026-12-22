#!/usr/bin/env python3
"""Runs on a client machine: one case from standard input, its result line on standard output."""
import json, pathlib, sys
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import run_cases

job = json.load(sys.stdin)
row = run_cases.run_one(job["case"], job["repeat"], job["block"], job["kafka"], job["code"])
print("RESULT " + json.dumps(row, separators=(",", ":")))
