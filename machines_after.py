#!/usr/bin/env python3
"""Do the outcomes of a case depend on the client machine that ran it? A permutation test.   ./machines_after.py

Added after the results were seen. It changes no prediction and no verdict.

For each case, the machines are compared by the sum of (recovered - expected)^2 / runs, where expected is the share of the whole case.
The outcomes are then shuffled among the runs of the case SHUFFLES times, so every machine keeps its number of runs. p is the share of
shuffles that differ at least as much between machines as the real runs, with the real runs counted once. The seed is fixed.
A machine ran 1 to 6 of the runs of a case, so a single test can only find a strong effect. The last lines therefore add up the cases.
Machines of different rounds are different machines, also when they have the same name.
"""
import collections, json, pathlib, random

ROOT = pathlib.Path(__file__).resolve().parent
ROUNDS, SHUFFLES, SEED = ("aws", "aws2", "apps"), 100_000, 20261223
# The round from public reports has no case with a predicted rate between 5% and 95%, and no case with 3 runs of each outcome.


def shuffled(rows, rng):
    """The statistic of the real runs, and of SHUFFLES random orders. rows: (machine, recovered)"""
    names = sorted({m for m, _ in rows})
    place, size = [names.index(m) for m, _ in rows], collections.Counter(m for m, _ in rows)
    sizes, n, k = [size[m] for m in names], len(rows), sum(ok for _, ok in rows)

    def differ(chosen):
        got = [0] * len(names)
        for i in chosen:
            got[place[i]] += 1
        return round(sum((g - s * k / n) ** 2 / s for g, s in zip(got, sizes)) * n * n / max(1, k * (n - k)), 9)   # divided by p(1-p), so that cases can be added up
    return differ([i for i, (_, ok) in enumerate(rows) if ok]), [differ(rng.sample(range(n), k)) for _ in range(SHUFFLES)]


def share(real, others):
    return (1 + sum(x >= real - 1e-9 for x in others)) / (1 + len(others))


def main():
    found = []
    for block in ROUNDS:
        predicted = json.loads((ROOT / "predictions" / f"{block}.json").read_text())["cases"]
        runs = collections.defaultdict(list)
        for line in (ROOT / "results" / f"{block}.jsonl").read_text().splitlines():
            r = json.loads(line)
            if r["outcome"] in ("recovered", "stuck"):
                runs[r["id"]].append((r["machine"], r["outcome"] == "recovered"))
        for cid, rows in sorted(runs.items()):
            rate, k = predicted.get(cid, {}).get("recovery_rate"), sum(ok for _, ok in rows)
            chance, split = rate is not None and 0.05 <= rate <= 0.95, min(k, len(rows) - k) >= 3
            if chance or split:
                real, others = shuffled(rows, random.Random(f"{SEED} {cid}"))
                found.append((cid, rate, k, rows, share(real, others), chance, split, real, others))
    print("Added after the results were seen. Do outcomes depend on the client machine?")
    print(f"{'case':50s}{'predicted':>10s}{'recovered':>11s}{'machines':>10s}{'p':>9s}  in set")
    for cid, rate, k, rows, p, chance, split, *_ in found:
        print(f"{cid:50s}{'-' if rate is None else f'{rate:.0%}':>10s}{f'{k}/{len(rows)}':>11s}{len({m for m, _ in rows}):10d}{p:9.4f}  {'A' if chance else ' '} {'B' if split else ' '}")
    for name, about, column in (("A", "predicted recovery rate between 5% and 95%, the paper's definition", 5), ("B", "at least 3 runs of each outcome", 6)):
        mine = [f for f in found if f[column]]
        low = [f[0] for f in mine if f[4] < 0.05]
        print(f"\nSet {name}, {about}: {len(mine)} cases, {len(low)} with p below 0.05{': ' + ', '.join(low) if low else ''}; about {0.05 * len(mine):.1f} expected by chance at most")
        for what, part in (("all cases together", mine), ("without the line item application, where every machine has its own settings", [f for f in mine if not f[0].startswith("items-")])):
            print(f"  {what}: {len(part)} cases, p = {share(sum(f[7] for f in part), [sum(x) for x in zip(*(f[8] for f in part))]):.4f}")


if __name__ == "__main__":
    main()
