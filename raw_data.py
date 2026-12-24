#!/usr/bin/env python3
"""From raw logs to every table, and the folder of raw logs to archive with the paper.

  ./raw_data.py rebuild FOLDER       check the raw logs, rebuild every result line from them, repeat the predictions and print all tables
  ./raw_data.py pack FOLDER          for the author: make FOLDER from the logs in runs/, with checksums; nothing is uploaded

rebuild needs only Python 3. It works in a temporary copy, so nothing here is changed. It fails if a file's checksum, a rebuilt
result line or a repeated prediction differs from the saved one. The tables go to FOLDER/tables/.
"""
import argparse, collections, gzip, hashlib, io, ipaddress, json, pathlib, re, shutil, subprocess, sys, tarfile, tempfile

ROOT = pathlib.Path(__file__).resolve().parent
AWS = ["aws", "aws-inputs", "aws2", "apps-calibration", "apps", "reports-sizing", "reports-calibration", "reports"]  # everything else ran on a laptop and is exploratory
FROM_RUNNER = {"machine", "machine_type", "zone", "machines_started", "load_before", "kafka", "client", "code", "id", "repeat", "seed"}  # not worked out from the logs
TABLES = [["aws_tables.py"], ["compare.py", "aws"], ["compare.py", "aws2"], ["compare.py", "apps"], ["apps_after.py"], ["machines_after.py"], ["reports.py", "table"], ["reports_after.py"]]
EXPLORATORY = [["paper_numbers.py"], ["checker_results.py"], ["retries.py"], ["slack.py"]] + [["compare.py", b] for b in ("steady", "uneven", "slowdown", "size", "saving", "fiveminutes", "retry", "remedies", "service", "three")]
PREDICTED = ["aws", "aws2"]                                            # repeated from their case files; the simulation uses fixed seeds
PRIVATE = [r"/Users/", r"/home/(?!ec2-user)", r"\barn:aws", r"\bAKIA[0-9A-Z]{16}", r"\bi-[0-9a-f]{17}\b", r"[\w.+-]+@[\w-]+\.(com|org|net)\b", r"BEGIN [A-Z ]*PRIVATE KEY"]
ADDRESS = re.compile(rb"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def blocks():
    return [b for b in (f.name[:-6] for f in sorted((ROOT / "results").glob("*.jsonl")))]


def rows(block, root=ROOT):
    f = root / "results" / f"{block}.jsonl"
    return [json.loads(x) for x in f.read_text().splitlines()] if f.exists() else []


def raw_files(block):
    """(name inside the archive, bytes) for every log of a block. The first AWS round was fetched as one archive per machine."""
    folder = ROOT / "runs" / block
    tries = folder.with_name(f"{block}.failed.jsonl")
    if tries.exists():
        yield "failed-tries.jsonl", tries.read_bytes()
    if block == "aws":
        for f in sorted(folder.glob("*.tar.gz")):
            with tarfile.open(f) as t:
                for m in t.getmembers():
                    if m.isfile():
                        yield (m.name.removeprefix("app/runs/aws/") if f.name.startswith("client") else f"{f.name[:-7]}.log"), t.extractfile(m).read()
        return
    for f in sorted(folder.rglob("*")):
        if f.is_file():
            yield str(f.relative_to(folder)), f.read_bytes()


def pack(out):
    if out.exists() and any(out.iterdir()):
        sys.exit(f"{out} is not empty")
    if subprocess.run(["git", "-C", ROOT, "status", "--porcelain"], capture_output=True, text=True).stdout.strip():
        sys.exit("Commit everything first, so that the archived code is the code that made the tables")
    (out / "raw").mkdir(parents=True, exist_ok=True)
    extra = [x for x in (ROOT / "runs/private-words.txt").read_text().splitlines() if x] if (ROOT / "runs/private-words.txt").exists() else sys.exit("Put the words that must not appear, one regular expression per line, in runs/private-words.txt")
    private, found = re.compile("|".join(PRIVATE + extra).encode(), re.I), collections.Counter()
    for block in blocks():
        want = {f"{r['id']}-{r['repeat']}" for r in rows(block)}
        seen, names = set(), {}

        def hide(m):  # addresses inside the cluster become host-1, host-2, ...; versions such as 21.0.13.1 stay
            try:
                ip = ipaddress.ip_address(m[0].decode())
            except ValueError:
                return m[0]
            if not ip.is_private or ip.is_loopback or ip.is_unspecified:
                return m[0]
            return names.setdefault(m[0], b"host-%d" % (len(names) + 1))
        target = out / "raw" / f"{block}.tar.gz"
        with open(target, "wb") as f, gzip.GzipFile("", "wb", mtime=0, fileobj=f) as z, tarfile.open(fileobj=z, mode="w") as t:
            for name, data in raw_files(block):
                run = name.split("/")[0]
                if "/" in name and run not in want:
                    continue                                          # a try with no result line
                seen.add(run)
                data = ADDRESS.sub(hide, data)
                for hit in private.finditer(data):
                    found[f"{block}/{name}: {hit[0][:60].decode(errors='replace')}"] += 1
                info = tarfile.TarInfo(f"{block}/{name}")
                info.size = len(data)
                t.addfile(info, io.BytesIO(data))
        missing = want - seen
        print(f"{block:34s}{len(want):5d} runs{target.stat().st_size / 1e6:8.1f} MB", f"MISSING {sorted(missing)[:3]}" if missing else "")
        if missing:
            sys.exit(f"{len(missing)} runs of {block} have no raw logs")
    if found:
        print("\n".join(f"  {n} x {x}" for x, n in found.most_common(30)))
        sys.exit("Private details found in the logs, see above. Nothing here is ready to share.")
    subprocess.run(["git", "-C", ROOT, "archive", "--format=tar.gz", "--prefix=code/", "-o", out / "code.tar.gz", "HEAD"], check=True)
    for f in ("DATA.md", "README.md"):
        shutil.copy(ROOT / f, out / f)
    files = sorted(f for f in out.rglob("*") if f.is_file())
    (out / "SHA256SUMS").write_text("".join(f"{digest(f)}  {f.relative_to(out)}\n" for f in files))
    print(f"{len(files)} files, {sum(f.stat().st_size for f in files) / 1e6:.0f} MB, in {out}. Not uploaded anywhere.")


def rebuild(folder):
    import run_cases
    bad = 0
    for line in (folder / "SHA256SUMS").read_text().splitlines():
        want, name = line.split("  ", 1)
        if digest(folder / name) != want:
            print("CHECKSUM DIFFERS", name)
            bad += 1
    print("checksums:", "all right" if not bad else f"{bad} differ")
    tables = folder / "tables"
    shutil.rmtree(tables, ignore_errors=True)
    tables.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        work = pathlib.Path(tmp) / "code"
        shutil.copytree(ROOT, work, ignore=shutil.ignore_patterns("runs", ".build", ".git", "internal", "__pycache__"))
        for block in blocks():
            f = folder / "raw" / f"{block}.tar.gz"
            if not f.exists():
                print(f"{block}: no raw logs")
                bad += 1
                continue
            with tarfile.open(f) as t:
                t.extractall(pathlib.Path(tmp) / "runs", **({"filter": "data"} if hasattr(tarfile, "data_filter") else {}))  # older Pythons lack the filter
            saved, new, differ = rows(block), [], []
            for r in saved:
                got = json.loads(json.dumps(run_cases.summarise(r["case"], pathlib.Path(tmp) / "runs" / block / f"{r['id']}-{r['repeat']}")))
                wrong = [k for k in r if k not in FROM_RUNNER and k != "case" and got.get(k) != r[k]]
                if wrong:
                    differ.append(f"{r['id']} #{r['repeat']}: {', '.join(wrong)}")
                new.append({**r, **{k: got[k] for k in r if k in got}})
            (work / "results" / f"{block}.jsonl").write_text("".join(json.dumps(r, separators=(",", ":")) + "\n" for r in new))
            if block in ("apps-calibration", "apps", "reports-calibration", "reports"):  # apps.py, apps_after.py, reports.py and reports_after.py read the raw logs themselves
                (work / "runs").mkdir(exist_ok=True)
                shutil.move(pathlib.Path(tmp) / "runs" / block, work / "runs" / block)
            else:
                shutil.rmtree(pathlib.Path(tmp) / "runs" / block)
            print(f"{block}: {len(saved)} result lines rebuilt from the raw logs, {len(differ)} differ from the saved ones")
            print("\n".join("  " + x for x in differ[:5]), end="\n" if differ else "")
            bad += len(differ)
        run = lambda *a: subprocess.run([sys.executable, *a], cwd=work, capture_output=True, text=True)
        for block in PREDICTED:
            f = work / "predictions" / f"{block}.json"
            if f.exists():
                before = json.loads(f.read_text())["cases"]
                run("predict.py", f"cases/{block}.json")
                same = json.loads(f.read_text())["cases"] == before
                print(f"{block}: predictions repeated,", "the same" if same else "DIFFERENT")
                bad += not same
        if (work / "predictions/apps.json").exists():                 # settings and predictions of the applications, from the raw calibration
            saved = {f: json.loads((ROOT / f).read_text()) for f in ("results/apps-times.json", "cases/apps.json", "predictions/apps.json")}
            steps = [run("apps.py", x).returncode for x in ("times", "plan")]
            same = not any(steps) and all(json.loads((work / f).read_text()) == x for f, x in saved.items())
            print("apps: settings and predictions repeated from the calibration,", "the same" if same else "DIFFERENT")
            bad += not same
        if (work / "predictions/reports.json").exists():              # the same for the round from public reports
            saved = {f: json.loads((ROOT / f).read_text()) for f in ("cases/reports-calibration.json", "cases/reports.json", "predictions/reports.json")}
            steps = [run("reports.py", x).returncode for x in ("calibration", "plan")]
            same = not any(steps) and all(json.loads((work / f).read_text()) == x for f, x in saved.items())
            print("reports: settings and predictions repeated from the calibration,", "the same" if same else "DIFFERENT")
            bad += not same
        for kind, scripts in (("aws", TABLES), ("exploratory", EXPLORATORY)):
            for s in scripts:
                if s[0] == "compare.py" and not (work / "results" / f"{s[1]}.jsonl").exists():
                    continue
                r = run(*s)
                name = f"{kind}-{'-'.join(s).replace('.py', '')}.txt"
                (tables / name).write_text(r.stdout + r.stderr)
                print(f"tables/{name}", "" if not r.returncode else "FAILED")
                bad += r.returncode != 0
    print("Everything agrees." if not bad else f"{bad} problems, see above.")
    sys.exit(bool(bad))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("what", choices=["rebuild", "pack"])
    p.add_argument("folder", type=pathlib.Path)
    a = p.parse_args()
    {"rebuild": rebuild, "pack": pack}[a.what](a.folder.resolve())
