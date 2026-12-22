#!/usr/bin/env python3
"""Local Kafka pilot: broker control and a repeatable, recorded test run.

  ./pilot.py up                          start the broker (and the Colima VM if needed)
  ./pilot.py run configs/smoke.json      run a test; add --repeat N for more runs
  ./pilot.py down                        remove the broker and its data

Each run gets its own folder in runs/. Runs go one at a time on purpose:
tests sharing this laptop disturb each other.
"""
import argparse, datetime, fcntl, hashlib, json, os, pathlib, platform, shutil, subprocess, sys

ROOT = pathlib.Path(__file__).resolve().parent
JAVA = pathlib.Path(os.environ.get("PILOT_JAVA_HOME", "/opt/homebrew/opt/openjdk@21")) / "bin"
VERSION = os.environ.get("KAFKA_VERSION", "4.3.2")  # broker and client; the image must already be on this machine
IMAGE, BOOTSTRAP, CONTAINER = f"apache/kafka:{VERSION}", os.environ.get("BOOTSTRAP", "localhost:49092"), "mdpi-pilot-kafka-1"
CLIENT = os.environ.get("KAFKA_CLIENT", VERSION)  # another client for the same broker, such as 4.3.2-kafka21808 from kafka/build_fixed_client.sh
LIBS, BUILD = ROOT / f".build/libs-{CLIENT}", ROOT / f".build/classes-{CLIENT}"
ENV = {**os.environ, "DOCKER_CONTEXT": "colima", "BOOTSTRAP": BOOTSTRAP, "KAFKA_VERSION": VERSION}


def sh(*cmd, check=True):
    r = subprocess.run([str(c) for c in cmd], env=ENV, text=True, capture_output=True)
    if check and r.returncode:
        sys.exit(f"Failed: {' '.join(map(str, cmd))}\n{r.stdout}{r.stderr}")
    return (r.stdout + r.stderr).strip()


def compose(*a):
    return sh("docker", "compose", "-f", ROOT / "kafka/compose.yml", *a)


def up():
    if subprocess.run(["colima", "status"], capture_output=True).returncode:
        print("Starting Colima...")
        sh("colima", "start")
    compose("up", "-d", "--wait")
    print("Broker ready on", BOOTSTRAP)


def build():
    if not LIBS.exists() and CLIENT != VERSION:
        sys.exit(f"No client libraries in {LIBS.relative_to(ROOT)}. Build them first, see kafka/build_fixed_client.sh")
    if not LIBS.exists():  # client libraries come from the broker image, so versions always match
        tmp = LIBS.with_name(LIBS.name + ".tmp")
        shutil.rmtree(tmp, ignore_errors=True)
        tmp.parent.mkdir(exist_ok=True)
        cid = sh("docker", "create", "--pull", "never", IMAGE)
        try:
            sh("docker", "cp", f"{cid}:/opt/kafka/libs", tmp)
        finally:
            sh("docker", "rm", cid)
        tmp.rename(LIBS)
    shutil.rmtree(BUILD, ignore_errors=True)
    sh(JAVA / "javac", "-cp", f"{LIBS}/*", "-d", BUILD, *sorted((ROOT / "src").glob("*.java")))


def environment():
    files = [ROOT / "pilot.py", ROOT / "kafka/compose.yml", *sorted((ROOT / "src").glob("*.java"))]
    return {
        "pilot_only": "Laptop run on shared hardware. Not evidence for the paper.",
        "started": datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
        "machine": sh("sysctl", "-n", "machdep.cpu.brand_string"),
        "cores": os.cpu_count(),
        "memory_gb": int(sh("sysctl", "-n", "hw.memsize")) // 2**30,
        "os": platform.platform(),
        "power": sh("pmset", "-g", "batt").splitlines()[0],
        "load_average_before": os.getloadavg(),
        "java": sh(JAVA / "java", "-version").splitlines()[0],
        "broker_image": sh("docker", "image", "inspect", "-f", "{{.Id}}", IMAGE),
        "broker_started": sh("docker", "inspect", "-f", "{{.State.StartedAt}}", CONTAINER),
        "running_containers": sh("docker", "ps", "--format", "{{.Names}}").splitlines(),
        "vm": json.loads(sh("docker", "info", "-f", '{"cpus":{{.NCPU}},"memory_bytes":{{.MemTotal}}}')),
        "client": CLIENT,
        "client_library_sha256": {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted(LIBS.glob("kafka-clients-*.jar"))},
        "sha256": {str(f.relative_to(ROOT)): hashlib.sha256(f.read_bytes()).hexdigest() for f in files},
    }


def run(config, repeat):
    lock = open(ROOT / ".lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit("Another run is in progress. Runs go one at a time.")
    cfg = json.loads(pathlib.Path(config).read_text())
    if sh("docker", "inspect", "-f", "{{.State.Health.Status}}", CONTAINER, check=False) != "healthy":
        sys.exit("The broker is not running. Start it with ./pilot.py up")
    build()
    failed = 0
    for i in range(repeat):
        stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
        out = ROOT / "runs" / f"{stamp}-{cfg['name']}-{i + 1}of{repeat}"
        out.mkdir(parents=True)
        (out / "config.json").write_text(json.dumps(cfg, indent=2) + "\n")
        shutil.copy(ROOT / "kafka/compose.yml", out / "compose.yml")
        env, since = environment(), datetime.datetime.now(datetime.timezone.utc).isoformat()
        with open(out / "client.log", "w") as log:
            code = subprocess.run([str(JAVA / "java"), "-cp", f"{BUILD}:{LIBS}/*", cfg["workload"],
                                   str(out / "config.json"), str(out)], env=ENV, stdout=log, stderr=log).returncode
        env["load_average_after"], env["exit_code"] = os.getloadavg(), code
        env["finished"] = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
        (out / "environment.json").write_text(json.dumps(env, indent=2) + "\n")
        (out / "broker.log").write_text(sh("docker", "logs", "--since", since, CONTAINER) + "\n")
        failed += code != 0
        print("ok    " if code == 0 else "FAILED", out.relative_to(ROOT))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    s = p.add_subparsers(dest="cmd", required=True)
    s.add_parser("up")
    s.add_parser("down")
    r = s.add_parser("run")
    r.add_argument("config")
    r.add_argument("--repeat", type=int, default=1)
    a = p.parse_args()
    if a.cmd == "up":
        up()
    elif a.cmd == "down":
        compose("down")
        print("Broker and its data removed. Colima is still running; stop it with: colima stop")
    else:
        run(a.config, a.repeat)
