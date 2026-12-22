#!/usr/bin/env python3
"""Repeat a case file on AWS: three brokers in three zones, and client machines that each do one run at a time.

  ./aws/run_aws.py all cases/aws.json     start the machines, run every case, fetch the raw logs, remove everything
  ./aws/run_aws.py down                   remove everything this script made (safe to repeat)

Needs the AWS command line tool, signed in, with AWS_PROFILE and AWS_REGION set. Costs money. Three things limit the cost:
"all" ends with "down" whatever happens, every machine also ends itself after MAX_HOURS, and nothing is started when the
machines could cost more than MAX_USD in that time. Private details of the account stay in runs/aws/, which is not in git.
"""
import base64, concurrent.futures, json, pathlib, queue, random, signal, subprocess, sys, tarfile, threading, time, urllib.request, uuid

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import pilot, run_cases

NAME, TYPE, USD_PER_HOUR, BROKERS, CLIENTS, MAX_HOURS, MAX_USD = "kafka-backlog-recovery", "m7g.large", 0.0816 + 0.005 + 0.004, 3, 10, 5, 40
DIR = ROOT / "runs/aws"  # price: machine, public address, disk
KEY, STATE = DIR / "key", DIR / "machines.json"
SSH = ["ssh", "-i", str(KEY), "-o", "IdentitiesOnly=yes", "-o", "StrictHostKeyChecking=accept-new", "-o", f"UserKnownHostsFile={DIR}/known_hosts", "-o", "ConnectTimeout=10",
       "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=8", "-o", "LogLevel=ERROR"]
TAG = f"Key=Project,Value={NAME}"
START = f"""#!/bin/bash
shutdown -h +{MAX_HOURS * 60}
dnf install -y java-21-amazon-corretto-headless
touch /home/ec2-user/ready
"""


def say(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def aws(*a, check=True):
    r = subprocess.run(["aws", *map(str, a), "--output", "json"], text=True, capture_output=True)
    if r.returncode:
        if check:
            raise RuntimeError(f"aws {a[0]} {a[1]}: {r.stderr.strip()}")
        return None
    return json.loads(r.stdout) if r.stdout.strip() else {}


def on(m, command, stdin=None, timeout=900, check=True):
    r = subprocess.run([*SSH, f"ec2-user@{m['public']}", command], input=stdin, text=True, capture_output=True, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f"{m['name']}: {command[:80]}: {r.stderr.strip()[-400:]}")
    return r.stdout


def everywhere(machines, f):
    with concurrent.futures.ThreadPoolExecutor(len(machines)) as pool:
        return list(pool.map(f, machines))


def machines_now():
    out = aws("ec2", "describe-instances", "--filters", f"Name=tag:Project,Values={NAME}", "Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down")
    return [i for r in out["Reservations"] for i in r["Instances"]]


def up():
    if (BROKERS + CLIENTS) * MAX_HOURS * USD_PER_HOUR > MAX_USD:
        sys.exit("This could cost more than MAX_USD")
    if machines_now():
        sys.exit("Machines from an earlier run still exist. Run: ./aws/run_aws.py down")
    DIR.mkdir(parents=True, exist_ok=True)
    for f in (KEY, KEY.with_suffix(".pub"), DIR / "known_hosts"):
        f.unlink(missing_ok=True)
    subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", NAME, "-f", str(KEY)], check=True)
    aws("ec2", "import-key-pair", "--key-name", NAME, "--public-key-material", base64.b64encode(KEY.with_suffix(".pub").read_bytes()).decode(), "--tag-specifications", f"ResourceType=key-pair,Tags=[{{{TAG}}}]")
    vpc = aws("ec2", "describe-vpcs", "--filters", "Name=is-default,Values=true")["Vpcs"][0]["VpcId"]
    subnets = aws("ec2", "describe-subnets", "--filters", f"Name=vpc-id,Values={vpc}", "Name=default-for-az,Values=true")["Subnets"]
    offered = {o["Location"] for o in aws("ec2", "describe-instance-type-offerings", "--location-type", "availability-zone", "--filters", f"Name=instance-type,Values={TYPE}")["InstanceTypeOfferings"]}
    subnets = sorted((s for s in subnets if s["AvailabilityZone"] in offered), key=lambda s: s["AvailabilityZone"])[:3]
    group = aws("ec2", "create-security-group", "--group-name", NAME, "--description", "backlog recovery test", "--vpc-id", vpc, "--tag-specifications", f"ResourceType=security-group,Tags=[{{{TAG}}}]")["GroupId"]
    me = urllib.request.urlopen("https://checkip.amazonaws.com", timeout=20).read().decode().strip()
    aws("ec2", "authorize-security-group-ingress", "--group-id", group, "--protocol", "tcp", "--port", 22, "--cidr", f"{me}/32")
    aws("ec2", "authorize-security-group-ingress", "--group-id", group, "--protocol", "all", "--source-group", group)
    image = aws("ssm", "get-parameter", "--name", "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64")["Parameter"]["Value"]
    machines, started = [], time.time()
    for i in range(BROKERS + CLIENTS):
        name, sub = f"broker-{i + 1}" if i < BROKERS else f"client-{i - BROKERS + 1}", subnets[i % 3]
        got = aws("ec2", "run-instances", "--image-id", image, "--instance-type", TYPE, "--key-name", NAME, "--security-group-ids", group, "--subnet-id", sub["SubnetId"], "--associate-public-ip-address",
                  "--instance-initiated-shutdown-behavior", "terminate", "--metadata-options", "HttpTokens=required", "--user-data", START,
                  "--block-device-mappings", '[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":20,"VolumeType":"gp3","DeleteOnTermination":true}}]',
                  "--tag-specifications", f"ResourceType=instance,Tags=[{{{TAG}}},{{Key=Name,Value={NAME}-{name}}}]", f"ResourceType=volume,Tags=[{{{TAG}}}]")["Instances"][0]
        machines.append({"name": name, "id": got["InstanceId"], "zone": sub["AvailabilityZone"], "private": got["PrivateIpAddress"]})
        STATE.write_text(json.dumps({"started": started, "machines": machines}, indent=1))
    say(len(machines), "machines started")
    aws("ec2", "wait", "instance-running", "--instance-ids", *[m["id"] for m in machines])
    public = {i["InstanceId"]: i["PublicIpAddress"] for i in machines_now()}
    for m in machines:
        m["public"] = public[m["id"]]
    STATE.write_text(json.dumps({"started": started, "machines": machines}, indent=1))

    def ready(m):
        for _ in range(60):
            try:
                if "ready" in on(m, "ls", timeout=30, check=False):
                    return
            except subprocess.TimeoutExpired:
                pass
            time.sleep(5)
        raise RuntimeError(f"{m['name']} did not come up")
    everywhere(machines, ready)
    say("all machines answer")
    return machines


def install(machines):
    """The same Kafka files as on the laptop, sent once and then copied between the machines."""
    pack = DIR / "pack.tar"
    with tarfile.open(pack, "w") as t:
        for f in ("run_cases.py", "pilot.py", "src/log4j2.properties", "aws/worker.py", str(pilot.BUILD.relative_to(ROOT))):
            t.add(ROOT / f, f)
        t.add(pilot.LIBS.resolve(), str(pilot.LIBS.relative_to(ROOT)))
    first, rest = machines[0], machines[1:]
    subprocess.run(["scp", *SSH[1:], str(pack), f"ec2-user@{first['public']}:pack.tar"], check=True, capture_output=True)
    on(first, "nohup python3 -m http.server 8000 >/dev/null 2>&1 & sleep 1")
    everywhere(rest, lambda m: on(m, f"curl -sf -o pack.tar http://{first['private']}:8000/pack.tar"))
    everywhere(machines, lambda m: on(m, "mkdir -p app && tar xf pack.tar -C app"))
    on(first, "pkill -f http.server; true", check=False)
    brokers = machines[:BROKERS]
    voters, cluster = ",".join(f"{i + 1}@{b['private']}:9093" for i, b in enumerate(brokers)), base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
    text = (ROOT / "aws/broker.properties").read_text()
    java = f"java -Xms2g -Xmx2g -Dlog4j2.configurationFile=/home/ec2-user/app/src/log4j2.properties -cp '/home/ec2-user/app/{pilot.LIBS.relative_to(ROOT)}/*'"

    def broker(b):
        i = brokers.index(b) + 1
        on(b, "cat > broker.properties", stdin=text.replace("{id}", str(i)).replace("{voters}", voters).replace("{ip}", b["private"]).replace("{zone}", b["zone"]))
        on(b, f"{java} kafka.tools.StorageTool format -t {cluster} -c broker.properties")
        on(b, f"nohup {java} kafka.Kafka broker.properties > broker.log 2>&1 < /dev/null &")
    everywhere(brokers, broker)
    bootstrap = ",".join(f"{b['private']}:9092" for b in brokers)
    check = f"java -cp 'app/{pilot.LIBS.relative_to(ROOT)}/*' org.apache.kafka.tools.BrokerApiVersionsCommand --bootstrap-server {bootstrap} 2>/dev/null | grep -c 'rack:'"
    for _ in range(30):
        if on(machines[BROKERS], check, check=False).strip() == "3":
            say("three brokers are up")
            return bootstrap
        time.sleep(4)
    raise RuntimeError("the brokers did not come up")


def run(path, machines, bootstrap):
    clients = machines[BROKERS:]
    code = pilot.sh("git", "-C", ROOT, "describe", "--always", "--dirty")
    results = ROOT / "results/aws.jsonl"
    done = {(r["id"], r["repeat"]) for r in map(json.loads, results.read_text().splitlines())} if results.exists() else set()
    todo = [(c, r) for c in run_cases.load(path) for r in range(c["repeats"]) if (c["id"], r) not in done]
    random.Random(1).shuffle(todo)
    facts = everywhere(machines, lambda m: {"name": m["name"], "zone": m["zone"], "kernel": on(m, "uname -r").strip(), "java": on(m, "java -version 2>&1 | head -1").strip()})
    (ROOT / "results/aws.environment.json").write_text(json.dumps({"machine": TYPE, "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "code": code, "kafka": pilot.VERSION, "copies": 3, "runs_at_a_time_per_client": 1, "machines": facts}, indent=1) + "\n")
    controls = [x for x in todo if x[0]["disturbance"]["type"] == "none"]
    jobs, lock, t0, finished, off = queue.Queue(), threading.Lock(), time.time(), [0], []
    for x in todo:
        if x not in controls:
            jobs.put((*x, 0))
    say(f"{len(todo)} runs on {len(clients)} clients")

    def one(m, case, repeat):
        text = on(m, f"cd app && BOOTSTRAP={bootstrap} REPLICATION=3 PILOT_JAVA_HOME=/usr KAFKA_VERSION={pilot.VERSION} python3 aws/worker.py", json.dumps({"case": case, "repeat": repeat, "kafka": pilot.VERSION, "code": code}), timeout=1500)
        row = {**json.loads(text.split("RESULT ", 1)[1]), "machine": m["name"], "zone": m["zone"]}
        return row

    def keep(f, row):
        with lock:
            f.write(json.dumps(row, separators=(",", ":")) + "\n")
            f.flush()
            finished[0] += 1
            say(f"{finished[0]}/{len(todo)} {row['machine']} {row['id']} #{row['repeat']}: {row['outcome']} first={row.get('first_batch')} batches={row.get('batches')} lost={row.get('lost')} {row['errors'] or ''}")

    def client(m, f):
        mine = [x for x in controls if clients[x[1] % len(clients)] is m]
        for case, repeat in mine:
            row = one(m, case, repeat)
            keep(f, row)
            if row["outcome"] == "error" or abs(row["work_over_plan_share"]) > 0.05:
                off.append(f"{m['name']}: control work off by {row.get('work_over_plan_share')} {row['errors']}")
                return  # this machine is not used
        while time.time() - t0 < (MAX_HOURS - 1) * 3600:
            try:
                case, repeat, tries = jobs.get_nowait()
            except queue.Empty:
                return
            try:
                row = one(m, case, repeat)
                if row["outcome"] == "error":
                    raise RuntimeError(str(row["errors"]))
                keep(f, row)
            except Exception as e:  # noqa: BLE001
                say("FAILED", m["name"], case["id"], repeat, str(e)[:300])
                if tries < 2:
                    jobs.put((case, repeat, tries + 1))
                time.sleep(5)

    with open(results, "a") as f:
        everywhere(clients, lambda m: client(m, f))
    for x in off:
        with open(ROOT / "results/dropped_blocks.md", "a") as f:
            f.write(f"- {time.strftime('%Y-%m-%d')} `aws`, one machine not used: {x}\n")
    say(f"{finished[0]} of {len(todo)} runs finished, {jobs.qsize()} left")


def fetch(machines):
    def get(m):
        what = "broker.log" if m["name"].startswith("broker") else "app/runs"
        with open(DIR / f"{m['name']}.tar.gz", "wb") as f:
            subprocess.run([*SSH, f"ec2-user@{m['public']}", f"tar czf - {what}"], stdout=f, timeout=900)
    everywhere(machines, get)
    say("raw logs fetched")


def down():
    ids = [i["InstanceId"] for i in machines_now()]
    if ids:
        aws("ec2", "terminate-instances", "--instance-ids", *ids)
        aws("ec2", "wait", "instance-terminated", "--instance-ids", *ids)
    aws("ec2", "delete-key-pair", "--key-name", NAME, check=False)
    for g in aws("ec2", "describe-security-groups", "--filters", f"Name=tag:Project,Values={NAME}")["SecurityGroups"]:
        aws("ec2", "delete-security-group", "--group-id", g["GroupId"])
    left = {"machines": len(machines_now()), "disks": len(aws("ec2", "describe-volumes", "--filters", f"Name=tag:Project,Values={NAME}")["Volumes"]),
            "groups": len(aws("ec2", "describe-security-groups", "--filters", f"Name=tag:Project,Values={NAME}")["SecurityGroups"]),
            "keys": len(aws("ec2", "describe-key-pairs", "--filters", f"Name=tag:Project,Values={NAME}")["KeyPairs"])}
    say("removed; still there:", left)
    if STATE.exists() and ids:
        hours = (time.time() - json.loads(STATE.read_text())["started"]) / 3600
        say(f"about {hours:.2f} hours x {len(ids)} machines x ${USD_PER_HOUR:.4f} = ${hours * len(ids) * USD_PER_HOUR:.2f}, before tax and small network charges")


def main():
    if sys.argv[1:2] == ["down"]:
        return down()
    if sys.argv[1:2] != ["all"]:
        sys.exit(__doc__)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit("stopped"))
    pilot.build()
    try:
        machines = up()
        run(sys.argv[2], machines, install(machines))
        fetch(machines)
    finally:
        down()


if __name__ == "__main__":
    main()
