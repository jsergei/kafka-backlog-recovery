#!/usr/bin/env python3
"""Run case files on AWS: two clusters of three brokers, and client machines that each do one run at a time.

  ./aws/run_aws.py up [--until 19:20]     start the machines and the brokers; for the applications: --clusters 1 --clients 10 --x86 0 --databases 10
  ./aws/run_aws.py run cases/NAME.json    run every case that has no result yet; can be repeated for more files
  ./aws/run_aws.py up-reports --big 5 --small 8 --big-hours 7.5 --small-hours 5 --max-usd 78     the machines of the round built from public reports
  ./aws/run_aws.py run cases/reports.json --release      the same, and remove each client and its database once no work is left for them
  ./aws/run_aws.py down                   remove everything this script made (safe to repeat)
  ./aws/run_aws.py test-removal           show that machines remove themselves without this computer (about 15 minutes)

Needs the AWS command line tool, signed in, with AWS_PROFILE and AWS_REGION set, and ./kafka/build_fixed_client.sh run once.
Costs money. What limits the cost: nothing starts when the machines could cost more than MAX_USD in MAX_HOURS, every machine
removes itself after MAX_HOURS or at the time given with --until, and also once it has heard nothing from this computer for IDLE_MINUTES.

Database machine i serves client i alone, in the same zone, and has a standby
in the next zone that confirms every commit, the usual setup for high availability. Cases with "database" run only on clients that have one.

The round from public reports uses one cluster and two kinds of pairs, each pair doing one run at a time: "big" is 8 cores for up to 40 consumers and
32 cores for their database, "small" is 2 cores for three consumers and 4 for their database. No standbys. Runs last up to 90 minutes, so they go on by
themselves on the client machine, and this computer only asks for the result: a lost connection does not end them.

A case can name its machine type ("x86", otherwise ARM), its broker version ("kafka") and its client ("client"). Runs of all
cases are mixed in random order, the longest ones first. After each run its raw logs are copied here and checked, and only
then is its result line written. Failed tries go to runs/NAME.failed.jsonl. Private details of the account stay in runs/,
which is not in git.
"""
import argparse, base64, concurrent.futures, io, json, math, os, pathlib, queue, random, subprocess, sys, tarfile, threading, time, urllib.request, uuid

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import apps, pilot, run_cases

NAME = os.environ.get("AWS_SET", "kafka-backlog-recovery")  # another name gives a second set of machines that knows nothing of the first
MAX_HOURS, MAX_USD, IDLE_MINUTES = 5, 40, 45
BASE, FIXED, OLD = "4.3.2", "4.3.2-kafka21808", "4.1.1"
RELEASES = {OLD: "eb2433e5330e4915a777fcc47447780e81a5041aacf0f787e5b5d06d767da7d484afb9f2ca8651e61769f2256f36967f6481baf17429b289bc2b1e6962640deb"}  # sha512 of kafka_2.13-VERSION.tgz
CLUSTERS, BROKERS, CLIENTS, X86 = 2, 3, 20, 10
DRIVER = ("https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar", "b914f940d45e3a661e9faab38b0091f432b65c27")  # with the SHA-1 that Maven Central publishes
TYPES = {"arm": ("m7g.large", 0.0816, "arm64"), "x86": ("m7i.large", 0.1008, "x86_64"),  # USD per hour
         "arm4": ("c7g.xlarge", 0.145, "arm64"), "arm8": ("c7g.2xlarge", 0.29, "arm64"), "arm32": ("c7g.8xlarge", 1.16, "arm64")}
EXTRA = 0.005 + 0.004                                                                  # public address and disk, per hour
DIR = ROOT / "runs" / ("aws-machines" if NAME == "kafka-backlog-recovery" else f"{NAME}-machines")
KEY, STATE = DIR / "key", DIR / "machines.json"
SSH = ["ssh", "-i", str(KEY), "-o", "IdentitiesOnly=yes", "-o", "StrictHostKeyChecking=accept-new", "-o", f"UserKnownHostsFile={DIR}/known_hosts", "-o", "ConnectTimeout=10",
       "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=8", "-o", "LogLevel=ERROR"]
TAG = f"Key=Project,Value={NAME}"
APP = "/home/ec2-user/app"


def start_script(max_minutes, idle_minutes):
    """Runs on each machine at its first start. Shutting down removes the machine."""
    return f"""#!/bin/bash
shutdown -h +{max_minutes}
touch /home/ec2-user/alive
chown ec2-user /home/ec2-user/alive
cat > /usr/local/bin/idle.sh <<'END'
#!/bin/bash
while sleep 20; do
  if [ $(( $(date +%s) - $(stat -c %Y /home/ec2-user/alive) )) -gt {idle_minutes * 60} ]; then shutdown -h now; fi
done
END
chmod +x /usr/local/bin/idle.sh
systemd-run --unit=idle /usr/local/bin/idle.sh
dnf install -y java-21-amazon-corretto-devel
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


def on(m, command, stdin=None, timeout=900, check=True, text=True):
    r = subprocess.run([*SSH, f"ec2-user@{m['public']}", command], input=stdin, text=text, capture_output=True, timeout=timeout)
    if check and r.returncode:
        raise RuntimeError(f"{m['name']}: {command[:80]}: {str(r.stderr).strip()[-400:]}")
    return r.stdout


def everywhere(machines, f):
    with concurrent.futures.ThreadPoolExecutor(max(1, len(machines))) as pool:
        return list(pool.map(f, machines))


def machines_now():
    out = aws("ec2", "describe-instances", "--filters", f"Name=tag:Project,Values={NAME}", "Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down")
    return [i for r in out["Reservations"] for i in r["Instances"]]


def let_in(group, known=None):
    """This computer may log in to the machines. Its address can change during a long round, so this is checked again on the way. Returns the address."""
    me = urllib.request.urlopen("https://checkip.amazonaws.com", timeout=20).read().decode().strip()
    if me != known:
        aws("ec2", "authorize-security-group-ingress", "--group-id", group, "--protocol", "tcp", "--port", 22, "--cidr", f"{me}/32", check=known is None)
        if known and known != "unknown":
            say("the address of this computer has changed, the machines were told")
    return me


def network():
    """A key, and a group of machines that this computer reaches by ssh and that reach each other. Returns group and subnets."""
    DIR.mkdir(parents=True, exist_ok=True)
    for f in (KEY, KEY.with_suffix(".pub"), DIR / "known_hosts"):
        f.unlink(missing_ok=True)
    subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", NAME, "-f", str(KEY)], check=True)
    aws("ec2", "import-key-pair", "--key-name", NAME, "--public-key-material", base64.b64encode(KEY.with_suffix(".pub").read_bytes()).decode(), "--tag-specifications", f"ResourceType=key-pair,Tags=[{{{TAG}}}]")
    vpc = aws("ec2", "describe-vpcs", "--filters", "Name=is-default,Values=true")["Vpcs"][0]["VpcId"]
    subnets = aws("ec2", "describe-subnets", "--filters", f"Name=vpc-id,Values={vpc}", "Name=default-for-az,Values=true")["Subnets"]
    offers = [{o["Location"] for o in aws("ec2", "describe-instance-type-offerings", "--location-type", "availability-zone", "--filters", f"Name=instance-type,Values={t[0]}")["InstanceTypeOfferings"]} for t in TYPES.values()]
    subnets = sorted((s for s in subnets if all(s["AvailabilityZone"] in o for o in offers)), key=lambda s: s["AvailabilityZone"])[:3]
    group = aws("ec2", "create-security-group", "--group-name", NAME, "--description", "backlog recovery test", "--vpc-id", vpc, "--tag-specifications", f"ResourceType=security-group,Tags=[{{{TAG}}}]")["GroupId"]
    let_in(group)
    aws("ec2", "authorize-security-group-ingress", "--group-id", group, "--protocol", "all", "--source-group", group)
    return group, subnets


def launch(wanted, script):
    """wanted: [(name, role, kind, zone number)]. script: the start script, or a function of the machine's name. Returns the machines, reachable by ssh."""
    group, subnets = network()
    image = {k: aws("ssm", "get-parameter", "--name", f"/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-{t[2]}")["Parameter"]["Value"] for k, t in TYPES.items()}
    machines, started = [], time.time()
    for name, role, kind, zone in wanted:
        sub = subnets[zone % 3]
        got = aws("ec2", "run-instances", "--image-id", image[kind], "--instance-type", TYPES[kind][0], "--key-name", NAME, "--security-group-ids", group, "--subnet-id", sub["SubnetId"], "--associate-public-ip-address",
                  "--instance-initiated-shutdown-behavior", "terminate", "--metadata-options", "HttpTokens=required", "--user-data", script(name) if callable(script) else script,
                  "--block-device-mappings", '[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":20,"VolumeType":"gp3","DeleteOnTermination":true}}]',
                  "--tag-specifications", f"ResourceType=instance,Tags=[{{{TAG}}},{{Key=Name,Value={NAME}-{name}}}]", f"ResourceType=volume,Tags=[{{{TAG}}}]")["Instances"][0]
        machines.append({"name": name, "role": role, "kind": kind, "type": TYPES[kind][0], "image": image[kind], "id": got["InstanceId"], "zone": sub["AvailabilityZone"], "private": got["PrivateIpAddress"]})
        STATE.write_text(json.dumps({"started": started, "machines": machines}, indent=1))
    say(len(machines), "machines started")
    aws("ec2", "wait", "instance-running", "--instance-ids", *[m["id"] for m in machines])
    public = {i["InstanceId"]: i["PublicIpAddress"] for i in machines_now()}
    for m in machines:
        m["public"] = public[m["id"]]
    STATE.write_text(json.dumps({"started": started, "machines": machines}, indent=1))

    def ready(m):
        for _ in range(90):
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


def up(databases, until, n_clients=CLIENTS, n_x86=X86, clusters=CLUSTERS):
    hours = MAX_HOURS
    if until:
        h, m = map(int, until.split(":"))
        now = time.localtime()
        hours = min(hours, (h * 60 + m - now.tm_hour * 60 - now.tm_min) / 60)
        if hours < 0.5:
            sys.exit("--until is less than half an hour away, or already past")
    ends = time.time() + hours * 3600
    if machines_now():
        sys.exit("Machines from an earlier run still exist. Run: ./aws/run_aws.py down")
    for client in (BASE, FIXED):
        if not (ROOT / f".build/libs-{client}").exists():
            sys.exit(f"No libraries for {client}. Run ./pilot.py up and ./kafka/build_fixed_client.sh first")
    wanted = [(f"broker-{i + 1}", "broker", "arm", i) for i in range(clusters * BROKERS)] + [(f"client-{i + 1}", "client", "arm", i) for i in range(n_clients)]
    wanted += [(f"x86-{i + 1}", "client", "x86", i) for i in range(n_x86)] + [(f"database-{i + 1}", "database", "arm", i) for i in range(databases)]
    wanted += [(f"standby-{i + 1}", "database", "arm", i + 1) for i in range(databases)]
    most = sum(TYPES[w[2]][1] + EXTRA for w in wanted) * hours
    say(f"{len(wanted)} machines, at most ${most:.2f} in {hours:.1f} hours, gone by {time.strftime('%H:%M', time.localtime(ends))}")
    if most > MAX_USD:
        sys.exit("This could cost more than MAX_USD")
    machines = launch(wanted, start_script(int(hours * 60), IDLE_MINUTES))
    old = [] if databases else [OLD]                              # the applications run on 4.3.2 only
    install([m for m in machines if m["role"] != "database"], old)
    databases_up(machines)
    state = json.loads(STATE.read_text())
    state["ends"] = ends
    state["bootstrap"] = {v: [brokers_up([m for m in machines if m["role"] == "broker"][BROKERS * c:BROKERS * (c + 1)], v, shift) for c in range(clusters)] for v, shift in ((BASE, 0), *((x, 100) for x in old))}
    STATE.write_text(json.dumps(state, indent=1))


def up_reports(big, small, big_hours, small_hours, max_usd):
    """One cluster, whose brokers wait 3 s for more members of a new group (Kafka's default; the earlier rounds set it to 0), and pairs of a client and its database. Small pairs may live shorter, because their work is done earlier."""
    if machines_now():
        sys.exit("Machines from an earlier run still exist. Run: ./aws/run_aws.py down")
    pairs = [("big", "arm8", "arm32")] * big + [("small", "arm", "arm4")] * small
    wanted, hours, slot = [(f"broker-{i + 1}", "broker", "arm", i) for i in range(BROKERS)], {}, {}
    for i, (kind, c, d) in enumerate(pairs):
        wanted += [(f"client-{i + 1}", "client", c, i), (f"database-{i + 1}", "database", d, i)]
        hours[f"client-{i + 1}"] = hours[f"database-{i + 1}"] = small_hours if kind == "small" else big_hours
        slot[f"client-{i + 1}"] = kind
    longest = max(hours.values())
    most = sum((TYPES[w[2]][1] + EXTRA) * hours.get(w[0], longest) for w in wanted)
    say(f"{len(wanted)} machines, at most ${most:.2f}: big pairs {big_hours} hours, small pairs {small_hours} hours")
    if most > max_usd:
        sys.exit("This could cost more than --max-usd")
    began = time.time()
    machines = launch(wanted, lambda name: start_script(int(hours.get(name, longest) * 60), IDLE_MINUTES))
    for m in machines:
        m["ends"] = began + hours.get(m["name"], longest) * 3600
        if m["name"] in slot:
            m["slot"] = slot[m["name"]]
    install([m for m in machines if m["role"] != "database"], [])
    databases_up(machines)
    state = json.loads(STATE.read_text())
    state.update(machines=machines, ends=began + longest * 3600, bootstrap={BASE: [brokers_up([m for m in machines if m["role"] == "broker"], BASE, 0, 3000)]})
    STATE.write_text(json.dumps(state, indent=1))


def install(machines, old):
    """Kafka's files from this computer and from Apache's archive, sent to one machine and copied from there. The test program is compiled on each machine, for each client."""
    pack = DIR / "pack.tar"
    jar = f"kafka-clients-{FIXED}.jar"
    with tarfile.open(pack, "w") as t:
        for f in ("run_cases.py", "reports.py", "pilot.py", "aws/worker.py", "src/log4j2.properties", *(f"src/{x.name}" for x in sorted((ROOT / "src").glob("*.java")))):
            t.add(ROOT / f, f)
        t.add((ROOT / f".build/libs-{BASE}").resolve(), f".build/libs-{BASE}")
        t.add((ROOT / f".build/libs-{FIXED}/{jar}").resolve(), jar)
    first, rest = machines[0], machines[1:]
    subprocess.run(["scp", *SSH[1:], str(pack), f"ec2-user@{first['public']}:pack.tar"], check=True, capture_output=True)
    for _ in old:
        on(first, f"curl -sf -o kafka-{OLD}.tgz https://archive.apache.org/dist/kafka/{OLD}/kafka_2.13-{OLD}.tgz && echo '{RELEASES[OLD]}  kafka-{OLD}.tgz' | sha512sum -c")
    on(first, "nohup python3 -m http.server 8000 >/dev/null 2>&1 & sleep 1")
    everywhere(rest, lambda m: on(m, " && ".join(f"curl -sf -o {f} http://{first['private']}:8000/{f}" for f in ("pack.tar", *(f"kafka-{x}.tgz" for x in old)))))
    lib = "app/.build/libs-"
    everywhere(machines, lambda m: on(m, "mkdir -p app && tar xf pack.tar -C app" + "".join(f" && mkdir -p {lib}{x} && tar xf kafka-{x}.tgz -C {lib}{x} --strip-components=2 kafka_2.13-{x}/libs" for x in old) +
                                         f" && cp -al {lib}{BASE} {lib}{FIXED} && rm {lib}{FIXED}/kafka-clients-*.jar && mv app/{jar} {lib}{FIXED}/"
                                         + "".join(f" && mkdir -p app/.build/classes-{v} && javac -cp '{lib}{v}/*' -d app/.build/classes-{v} app/src/*.java" for v in (BASE, FIXED, *old))))
    on(first, "pkill -f http.server; true", check=False)
    say("Kafka and the test program are on all machines")


def databases_up(machines):
    """PostgreSQL from Amazon Linux's own packages with its default settings, one per client. Only machines of this test can reach it."""
    named = {m["name"]: m for m in machines}
    pairs = [(d, named[d["name"].replace("database", "client")], named.get(d["name"].replace("database", "standby"))) for d in machines if d["name"].startswith("database")]
    if not pairs:
        return

    def one(pair):
        d, c, standby = pair
        data = "/var/lib/pgsql/data"
        everywhere([d, standby] if standby else [d], lambda m: on(m, "sudo dnf install -y -q postgresql17-server"))
        on(d, "sudo postgresql-setup --initdb && "
              "echo \"listen_addresses = '*'\" | sudo tee -a /var/lib/pgsql/data/postgresql.conf >/dev/null && "
              f"echo 'host all all {c['private']}/32 trust' | sudo tee -a /var/lib/pgsql/data/pg_hba.conf >/dev/null && "
              + (f"echo 'host replication standby {standby['private']}/32 trust' | sudo tee -a {data}/pg_hba.conf >/dev/null && " if standby else
                 # a quarter of the memory for the database's cache, as its manual advises
                 "echo \"shared_buffers = $(($(free -m | awk '/Mem:/{print $2}') / 4))MB\" | sudo tee -a /var/lib/pgsql/data/postgresql.conf >/dev/null && ") +
              "sudo systemctl start postgresql && sudo -u postgres createuser app && sudo -u postgres createdb -O app app" + (" && sudo -u postgres createuser --replication standby" if standby else ""))
        if standby:
            confirm(d, standby, data)
        on(c, f"curl -sf -o driver.jar {DRIVER[0]} && echo '{DRIVER[1]}  driver.jar' | sha1sum -c && for l in app/.build/libs-*; do cp driver.jar $l/postgresql.jar; done")

    def confirm(d, standby, data):
        on(standby, f"sudo -u postgres pg_basebackup -h {d['private']} -U standby -D {data} -R -X stream && sudo systemctl start postgresql")
        on(d, "sudo -u postgres psql -c \"alter system set synchronous_standby_names = '*'\" -c 'select pg_reload_conf()'")
        for _ in range(20):
            if on(d, "sudo -u postgres psql -Atc 'select sync_state from pg_stat_replication'").strip() == "sync":
                break
            time.sleep(1)
        else:
            raise RuntimeError(f"{standby['name']} does not confirm commits")
    everywhere(pairs, one)
    say("databases are up," + (" every commit confirmed by a standby:" if pairs[0][2] else ""), on(pairs[0][0], "sudo -u postgres psql -Atc 'select version()'").strip()[:60])


def brokers_up(brokers, version, shift, new_group_wait_ms=0):
    """Three brokers of one version, on ports 9092 and 9093 plus the shift. Returns their addresses."""
    lib, config = f"app/.build/libs-{version}", f"broker-{version}.properties"
    voters, cluster = ",".join(f"{i + 1}@{b['private']}:{9093 + shift}" for i, b in enumerate(brokers)), base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip("=")
    text = (ROOT / "aws/broker.properties").read_text().replace("rebalance.delay.ms=0", f"rebalance.delay.ms={new_group_wait_ms}").replace("9092", str(9092 + shift)).replace("9093", str(9093 + shift)).replace("ec2-user/data", f"ec2-user/data-{version}")
    java = f"java -Xms2g -Xmx2g -Dlog4j2.configurationFile={APP}/src/log4j2.properties -cp '/home/ec2-user/{lib}/*'"

    def broker(b):
        on(b, f"cat > {config}", stdin=text.replace("{id}", str(brokers.index(b) + 1)).replace("{voters}", voters).replace("{ip}", b["private"]).replace("{zone}", b["zone"]))
        on(b, f"{java} kafka.tools.StorageTool format -t {cluster} -c {config}")
        on(b, f"nohup {java} kafka.Kafka {config} > broker-{version}.log 2>&1 < /dev/null &")
    everywhere(brokers, broker)
    bootstrap = ",".join(f"{b['private']}:{9092 + shift}" for b in brokers)
    for _ in range(30):
        if on(brokers[0], f"java -cp '{lib}/*' org.apache.kafka.tools.BrokerApiVersionsCommand --bootstrap-server {bootstrap} 2>/dev/null | grep -c 'rack:'", check=False).strip() == "3":
            say(f"three brokers of {version} are up")
            return bootstrap
        time.sleep(4)
    raise RuntimeError("the brokers did not come up")


def alone(m, command, job, limit, every):
    """Starts a run on a client machine, where it goes on without this computer, and asks for its result until it is there. Returns what it printed."""
    on(m, "pkill -9 -f '[a]ws/worker.py'; pkill -9 java; rm -f out.txt; cat > job.json", job)
    on(m, f"cd app; {command} nohup python3 aws/worker.py < ~/job.json > ~/out.txt 2> ~/err.txt &")
    began = heard = time.time()
    while True:
        time.sleep(every)
        try:
            text = on(m, "cat out.txt; pgrep -f '[a]ws/worker.py' >/dev/null && echo RUNNING || echo GONE", timeout=60)
            heard = time.time()
        except (RuntimeError, subprocess.TimeoutExpired):
            if time.time() - heard > 1500:
                raise
            continue
        if "RESULT " in text and text.rstrip().endswith("GONE"):
            return text.rsplit("\n", 2)[0]
        if text.rstrip().endswith("GONE"):
            raise RuntimeError("the run ended without a result: " + on(m, "tail -c 400 err.txt", check=False))
        if time.time() - began > limit:
            on(m, "pkill -9 -f '[a]ws/worker.py'; pkill -9 java", check=False)
            raise RuntimeError(f"no result after {limit:.0f} s")


def run(path, release=False):
    block, state = pathlib.Path(path).stem, json.loads(STATE.read_text())
    machines = state["machines"]
    clients = [m for m in machines if m["role"] == "client"]
    code = pilot.sh("git", "-C", ROOT, "describe", "--always", "--dirty")
    if code.endswith("dirty"):
        sys.exit("Commit the code first, so that every result names the version it came from")
    results, raw = ROOT / "results" / f"{block}.jsonl", ROOT / "runs" / block
    raw.mkdir(parents=True, exist_ok=True)
    done = {(r["id"], r["repeat"]) for r in map(json.loads, results.read_text().splitlines())} if results.exists() else set()
    todo = [(c, r) for c in run_cases.load(path) for r in range(c["repeats"]) if (c["id"], r) not in done]
    random.Random(block).shuffle(todo)
    todo.sort(key=lambda x: x[0]["observe_s"] < 1000 if "partitions" not in x[0] else -x[0]["observe_s"])  # the long ones first
    session = time.strftime("%Y-%m-%dT%H:%M%z", time.localtime(state["started"]))  # one set of machines; a file can take more than one
    for c, _ in todo:  # settings from a machine's own calibration are worth nothing on another machine
        if "by_machine" in c and {m: x["calibrated_on"] for m, x in c["by_machine"].items()} != {m["name"]: session for m in clients if m.get("slot") == c.get("machine") or "slot" not in m}:
            sys.exit(f"{c['id']}: its settings come from other machines. Calibrate these first")
    everywhere(machines, lambda m: on(m, "touch alive"))
    facts = everywhere(machines, lambda m: {k: m[k] for k in ("name", "role", "type", "image", "zone")} | {"kernel": on(m, "uname -r").strip(), "java": on(m, "java -version 2>&1 | head -1").strip()})
    libraries = {v: on(clients[0], f"sha256sum app/.build/libs-{v}/kafka-clients-*.jar").split()[0] for v in (BASE, FIXED, OLD) if v == FIXED or v in state["bootstrap"]}
    env = ROOT / "results" / f"{block}.environment.json"
    sessions = json.loads(env.read_text())["sessions"] if env.exists() else []
    sessions.append({"machines_started": session, "runs_started": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "code": code, "copies": 3, "runs_at_a_time_per_client": 1, "client_library_sha256": libraries, "machines": facts})
    env.write_text(json.dumps({"sessions": sessions}, indent=1) + "\n")
    kind = lambda case: case["machine"] if case.get("machine") in ("big", "small") else "database" if case.get("database") else case.get("machine", "arm")
    for m in clients:
        m["serves"] = [m["slot"]] if "slot" in m else [m["kind"]] + ["database"] * any(d["name"] == m["name"].replace("client", "database") for d in machines if d["role"] == "database")
    controls = [x for x in todo if "-control-" in x[0]["id"]]  # repeat i runs on client i of its kind, then round again
    jobs, lock, t0, finished, dropped, late, over = {k: queue.Queue() for k in (*TYPES, "database", "big", "small")}, threading.Lock(), time.time(), [0], [], [], threading.Event()
    for x in todo:
        if x not in controls:
            jobs[kind(x[0])].put((*x, 0))
    say(f"{len(todo)} runs on {len(clients)} clients, code {code}")

    def heartbeat():  # machines that hear nothing for IDLE_MINUTES remove themselves
        group, address = aws("ec2", "describe-security-groups", "--filters", f"Name=tag:Project,Values={NAME}")["SecurityGroups"][0]["GroupId"], "unknown"
        while not over.wait(240):
            try:
                address = let_in(group, address)
                machines = [m for m in state["machines"] if "ended" not in m]
                loads = everywhere(machines, lambda m: on(m, "touch alive; cat /proc/loadavg", check=False, timeout=60).split()[:2])
                with open(raw / "machine-load.jsonl", "a") as g:
                    g.write(json.dumps({"at": round(time.time()), "load_1_and_5_minutes": {m["name"]: x for m, x in zip(machines, loads)}}) + "\n")
            except Exception as e:  # noqa: BLE001
                say("heartbeat", str(e)[:200])
    threading.Thread(target=heartbeat, daemon=True).start()

    def own(case, m):
        return {k: v for k, v in case.items() if k != "by_machine"} | case.get("by_machine", {}).get(m["name"], {})

    def one(m, case, repeat):
        """One run. Its raw logs are copied here before its result counts. by_machine: settings from this machine's own calibration."""
        case = own(case, m)
        v = case.get("kafka", BASE)
        bootstrap = state["bootstrap"][v]
        bootstrap = bootstrap[(int(m["name"].split("-")[1]) - 1) % len(bootstrap)]
        job = json.dumps({"case": case, "repeat": repeat, "kafka": v, "code": code, "block": block})
        base = next((d["private"] for d in machines if d["name"] == m["name"].replace("client", "database")), None)
        url = f"DATABASE_URL='jdbc:postgresql://{base}/app?user=app' " if base else ""
        env = f"{url}BOOTSTRAP={bootstrap} REPLICATION=3 PILOT_JAVA_HOME=/usr KAFKA_VERSION={v} KAFKA_CLIENT={case.get('client', v)}"
        if "partitions" in case:
            text = alone(m, env, job, case["warmup_s"] + case["observe_s"] + 900, 15 if case["observe_s"] > 900 else 5)
        else:
            text = on(m, f"cd app && {env} python3 aws/worker.py", job, timeout=case["observe_s"] + case["disturbance"].get("seconds", 0) + 400)
        row = {**json.loads(text.split("RESULT ", 1)[1]), "machine": m["name"], "machine_type": m["type"], "zone": m["zone"], "machines_started": session}
        folder = f"{case['id']}-{repeat}"
        with tarfile.open(fileobj=io.BytesIO(on(m, f"tar czf - -C app/runs/{block} {folder}", text=False)), mode="r:gz") as t:
            t.extractall(raw, filter="data")
        if row["outcome"] == "error":
            raise RuntimeError(str(row["errors"]))
        if json.loads((raw / folder / "result.json").read_text())["started"] != row["started"]:
            raise RuntimeError("the raw logs are not those of this run")
        return row

    def keep(f, row):
        with lock:
            f.write(json.dumps(row, separators=(",", ":")) + "\n")
            f.flush()
            finished[0] += 1
            say(f"{finished[0]}/{len(todo)} {row['machine']} {row['id']} #{row['repeat']}: {row['outcome']} first={row.get('first_batch')} batches={row.get('batches')} lost={row.get('lost')} {row['errors'] or ''}")

    def client(m, f):
        place = [x["name"] for x in clients if x["kind"] == m["kind"]].index(m["name"])
        for case, repeat in [x for x in controls if kind(x[0]) in m["serves"] and x[1] % sum(kind(x[0]) in c["serves"] for c in clients) == place]:
            try:
                row = one(m, case, repeat)
                keep(f, row)
                off = row["record_ms_mean"] / own(case, m)["expect_mean_ms"] - 1 if "expect_mean_ms" in own(case, m) else row.get("work_over_plan_share", 0)
                problem = f"control work off by {off:+.1%}" if abs(off) > 0.05 else None
                if "expect_ms" in case.get("by_machine", {}).get(m["name"], {}):  # applications: time per record against the connections measured on this machine
                    want = case["by_machine"][m["name"]]["expect_ms"]
                    took, planned = apps.against(raw / f"{case['id']}-{repeat}", case["consumers"], want["fixed"], want["per_item"])
                    say(f"{m['name']} {case['id']}: {took / planned:.3f} of the calibrated time for the same records, connections were {want['low']} to {want['high']}")
                    problem = None if want["low"] * 0.95 <= took / planned <= want["high"] * 1.05 else f"{case['id']}: {took / planned:.3f} of the calibrated time, more than 5% outside {want['low']} to {want['high']}"
            except Exception as e:  # noqa: BLE001
                problem = f"control failed: {str(e)[:200]}"
            if problem:
                dropped.append(f"{m['name']}: {problem}")
                say("NOT USED", dropped[-1])
                return
        while True:
            for k in reversed(m["serves"]):  # work that needs a database first
                try:
                    case, repeat, tries = jobs[k].get_nowait()
                    break
                except queue.Empty:
                    pass
            else:
                return
            if time.time() + own(case, m)["observe_s"] + own(case, m)["disturbance"].get("seconds", 0) + 60 + (own(case, m)["warmup_s"] + 240 if "partitions" in case else 0) > m.get("ends", state["ends"]) - 600:  # no logins in the last 5 minutes
                with lock:
                    late.append((case["id"], repeat))
                continue
            try:
                keep(f, one(m, case, repeat))
            except Exception as e:  # noqa: BLE001
                say("FAILED", m["name"], case["id"], repeat, str(e)[:300])
                with lock, open(ROOT / "runs" / f"{block}.failed.jsonl", "a") as g:
                    g.write(json.dumps({"at": time.time(), "machine": m["name"], "id": case["id"], "repeat": repeat, "error": str(e)[:1000]}) + "\n")
                if tries < 2:
                    jobs[kind(case)].put((case, repeat, tries + 1))
                time.sleep(5)

    with open(results, "a") as f:
        def all_of(m):
            client(m, f)
            if release:                                              # a client that is done takes its database along
                gone = [m, *(d for d in machines if d["name"] == m["name"].replace("client", "database"))]
                with lock:
                    aws("ec2", "terminate-instances", "--instance-ids", *[x["id"] for x in gone])
                    for x in gone:
                        x["ended"] = time.time()
                    STATE.write_text(json.dumps(state, indent=1))
                say(m["name"], "has no work left, removed with its database")
        everywhere(clients, all_of)
    over.set()
    for x in dropped:
        with open(ROOT / "results/dropped_blocks.md", "a") as f:
            f.write(f"- {time.strftime('%Y-%m-%d')} `{block}`, one machine not used: {x}\n")
    for m in [m for m in machines if m["role"] == "broker"]:
        (raw / f"{m['name']}-{session[:16].replace(':', '')}.log").write_text(on(m, "tail -n +1 broker-*.log", check=False))
    say(f"{finished[0]} of {len(todo)} runs finished, {len(todo) - finished[0]} not done ({len(late)} for lack of time), {(time.time() - t0) / 60:.0f} minutes")


def down():
    found = machines_now()
    ids = [i["InstanceId"] for i in found]
    if ids:
        aws("ec2", "terminate-instances", "--instance-ids", *ids)
        for i in range(0, len(ids), 20):
            aws("ec2", "wait", "instance-terminated", "--instance-ids", *ids[i:i + 20])
    aws("ec2", "delete-key-pair", "--key-name", NAME, check=False)
    for g in aws("ec2", "describe-security-groups", "--filters", f"Name=tag:Project,Values={NAME}")["SecurityGroups"]:
        aws("ec2", "delete-security-group", "--group-id", g["GroupId"])
    left = {"machines": len(machines_now()), "disks": len(aws("ec2", "describe-volumes", "--filters", f"Name=tag:Project,Values={NAME}")["Volumes"]),
            "groups": len(aws("ec2", "describe-security-groups", "--filters", f"Name=tag:Project,Values={NAME}")["SecurityGroups"]),
            "keys": len(aws("ec2", "describe-key-pairs", "--filters", f"Name=tag:Project,Values={NAME}")["KeyPairs"])}
    say("removed; still there:", left)
    if ids and STATE.exists() and any("slot" in m for m in json.loads(STATE.read_text())["machines"]):
        state = json.loads(STATE.read_text())
        spent = sum((TYPES[m["kind"]][1] + EXTRA) * (min(m.get("ended", time.time()), m.get("ends", math.inf)) - state["started"]) / 3600 for m in state["machines"])
        say(f"{len(state['machines'])} machines, ${spent:.2f} at list price, before tax and small network charges")
    elif ids and STATE.exists():
        hours, prices = (time.time() - json.loads(STATE.read_text())["started"]) / 3600, {t[0]: t[1] for t in TYPES.values()}
        say(f"about {hours:.2f} hours x {len(ids)} machines = ${sum(prices[i['InstanceType']] + EXTRA for i in found) * hours:.2f} at list price, before tax and small network charges")


def test_removal():
    """Two machines: one may live 9 minutes, the other goes once it has heard nothing for 4. Nothing here tells them to stop.
    Linux refuses logins in the last 5 minutes before a planned shutdown, so a shorter life could not be reached at all."""
    if machines_now():
        sys.exit("Machines from an earlier run still exist")
    try:
        for name, script in (("test-lifetime", start_script(9, 60)), ("test-idle", start_script(60, 4))):
            m = launch([(name, "test", "arm", 0)], script)[0]
            t0 = time.time()
            say(name, "is up, now left alone")
            while [i for i in machines_now() if i["InstanceId"] == m["id"] and i["State"]["Name"] in ("pending", "running")]:
                if time.time() - t0 > 900:
                    raise SystemExit(f"{name} did not remove itself")
                time.sleep(10)
            aws("ec2", "wait", "instance-terminated", "--instance-ids", m["id"])
            say(name, f"removed itself after {time.time() - t0:.0f} s; disks left:", len(aws("ec2", "describe-volumes", "--filters", f"Name=tag:Project,Values={NAME}")["Volumes"]))
            down()
    finally:
        down()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    s = p.add_subparsers(dest="cmd", required=True)
    u = s.add_parser("up")
    u.add_argument("--databases", type=int, default=0)
    u.add_argument("--clients", type=int, default=CLIENTS)
    u.add_argument("--clusters", type=int, default=CLUSTERS)
    u.add_argument("--x86", type=int, default=X86)
    u.add_argument("--until", help="local time, HH:MM, at which every machine removes itself")
    v = s.add_parser("up-reports")
    for name, kind, usual in (("--big", int, 5), ("--small", int, 8), ("--big-hours", float, 7.5), ("--small-hours", float, 5), ("--max-usd", float, 20)):
        v.add_argument(name, type=kind, default=usual)
    w = s.add_parser("run")
    w.add_argument("cases")
    w.add_argument("--release", action="store_true", help="remove each client and its database once no work is left for them")
    s.add_parser("down")
    s.add_parser("test-removal")
    a = p.parse_args()
    if a.cmd in ("up", "up-reports") and machines_now():  # before the lines below, which remove everything if a start fails
        sys.exit("Machines from an earlier run still exist. Run: ./aws/run_aws.py down")
    if a.cmd == "up":
        try:
            up(a.databases, a.until, a.clients, a.x86, a.clusters)
        except BaseException:
            down()
            raise
    elif a.cmd == "up-reports":
        try:
            up_reports(a.big, a.small, a.big_hours, a.small_hours, a.max_usd)
        except BaseException:
            down()
            raise
    elif a.cmd == "run":
        run(a.cases, a.release)
    elif a.cmd == "down":
        down()
    else:
        test_removal()


if __name__ == "__main__":
    main()
