# Local Kafka pilot (MDPI Software paper)

A small setup for trying ideas on this laptop before the paper's topic is chosen.
**Pilot results only.** Everything here shares one machine, so partitions can slow
each other down. Do not use these numbers as evidence in the paper. No AWS is used.

    ./pilot.py up                                  # start the broker (starts Colima if needed)
    ./pilot.py run configs/smoke.json              # one 10-second test
    ./pilot.py run configs/smoke.json --repeat 5   # five runs, one after another
    ./pilot.py down                                # remove the broker and its data
    colima stop                                    # optional: free the VM's memory

Each run gets a folder in `runs/`:

| File | Contents |
|---|---|
| `config.json`, `compose.yml` | exact test and broker settings |
| `environment.json` | machine, power, load, versions, other running containers, code checksums |
| `result.json`, `records.csv` | summary, and every record's delay |
| `client.log`, `broker.log` | logs from both sides |

To add a test, put a class in `src/` that takes `config.json` and an output folder,
writes `result.json`, and exits with 0 on success. Name the class as `workload` in a
new file in `configs/`. Any Kafka client setting can go under `producer` or `consumer`.

Uses what was already installed: Colima, Docker, Homebrew's Java 21 and Python 3, and the
`apache/kafka:4.3.2` image. The client libraries are copied from that image into `.build/`.
The broker uses port 49092 and the container name `mdpi-pilot-kafka-1`, apart from the
IEEE Access project's cluster.

Earlier cloud pilots used Kafka 4.1.1; this uses 4.3.2, so recheck a result before comparing.
