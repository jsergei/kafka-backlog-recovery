# Kafka consumer groups that never recover from a backlog

Test code for a paper on one failure: a consumer group runs fine until a pause leaves a backlog, then takes a batch
too large to finish within `max.poll.interval.ms`, is removed before its progress is saved, and repeats the same
records for ever. The code predicts which disturbances a setup survives and tests the predictions on real Kafka.

**Laptop runs are a pilot.** Whether a group recovers or stays stuck can be tested on one machine, because the work is
a timed wait. Speeds and timings from a laptop are not evidence.

## Run it

    ./pilot.py up                        # start one Kafka 4.3.2 broker in Docker (Colima)
    ./run_cases.py cases/checks.json     # run a case file: one case at a time, in random order
    ./predict.py cases/steady.json       # save predictions; commit them before the runs
    ./run_cases.py cases/steady.json --jobs 4
    ./compare.py steady                  # predictions against results
    ./pilot.py down                      # remove the broker and its data

A block that was interrupted continues where it stopped. To use another Kafka version, set `KAFKA_VERSION` on every
command (its `apache/kafka` image must be on the machine); results then go to their own file.

    KAFKA_VERSION=4.4.0 ./pilot.py up
    KAFKA_VERSION=4.4.0 ./run_cases.py cases/checks.json --only save-

## What is here

| File | Purpose |
|---|---|
| `src/App.java` | the consumer under test, in its own process, so a restart is a real one |
| `src/RunCase.java` | runs one case: sends records, applies the disturbance, logs records waiting once a second |
| `src/BatchGuard.java` | reusable guard: ends a batch at a share of the poll limit and saves what was done |
| `run_cases.py` | runs a case file and writes one line per run to `results/` |
| `make_cases.py` | writes the test matrix into `cases/` |
| `model.py`, `predict.py`, `params.json` | the model, its predictions, and the measured inputs it needs |
| `compare.py` | predictions against results |
| `checker.py` | command-line tool: what disturbance does a given setup survive? |
| `slack.py` | detection slack and rejoin time from the `slack` block |
| `test_model.py` | `python3 -m unittest` |
| `pilot.py`, `src/Probe.java`, `configs/` | broker control and a basic check of the setup |

`run_cases.py` lists every setting of a case and its default. The scripts need only Python 3 and Java 21; the Kafka
client libraries are copied from the broker image into `.build/`, so client and broker versions always match.
Raw logs stay in `runs/`, which is not in git.

## Definitions

- **Recovered**: records waiting fell below one second of arrivals. **Stuck**: that never happened in the observation time.
- **Lost batch**: its records were delivered again later, or the save returned and the broker's saved progress had not moved.
- **Silent**: a lost batch whose save returned without an error.
- Every run has its own seed, derived from the case name and repeat number.
