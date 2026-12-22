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
    ./compare.py steady                  # predictions against results, with 95% intervals
    ./pilot.py down                      # remove the broker and its data

A block that was interrupted continues where it stopped. To use another Kafka version, set `KAFKA_VERSION` on every
command (its `apache/kafka` image must be on the machine); results then go to their own file.

    KAFKA_VERSION=4.4.0 ./pilot.py up
    KAFKA_VERSION=4.4.0 ./run_cases.py cases/checks.json --only save-

To test the newer group protocol without the bug KAFKA-21808, build the 4.3.2 client with only that fix and use it with
the released 4.3.2 broker. Kafka's source and build tools stay in `.build/`.

    ./kafka/build_fixed_client.sh --tests
    KAFKA_CLIENT=4.3.2-kafka21808 ./run_cases.py cases/remedies.json --only remedy-newer

## What is here

| File | Purpose |
|---|---|
| `src/App.java` | the consumer under test, in its own process, so a restart is a real one |
| `src/RunCase.java` | runs one case: sends records, applies the disturbance, logs records waiting once a second |
| `src/BatchGuard.java` | reusable guard: ends a batch at a share of the poll limit and saves what was done |
| `run_cases.py` | runs a case file and writes one line per run to `results/` |
| `make_cases.py` | writes the test matrix into `cases/`: blocks A to F, or G to J with `added` |
| `aws/run_aws.py` | repeats `cases/aws.json` on separate machines: starts them, runs, fetches the logs and removes everything |
| `same.py` | checks that runs side by side end like runs one at a time |
| `results/dropped_blocks.md` | blocks dropped because their control run was off |
| `model.py`, `predict.py`, `params.json` | the model, its predictions, and the measured inputs it needs |
| `compare.py` | predictions against results |
| `checker.py` | command-line tool: what disturbance does a given setup survive? |
| `checker_results.py` | sets the checker's answers against the saved results |
| `retries.py` | block G: counts the batches each run really fetched and tests every batch as a separate bet |
| `paper_numbers.py` | the paper's totals, pooled rates, trend test, batch probabilities and table of safe batch sizes |
| `predictions/three-after-runs.json` | block J explained with a model corrected after its runs (`predict.py cases/three.json --as-seen`); the predictions are in `three.json` |
| `slack.py` | detection slack and rejoin time from the `slack` block |
| `test_model.py` | `python3 -m unittest` |
| `pilot.py`, `src/Probe.java`, `configs/` | broker control and a basic check of the setup |

`run_cases.py` lists every setting of a case and its default. The scripts need only Python 3 and Java 21; the Kafka
client libraries are copied from the broker image into `.build/`, so client and broker versions always match.
Raw logs stay in `runs/`, which is not in git.

## Blocks

| Block | Case file | Question |
|---|---|---|
| A | `steady` | which pauses and restarts does a group survive when every record takes the same time? |
| B | `uneven` | how often does it recover when times vary and are drawn again on each retry? |
| C | `slowdown` | what if the work itself slows down? |
| D | `size` | how does record size limit a batch? |
| E | `saving` | what do the different ways of saving progress do after a removal? |
| F | `fiveminutes` | does the scaled-down poll limit change the answer? |
| G | `retry` | what if a slow record is slow on every retry? |
| H | `remedies` | a longer poll limit, or polling while a second thread works, instead of the guard |
| I | `service` | the same with real blocking calls, to a stub service that slows down |
| J | `three` | what if only one of three members stops? |

`cases/checks.json`, `cases/slack.json` and `cases/startup.json` are the first checks and the measurements behind `params.json`.

## Rerun on a release with the KAFKA-21808 fix

Kafka 4.2.0 to 4.4.0 can remove a consumer on the newer protocol early, because two batches can share one poll limit.
Every newer-protocol case here ran on 4.3.2 and is reported as such. The model says the bug decides the outcome of
`remedy-newer-x2-longer-limit`, `uneven-newer-cv2-batch90-load80` and `uneven-newer-cv0.5-batch100-load80`, and lowers the
rate of `uneven-newer-cv1-batch100-load50`. Rerun these first, with the guarded newer-protocol cases of blocks C and J.

## Definitions

- **Recovered**: records waiting fell below one second of arrivals. **Stuck**: that never happened in the observation time.
- **Lost batch**: its records were delivered again later, or the save returned and the broker's saved progress had not moved.
- **Silent**: a lost batch whose save returned without an error.
- Every run has its own seed, derived from the case name and repeat number.
