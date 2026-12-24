# Kafka consumer groups that never recover from a backlog

Test code for a paper on one failure: a consumer group runs fine until a pause leaves a backlog, then takes a batch
too large to finish within `max.poll.interval.ms`, is removed before its progress is saved, and repeats the same
records for ever. The code predicts which disturbances a setup survives and tests the predictions on real Kafka.

**Only the AWS runs support the paper's conclusions.** The laptop runs came first and are exploratory: the hypotheses and the model were formed on them.

| Name in the paper | Name in the files | Rules saved before the runs |
|---|---|---|
| first round | `aws` | none of its own; its predictions were saved first |
| second round | `aws2` | `predictions/aws-rules.md` |
| application runs | `apps` | `predictions/apps-rules.md` |
| round from public reports | `reports` | `predictions/reports-rules.md` |
| exploratory stage, on one laptop | all others that are not trials or measurements for the model | none |

[Terms](#terms) explains other words in the files.

## How this was made

This is the statement on the use of AI from the paper (Section 4.5). "I" is the author, Sergei Cherednichenko, and "the text" is the paper. The words "of the paper" in the last sentence were added here.

> I set the research direction and the requirements for the tests, chose the topic and made the final decisions. Under my direction, Claude (Anthropic; models Fable 5.2 and Opus 5.6, through Claude Code) helped design the model and the tests, wrote the software, ran the experiments, provided the initial analysis, searched the literature and drafted the text and figures. I verified the results, ran my own literature searches on Google Scholar, and reviewed and edited the text. All results in Section 5 of the paper come from real AWS executions on real Kafka that the harness recorded.

This repository also holds results from the exploratory stage, which ran real Kafka on one laptop. The paper's conclusions rest on the AWS runs only.

Commits with the line "Co-Authored-By: Claude" contain work that Claude did in this way.

## Check the results

The raw logs are archived with this code at https://doi.org/10.5281/zenodo.25588780. With them, one command rebuilds every result and every table. It needs only Python 3.
`DATA.md` explains the files and every field.

    ./raw_data.py rebuild FOLDER_WITH_THE_RAW_LOGS

## Run it on one machine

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

## Run it on AWS

`aws/run_aws.py` starts the machines, runs a case file, copies the raw logs back after each run and removes everything.
It costs money: the second round took about 36 machines for some hours. Every machine also removes itself, at a set time and
once it has heard nothing for 45 minutes. It needs the AWS command line tool, signed in, and the client with the fix (above).

    ./aws/run_aws.py test-removal                  # shows that machines remove themselves, about 15 minutes
    ./aws/run_aws.py up --until 19:20
    ./aws/run_aws.py run cases/aws-inputs.json     # the inputs of the model, measured first
    ./aws_params.py > params-aws.json
    ./make_cases.py aws-round && ./predict.py cases/aws2.json      # commit these before the next line
    ./aws/run_aws.py run cases/aws2.json
    ./aws/run_aws.py down

The application runs need a PostgreSQL machine for each client:

    ./aws/run_aws.py up --clusters 1 --clients 10 --x86 0 --databases 10
    ./apps.py cases && ./aws/run_aws.py run cases/apps-calibration.json
    ./apps.py times && ./apps.py plan              # settings and predictions by fixed rules; commit them before the next line
    ./aws/run_aws.py run cases/apps.json
    ./aws/run_aws.py down

The round from public reports needs larger machines and about 9 hours. The two numbers of rows are a first guess that the first run corrects:

    ./aws/run_aws.py up-reports --big 5 --small 8 --big-hours 8.6 --small-hours 6 --max-usd 78
    ./reports.py sizing 5 8 473000 886000 && ./aws/run_aws.py run cases/reports-sizing.json
    ./reports.py calibration && ./aws/run_aws.py run cases/reports-calibration.json
    ./reports.py plan                              # settings and predictions; commit them before the next line
    ./aws/run_aws.py run cases/reports.json --release
    ./aws/run_aws.py down
    ./reports.py table

## What is here

| File | Purpose |
|---|---|
| `src/App.java` | the consumer under test, in its own process, so a restart is a real one |
| `src/RunCase.java` | runs one case: sends records, applies the disturbance, logs records waiting once a second |
| `src/BatchGuard.java` | reusable guard: ends a batch at a share of the poll limit and saves what was done |
| `src/RealWork.java`, `apps.py` | the three real applications, and their calibration, settings and predictions |
| `src/RunReport.java`, `reports.py`, `groupsim.py` | the round from public reports: one run of a whole group, its calibration, settings and predictions, and the simulation of a group |
| `reports_after.py` | why one case of that round missed its prediction, and why the mild deployment is weaker than its verdict; added after the runs, changes no prediction |
| `machines_after.py` | permutation test: do outcomes depend on the client machine? Added after the results were seen, changes no prediction |
| `apps_after.py` | tables of the applications, and the reason for two missed cases; added after the runs, changes no prediction |
| `aws_tables.py`, `aws_params.py` | tables from the AWS runs alone, each round by itself and pooled; the inputs measured on AWS |
| `raw_data.py`, `DATA.md` | from raw logs to every table, and what every field means |
| `run_cases.py` | runs a case file and writes one line per run to `results/` |
| `make_cases.py` | writes the case files into `cases/`: groups A to F, G to J with `added`, and the two AWS rounds |
| `aws/run_aws.py` | runs a case file on separate machines: starts them, runs, fetches the logs and removes everything |
| `same.py` | checks that runs side by side end like runs one at a time |
| `results/dropped_blocks.md` | blocks dropped because their control run was off |
| `model.py`, `predict.py`, `params.json` | the model, its predictions, and the measured inputs it needs |
| `compare.py` | predictions against results |
| `checker.py` | command-line tool: what disturbance does a given setup survive? |
| `checker_results.py` | sets the checker's answers against the saved results |
| `retries.py` | group G: counts the batches each run really fetched and tests every batch as a separate bet |
| `paper_numbers.py` | the paper's totals, pooled rates, trend test, batch probabilities and table of safe batch sizes |
| `predictions/three-after-runs.json` | group J explained with a model corrected after its runs (`predict.py cases/three.json --as-seen`); the predictions are in `three.json` |
| `slack.py` | detection slack and rejoin time from the `slack` block |
| `test_model.py` | `python3 -m unittest` |
| `pilot.py`, `src/Probe.java`, `configs/` | broker control and a basic check of the setup |

`run_cases.py` lists every setting of a case and its default. The scripts need only Python 3 and Java 21; the Kafka
client libraries are copied from the broker image into `.build/`, so client and broker versions always match.
Raw logs stay in `runs/`, which is not in git.

## Groups

The paper names groups of cases by letter. The table gives the case file of each group in the exploratory stage. The first and second rounds repeat cases from every group except I, and add a few. There the case names begin with `aws-` or `aws2-`, followed by the same words as in the exploratory stage.

| Group | Case file | Question |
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

## The bug KAFKA-21808

Kafka clients 4.2.0 to 4.4.0 can remove a consumer on the newer protocol early, because two batches can share one poll limit.
The second round therefore runs every newer-protocol case on 4.3.2 with only that fix added, and runs released 4.3.2 beside
it where the bug changed the outcome on the laptop. The two are never added up.

## Terms

Some files were written while the work went on, and still use its working names. The rules, cases, predictions and results are kept as they were saved.

- **Block**: all runs of one case file. Its name is the file name in `cases/`, `predictions/` and `results/`. "Block A" to "Block J" are the groups A to J.
- **Case**: one setup with one disturbance. A **run** is one test of it.
- **Control run**: a run without a disturbance, to check that the machine works at the expected speed.
- **Last round**: the second round and the application runs, with the laptop runs that prepared them. The name is older than the round from public reports, which came later.
- **Parts 1 to 5** of the last round: 1, the three applications; 2, earlier cases again on AWS; 3, the newer protocol with the fix for KAFKA-21808; 4, three consumers with the corrected model; 5, batches of 130 and 135 records.
- **Step 1** and **step 3**: the first checks on Kafka 4.3.2 (`cases/checks.json`), and the measurement of when a removal takes effect (`cases/slack.json`).
- **The plan**: a working document, not part of this repository. The rules files say what was fixed before the runs and where it differs from the plan.
- **Pilot**: the first tests on the laptop.
- **Trial**: a run made to find faults in the code or the setup, and not counted. `results/apps-trials.md` and `results/reports-trials.md` list the trials on AWS.

## Definitions

- **Recovered**: records waiting fell below one second of arrivals. **Stuck**: that never happened in the observation time.
- **Lost batch**: its records were delivered again later, or the save returned and the broker's saved progress had not moved.
- **Silent**: a lost batch whose save returned without an error.
- Every run has its own seed, derived from the case name and repeat number.

## License and citation

Copyright 2026 Sergei Cherednichenko.

| License | Covers |
|---|---|
| [Creative Commons Attribution 4.0 International](https://creativecommons.org/licenses/by/4.0/) (CC BY 4.0) | the data: `cases/`, `predictions/`, `results/` and `params*.json` here, and `raw/` and `tables/` in the archive |
| Apache License 2.0, see `LICENSE` | everything else: the code and the guides |

The full text of CC BY 4.0 is at https://creativecommons.org/licenses/by/4.0/legalcode. `CITATION.cff` says how to cite this work.
