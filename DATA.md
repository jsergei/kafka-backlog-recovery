# The data

Code, raw logs and tables are archived together at https://doi.org/10.5281/zenodo.25588780.

Raw logs of every run, the results worked out from them, and one command that goes from the first to the second:

    tar xzf code.tar.gz && cd code && ./raw_data.py rebuild ..

It checks every file against `SHA256SUMS`, rebuilds each result line from its raw logs, repeats the predictions, and prints
every table into `tables/`. It needs only Python 3 and stops with an error if anything differs from the saved results.

## Which data support the paper

| Data | Runs of | Use |
|---|---|---|
| `aws` | first round, 22 December 2026 | evidence |
| `aws2` | second round | evidence |
| `apps` | application runs, with three applications | evidence |
| `reports` | round from public reports: whole groups at Kafka's default five minutes | evidence |
| `aws-inputs`, `apps-calibration`, `reports-sizing`, `reports-calibration` | measurements that the predictions need | inputs, not outcomes |
| `apps-trial...`, `reports-trial...` | trials on AWS, made to find faults | not counted |
| all others | one laptop | exploratory: the hypotheses and the model were formed on these |

The rules of the second round, on run counts and pooling, are in `predictions/aws-rules.md`. Those of the application runs are in `predictions/apps-rules.md`. Those of the round from public reports are in `predictions/reports-rules.md`.

`README.md` says how the software, the runs and the analysis were made, and what part AI had in them. It also explains the names of the rounds, the groups A to J and other terms used in the files.

## Files

| File | Holds |
|---|---|
| `raw/BLOCK.tar.gz` | one folder per run, named `CASE-REPEAT`; for AWS also the brokers' logs, `machine-load.jsonl`, and `failed-tries.jsonl` if there were any |
| `code/cases/BLOCK.json` | the settings of every case and its fixed number of runs |
| `code/predictions/BLOCK.json` | the prediction for every case, committed before the block ran (`three-after-runs.json` is an explanation written after the runs, and says so) |
| `code/params*.json` | the measured inputs of the model |
| `code/results/BLOCK.jsonl` | one line per run |
| `code/results/BLOCK.environment.json` | machines, software versions, checksums of the Kafka client libraries, code version |
| `code/results/apps-trials.md` | the trials of the applications (blocks `apps-trial...`), which are not evidence, and what changed after them |
| `code/results/reports-trials.md` | the same for the round from public reports (blocks `reports-trial...`) |
| `code/results/dropped_blocks.md` | what was left out by the control-run rule |
| `SHA256SUMS` | checksum of every file |

Addresses inside the test network were replaced by `host-1`, `host-2` and so on. Nothing else in the logs was changed.
A try that failed for a technical reason has no outcome and no result line. Such tries are listed in `failed-tries.jsonl` of their block.

## One run: `raw/BLOCK/CASE-REPEAT/`

| File | Holds |
|---|---|
| `case.json` | every setting, and the seed |
| `run.json` | Kafka version of the brokers and of the client, code version (from 22 December, 2:50 PM Pacific) |
| `events-M.jsonl` | what consumer M did, one event per line |
| `result.json` | what the test runner saw |
| `app-M.log`, `runner.log` | log output of the consumer and of the test runner, with Kafka's own messages |

All times are milliseconds since 1970 (UTC) unless a name says otherwise.

### `events-M.jsonl`

Every event has `e` (its kind) and `t` (its time).

| `e` | Fields |
|---|---|
| `start` | `member`, `start_no` (1, then 2 after a restart), `client_version`, `client_commit`, `java`, `consumer_settings` |
| `holds` | the partitions held have changed: `count`, `member_id`, `partitions` |
| `got` | a batch was received: `batch` (its number), `polled_at` (when poll() was called), `size` |
| `batch` | a batch was worked through, see below |
| `checked` | the saved position was read back: `batch`, `moved` (true if it covers this batch) |
| `async_result` | answer to an asynchronous save: `batch`, `result` |
| `assigned`, `revoked`, `lost` | calls of the rebalance listener, in cases that have one |
| `command`, `resumed`, `hung`, `stopped`, `crashed` | the disturbance as the consumer saw it, and how the process ended |

| Field of `batch` | Meaning |
|---|---|
| `polled_at`, `got_at` | when poll() was called and when it returned |
| `size`, `handled`, `cut` | records received, records worked through, and whether the guard ended the batch early |
| `planned_ms`, `work_ms` | time the work should take, and time it took |
| `save_from`, `save_to`, `save_result` | start, end and result of the save: `ok`, `none`, or the name of the error |
| `assigned_at_save` | partitions held when the save began |
| `first`, `next` | per partition, the first offset of the batch and the offset to save |
| `record_ms` | time of each record, when times vary; measured, not planned, for the applications |
| `refused`, `line_items` | applications only: answers "429" so far, and line items of each order |

### `result.json`

| Field | Meaning |
|---|---|
| `topic`, `started`, `ended`, `sent`, `max_send_late_ms`, `errors` | the run itself; the largest delay of a record against its schedule |
| `disturbed_at`, `observed_from` | when the disturbance began, and when it ended and the observation began |
| `lag` | about once a second: seconds since `observed_from`, records waiting |
| `positions` | the same times: saved offset and end offset of each partition |
| `recovered_after_s` | seconds until fewer records waited than arrive in one second; absent if that never happened |
| `stopped_early` | the run ended because nothing was saved for `stall_s` seconds |
| `assignor`, `members` | groups only: members in the order of their ids with their partitions, just before the disturbance |
| `locked_at`, `unlocked_at` | applications only: the table lock |

In the round from public reports the lag counts as recovered when it is under `recovered_lag_s` seconds of arrivals, and `result.json` also has:

| Field | Meaning |
|---|---|
| `actions` | every `kill`, `stop`, `stopped`, `killed` (after the 30 s grace period), `start`, `spike`, `deployed`, `fix` and `fixed`, with its time `t` and the consumer |
| `group_empty_after_s`, `sent_at_once` | seconds until the brokers had noticed the kill, and the records of the downtime sent then |
| `gave_up_after_s` | when one partition had failed to save three full batches in a row |

## One result line: `results/BLOCK.jsonl`

| Field | Meaning |
|---|---|
| `id`, `repeat`, `seed`, `case` | which run, and all its settings |
| `kafka`, `client`, `code` | broker version, client if it is another one, code version |
| `machine`, `machine_type`, `zone`, `machines_started` | AWS only: where it ran, and which set of machines |
| `outcome` | `recovered`, `stuck`, `control`, or for a worker that hangs `noticed` and `unnoticed` |
| `first_batch`, `largest_of_first_3` | records in the first batch after the disturbance, and in the largest of the first three |
| `batches`, `lost` | batches after the disturbance, and those whose records were delivered again or whose progress was not saved |
| `lost_with_error`, `lost_but_save_returned_ok` | the lost ones, by what the save returned |
| `over_limit`, `over_limit_but_saved`, `lost_under_limit` | batches against the poll limit |
| `noticed_after_limit_ms` | how long after the poll limit the client noticed, for each removal |
| `rejoin_ms` | median time from a lost save to the next batch |
| `work_over_plan_share` | how far the work was off its plan; the control-run rule uses it |
| `stopped_place` | groups only: place of the stopped member in the order of ids, from 0 |
| `assignment_changes` | seconds, member, event, partitions; the first 60 |
| `batch_log` | seconds, records, records handled, ms from poll to save, ms of work, save result, saved or not, partitions held; the first 400 batches of 5 records or more, and every lost one |

The settings in `case` are explained beside their defaults in `code/run_cases.py`.

Result lines of the round from public reports have these fields besides the first four above, `recovered_after_s`, and the ones named for its `result.json`:

| Field | Meaning |
|---|---|
| `outcome` | `recovered`, `stuck`, `open` (neither within the time), `not stuck` (p3), or `control` |
| `removed_at_s` | seconds at which a consumer noticed that it had passed the poll limit |
| `holds_changed_at_s` | seconds at which a consumer's partitions changed |
| `record_ms_mean`, `records` | mean measured time per record, and how many records it covers |
| `full_batches`, `full_batches_saved` | p3: full batches that ended between 15 and 45 minutes after the alert, and those saved |
| `lag_15`, `lag_45`, `lag_75`, `lag_90` | p3: mean records waiting over minutes 15 to 20, 40 to 45, 75 to 80 and 85 to 90 after the alert |
| `rebalances_last_15`, `stable` | p3 strong case: changes of the group after minute 75, and the verdict |
| `others_most_waiting`, `others_behind_s` | p2: the most records waiting on one of the other partitions, and seconds in which one of them had more than 60 s of arrivals waiting |
| `lost` | batches not saved. Not meaningful with automatic saving (p3 without the guard): it saves every 5 s at most, so a small batch often counts as lost here although it is saved a moment later. The verdicts use full batches only |
| `batch_log` | seconds at the end, consumer, records, records handled, seconds of work, saved or not, partitions; batches of 50 records or more and every lost one, the first 1,500 |

## Licenses

The data are under the [Creative Commons Attribution 4.0 International](https://creativecommons.org/licenses/by/4.0/) license (CC BY 4.0). These are `raw/` and `tables/`, and in the code archive `cases/`, `predictions/`, `results/` and `params*.json`.
Everything else, which is the code and the guides, is under the Apache License 2.0. Its text is in the file `LICENSE` of the code archive.
