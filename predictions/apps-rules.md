# Rules for the three real applications on AWS

Written before the calibration that counts, and pushed before it starts. The rules in `aws-rules.md` hold here too, except where this file says otherwise. The settings and predictions are made by `apps.py`, and are pushed before the first outcome run.

## Order of work

1. Calibration, `cases/apps-calibration.json`, 120 runs. Every client machine runs each application three times against a large backlog with a limit of ten minutes. The two database applications open a new connection every 500 orders, or every 300 orders with line items, because the speed differs from one connection to the next. The first 500 records of each consumer are left out, and the first 20 on each connection. The time to the first batch after a stop is measured at 10 lengths of stop, 3 runs each.
2. `apps.py plan` turns these times into settings and predictions by the rules in its code. Limits, batches, rates and lengths of the disturbance follow from each machine's own calibration. In the notification application the outside service sets the speed, so all machines share one setting.
3. Settings and predictions are pushed.
4. Every machine does one control run of each application. Then come 170 outcome runs, mixed in random order.

## What counts as agreement

- Orders and notifications: at least 9 of 10 runs end as predicted.
- Orders with many line items: the number of recoveries lies inside the 95% range of the prediction, and recovery at the largest backlog is at least 30 points below recovery at the smallest. The largest backlog with the guard: at least 9 of 10 recover.
- A case that misses is reported as a miss. The settings are not changed after the first outcome run.

## How long each run is watched

The time is counted from the end of the disturbance: when the lock is released, or when the killed process is started again.

- Orders: 60 times the poll limit.
- Notifications: 100 seconds.
- Line items: 600 seconds. A run ends earlier, and counts as stuck, once no progress has been saved for 65 seconds, which is more than 20 poll limits.
- A run that has not worked off its backlog when the time is over counts as stuck.

## When a machine is not used

- In its control run of an application, the time for the records after the first 500 is more than 5% outside the range that this machine's calibrated connections would take for the same records.
- If three machines or more drop out this way, everything starts again from the calibration, and the results say so.
- Settings are valid only for the machines they were measured on, and the runner refuses any others. If the machines are gone before all runs are done, the missing runs need new machines, a new calibration and new predictions, pushed first.

## Databases

Each client has its own PostgreSQL 17 machine in its own zone, with default settings, and a standby in another zone that confirms every commit.

## Where this differs from the plan of 22 December

1. Trials on a small set of AWS machines came before these rules, to find faults in the code and the setup. They are not evidence and are not counted. All their runs are kept, and `results/apps-trials.md` lists them, what was changed after each one, why, and what they cost.
2. The setup and the calibration were changed after trials. In the second trial the database was in another zone than its client. The time per line item then differed by about a third between connections (0.38 against 0.52 ms), so a calibration did not hold for later runs. The database now sits in the client's zone, each machine is calibrated by itself, and it opens many connections during the calibration. The simulation draws the speed of each consumer from these.
3. An order in the third application now has a median of 20 line items instead of 6, and at most 1,200 instead of 400, so that writing the rows, and not the network, makes up most of its time.
