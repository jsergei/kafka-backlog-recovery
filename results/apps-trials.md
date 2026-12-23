# Trials of the three applications

These trials ran on AWS before the rules in `predictions/apps-rules.md` were final. They were made to find faults in the code and the setup. They are not evidence, and no table of the paper counts them. All runs are kept: `apps-trial1`, `apps-trial2-calibration` and `apps-trial2` in `cases/`, `predictions/` and `results/`, with their raw logs in the archive. The code commit of each run is in its result line. Trial 2 ran from a temporary copy that added only its own case files to commit 74d8a2e, so the later commit names in its lines are not in this repository.

| Trial | 22 December, Pacific | Machines | Runs | Cost |
|---|---|---|---|---|
| 1. Do the two database applications work? | 3:34 to 3:49 PM | 7 | 5 | about $0.16 |
| 2. All three, from calibration to outcome | 3:50 to 4:16 PM | 7 | 16 + 28 | $0.28 |

Costs are at list price, before tax and small network charges. The laptop trial of the notification application (3 runs) is not kept: it only showed that the code runs.

## What was changed, and why

After trial 1 (database in the client's own zone, no standby):

- The database moved to the next zone, so that each call crosses a real network.
- Every machine got a control run of each application, checked against its own calibration.
- The rule that at least 9 of 10 runs must end as predicted was put into the code. It was already in the plan.

After trial 2:

- **What was wrong.** The time per line item changed from one database connection to the next. On one client it was 0.38 to 0.39 ms in some runs and 0.51 to 0.53 ms in others, and in two runs it changed in the middle. The settings came from one calibration run per machine and one shared mean, so they did not hold for later runs. In the line item application, 1 of 2, 2 of 2 and 2 of 2 runs recovered, where the predicted rates were 97%, 73% and 26%. Two runs per case are too few to compare with these rates. The reason for the change was the time per record, not these outcomes.
- The database moved back into the client's zone. A standby in the next zone now confirms every commit.
- Each application is calibrated three times on every machine, with new connections, instead of once.
- Limits, batches, rates and lengths follow from each machine's own calibration, not from the mean of all machines. The simulation draws the speed of each connection from the measured ones.
- An order in the line item application has a median of 20 line items instead of 6, and at most 1,200 instead of 400. Writing the rows then makes up most of its time.
- The runner refuses settings that were calibrated on other machines.

The predictions of the other cases of trial 2 agreed with all 16 runs.
