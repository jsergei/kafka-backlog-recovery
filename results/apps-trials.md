# Trials of the three applications

These trials ran on AWS before the rules in `predictions/apps-rules.md` were final. They were made to find faults in the code and the setup. They are not evidence, and no table of the paper counts them. All runs are kept, in blocks whose names start with `apps-trial1`, `apps-trial2` and so on, in `cases/`, `predictions/` and `results/`, with their raw logs in the archive. The code commit of each run is in its result line. Trials 2 and later ran from temporary copies that added only their own case files to a commit of this repository: 74d8a2e for trial 2, b54a9a3 for trial 3 and 0862329 for trial 4. The commit names in their lines are those of the copies and are not in this repository.

| Trial | 22 December, Pacific | Machines | Runs | Cost |
|---|---|---|---|---|
| 1. Do the two database applications work? | 3:34 to 3:49 PM | 7 | 5 | about $0.16 |
| 2. All three, from calibration to outcome | 3:50 to 4:16 PM | 7 | 16 + 28 | $0.28 |
| 3. The same with the database beside its client and a standby | 4:19 to 4:48 PM | 9 | 28 + 11 + 2 | $0.39 |
| 4. With the calibration on many connections | 4:48 to 5:21 PM | 15 | 46 + 34 | $0.75 |

Costs are at list price, before tax and small network charges. The laptop trial of the notification application (3 runs) is not kept: it only showed that the code runs.

## What was changed, and why

### After trial 1 (database in the client's own zone, no standby)

- The database moved to the next zone, so that each call crosses a real network.
- Every machine got a control run of each application, checked against its own calibration.
- The rule that at least 9 of 10 runs must end as predicted was put into the code. It was already in the plan.

### After trial 2

- **What was wrong.** The time per line item changed from one database connection to the next. On one client it was 0.38 to 0.39 ms in some runs and 0.51 to 0.53 ms in others, and in two runs it changed in the middle. The settings came from one calibration run per machine and one shared mean, so they did not hold for later runs. In the line item application, 1 of 2, 2 of 2 and 2 of 2 runs recovered, where the predicted rates were 97%, 73% and 26%. Two runs per case are too few to compare with these rates. The reason for the change was the time per record, not these outcomes.
- The database moved back into the client's zone. A standby in the next zone now confirms every commit.
- Each application is calibrated three times on every machine, with new connections, instead of once.
- Limits, batches, rates and lengths follow from each machine's own calibration, not from the mean of all machines. The simulation draws the speed of each connection from the measured ones.
- An order in the line item application has a median of 20 line items instead of 6, and at most 1,200 instead of 400. Writing the rows then makes up most of its time.
- The runner refuses settings that were calibrated on other machines.

The predictions of the other cases of trial 2 agreed with all 16 runs.

### After trial 3

- **What was wrong.** Both control runs of the line item application were 10% slower than the calibration for the same orders, on two machines at almost the same time. By the rule of that time one of the two machines was not used.
- **The cause.** PostgreSQL's automatic cleanup was the first suspect, because it ran at about those moments. Two extra runs, `apps-trial3-cleanup`, tested this on the idle machine with the cleanup on and off. It takes less than 0.1 seconds and makes no difference. These runs also show that the speed hardly changes within a run of two and a half minutes. It changes between runs, each of which opens new connections. Three calibration runs per machine were therefore too few to see how much connections differ.
- The trial was stopped after 11 of its 39 runs, because its calibration method was being replaced. Six of the 11 were control runs. The other five were predicted to recover and did. The reason for the change was the time per record, not an outcome.
- The calibration now opens a new database connection every 500 orders, or every 300 orders with line items. That gives about 50 connections or more on every machine. The simulation draws the speed of each consumer from them.
- A control run is now compared with the calibrated time for exactly the same records. The machine is not used if the control is more than 5% outside the range of its calibrated connections. Before, the limit was 10% off the mean.
- Kafka 4.1.1 is no longer installed for the applications, which do not use it. Its download delayed a trial by four minutes.

### After trial 4

- All 12 control runs passed the new rule.
- The speed of the 57 connections of a machine differed by up to 18% from its mean in the line item application, and by up to 9% in the orders application.
- All 14 runs of the orders and notification cases ended as predicted. In the line item application 2 of 2, 0 of 2 and 1 of 2 runs recovered at the three backlogs, where 96%, 75% and 59% were predicted, and 2 of 2 with the guard. Two runs are too few to judge a rate.
- **One change.** The batch of the line item application could not be larger than 500 records, and the fastest machine reached that. The cap is gone, so that every machine's batch fits the limit 97 times in 100, as the plan says.
- **Known before the counted runs, and not changed.** Connections of different speed make recovery less dependent on the backlog. With the calibration of trial 4 and no cap, the model expects about 95%, 76% and 59%. The rule asks for a gap of at least 30 points between the smallest and the largest backlog. If the model is right, 30 runs per case show such a gap about 8 times in 10, so the rule can be missed by chance.

The setup, the rules and the code are fixed from here on. The settings and predictions still follow from the counted calibration.
