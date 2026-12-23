# Trials before the round from public reports

Not evidence. They came before the calibration that counts, to find faults in the code and the setup. All their runs are kept in the blocks `reports-trial...`.

| Trial, 22 December 2026 | Runs | What it showed, and what was changed |
|---|---|---|
| Laptop, short times | 7 | The simulation did not match a deployment. It slowed every consumer once the first was replaced, and let idle consumers poll only once a second. Both were corrected before any AWS run. These logs were not kept. |
| 1, start | 0 | The runner found no work for the new kinds of machines. |
| 1 | 13 | Calibrated times came out within 1% of the plan. Deployment runs ended as soon as the lag was low; now they are watched to the end. The brokers did not wait for more members of a new group, a setting taken over from the earlier rounds; now it is Kafka's default of 3 s. It is chance which partition a consumer reads first; the simulation had a fixed order. "Falling lag" is now judged by five-minute means, because progress is saved in large jumps. |
| 2 | 2 | A deployment with short limits ended early again: automatic saving gives no answer, and this was counted as three failed saves in a row. A deployment is now always watched to the end. |
| 3 | 2 | The whole deployment at a tenth of the real limits and batches: 126 consumers removed, against 132 to 175 in the simulation, and the lag 5% to 20% below the simulated one until the mitigation and falling after it. Nothing was changed after this trial. |

The trials cost about $1.15 at list price.

The result line of the deployment in trial 1 was worked out again from its raw logs on 23 December, because the way of judging the lag had changed after that trial.
