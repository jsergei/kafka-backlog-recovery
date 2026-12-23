# Rules for the round built from public reports, on AWS

Written before the calibration that counts, and pushed before the first counted run. The rules in `aws-rules.md` hold here too, except where this file says otherwise. Settings and predictions are made by `reports.py` and are pushed before the first counted run.

## What is tested

Kafka 4.3.2 with its default consumer settings (500 records, 5-minute limit, 3 s heartbeat, 45 s session, range assignor) unless a case says otherwise. The slow work is real: PostgreSQL lookups that can't use an index, followed by one row written.

- **p1, slow records after downtime.** Three consumers, three partitions, 0.75 s per record, 50% load. All consumers are killed. When the group has noticed, the records of the whole downtime are sent at once and the consumers start again, 10 s apart. One case starts them together.
- **p2, one stuck partition.** Three consumers, six partitions, 10% load, 0.75 s per record. 300 or 800 records land on one partition.
- **p3, a deployment that slows every record.** 20 consumers, 40 partitions, 10 s session, automatic saving, one 32-core database for all. A rolling restart, one consumer every 20 s and each down for 10 s, brings in a third lookup. The lag alert is taken to fire 10 minutes after the deployment starts. The group grows to 40 consumers 10 minutes after the alert. In the strong case the reported mitigation comes 45 minutes after the alert: 50 records, a 30-minute limit, static membership and the cooperative assignor.

## What is assumed

No report states these values: 0.75 s per record in p1 and p2; the times, the partitions and the database size in p3; the loads; the numbers of consumers in p1 and p2; the spike sizes; the 10 s between starts; the pace of the rolling restart; and the 10 minutes from the deployment to the alert.

The two times of p3 were chosen from the model, because it gives opposite outcomes for them. With 1.0 s per record the group stays stuck. With 0.65 s it recovers once it has 40 consumers. So p3 tests the model with the settings and the order of events of a published incident. It does not show that the incident happened this way. The mild case first had 0.7 s. That was too close to the edge: in the simulation 9% of runs got stuck if everything was 3% slower, and 26% at 5% slower. So 0.65 s was picked to be clear of it. This was decided before the calibration.

## Order of work

1. **Table sizes.** A first run on every machine with guessed sizes shows how fast its database reads. From this each machine gets its own table sizes.
2. **Calibration.** The time per record is measured on every machine with the full number of consumers: three on the small machines, 20 and 40 on the large ones. If a time is more than 5% away from the plan, steps 1 and 2 are repeated on that set of machines. If a record in the strong case takes more than 1.29 s with 40 consumers, they can't keep up, and p3 stops and is reported.
3. `reports.py plan` simulates every case 1,000 times, p3 400 times, with the measured times, and again with everything 5% faster and 5% slower. Cases, settings and predictions are pushed.
4. Every machine does one control run. If its mean time per record is more than 5% away from the calibration, the machine is not used. Then come 130 runs: 10 of each case. On each kind of machine the longest cases come first and the order is random otherwise.

## What counts as what

- **Stuck, p1 and p2:** three full batches in a row of one partition fail to save. The run ends there.
- **Recovered, p1 and p2:** the lag is back under 10 s of arrivals. A run that does neither within 90 minutes is open.
- **Stuck, p3:** between 15 and 45 minutes after the alert fewer than one full batch in ten is saved, and the lag has grown: its mean over minutes 40 to 45 is above its mean over minutes 15 to 20.
- **Stable, p3 after the mitigation:** no change of the group in the last 15 minutes before minute 90, and falling lag: its mean over minutes 85 to 90 is below its mean over minutes 75 to 80, or it is under 20 s of arrivals.
- **The guard, p3:** no consumer is removed at any time, and the mean lag of minutes 40 to 45 is below that of minutes 15 to 20. Means are used because 40 consumers save their progress in large jumps.
- With automatic saving a batch counts as saved if the broker holds its position 3 s after the batch ended.

## What counts as agreement

- If the simulation gives an outcome in at least 95% or at most 5% of its runs, at most one of the 10 runs may end otherwise.
- If it gives a share in between, the count must lie inside the middle 95% of the binomial distribution for 10 runs.
- The strong case of p3 needs at least 95% "stuck" in the simulation with the measured times. If it has less, p3 does not start.
- If the simulation puts the mild case above 5% "stuck", this is noted with the predictions before the runs start.
- A case that misses is reported as a miss. No setting changes after the first counted run, and no run is added.
- In p2 the time that the other partitions lose is measured and reported, not predicted.

## Machines

One cluster of three brokers, which wait 3 s for more members before a new group starts (`group.initial.rebalance.delay.ms`, Kafka's default). All earlier rounds had set this to 0. Each run has a client machine and a PostgreSQL 17 machine of its own in the same zone: 2 cores (m7g.large) and 4 cores (c7g.xlarge) for p1 and p2, 8 cores (c7g.2xlarge) and 32 cores (c7g.8xlarge) for p3. PostgreSQL has its default settings and a quarter of the memory as its cache. A lookup uses one core, and there is no standby.
