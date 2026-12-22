# Rules for the last round on AWS

Written and pushed before the first run of the round. The predictions are in `aws2.json`, made by `predict.py` from `cases/aws2.json` and `params-aws.json`. The three applications get their own files later, before their own runs.

## What counts

- Only runs on AWS support conclusions. Runs on the laptop were exploratory: the model and the hypotheses were formed there.
- The number of runs of every case is fixed in `cases/aws2.json`. None is added after results are seen, and every finished run is reported.
- A case predicted to recover between 5% and 95% of the time gets 30 runs. The four newer-protocol cases with uneven times get 30 runs or 5 by this rule, for each client by its own prediction.
- If the machines are removed before a case has all its runs, the case is reported as incomplete until the missing runs are done on a later set of machines. It is never taken beyond its fixed number. Each result names its set of machines (`machines_started`).
- A run that fails for a technical reason, with no outcome, is tried again up to twice with the same seed. Each failure is kept in a list.
- Before anything else each client machine does one control run per kind. If the work in it is off by more than 5%, the machine is not used, and `results/dropped_blocks.md` says so.
- Cases are mixed in random order and each client machine does one run at a time, with a new topic and a new consumer group. The machine is recorded with each run.

## Inputs of the model

They are measured first, by the rules in `aws_params.py`, which were written before the measurement. They are inputs, not evidence.

## Pooling

- Each AWS round is always shown by itself. Runs of two rounds are added up only when every setting that can change the outcome is the same, and also the Kafka client, the broker version and the machine type.
- The client with the fix for KAFKA-21808 and the released 4.3.2 client are never added up. Neither are ARM and x86 machines.
- Where the rule allows it, the runs are pooled whether or not the two rounds agree. Fisher's exact test between the rounds is printed beside the pooled rate.
- `aws_tables.py` applies this rule. It was written before the round and printed the tables of the first round.

## Where this differs from the plan of 22 December

1. Kafka 4.1.1 is not on the laptop, so its cases had no trial there.
2. The number of runs of the newer-protocol cases with uneven times follows from the predictions, so the total was only known once those were made.
3. The inputs take 16 runs for the removal slack, not 12, because Kafka 4.1.1 gets its own, and 8 runs for the start-up time.
4. The pause lengths of the steady cases follow from the inputs measured on AWS. They can differ slightly from the first AWS round, and then the two are not pooled.
5. The Kafka 4.1.1 brokers run beside the 4.3.2 brokers on the same machines. To check that neither disturbs the other, every ARM client does a control run on both versions. These should stay in the range of the first AWS round's control runs, where 4.3.2 ran alone. The load of every machine is recorded every 4 minutes.
6. The x86 machines use the inputs measured on the ARM machines. The input runs ran on ARM only.
7. The runs at the real five-minute limit start first, because each takes about 45 minutes. All others are in random order.
