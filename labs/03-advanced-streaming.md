# Lab 03 — Advanced Stream Processing

## Objectives
Distinguish event and processing time; implement tumbling/sliding windows, watermark-based state eviction, bounded deduplication, time-constrained stream joins and checkpoint recovery. All times below are UTC; amounts are integer cents.

## Setup

```sh
docker compose --profile spark up -d --build
docker compose build client
docker compose ps -a
```

The topic initializer creates `orders`, `orders-lab` and `payments-lab`. Existing Kafka data and Phase 2 examples are preserved. If upgrading a running environment, run `docker compose run --rm topics` to explicitly initialize the new topics. Use two terminals. In terminal A run a Spark example; in terminal B publish fixture stages. Start with a **new run ID** for every experiment; the same ID must be passed to both commands. Each query has a separate checkpoint. For recovery only, intentionally reuse the same run ID and query. Do not run multiple Spark shells at once (UI port 4040).

Wait until the query starts before publishing. After each stage, verify the corresponding nonempty batch in the console or Spark UI (http://localhost:4040). For watermark experiments, also wait until the displayed event-time watermark reaches the stated boundary before publishing the next stage. Do not send all stages at once; the point is to control micro-batch boundaries. Fixture records have fixed historical timestamps, not the wall clock. Use a fresh ID if you accidentally publish a stage twice. Stop with Ctrl+C; if the shell stays open, use `:quit`.

## 03A — Event time and processing time

Terminal A:

```sh
docker compose exec spark bash /opt/lab/examples/run.sh event-time clock1
```

Terminal B:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run clock1 --stage 1
```

Observe `event_time`, `processing_time`, `delay_seconds`. Event time is supplied by the application; processing time is the time Spark evaluates the batch. The delay is deliberately artificial, and can be negative if source clocks are ahead. Compare with a processing-time window as an exercise.

## 03B — Tumbling windows and late events (Update)

Terminal A:

```sh
docker compose exec spark bash /opt/lab/examples/run.sh tumbling tum1
```

Terminal B: run each command separately, waiting for the previous stage to be processed.

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run tum1 --stage 1
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run tum1 --stage 2
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run tum1 --stage 3
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run tum1 --stage 4
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run tum1 --stage 5
```

| Stage | Event time | Store | Amount | Expected observation |
|---|---|---|---:|---|
| 1 | 10:01, 10:04 | A | 12000 + 5000 | [10:00,10:05): 17000 |
| 2 | 10:02 | A | 3000 | out of order, accepted: 20000 |
| 3 | 10:16 | B | 9000 | watermark advances toward 10:11 |
| 4 | 10:03 | A | 7000 | old window is closed; no update expected |
| 5 | 10:17 | B | 1000 | [10:15,10:20): 10000 |

A watermark is based on observed event time, not wall-clock time. Spark may apply an updated watermark in a subsequent micro-batch. Inspect the UI before stage 4. The five-minute delay guarantees sufficiently recent events are not dropped due to lateness; older events are not guaranteed to be processed. Examine `numRowsDroppedByWatermark` and state-store row counts in query progress. Update mode shows changed rows only, not the entire result table.

## 03C — Sliding windows

```sh
docker compose exec spark bash /opt/lab/examples/run.sh sliding slide1
```

In terminal B publish windows stages 1 and 2 with `--run slide1` instead of `tum1`. A five-minute window slides every two minutes. A 10:01 order belongs to windows starting 09:58 and 10:00 (not 09:56). A 10:04 order belongs to windows starting 10:00, 10:02 and 10:04. Do not sum all window totals: overlapping windows double count events by design. Inspect window boundaries (start inclusive, end exclusive).

## 03D — Finalized windows (Append)

```sh
docker compose exec spark bash /opt/lab/examples/run.sh finalized final1
```

Repeat windows stages 1–5 with `--run final1`. Expect no final A window initially. After stage 3 advances the watermark and Spark applies it, expect the final A window to emit 20000 cents and count 3. Stage 5 can help trigger another batch if necessary. Stage 4 must only be sent after the watermark has advanced. B's later window remains open until event time advances sufficiently. Complete mode would preserve all aggregate state instead of allowing eviction; compare with Phase 2 revenue.

## 03E — Bounded deduplication

Terminal A:

```sh
docker compose exec spark bash /opt/lab/examples/run.sh dedup dedup1
```

Terminal B:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario dedup --run dedup1 --stage 1
docker compose run --rm client python -m kafka.scenario_producer --scenario dedup --run dedup1 --stage 2
```

Four input records, three distinct IDs; the second occurrence of order 1 has a changed timestamp and should be suppressed within the watermark bound. This is not permanent global deduplication. The lab uses Spark 3.5's `dropDuplicatesWithinWatermark`; the delay must cover expected timestamp differences between duplicate records. Compare stateful deduplication with Kafka producer idempotence (different problem). The dedup query is separate from window aggregation to avoid unsupported or subtle combinations of stateful operators in Spark 3.5.

## 03F — Stream-to-stream join

Terminal A:

```sh
docker compose exec spark bash /opt/lab/examples/run.sh join join1
```

Terminal B:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario join --run join1 --stage 1
docker compose run --rm client python -m kafka.scenario_producer --scenario join --run join1 --stage 2
```

The second stream contains payment confirmations for paid orders. Match order ID and amount, and payment time within [order time, order time + 5 minutes]. Expect matches for orders 1 and 3 only; order 2's payment is outside the interval. A payment may arrive before its order; both are streaming inputs. Both sides have watermarks, with Spark's default minimum global watermark policy. This is an inner join, not a payment reconciliation report; unmatched rows are not emitted. Real systems also need payment deduplication and refund handling.

## 03G — Checkpoint recovery

Terminal A:

```sh
docker compose exec spark bash /opt/lab/examples/run.sh recovery recovery1
```

Terminal B:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario recovery --run recovery1 --stage 1
```

Wait until the complete result shows A=17000 and count=2. Stop the query after its batch has committed. Restart terminal A with the identical command, then publish stage 2:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario recovery --run recovery1 --stage 2
```

Expected A=20000, count=3. Spark resumes source offsets and aggregation state from its named-volume checkpoint. `startingOffsets=earliest` applies only to new queries. This demonstrates state recovery after a controlled stop, not exactly-once external writes or broker failure. Console output is for debugging only. Do not reuse the checkpoint with changed query logic. The cumulative aggregation intentionally has no time-based state eviction.

## Assessment
Explain why stage 2 is accepted but stage 4 is not expected to update the closed window; predict sliding window memberships; explain why a watermark cannot eliminate duplicates forever; identify the join's time bound; demonstrate recovery with the same checkpoint. Submit console/UI evidence and an explanation of each result.

## References
- https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html
- https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html

All expected results are analytical predictions until verified on a Docker host.
