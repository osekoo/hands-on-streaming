# Lab 04 — Streaming sinks

## Objectives
Persist finalized revenue windows in Parquet, publish changing revenue snapshots to Kafka, and implement transactional PostgreSQL writes. Use one Spark query at a time (port 4040). Run all commands from the repository root. No host Python or Java is required.

## Setup

```sh
docker compose --profile spark --profile storage up -d --build
docker compose build client
docker compose ps -a
docker compose exec postgres pg_isready -U retail -d retail
```

Wait until Kafka and PostgreSQL are healthy and `topics` exits successfully. If upgrading from an existing project, run `docker compose run --rm topics` to ensure the new topic exists. PostgreSQL initialization scripts run only on a fresh volume; if needed apply the schema explicitly:

```sh
docker compose exec postgres psql -U retail -d retail -f /docker-entrypoint-initdb.d/01-init.sql
```

## 04A — Parquet (append)

Terminal 1:

```sh
docker compose exec spark bash /opt/lab/examples/run.sh parquet file1
```

Terminal 2:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run file1 --stage 1
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run file1 --stage 2
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run file1 --stage 3
```

Run each command separately; wait for the corresponding nonempty micro-batch to finish in Spark UI before sending the next stage. Wait until the watermark reaches 10:11 and a subsequent batch finalizes the first window. Stop the query with Ctrl+C, then inspect:

```sh
docker compose exec spark bash /opt/lab/examples/run.sh parquet-read file1
```

Expected: A, 10:00–10:05 UTC, 20000 cents, 3 orders. B's 10:15 window is still open. Data and `_spark_metadata` reside in the named output volume. Preserve both the output directory and checkpoint on restart. Never reuse a run ID for a different experiment. If no files are present, check the watermark and wait for finalization before stopping.

## 04B — Kafka (update)

```sh
docker compose exec spark bash /opt/lab/examples/run.sh kafka-sink kafka1
```

In another terminal send windows stages 1 and 2 with `--run kafka1`, waiting for each batch. Observe `revenue-updates` in Kafbat UI or:

```sh
docker compose run --rm client python -m kafka.consumer --topic revenue-updates --group revenue-reader-1
```

Filter by run_id kafka1. Expected snapshots for A: 17000 then 20000 cents (2 then 3 orders), assuming separate batches. Each key identifies a run/store/window. Values replace earlier snapshots; never sum snapshots. Kafka sink may publish duplicates on retry (at-least-once); the key alone does not deduplicate messages. Stop the consumer and Spark before the next lab.

## 04C — PostgreSQL (update)

```sh
docker compose exec spark bash /opt/lab/examples/run.sh postgres db1
```

Send stage 1 with `--run db1`:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run db1 --stage 1
```

Wait for commit; query SQL:

```sh
docker compose exec postgres psql -U retail -d retail -c "SELECT store_id, window_start, revenue_cents, order_count FROM revenue_windows WHERE run_id='db1' ORDER BY window_start,store_id;"
```

Expected A = 17000 cents, 2 orders. Send stage 2, then repeat SQL: A = 20000 cents, 3 orders, still one row. Send stage 3: B = 9000 cents, 1 order. The table is a current snapshot, not an append-only event log.

## 04D — Idempotency

`foreachBatch` can replay a batch. The implementation collects the small batch on the driver, inserts a `(run_id,batch_id)` marker and upserts absolute totals in the same PostgreSQL transaction. A replay finds the marker and skips the database effects. The full batch is consumed even on replay for stateful queries. A run ID identifies one query/checkpoint lineage; never delete only the checkpoint and reuse that run ID. A new lineage requires a fresh run ID. This does not deduplicate duplicate source orders; see Lab 03E.

Inspect the ledger:

```sh
docker compose exec postgres psql -U retail -d retail -c "SELECT * FROM processed_batches WHERE run_id='db1' ORDER BY batch_id;"
```

A controlled stop/restart demonstrates recovery but does not necessarily force a replay after commit. To demonstrate that exact failure window, set `LAB_FAIL_AFTER_COMMIT=1` for a fresh run and restart without it (see 04E). The fault hook fires only on a nonempty newly committed batch.

## 04E — Recovery

With db1 running, stop PostgreSQL, send stage 4 or 5 (stage 5 is preferable because its window is open), and wait for the query to fail. Restart PostgreSQL and wait for readiness:

```sh
docker compose stop postgres
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run db1 --stage 5
docker compose start postgres
docker compose exec postgres pg_isready -U retail -d retail
```

Do not restart PostgreSQL until the query has actually failed. Exit the failed shell if necessary and restart `run.sh postgres db1` with the same checkpoint. Expected B = 10000 cents, 2 orders if stage 3 previously ran. A remains 20000. Do not resend any fixture stage. If a different failure occurs, inspect logs and diagnose before restarting.

For a deterministic commit-before-checkpoint failure, stop db1 and use a new run:

```sh
docker compose exec -e LAB_FAIL_AFTER_COMMIT=1 spark bash /opt/lab/examples/run.sh postgres replay1
```

Send windows stage 1 with `--run replay1`. After the injected failure, verify A=17000 and 2 orders in SQL (substitute replay1 for db1 above). Restart without the fault variable:

```sh
docker compose exec spark bash /opt/lab/examples/run.sh postgres replay1
```

Observe `new=0` for the replayed batch; verify the same totals and a single ledger row for that batch. Send stage 2 once; expected A=20000. No manual offset changes are needed.

## Discussion
Why is the file sink append-only? Why does Kafka use update snapshots? Why must a batch marker and upsert share a transaction? What changes for distributed JDBC writes? Why is a driver-side collect unsuitable for large batches? How would you handle source duplicates and permanent deduplication?

References: https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html ; https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html ; https://www.postgresql.org/docs/16/sql-insert.html

All results are expected, not runtime-verified in this release. Local credentials and plaintext listeners are for teaching only.
