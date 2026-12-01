# Lab 06 — Reliability and Final Project

## Learning objectives

Build an end-to-end pipeline; distinguish source replay from duplicate business events; validate a database sink; investigate latency, offsets and failure recovery; explain trade-offs in a distributed design.

## Reference application

The `final` example reads `orders-lab` from Kafka, parses the explicit JSON schema, filters invalid or unpaid orders, assigns five-minute UTC event-time windows, then commits order identities and revenue increments in one PostgreSQL transaction. Each new order contributes once per run ID. A duplicate order ID has no effect (first accepted payload wins; corrections/refunds are not modeled). The event ledger is durable and unbounded; this is a different design from the bounded Spark watermark examples in Lab 03. Old valid events can update older windows. The reference implementation deliberately uses driver-side JDBC and small batches (10,000 Kafka offsets per trigger); it is not a scalable production sink. It does not write atomically to multiple sinks.

## 06A–06C — Start and verify

Run from the repository root. Stop any other Spark examples first. To switch from the cluster, stop it with `docker compose -f compose.cluster.yaml down` (no `-v`).

```sh
docker compose --profile spark --profile storage up -d --build
docker compose build client
docker compose exec postgres psql -X -v ON_ERROR_STOP=1 -U retail -d retail -f /docker-entrypoint-initdb.d/02-final.sql
```

Wait for PostgreSQL to be healthy before the migration. The migration is safe to rerun, including with pre-existing volumes. On Git Bash for Windows, set `MSYS_NO_PATHCONV=1` before commands containing container paths. The following commands are also suitable as single-line commands in PowerShell.

Choose a fresh run ID (replace `capstone1` if repeating a new experiment). Publish the first stage:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario final --run capstone1 --stage 1
docker compose exec -T -e LAB_AVAILABLE_NOW=1 -e LAB_FAIL_AFTER_COMMIT=1 spark bash /opt/lab/examples/run.sh final capstone1
```

The application is expected to fail **after** database commit. Confirm the `FINAL_INJECTED_POST_COMMIT_FAILURE` message. `AvailableNow` processes the currently available backlog and exits, avoiding a timed guess about batch boundaries. Restart with the same checkpoint and no failure flag:

```sh
docker compose exec -T -e LAB_AVAILABLE_NOW=1 spark bash /opt/lab/examples/run.sh final capstone1
```

Expected: `FINAL_SUCCESS`; the first window still has 17,000 cents and two orders. Publish stage 2 and process it, then repeat both commands to demonstrate business-event deduplication beyond Spark's batch replay protection:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario final --run capstone1 --stage 2
docker compose exec -T -e LAB_AVAILABLE_NOW=1 spark bash /opt/lab/examples/run.sh final capstone1
```

Inspect the results:

```sh
docker compose exec postgres psql -U retail -d retail
```

```sql
SET TIME ZONE 'UTC';
SELECT store_id, window_start, revenue_cents, order_count
FROM final_revenue WHERE run_id = 'capstone1' ORDER BY store_id, window_start;
SELECT count(*) FROM final_orders WHERE run_id = 'capstone1';
```

| Stage | A, 10:00–10:05 | B, 10:15–10:20 | Accepted orders |
|---|---:|---:|---:|
| After injected failure | 17000 | — | 2 |
| After checkpoint restart | 17000 | — | 2 |
| After stage 2 | 20000 | 9000 | 4 |
| After stage 2 repeated | 20000 | 9000 | 4 |

Total = 29,000 cents (€290). Stage 2 includes a duplicate, an out-of-order order, a new store, a cancelled order and an invalid negative amount. Invalid orders are filtered, not sent to a dead-letter topic in the reference implementation.

For continuous operation, use `docker compose exec spark bash /opt/lab/examples/run.sh final capstone1` without `LAB_AVAILABLE_NOW`. Publish additional distinct orders in a separate terminal. The fixture producer only repeats its predefined IDs; extend it to generate fresh events. Stop with Ctrl+C. Never run two queries against the same checkpoint. Preserve the checkpoint and database together; do not delete one independently. The order ledger makes business-event replay harmless even if a new checkpoint is necessary, but Kafka retention limits replayable input.

## 06D — Automated integration test

```sh
bash scripts/integration.sh local
```

Or stop the local stack and run:

```sh
bash scripts/integration.sh cluster
```

Use Bash on Linux/macOS/WSL or Git Bash on Windows with Docker available. The test creates a unique run ID, starts services, migrates the database, checks the injected exception, restarts the query, publishes a second stage twice and asserts exact SQL totals and ledger counts at each step. It exits nonzero if a command or assertion fails. It leaves services and test records available for inspection. `INTEGRATION PASS` is evidence of a successful run, not a result claimed by the supplied archive. Image builds and Spark startup can take time; stop and inspect logs if a process hangs. Do not use destructive volume reset on shared environments.

## 06E — Monitoring and troubleshooting

| Signal | Where | What to investigate |
|---|---|---|
| Partition leader and ISR | Kafka UI, localhost:8080 | Replica health, unavailable leaders |
| Consumer group lag | Kafka UI | Python consumer lag; Spark tracks progress in checkpoints, not committed group offsets |
| Source start/end/latest offsets | Spark UI, localhost:4040 | Backlog per partition and rate of progress |
| Input and processed rows per second | Spark UI, Structured Streaming tab | Throughput, sustained backlog, trigger duration |
| Tasks and executors | Spark UI / Master UI localhost:8081 in cluster mode | Skew, failures, limited cores |
| JDBC failure | Spark console, PostgreSQL logs | Connection, transaction rollback, replay |

Useful commands: `docker compose ps -a`, `docker compose logs kafka`, `docker compose logs postgres`. For cluster mode use `-f compose.cluster.yaml`. Spark UI is available during a running query; use continuous mode for observation. Checkpoint recovery does not imply zero downtime. Compare event-time freshness and processing duration; record the actual measurements rather than invented benchmarks.

## 06F — Assessed student project

### Brief

Design a streaming analytics application for a retail network. Deliver an executable Docker Compose project and a short engineering report. Use the reference schema and deterministic scenarios; create at least one extra failure or late-event fixture. Explain which guarantees apply at each boundary.

### Requirements

1. Produce keyed Kafka events with explicit schema and delivery confirmation; demonstrate consumer groups and partition assignment.
2. Implement validation, paid-order filtering and a five-minute event-time aggregation in Spark. Demonstrate watermark behavior with staged fixtures. Choose and justify a bounded deduplication strategy or a durable event ledger.
3. Persist revenue in PostgreSQL using an idempotent transaction. Add either Parquet finalized windows or Kafka revenue updates as an independent query; use a separate checkpoint and explain the lack of cross-sink atomicity.
4. Demonstrate at least one post-commit replay and one additional failure (database unavailable, broker failure or worker failure). Verify exact output using automated assertions.
5. Inspect monitoring metrics and explain resource, retention and recovery trade-offs. The distributed profile is recommended; students with limited RAM may use the local environment and explain the cluster design.

### Deliverables

- Source code, pinned dependencies and README with reproducible startup, testing and cleanup commands.
- Architecture diagram showing producers, topics, processing, sinks and checkpoints.
- Integration test logs and SQL assertions; evidence of the failure and successful recovery.
- A concise report explaining event time, state, deduplication, delivery guarantees, monitoring and known limitations.

### Grading (20 points)

| Criterion | Points | Full-credit evidence |
|---|---:|---|
| Ingestion | 5 | Reproducible Kafka deployment, explicit schema/key, confirmed delivery and partition/group demonstration |
| Processing | 6 | Correct validation and totals, window/watermark experiment, justified deduplication and correct output mode |
| Reliability | 5 | Transactional sink, deterministic replay/failure tests and exact SQL assertions |
| Architecture and design | 4 | Clear diagram, reproducible documentation, measured monitoring and explicit trade-offs |

For each criterion award proportional partial credit for demonstrated requirements; no credit for unsubstantiated test claims. Require students to explain their own code during the demo.

## References

- https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html
- https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html
- https://www.postgresql.org/docs/16/sql-insert.html
