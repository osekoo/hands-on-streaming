# Streaming — Student Lab Guide

**Real-Time Data Processing with Apache Kafka & Spark**  
Companion to Streaming v1.0 | Platform v1.0.0 release candidate | English edition

## Before the first lab

Install Docker Engine or Docker Desktop with Compose v2, Git (or extract the project archive), and a text editor. Use Linux containers on Windows with WSL2. Bash is required for the automated integration script. No host Java, Scala or Python runtime is required. Allow approximately 8 GB RAM for local work and 16 GB for the cluster; these are planning estimates. Check Apple Silicon image compatibility before class. The first build needs internet access.

Run commands from the repository root. On Git Bash, `export MSYS_NO_PATHCONV=1` prevents rewriting container paths. Use single-line commands in PowerShell. Keep only one Spark example running at once. Stop it with Ctrl+C (then `:quit` if necessary). Use fresh run IDs for independent experiments, but reuse the same ID and checkpoint for recovery. Never use `down -v` unless you intend to delete persistent lab data. Local and cluster environments cannot run together because host ports overlap.

```sh
docker version
docker compose version
docker compose config --quiet
docker compose up -d
docker compose ps -a
docker compose build client
```

Verify Kafka is healthy, the topic initializer exits successfully, and the UI is accessible at http://localhost:8080 (or the instructor's configured port). If not, inspect `docker compose logs kafka-ui` and `docker compose port kafka-ui 8080`. Keep the interface local; credentials and plaintext listeners are for teaching only.

## Lab 01 — Kafka fundamentals

**Goal:** explain topics, partitions, offsets, delivery and consumer groups using retail orders.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic orders
docker compose run --rm client python -m kafka.producer --count 10
docker compose run --rm client python -m kafka.consumer --group student-smoke --count 10
```

1. Record the number of partitions and replication factor. Inspect a JSON event and identify its key, timestamp, partition and offset.
2. Start a producer with `--count 0` in another terminal. Start two consumers with `--group parallel-lab` (choose a fresh group name). Add a third and a fourth. Record assignments after each rebalance.
3. Stop a consumer while the producer continues. Inspect lag and restart it using the same group. Compare with a new group.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group parallel-lab
```

4. Stop clients, run `docker compose down` then `docker compose up -d`. Check retained records.

**Submit:** topic description, sample event, assignment table, lag observations. Explain why key-based partitioning does not imply one store per partition, and why persistence is not high availability.

## Lab 02 — Spark foundation

**Goal:** read Kafka, parse typed JSON, filter paid orders, and calculate revenue.

```sh
docker compose --profile spark up -d --build
docker compose exec spark /opt/spark/bin/spark-submit --version
docker compose exec spark bash /opt/lab/examples/run.sh raw
```

In another terminal produce 10 orders as in Lab 01. Inspect http://localhost:4040 while the query runs. Stop the query, repeat with `paid`, then `revenue` replacing `raw` in the launcher. Produce additional events as needed. Read `01_raw_orders.scala`, `02_paid_orders.scala` and `03_revenue.scala`.

**Tasks:** identify native Kafka metadata; explain why the payload must be cast to string; list validation predicates; calculate cumulative paid revenue from the observed input in cents; compare console output; stop and restart `revenue` with the same checkpoint and observe progress. Explain Append versus Complete mode, and why `startingOffsets` does not reset an existing checkpoint. Earlier retained events may be included; do not assume a fresh topic.

**Submit:** code annotations, input/output evidence, calculations and a checkpoint recovery explanation.

## Lab 03 — Advanced stream processing

**Goal:** reason about event time, watermarks, state, duplicate events and stream joins.

Start Spark as in Lab 02. If upgrading, run `docker compose run --rm topics`. Use the following two-terminal pattern, replacing EXAMPLE, RUN, SCENARIO and STAGE with the values in the table. Run each stage separately. Wait for its nonempty batch and watermark progress before the next stage.

```sh
docker compose exec spark bash /opt/lab/examples/run.sh EXAMPLE RUN
docker compose run --rm client python -m kafka.scenario_producer --scenario SCENARIO --run RUN --stage STAGE
```

| Experiment | EXAMPLE | RUN | SCENARIO | STAGE sequence |
|---|---|---|---|---|
| 03A Event time | event-time | clock1 | windows | 1 |
| 03B Tumbling | tumbling | tum1 | windows | 1–5 |
| 03C Sliding | sliding | slide1 | windows | 1–2 |
| 03D Append | finalized | final1 | windows | 1–5 |
| 03E Dedup | dedup | dedup1 | dedup | 1–2 |
| 03F Join | join | join1 | join | 1–2 |
| 03G Recovery | recovery | recovery1 | recovery | 1, stop/restart, 2 |

Choose fresh IDs if repeating these experiments. Fixture timestamps are fixed UTC values, not the wall clock.

### Predict before running

| Windows stage | Event time | Store | Amount (cents) |
|---|---|---|---:|
| 1 | 10:01 and 10:04 | A | 12000 + 5000 |
| 2 | 10:02 | A | 3000 |
| 3 | 10:16 | B | 9000 |
| 4 | 10:03 | A | 7000 |
| 5 | 10:17 | B | 1000 |

For 03B and 03D, wait for the watermark to reach 10:11 and be applied before sending stage 4. Use five-minute tumbling windows and a five-minute watermark delay. For 03C, use a five-minute window sliding every two minutes. For 03E and 03F, inspect `kafka/scenarios.py` to derive the inputs. For 03G, stop after stage 1 commits and restart with the identical command before stage 2.

**Tasks:** compare event and processing timestamps; draw the windows and predict their revenue after each stage; list overlapping window memberships; explain which rows Append and Update emit; inspect `numRowsDroppedByWatermark` and state rows; identify duplicate IDs and predict dedup output; derive join matches using the five-minute bound; compare checkpoint recovery with a new run.

**Submit:** prediction table, observed results, screenshots and explanation of any differences. Do not sum overlapping window totals as if they were unique sales.

## Lab 04 — Streaming sinks

**Goal:** compare persistence, output modes and delivery guarantees.

```sh
docker compose --profile spark --profile storage up -d --build
docker compose exec postgres pg_isready -U retail -d retail
```

If using an existing volume, apply the schema after PostgreSQL is healthy:

```sh
docker compose exec postgres psql -U retail -d retail -f /docker-entrypoint-initdb.d/01-init.sql
```

Use the two-terminal pattern from Lab 03. Run `parquet file1` with windows stages 1–3; wait for the watermark to finalize the first window before stopping. Run `parquet-read file1` to inspect persisted rows. Run `kafka-sink kafka1` with windows stages 1–2; inspect `revenue-updates` using Kafbat UI or the consumer with `--topic revenue-updates --group revenue-reader-1`. Explain the meaning of a snapshot key and why values must not be added together.

Run `postgres db1` with windows stages 1–3. After each stage query:

```sh
docker compose exec postgres psql -U retail -d retail -c "SELECT store_id,window_start,revenue_cents,order_count FROM revenue_windows WHERE run_id='db1' ORDER BY window_start,store_id;"
```

Inspect `processed_batches` for the same run ID. Read `13_postgres.scala` and explain the transaction boundary. Stop PostgreSQL while db1 is running, publish stage 5, wait for Spark to fail, then restart PostgreSQL and wait for readiness. Restart the same Spark query without resending the fixture. Compare SQL before and after.

For a separate run `replay1`, start `docker compose exec -e LAB_FAIL_AFTER_COMMIT=1 spark bash /opt/lab/examples/run.sh postgres replay1`. Publish windows stage 1, inspect SQL after the injected failure, restart without the flag and inspect SQL again. Publish stage 2 once. Explain why the batch marker and UPSERT belong in the same transaction.

**Submit:** sink comparison table, SQL evidence, failure logs and a discussion of driver-side collection, checkpoint identity and source duplicates.

## Lab 05 — Distributed architecture

**Goal:** examine replication, quorum, task scheduling and recovery. Use the local alternative if resources are insufficient, and discuss the distributed design.

```sh
docker compose down
docker compose -f compose.cluster.yaml --profile cluster up -d --build
docker compose -f compose.cluster.yaml --profile cluster ps -a
```

Use `docker compose -f compose.cluster.yaml` instead of `docker compose` for subsequent commands in this lab. Inspect the Kafka UI, Spark Master (8081), Worker UIs (8082/8083), and application UI (4040).

1. Describe the orders topic and metadata quorum with `kafka-topics.sh --describe --topic orders` and `kafka-metadata-quorum.sh --bootstrap-server kafka:29092 describe --status` via `exec kafka /opt/kafka/bin/...`. Record leaders, replicas and ISR.
2. Repeat the consumer group experiment with three then four members. Produce 60 events (`--count 60 --interval 0.2`). Explain idle members.
3. Confirm all replicas are in sync. Stop `kafka2`, inspect leaders/ISR, try producing 10 records with `run --rm --no-deps client python -m kafka.producer --count 10`. Restart kafka2 and wait for ISR recovery. Do not stop a second broker.
4. Run `exec spark bash /opt/lab/examples/run.sh parallelism`. Inspect tasks, partitions, cores and executor placement. Distinguish Kafka partitions from Spark partitions.
5. Run `recovery cluster1` and send recovery stage 1. Stop `spark-worker-2`, then send stage 2. Inspect execution; if the query fails, restart with the same checkpoint. Restore the worker.

**Submit:** cluster diagram, topic descriptions before/after failure, consumer assignments, Spark UI evidence and limits of single-host fault tolerance.

## Lab 06 — Final project

**Goal:** build and demonstrate a reliable end-to-end retail pipeline. Use the supplied reference application to understand the workflow, then extend it independently.

Stop the cluster before starting local mode. Run `bash scripts/integration.sh local` (or `cluster` with local stopped). Inspect the script and explain its assertions. Do not present its expected values as measurements unless you actually ran it. For manual experiments use the `final` launcher, fresh run IDs, the `final` fixture stages and `LAB_AVAILABLE_NOW=1`; see `labs/06-final-project.md` for command syntax. Preserve checkpoints and database state together.

### Assignment

- Produce keyed Kafka events with an explicit schema and confirmed delivery. Demonstrate consumer groups.
- Validate and filter paid orders in Spark; implement five-minute event-time aggregation and demonstrate watermark behavior. Justify the deduplication strategy.
- Persist revenue in PostgreSQL with idempotent writes. Add Parquet or Kafka as an independent output query with a separate checkpoint. Explain why writes are not atomic across sinks.
- Demonstrate a post-commit replay and one additional outage. Assert exact SQL results. Create at least one new failure or late-event fixture.
- Record monitoring measurements and explain resource, retention and recovery trade-offs.

### Submission and assessment

Submit code and pinned dependencies, Compose files, reproducible README, architecture diagram, test logs, SQL assertions and a concise engineering report. Be prepared to explain your implementation and demonstrate recovery live. Assessment categories: ingestion, processing, reliability, architecture and documentation (20 points total). Do not include credentials or unrelated personal data in submissions.

## Reference material

- Streaming v1.0 course slides
- Apache Spark 3.5.8 Structured Streaming guide: https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html
- Kafka 4.0 documentation: https://kafka.apache.org/40/
- PostgreSQL 16 INSERT reference: https://www.postgresql.org/docs/16/sql-insert.html

This guide is based on the supplied v0.6.0 repository. The instructor reports successful tests on their PC; other OS/architecture combinations require local verification. The source repository's detailed lab notes include expected results and should be treated as reference material after attempting the exercises.
