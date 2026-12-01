# Lab 02 — Kafka to Spark Structured Streaming

## Objectives
Read Kafka records, parse JSON using a schema, validate business fields, filter paid orders, and compute cumulative revenue by store. Run one Spark query at a time to avoid sharing port 4040 or checkpoints.

## Setup
From the repository root:

```sh
docker compose --profile spark build spark
docker compose --profile spark up -d
docker compose build client
```

The Spark build requires internet access to download Maven dependencies. The runtime uses the cached connector jars. Verify the runtime:

```sh
docker compose exec spark /opt/spark/bin/spark-submit --version
```

## Experiment 1 — Raw records
Terminal A:

```sh
docker compose exec spark bash /opt/lab/examples/run.sh raw
```

Terminal B:

```sh
docker compose run --rm client python -m kafka.producer --count 10
```

Expect key, JSON payload, partition and offset. Existing retained records may also appear on the first run. Open http://localhost:4040 while the query is running. Stop the query with Ctrl+C before the next experiment.

## Experiment 2 — Typed paid orders

```sh
docker compose exec spark bash /opt/lab/examples/run.sh paid
```

Only valid PAID records appear. CANCELLED records, null fields and invalid amounts are filtered. This is a basic validation filter, not a full JSON Schema validator or a dead-letter pipeline.

## Experiment 3 — Stateful revenue

```sh
docker compose exec spark bash /opt/lab/examples/run.sh revenue
```

Complete mode prints all store totals each trigger. Revenue is stored in integer cents. Compare the results to PAID events retained in Kafka; duplicates are not removed yet. These are cumulative, not windowed, totals.

## Experiment 4 — Recovery
Stop and restart the revenue query using the same command. Produce more events. The checkpoint preserves offsets and aggregation state; startingOffsets applies only to a new query. Console output is for debugging, not an exactly-once durable sink.

## Assessment
- Explain why the Kafka value is cast to string.
- Explain why streaming inference is avoided.
- Explain the difference between append and complete modes.
- Explain why each query needs its own checkpoint.

## Reset
Stop queries before clearing state. `docker compose down` preserves volumes. `docker compose down -v` deletes Kafka records AND Spark checkpoints; use only for an intentional full reset.
