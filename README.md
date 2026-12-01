# Hands-on Streaming — v1.0.0 release candidate

**Real-Time Retail Analytics | Apache Kafka & Spark Structured Streaming**

[Student Lab Guide](docs/student-lab-guide.md) · [Changelog](CHANGELOG.md) · [Release checklist](RELEASE.md)

> The instructor reported successful local testing of v0.6.0, including Kafka UI after troubleshooting. The exact local fix and full test logs were not supplied. This candidate adds configurable UI binding and must be retested before tagging v1.0.0.

Real-time retail analytics. All runtime components are containerized. No local Java, Scala or Python installation is required. Install Docker Engine/Desktop with Compose v2; use Git or extract the archive. Run commands from this directory. Windows users should use Linux containers (WSL2 backend). Apple Silicon image compatibility must be checked locally.

## Start

```sh
docker compose config
docker compose up -d
docker compose ps -a
docker compose logs topics
```

The `topics` service should exit with code 0 after creating `orders` (3 partitions, replication factor 1). Open http://localhost:8080 for Kafbat UI. The first run downloads images. Build the optional client image:

```sh
docker compose build client
```

## Produce and consume

```sh
docker compose run --rm client python -m kafka.producer --count 10 --interval 0.2
docker compose run --rm client python -m kafka.consumer --group retail-lab --count 10
```

On a fresh topic, expect ten delivery confirmations and ten consumed records. On repeat runs, existing offsets and retained records affect which records are consumed. For live streaming use `--count 0` and stop with Ctrl+C. See `labs/01-kafka.md` for experiments.

## Network

Containers use `kafka:29092`; host clients use `localhost:9092`. The controller listener is internal at 29093. UI defaults to host port 8080 on loopback. Copy `.env.example` to `.env` to change `KAFKA_UI_PORT`; set `KAFKA_UI_BIND=0.0.0.0` only on a trusted network if needed. Recreate the UI with `docker compose up -d --force-recreate kafka-ui`. Other published ports bind to loopback; plaintext is for local education only. One broker does not provide replication-based high availability.

## Stop / reset

`docker compose down` preserves Kafka records. `docker compose down -v` permanently deletes the lab data and offsets. Only reset when intended.

## Validation status

Python syntax and event-contract unit tests can be checked without Docker. Compose YAML was parsed; Docker runtime, image pulls, broker startup and integration tests require a Docker host. Phase 1 Kafka services remain available; Multi-broker topology is available in Phase 5; PostgreSQL is now available through the storage profile.

## References

- https://hub.docker.com/r/apache/kafka
- https://ui.docs.kafbat.io/

## Phase 2 — Spark Foundation

Spark 3.5.8 / Scala 2.12 / Java 17 in Docker, using the matching Kafka connector. Build and start with:

```sh
docker compose --profile spark build spark
docker compose --profile spark up -d
```

Run the examples individually with `docker compose exec spark bash /opt/lab/examples/run.sh raw` (or `paid`, `revenue`). Spark UI: http://localhost:4040 while a query is running. See [Lab 02](labs/02-spark.md). The existing Kafka workflow is unchanged. Spark runtime and integration are not tested on a Docker host in this release. Spark version: https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html

## Phase 3 — Advanced Stream Processing (v0.3.0)

Read [Lab 03](labs/03-advanced-streaming.md) for seven staged exercises: event time, tumbling/sliding windows, finalized windows, deduplication, stream joins and checkpoint recovery. New isolated topics `orders-lab` and `payments-lab` carry deterministic fixtures. Use unique run IDs for each exercise. The Docker images and Spark version are unchanged. No new host runtime is required.

```sh
docker compose --profile spark up -d --build
docker compose build client
docker compose exec spark bash /opt/lab/examples/run.sh tumbling tum1
```

In a second terminal:

```sh
docker compose run --rm client python -m kafka.scenario_producer --scenario windows --run tum1 --stage 1
```

Follow the lab before sending the remaining stages. Expected results are analytical; Docker and Scala runtime validation is pending. Python fixture tests can be run with `python -m unittest discover -s tests` if Python is available, or using the container with a bind mount for tests.

## Phase 4 — Streaming Sinks (v0.4.0)

See [Lab 04](labs/04-streaming-sinks.md) for Parquet, Kafka and PostgreSQL sinks, transactional batch replay and outage recovery. PostgreSQL 16.8 and JDBC 42.7.5 are pinned for the lab.

```sh
docker compose --profile spark --profile storage up -d --build
docker compose exec spark bash /opt/lab/examples/run.sh postgres db1
```

Use a separate terminal to publish fixtures. The output topic is `revenue-updates`; file output and database data have named volumes. Keep the run ID, checkpoint and destination together on recovery. Do not run multiple Spark examples concurrently. Docker runtime and Scala compilation remain unverified.

## Phase 5 — Distributed architecture (v0.5.0)

The original `compose.yaml` remains the lightweight environment for phases 1–4. The separate `compose.cluster.yaml` defines an isolated three-broker KRaft cluster and optional Spark Standalone workers. Stop the local environment before switching. Run `docker compose -f compose.cluster.yaml --profile cluster up -d --build` from the repository root. All existing examples use the same launcher; it selects the master from `SPARK_MASTER_URL`. To include PostgreSQL, add `--profile storage`. See [Lab 05](labs/05-distributed-architecture.md) for commands, expected observations and failure exercises. Runtime validation is required before classroom use.


## Phase 6 — Reliability and Final Project (v0.6.0)

See [Lab 06](labs/06-final-project.md) for the reference application, automated integration test, monitoring guide, project requirements and 20-point rubric. The final application validates Kafka events and assigns event-time windows with Spark, then atomically deduplicates orders and increments revenue in PostgreSQL. Earlier watermark, Parquet and Kafka examples remain independent. Run the full integration scenario with `bash scripts/integration.sh local` (or `cluster` after stopping the local stack). No host Python or JVM is required. Bash and Docker Compose are required for the automated test; manual PowerShell-compatible commands are in Lab 06.

Expected total: EUR 290 across four distinct paid orders. The integration script deliberately injects a post-commit failure, replays the same checkpoint, and resends duplicate events. It checks SQL results after each stage. The script is supplied but has not been executed against Docker in the authoring environment. Eleven Python fixture and static configuration tests pass; Scala compilation, actual Docker image pulls, integration and OS/architecture compatibility remain to be verified before classroom deployment.
