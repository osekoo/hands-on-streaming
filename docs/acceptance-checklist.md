# Hands-on Streaming — Acceptance checklist (v0.6.0)

Status: release candidate; Docker runtime validation pending.

## Prerequisites
Docker Desktop with Linux containers and WSL 2 integration on Windows, or Docker Engine with Compose v2 on Linux. On macOS use Docker Desktop. Use Bash (WSL, macOS, Linux or Git Bash) for the integration script. Run from the extracted `hands-on-streaming` directory. No host JVM or Python is required for the labs. Allow network access for image pulls and Maven dependencies during builds.

## 1. Local smoke test
```bash
docker version
docker compose version
docker compose config --quiet
docker compose up -d
docker compose ps -a
docker compose build client
docker compose run --rm client python -m kafka.producer --count 10 --interval 0.2
docker compose run --rm client python -m kafka.consumer --group acceptance-smoke --count 10
```
- [ ] Kafka healthy; topics service exits with code 0.
- [ ] Kafbat UI opens at http://localhost:8080; orders topic has three partitions.
- [ ] Ten delivery confirmations; consumer reads ten records. On reused data, choose a fresh group and inspect offsets; consumed records need not be the newly published ten.

## 2. Spark smoke test
```bash
docker compose --profile spark up -d --build
docker compose exec spark /opt/spark/bin/spark-submit --version
docker compose exec spark bash /opt/lab/examples/run.sh raw
```
In another terminal publish ten orders using the producer command above. Inspect the console and http://localhost:4040. Stop the shell/query before running another example.
- [ ] Spark 3.5.8, Scala 2.12, Java 17.
- [ ] Kafka source starts; records appear; no compilation or connector error.
- [ ] Execute paid and revenue examples using the same launcher.

## 3. End-to-end acceptance
```bash
bash scripts/integration.sh local
```
- [ ] Expected injected post-commit failure observed.
- [ ] After replay: Store A 17000 cents, two orders.
- [ ] After stage 2: Store A 20000 cents, Store B 9000 cents, four orders.
- [ ] Repeated stage 2 leaves totals unchanged.
- [ ] `INTEGRATION PASS` and exit status 0.

## 4. Remaining lab coverage
- [ ] Follow labs/03-advanced-streaming.md: event time, tumbling, sliding, finalized windows, deduplication, joins and checkpoint recovery.
- [ ] Follow labs/04-streaming-sinks.md: Parquet readback, Kafka output, PostgreSQL, replay and database outage.
- [ ] Stop queries and local services before switching: `docker compose --profile spark --profile storage down`.
- [ ] Run `bash scripts/integration.sh cluster`.
- [ ] Follow labs/05-distributed-architecture.md: replicas/ISR, consumer rebalance, broker failure, task distribution, worker failure.
- [ ] Verify Windows x86-64, macOS Apple Silicon and Linux where available; record actual hardware and architecture.

## 5. Diagnostics
```bash
docker compose ps -a
docker compose logs --tail=100 kafka kafka-ui topics
docker compose --profile spark --profile storage logs --tail=100 spark postgres
```
For cluster mode use `docker compose -f compose.cluster.yaml --profile cluster --profile storage` instead. Capture build or foreground Spark output separately; `docker compose logs spark` does not capture all `exec` output. Record exact failing command, host OS, CPU architecture, Docker version and complete relevant error. Remove secrets before sharing logs. Never use `down -v` unless intentionally deleting lab data.

## Release gate
Publish v1.0.0 only after local and cluster integration pass, all advertised labs are verified, and any platform-specific limitations are documented. Update the slides against the validated commands and versions. Record date, tester, OS, architecture, result and evidence for each check.
