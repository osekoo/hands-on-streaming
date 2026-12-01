# Lab 05 — Distributed architecture

## Objectives

Observe partition assignment, replication, controller quorum, executor placement and recovery. The cluster uses three combined Kafka broker/controllers (KRaft static quorum) and a Spark Standalone master with two workers. This is a single-host teaching simulation, not production HA.

## 05A — Start the cluster

Stop the previous single-broker stack first (preserves its volumes):

```sh
docker compose down
docker compose -f compose.cluster.yaml --profile cluster up -d --build
docker compose -f compose.cluster.yaml --profile cluster ps -a
```

Wait for the `topics` service to exit with code 0 and for two workers to register at http://localhost:8081. Kafka UI: http://localhost:8080. Worker UIs: http://localhost:8082 and http://localhost:8083. Application UI: http://localhost:4040 while the driver is running. The master URL is `spark://spark-master:7077` inside Docker. Host Kafka endpoints are localhost:9092, localhost:9093 and localhost:9094; container endpoints use port 29092 on each broker.

Allow about 8–10 GB of Docker memory on a 16 GB computer; actual usage varies. On smaller computers start Kafka only (omit `--profile cluster`) or use the original compose.yaml. No local Java/Scala/Python installation is required. First build needs network access. Ports bind to loopback, but plaintext and no authentication are used inside Docker.

## 05B — Replication and ISR

```sh
docker compose -f compose.cluster.yaml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic orders
docker compose -f compose.cluster.yaml exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka:29092 describe --status
```

Expected: three partitions, replication factor 3, each partition with a leader and three in-sync replicas once healthy. Controller quorum has three voters. The exact leader placement varies. `min.insync.replicas=2` and producer `acks=all` require at least two ISR for acknowledged writes.

## 05C — Consumer group parallelism

In three terminals execute the same command (use a fresh group name for a fresh experiment):

```sh
docker compose -f compose.cluster.yaml run --rm client python -m kafka.consumer --group cluster-lab
```

Produce events from another terminal:

```sh
docker compose -f compose.cluster.yaml run --rm client python -m kafka.producer --count 60 --interval 0.2
```

Inspect group membership and lag:

```sh
docker compose -f compose.cluster.yaml exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group cluster-lab --members --verbose
```

Add a fourth consumer: with three partitions at least one member has no assignment after rebalancing. Stop one consumer and observe reassignment. Store keys can hash to the same partition: do not assume one store per partition or equal message volume. Stop all consumers before moving on.

## 05D — Broker failure

With all three brokers healthy and all replicas in sync, stop one broker:

```sh
docker compose -f compose.cluster.yaml stop kafka2
docker compose -f compose.cluster.yaml exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic orders
docker compose -f compose.cluster.yaml run --rm --no-deps client python -m kafka.producer --count 10
```

Wait for election and ISR adjustment. Expected: remaining two controllers retain quorum; partitions with failed leaders elect new leaders; writes can succeed with two ISR. A second broker loss would remove quorum and violate the intended write availability conditions; do not stop a second broker during this exercise. Restart and wait for all replicas to rejoin:

```sh
docker compose -f compose.cluster.yaml start kafka2
```

## 05E — Spark executors and partitioning

```sh
docker compose -f compose.cluster.yaml exec spark bash /opt/lab/examples/run.sh parallelism
```

Inspect the master UI and application UI. Expected: master URL `spark://spark-master:7077`, up to four executor cores across two workers; the example processes one million rows in 12 input partitions. Executor availability may change while registering. Distinguish Kafka partitions, Spark input partitions, shuffle partitions (configured as 3 in the launcher) and worker cores. Exit the shell before starting another query.

## 05F — Distributed streaming

```sh
docker compose -f compose.cluster.yaml exec spark bash /opt/lab/examples/run.sh recovery cluster1
```

In another terminal:

```sh
docker compose -f compose.cluster.yaml run --rm client python -m kafka.scenario_producer --scenario recovery --run cluster1 --stage 1
```

Observe the result and the streaming progress in Spark UI. Stop worker 2 with `docker compose -f compose.cluster.yaml stop spark-worker-2`, then send stage 2 using the same producer command with `--stage 2`. Expected cumulative revenue for Store A: 20000 cents across three orders. Observe executor loss, task retries and eventual processing if resources remain; if the query fails, restart it with the same run ID and checkpoint. Restore the worker using `docker compose -f compose.cluster.yaml start spark-worker-2`. Use worker 2 for the stop command: `docker compose -f compose.cluster.yaml stop spark-worker-2`. A single master and driver are not highly available. A shared Docker volume provides same-path checkpoint/output access across these containers only; use a distributed filesystem/object store suitable for Spark in real multi-host deployments.

## Cleanup

```sh
docker compose -f compose.cluster.yaml --profile cluster --profile storage down
```

This preserves cluster volumes. Never add `-v` unless you intend to erase the lab's data and checkpoints. Local and cluster Compose projects have separate volumes and cannot run simultaneously because their host ports overlap.

## Questions

1. Why does a fourth consumer remain idle?
2. Why can one broker fail but two cannot in this setup?
3. Does a Kafka replica increase read parallelism in the standard consumer model?
4. How do Spark task retries differ from driver recovery?
5. What would need to change to deploy this architecture across physical hosts?

Reference: https://spark.apache.org/docs/3.5.8/spark-standalone.html ; https://kafka.apache.org/40/operations/kraft/
