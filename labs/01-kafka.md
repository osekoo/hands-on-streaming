# Lab 01 — Kafka fundamentals

## A. Inspect the topic

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic orders
```

Expected: three partitions and one replica per partition. Inspect messages in Kafbat UI.

## B. Observe live events

Run the producer with `--count 0` in one terminal and the consumer with `--group live-lab` in another. Compare keys, partition IDs and offsets. A stable key maps to the same partition with the same partitioner and partition count; different keys may share a partition.

## C. Consumer groups

Start two consumers using `--group parallel-lab`, while the producer is running. Inspect partition assignments and group lag in the UI. Start a third, then a fourth; at most three members receive partitions. Stop one consumer and observe rebalancing. Try a different group ID to replay retained events independently.

## D. Inspect offsets

```sh
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group parallel-lab
```

Compare current offset and log end offset. Stop the consumer while producing, then restart it with the same group ID. Observe lag decreasing. Explicit commit after processing gives at-least-once behavior, not exactly-once external effects.

## E. Persistence

Stop the producer and consumer, run `docker compose down`, then `docker compose up -d`. Verify retained messages in the UI. Explain why this is persistence, not high availability.

## Deliverables

Topic description, sample event, partition/offset observations, consumer group assignment and explanation of lag and recovery.
