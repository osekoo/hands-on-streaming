"""Publish one fixture stage. Wait for Spark before publishing the next."""
import argparse
import json
import os
from confluent_kafka import Producer
from kafka.scenarios import fixtures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True)
    parser.add_argument("--scenario", required=True, choices=["windows", "dedup", "join", "recovery", "final"])
    parser.add_argument("--stage", required=True, type=int)
    args = parser.parse_args()
    try:
        rows = fixtures(args.run, args.scenario, args.stage)
    except (KeyError, ValueError) as exc:
        parser.error(f"Invalid scenario stage or run: {exc}")
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                         "enable.idempotence": True, "acks": "all", "message.timeout.ms": 30000})
    failures = []
    def delivered(err, msg):
        if err:
            failures.append(str(err))
        else:
            print(f"Delivered {msg.topic()} partition={msg.partition()} offset={msg.offset()}")
    for topic, event in rows:
        # A fixed partition makes fixture ordering easy to inspect; not a production strategy.
        producer.produce(topic, partition=0, key=event["order_id"], value=json.dumps(event), callback=delivered)
        producer.poll(0)
        print(json.dumps(event))
    pending = producer.flush(35)
    if pending or failures:
        raise SystemExit(f"Unconfirmed={pending}; errors={failures}")

if __name__ == "__main__":
    main()
