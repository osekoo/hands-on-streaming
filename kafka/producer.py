import argparse
import json
import os
import random
import time
from confluent_kafka import Producer

from kafka.events import order


def main():
    parser = argparse.ArgumentParser(description='Generate retail orders; count=0 runs continuously.')
    parser.add_argument('--count', type=int, default=10)
    parser.add_argument('--interval', type=float, default=1)
    args = parser.parse_args()
    if args.count < 0 or args.interval < 0:
        parser.error('count and interval must be non-negative')
    producer = Producer({
        'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        'enable.idempotence': True,
        'acks': 'all',
        'message.timeout.ms': 30000
    })
    failures = []

    def delivered(err, msg):
        if err:
            failures.append(str(err))
            print(f'Delivery failed: {err}')
        else:
            print(f'Delivered partition={msg.partition()} offset={msg.offset()}')

    rng = random.Random()
    n = 0
    try:
        while args.count == 0 or n < args.count:
            event = order(rng)
            producer.produce('orders',
                             key=event['store_id'],
                             value=json.dumps(event),
                             callback=delivered)
            producer.poll(0)
            print(json.dumps(event))
            n += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        pending = producer.flush(35)
    if pending or failures:
        raise SystemExit(f'Unconfirmed messages: {pending}; failures: {len(failures)}')


if __name__ == '__main__':
    main()
