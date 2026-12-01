import argparse
import json
import os
import time
from confluent_kafka import Consumer, KafkaException


def main():
    parser = argparse.ArgumentParser(description='Consume retail orders; count=0 runs continuously.')
    parser.add_argument('--topic', default='orders')
    parser.add_argument('--group', default='retail-lab')
    parser.add_argument('--count', type=int, default=0)
    parser.add_argument('--idle-timeout', type=float, default=60)
    args = parser.parse_args()
    if args.count < 0 or args.idle_timeout <= 0:
        parser.error('invalid count or idle timeout')
    consumer = Consumer({'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
                         'group.id': args.group, 'auto.offset.reset': 'earliest', 'enable.auto.commit': False})
    consumer.subscribe([args.topic])
    n = 0
    last = time.monotonic()
    try:
        while args.count == 0 or n < args.count:
            msg = consumer.poll(1)
            if msg is None:
                if args.count and time.monotonic() - last > args.idle_timeout:
                    raise SystemExit(f'Timed out after {n} records')
                continue
            if msg.error():
                raise KafkaException(msg.error())
            event = json.loads(msg.value())
            print(f'partition={msg.partition()} offset={msg.offset()} {json.dumps(event)}')
            consumer.commit(message=msg, asynchronous=False)
            n += 1
            last = time.monotonic()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()

if __name__ == '__main__':
    main()
