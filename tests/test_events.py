import unittest
import random
from datetime import datetime
from kafka.events import order

class EventTests(unittest.TestCase):
    def test_contract(self):
        rng = random.Random(42)
        events = [order(rng) for _ in range(100)]
        self.assertEqual(len({e['order_id'] for e in events}), 100)
        for e in events:
            self.assertEqual(set(e), {'order_id','store_id','event_time','amount_cents','status'})
            self.assertIn(e['store_id'], ['A','B','C'])
            self.assertIn(e['status'], ['PAID','CANCELLED'])
            self.assertGreater(e['amount_cents'], 0)
            self.assertIsNotNone(datetime.fromisoformat(e['event_time'].replace('Z','+00:00')).tzinfo)
