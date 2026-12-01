import unittest
from collections import defaultdict
from kafka.scenarios import fixtures

class FinalTests(unittest.TestCase):
    def test_expected_revenue_after_replay(self):
        seen = set()
        totals = defaultdict(lambda: [0, 0])
        for stage in [1, 1, 2, 2]:
            for topic, row in fixtures('test', 'final', stage):
                self.assertEqual(topic, 'orders-lab')
                if row['status'] != 'PAID' or row['amount_cents'] <= 0 or row['order_id'] in seen:
                    continue
                seen.add(row['order_id'])
                minute = int(row['event_time'][14:16])
                key = (row['store_id'], minute // 5 * 5)
                totals[key][0] += row['amount_cents']
                totals[key][1] += 1
        self.assertEqual(dict(totals), {('A', 0): [20000, 3], ('B', 15): [9000, 1]})
        self.assertEqual(len(seen), 4)

    def test_run_isolation(self):
        a = fixtures('a', 'final', 1)
        b = fixtures('b', 'final', 1)
        self.assertTrue(set(r['order_id'] for _,r in a).isdisjoint(r['order_id'] for _,r in b))
