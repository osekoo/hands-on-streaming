import unittest
from datetime import datetime
from kafka.scenarios import fixtures

class ScenarioTests(unittest.TestCase):
    def test_windows(self):
        first = [r for stage in (1,2) for _, r in fixtures('test','windows',stage)]
        self.assertEqual(sum(r['amount_cents'] for r in first),20000)
        self.assertEqual(len(first),3)
        self.assertLess(first[-1]['event_time'],first[-2]['event_time'])
        self.assertEqual(fixtures('test','windows',4)[0][1]['event_time'],'2026-12-01T10:03:00Z')
    def test_dedup(self):
        rows = [r for stage in (1,2) for _,r in fixtures('test','dedup',stage)]
        self.assertEqual(len(rows),4)
        self.assertEqual(len({r['order_id'] for r in rows}),3)
        self.assertNotEqual(rows[0]['event_time'],rows[2]['event_time'])
    def test_join(self):
        records = [r for stage in (1,2) for r in fixtures('test','join',stage)]
        orders = [r for t,r in records if t=='orders-lab']
        payments = [r for t,r in records if t=='payments-lab']
        matches = [o['order_id'] for o in orders for p in payments if o['order_id']==p['order_id'] and o['amount_cents']==p['amount_cents'] and 0 <= (datetime.fromisoformat(p['payment_time'].replace('Z','+00:00'))-datetime.fromisoformat(o['event_time'].replace('Z','+00:00'))).total_seconds() <= 300]
        self.assertEqual(matches,['test:1','test:3'])
    def test_invalid_run(self):
        with self.assertRaises(ValueError): fixtures('../bad','windows',1)
    def test_recovery(self):
        rows = [r for stage in (1,2) for _,r in fixtures('test','recovery',stage)]
        self.assertEqual(sum(r['amount_cents'] for r in rows),20000)
