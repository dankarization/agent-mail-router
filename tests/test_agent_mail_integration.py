"""Synthetic intake -> batch -> worker delivery; no external transports."""
import sys
import time
import unittest
from unittest.mock import patch
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'tools'), str(ROOT / 'tools/tests')]
import agent_mail_delivery_worker as worker
import test_agent_mail_router as fixtures


class LifecycleIntegrationTest(unittest.TestCase):
    def test_supervised_worker_rotates_all_lanes_after_completion(self):
        f = fixtures.RoutingTests()
        f.setUp()
        try:
            f.complete([fixtures.msg(1, reply='<alpha@test.local>')], {'alpha': 'result'})
            with f.db.db:
                for name in ('context', 'notify', 'aux'):
                    f.db.put(name + '_delivery_owner', 'worker')
            expected = f.db.db.execute("SELECT count(*) FROM effects WHERE status='pending'").fetchone()[0]
            with patch.object(worker.router, 'Telegram', return_value=f.tg), patch.object(worker.router, 'day', return_value=True):
                cycles = [worker.run(Path(f.tmp.name), f.gw, time.monotonic() + 30, service_aux=True) for _ in range(6)]
            self.assertEqual([cycles[i][0]['lane'] for i in (1, 3, 5)], ['errors', 'seen', 'work'])
            self.assertTrue(all(row['status'] == 'sent' for row in f.db.db.execute('SELECT status FROM effects')))
            self.assertEqual(f.tg.send.call_count, 1)
            self.assertEqual(f.gw.inject.call_count, expected - 1)
        finally:
            f.tearDown()

    def test_intake_summary_completion_then_fenced_delivery(self):
        f = fixtures.RoutingTests()
        f.setUp()
        try:
            batch, _ = f.complete([fixtures.msg(1, reply='<alpha@test.local>')], {'alpha': 'result'})
            self.assertTrue(batch['batch_id'])
            with f.db.db:
                f.db.put('context_delivery_owner', 'worker')
                f.db.put('notify_delivery_owner', 'worker')
                f.db.put('aux_delivery_owner', 'worker')
            expected = f.db.db.execute("SELECT count(*) FROM effects WHERE status='pending'").fetchone()[0]
            w = worker.Worker(Path(f.tmp.name), f.gw, time.monotonic() + 30,
                              telegram=f.tg, clock=lambda: fixtures.DAY)
            try:
                outcomes = [w.deliver() for _ in range(expected)]
                self.assertEqual(outcomes, ['sent'] * expected)
                self.assertEqual(w.deliver(), 'quiet')
            finally:
                w.close()
            rows = list(f.db.db.execute('SELECT kind,status FROM effects'))
            self.assertEqual(len(rows), expected)
            self.assertTrue(all(row['status'] == 'sent' for row in rows))
            self.assertEqual(f.tg.send.call_count, 1)
            self.assertEqual(f.gw.inject.call_count, expected - 1)
            self.assertEqual(f.db.get('cursor')['last_uid'], 1)
            self.assertFalse(f.db.db.execute('SELECT 1 FROM delivery_worker_claims').fetchone())
        finally:
            f.tearDown()


if __name__ == '__main__':
    unittest.main()
