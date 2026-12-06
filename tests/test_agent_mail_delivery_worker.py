import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import agent_mail_delivery_worker as mod


class Gateway:
    def __init__(self):
        self.sent = []
        self.finds = []
        self.failure = False

    def validate(self, route, target):
        pass

    def inject(self, target, text):
        self.sent.append((target, text))
        if self.failure:
            raise TimeoutError()
        return 'receipt'

    def find(self, target, marker):
        self.finds.append(marker)
        return None


class WorkerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = Path(self.tmp.name)
        db = sqlite3.connect(self.state / 'mail.sqlite3')
        db.executescript('''CREATE TABLE summaries (id TEXT PRIMARY KEY,route TEXT,payload TEXT);
          CREATE TABLE effects (id TEXT PRIMARY KEY,summary_id TEXT,kind TEXT,target TEXT,status TEXT,receipt TEXT,error TEXT);''')
        summary = {'route_snapshot': {'parent': 'agent:main:main', 'title': 'Test'},
                   'summary': 'summary', 'details': 'details', 'next': 'next', 'sources': []}
        db.execute('INSERT INTO summaries VALUES (?,?,?)', ('s', 'r', json.dumps(summary)))
        db.executemany('INSERT INTO effects VALUES (?, ?, ?, ?, ?, NULL, NULL)',
                       [('a','s','context','agent:main:main','pending'), ('b','s','context','agent:main:main','pending')])
        db.commit(); db.close()
        self.gw = Gateway()
        self.deadline = time.monotonic() + 100

    def tearDown(self):
        self.tmp.cleanup()

    def worker(self):
        return mod.Worker(self.state, self.gw, self.deadline, True)

    def rows(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            return db.execute('SELECT id,status,receipt FROM effects ORDER BY id').fetchall()

    def test_slow_gateway_and_timeout_unknown_never_retried(self):
        self.gw.failure = True
        with mock.patch.object(self.gw, 'validate', side_effect=lambda *x: time.sleep(.03)):
            self.assertEqual(mod.run(self.state, self.gw, self.deadline, max_effects=1), ['unknown'])
        self.gw.failure = False
        self.assertEqual(mod.run(self.state, self.gw, self.deadline, max_effects=2), ['sent', 'quiet'])
        self.assertEqual(len(self.gw.sent), 2)
        self.assertEqual(self.rows()[0][1], 'unknown')

    def test_crash_boundaries_and_late_ack(self):
        w = self.worker(); row = w.claim(); w.close()  # before intent
        w = self.worker(); w.recover(); self.assertEqual(self.rows()[0][1], 'pending')
        self.assertTrue(w.intent(row)); w.close()  # after intent; perhaps sent
        w = self.worker(); w.recover(); self.assertEqual(self.rows()[0][1], 'unknown')
        # Recovery abandons the old owner: its receipt cannot settle a new claim.
        w.finish('a', 'late-ack'); self.assertEqual(self.rows()[0][1:], ('unknown', None))
        w.close(); self.assertEqual(len(self.gw.sent), 0)

    def test_aba_cannot_accept_old_ack(self):
        w = self.worker(); row = w.claim(); self.assertTrue(w.intent(row))
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("UPDATE effects SET status='unknown' WHERE id='a'")
            db.execute("UPDATE effects SET status='pending' WHERE id='a'")
            db.execute("UPDATE effects SET status='inflight' WHERE id='a'")
        w.finish('a', 'stale-ack'); w.close()
        self.assertEqual(self.rows()[0][1:], ('inflight', None))

    def test_router_store_open_preserves_live_worker_claim(self):
        w = self.worker(); row = w.claim(); self.assertTrue(w.intent(row))
        store = mod.router.Store(self.state / 'mail.sqlite3', {})
        try:
            self.assertEqual(self.rows()[0][1], 'inflight')
            self.assertEqual(store.db.execute(
                "SELECT token FROM delivery_worker_claims WHERE effect_id='a'").fetchone()[0], w.tokens['a'])
            w.finish('a', 'ack')
            self.assertEqual(self.rows()[0][1:], ('sent', 'ack'))
        finally:
            store.db.close(); w.close()

    def test_legacy_reset_during_send_late_ack(self):
        w = self.worker(); row = w.claim(); self.assertTrue(w.intent(row))
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("UPDATE effects SET status='unknown' WHERE status='inflight'")
        w.finish('a', 'ack'); w.close()
        self.assertEqual(self.rows()[0][1:], ('sent','ack'))

    def test_ambiguous_history_reconciliation_is_disabled(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("UPDATE effects SET status='unknown'")
        w = self.worker()
        self.assertEqual([w.reconcile(), w.reconcile(), w.reconcile()], ['disabled'] * 3)
        self.assertEqual(self.gw.finds, [])
        self.assertEqual([x[1] for x in self.rows()], ['unknown','unknown'])
        w.close()

    def test_wrong_history_and_exact_marker_only(self):
        g = mod.BoundedGateway(self.deadline, 30)
        with mock.patch.object(g, 'call', return_value={'sessionKey': 'wrong', 'messages': []}):
            with self.assertRaises(Exception): g.find('target', 'MAIL-a')
        messages = [{'role':'assistant','model':'gateway-injected','id':'x',
                     'content':[{'type':'text','text':'prefix MAIL-a suffix'}]}]
        with mock.patch.object(g, 'call', return_value={'sessionKey':'target','messages':messages,'truncationReason':'limit'}):
            self.assertIsNone(g.find('target','MAIL-a'))

    def test_singleton_lock_and_two_claims(self):
        with mod.lock(self.state / 'delivery-worker.lock'):
            with self.assertRaises(BlockingIOError):
                mod.run(self.state, self.gw, self.deadline)
        w1 = self.worker(); w2 = self.worker()
        r1, r2 = w1.claim(), w2.claim()
        self.assertTrue(w1.intent(r1)); self.assertFalse(w2.intent(r2))
        w1.finish('a', 'x'); w1.close(); w2.close()

    def test_rpc_timeout_is_bounded(self):
        g = mod.BoundedGateway(time.monotonic() + 10, 3)
        with mock.patch.object(mod.router, 'run_json', return_value={}) as call:
            g.call('chat.inject', {})
        self.assertLessEqual(call.call_args.kwargs['timeout'], 3)
        self.assertIn('--timeout', call.call_args.args[0])


if __name__ == '__main__': unittest.main()
