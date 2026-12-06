import json
import io
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from pathlib import Path
from contextlib import redirect_stdout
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
        db.executescript('''CREATE TABLE meta (key TEXT PRIMARY KEY,value TEXT NOT NULL);
          INSERT INTO meta VALUES ('context_delivery_owner', '"worker"');
          CREATE TABLE summaries (id TEXT PRIMARY KEY,route TEXT,payload TEXT);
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

    def test_legacy_dispatch_cannot_select_context_owned_by_worker(self):
        store = mod.router.Store(self.state / 'mail.sqlite3', {})
        try:
            gateway, telegram = mock.Mock(), mock.Mock()
            self.assertEqual(store.dispatch_one(gateway, telegram), {'status': 'quiet'})
            gateway.validate.assert_not_called(); gateway.inject.assert_not_called(); gateway.find.assert_not_called()
            self.assertEqual(self.rows()[0][1], 'pending')
        finally:
            store.db.close()

    def test_worker_refuses_legacy_owner_before_recovery_or_send(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("UPDATE meta SET value='\"legacy\"' WHERE key='context_delivery_owner'")
        with self.assertRaisesRegex(mod.router.MailError, 'context_worker_not_owner'):
            mod.run(self.state, self.gw, self.deadline, max_effects=1)
        self.assertEqual(self.rows()[0][1], 'pending'); self.assertEqual(self.gw.sent, [])

    def test_unavailable_route_uses_existing_fallback_without_sending_context(self):
        self.gw.validate = mock.Mock(side_effect=mod.router.MailError('route_session_unavailable'))
        general = {'fallback': True, 'parent': 'agent:main:general'}
        w = mod.Worker(self.state, self.gw, self.deadline, routes_path=self.state / 'routes.json')
        try:
            with mock.patch.object(mod.router, 'routes_at', return_value={'general': general}):
                self.assertEqual(w.deliver(), 'rerouted')
            with sqlite3.connect(self.state / 'mail.sqlite3') as db:
                self.assertEqual(db.execute("SELECT status FROM effects WHERE id='a'").fetchone()[0], 'unavailable')
                self.assertEqual(db.execute("SELECT target,status FROM effects WHERE kind='notify'").fetchone(), ('agent:main:general', 'pending'))
            self.assertEqual(self.gw.sent, [])
        finally:
            w.close()

    def test_worker_unknown_is_not_legacy_reconciled_after_owner_switch(self):
        self.gw.failure = True
        self.assertEqual(mod.run(self.state, self.gw, self.deadline, max_effects=1), ['unknown'])
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("UPDATE meta SET value='\"legacy\"' WHERE key='context_delivery_owner'")
            db.execute("UPDATE effects SET status='sent' WHERE id='b'")
        store = mod.router.Store(self.state / 'mail.sqlite3', {})
        try:
            gateway = mock.Mock()
            self.assertEqual(store.dispatch_one(gateway, mock.Mock()), {'status': 'quiet'})
            gateway.find.assert_not_called()
            self.assertEqual(self.rows()[0][1], 'unknown')
        finally:
            store.db.close()

    def test_owner_switch_and_unknown_not_sent_refused(self):
        store = mod.router.Store(self.state / 'mail.sqlite3', {})
        store.db.close()
        def cli(*args):
            out = io.StringIO()
            with mock.patch.object(mod.router, 'routes_at', return_value={}), redirect_stdout(out):
                rc = mod.router.main(['--state-dir', str(self.state), *args])
            return rc, json.loads(out.getvalue())
        self.assertEqual(cli('context-owner', '--owner', 'legacy')[0], 0)
        self.assertEqual(cli('context-owner', '--owner', 'worker')[0], 0)
        self.gw.failure = True
        self.assertEqual(mod.run(self.state, self.gw, self.deadline, max_effects=1), ['unknown'])
        self.assertEqual(cli('context-owner', '--owner', 'legacy')[0], 0)
        rc, output = cli('resolve', '--effect', 'a', '--receipt', 'operator', '--outcome', 'not-sent')
        self.assertEqual(rc, 1)
        self.assertEqual(output['error'], 'context_worker_uncertain_not_retryable')
        self.assertEqual(self.rows()[0][1], 'unknown')

    def test_rpc_timeout_is_bounded(self):
        g = mod.BoundedGateway(time.monotonic() + 10, 3)
        with mock.patch.object(mod.router, 'run_json', return_value={}) as call:
            g.call('chat.inject', {})
        self.assertLessEqual(call.call_args.kwargs['timeout'], 3)
        self.assertIn('--timeout', call.call_args.args[0])


if __name__ == '__main__': unittest.main()
