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
from datetime import datetime, timezone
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
          CREATE TABLE effects (id TEXT PRIMARY KEY,summary_id TEXT,kind TEXT,target TEXT,status TEXT,receipt TEXT,error TEXT);
          CREATE TABLE delivery_fallbacks (summary_id TEXT PRIMARY KEY,route_json TEXT,unavailable_json TEXT);''')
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
        ledger = mod.router.Ledger(self.state)
        try:
            row = ledger.db.execute("SELECT occurrences FROM errors WHERE code='effect_ack_unknown'").fetchone()
            self.assertEqual(row[0], 1)
        finally:
            ledger.close()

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
        rc, output = cli('context-owner', '--owner', 'legacy')
        self.assertEqual((rc, output['error']), (1, 'worker_uncertain_blocks_legacy'))
        rc, output = cli('resolve', '--effect', 'a', '--receipt', 'operator', '--outcome', 'not-sent')
        self.assertEqual(rc, 1)
        self.assertEqual(output['error'], 'context_worker_uncertain_not_retryable')
        self.assertEqual(self.rows()[0][1], 'unknown')
        self.assertEqual(cli('resolve', '--effect', 'a', '--receipt', 'positive-proof', '--outcome', 'sent')[0], 0)
        self.assertEqual(cli('context-owner', '--owner', 'legacy')[0], 0)

    def test_notify_worker_excludes_legacy_and_sends_once_in_window(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('notify_delivery_owner', '\"worker\"')")
            db.execute("UPDATE effects SET status='sent'")
            db.execute("INSERT INTO effects VALUES ('n','s','notify','agent:main:main','pending',NULL,NULL)")
        daytime = lambda: datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        transport = mock.Mock(); transport.send.return_value = {'status': 'sent', 'receipt': 'tg-synthetic'}
        w = mod.Worker(self.state, self.gw, self.deadline, telegram=transport, clock=daytime)
        store = mod.router.Store(self.state / 'mail.sqlite3', {})
        try:
            legacy = mock.Mock()
            self.assertEqual(store.dispatch_one(legacy, transport, daytime), {'status': 'quiet'})
            transport.send.assert_not_called()
            self.assertEqual(w.deliver(), 'sent')
            self.assertEqual(w.deliver(), 'quiet')
            transport.send.assert_called_once()
            self.assertEqual(self.rows()[-1], ('n', 'sent', 'tg-synthetic'))
        finally:
            w.close(); store.db.close()

    def test_worker_notify_quiet_hours_and_boundary_do_not_send(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('notify_delivery_owner', '\"worker\"')")
            db.execute("UPDATE effects SET status='sent'")
            db.execute("INSERT INTO effects VALUES ('n','s','notify','agent:main:main','pending',NULL,NULL)")
        daytime = datetime(2026, 12, 6, 19, 59, tzinfo=timezone.utc)  # 23:59 Tbilisi
        nighttime = datetime(2026, 12, 6, 20, 0, tzinfo=timezone.utc)
        clock = mock.Mock(side_effect=[daytime, nighttime])
        telegram = mock.Mock()
        w = mod.Worker(self.state, self.gw, self.deadline, telegram=telegram, clock=clock)
        try:
            self.assertEqual(w.deliver(), 'claim_lost')
            self.assertEqual(self.rows()[-1][1], 'pending')
            telegram.send.assert_not_called()
        finally:
            w.close()
        w = mod.Worker(self.state, self.gw, self.deadline, telegram=telegram, clock=lambda: nighttime)
        try:
            self.assertEqual(w.deliver(), 'quiet')
            telegram.send.assert_not_called()
        finally:
            w.close()

    def test_notify_unavailable_route_falls_back_once(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('notify_delivery_owner', '\"worker\"')")
            db.execute("UPDATE effects SET status='sent'")
            db.execute("INSERT INTO effects VALUES ('n','s','notify','agent:main:main','pending',NULL,NULL)")
        daytime = lambda: datetime(2026, 12, 6, 10, tzinfo=timezone.utc)
        self.gw.validate = mock.Mock(side_effect=mod.router.MailError('route_session_unavailable'))
        telegram = mock.Mock(); telegram.send.return_value = {'status': 'sent', 'receipt': 'synthetic'}
        general = {'fallback': True, 'parent': 'agent:main:general', 'chat_id': '1', 'thread_id': '2'}
        w = mod.Worker(self.state, self.gw, self.deadline, routes_path=self.state / 'routes.json', telegram=telegram, clock=daytime)
        try:
            with mock.patch.object(mod.router, 'routes_at', return_value={'general': general}):
                self.assertEqual(w.deliver(), 'rerouted')
            self.assertEqual(w.deliver(), 'sent')
            self.assertEqual(w.deliver(), 'quiet')
            self.assertEqual(telegram.send.call_count, 1)
            self.assertEqual(telegram.send.call_args.args[0]['parent'], 'agent:main:general')
            self.assertEqual(self.rows()[-1][1:], ('sent', 'synthetic'))
        finally:
            w.close()

    def test_notify_stale_ack_cannot_settle_aba_claim(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('notify_delivery_owner', '\"worker\"')")
            db.execute("UPDATE effects SET status='sent'")
            db.execute("INSERT INTO effects VALUES ('n','s','notify','agent:main:main','pending',NULL,NULL)")
        daytime = lambda: datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        w = mod.Worker(self.state, self.gw, self.deadline, clock=daytime)
        try:
            row = w.claim(); self.assertTrue(w.intent(row))
            with sqlite3.connect(self.state / 'mail.sqlite3') as db:
                db.execute("UPDATE effects SET status='unknown' WHERE id='n'")
                db.execute("UPDATE effects SET status='pending' WHERE id='n'")
                db.execute("UPDATE effects SET status='inflight' WHERE id='n'")
            self.assertFalse(w.finish('n', 'stale-ack'))
            self.assertEqual(self.rows()[-1][1:], ('inflight', None))
        finally:
            w.close()

    def test_notify_timeout_is_unknown_and_not_retried(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('notify_delivery_owner', '\"worker\"')")
            db.execute("UPDATE effects SET status='sent'")
            db.execute("INSERT INTO effects VALUES ('n','s','notify','agent:main:main','pending',NULL,NULL)")
        daytime = lambda: datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        transport = mock.Mock(); transport.send.side_effect = TimeoutError()
        w = mod.Worker(self.state, self.gw, self.deadline, telegram=transport, clock=daytime)
        try:
            self.assertEqual(w.deliver(), 'unknown')
            self.assertEqual(w.deliver(), 'quiet')
            transport.send.assert_called_once()
            self.assertEqual(self.rows()[-1][1], 'unknown')
        finally:
            w.close()

    def test_recover_only_marks_errors_unknown_without_transport(self):
        ledger = mod.router.Ledger(self.state)
        eid = ledger.error('mail-monitor', 'synthetic_error')
        with ledger.db:
            ledger.db.execute("UPDATE errors SET status='inflight' WHERE id=?", (eid,))
        ledger.close()
        with mock.patch.object(mod.router, 'Telegram') as telegram:
            self.assertEqual(mod.run(self.state, self.gw, self.deadline, recover_only=True), ['recovered'])
            telegram.return_value.send.assert_not_called()
        ledger = mod.router.Ledger(self.state)
        try:
            self.assertEqual(ledger.db.execute('SELECT status FROM errors WHERE id=?', (eid,)).fetchone()[0], 'unknown')
        finally:
            ledger.close()
        self.assertEqual(self.gw.sent, [])

    def test_auxiliary_lane_rotation_is_durable_and_fair(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('aux_delivery_owner', '\"worker\"')")
        first = self.worker()
        try:
            self.assertEqual([first.next_lane(), first.next_lane()], ['delivery', 'errors'])
        finally:
            first.close()
        second = self.worker()
        try:
            self.assertEqual([second.next_lane() for _ in range(5)], ['delivery', 'seen', 'delivery', 'work', 'delivery'])
        finally:
            second.close()

    def test_auxiliary_lane_runs_outside_tick_and_reports_result(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('aux_delivery_owner', '\"worker\"')")
        w = self.worker()
        with w.db:
            w.db.execute("INSERT INTO delivery_worker_meta VALUES ('lane', 1)")
        w.close()
        with mock.patch.object(mod.Worker, 'service_auxiliary', return_value={'status': 'synthetic'}) as service:
            result = mod.run(self.state, self.gw, self.deadline, max_effects=1, service_aux=True)
        self.assertEqual(result, [{'lane': 'errors', 'result': {'status': 'synthetic'}}])
        service.assert_called_once_with('errors')

    def test_auxiliary_lanes_service_pending_errors_seen_and_work(self):
        daytime = lambda: datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('aux_delivery_owner', '\"worker\"')")
        ledger = mod.router.Ledger(self.state)
        eid = ledger.error('mail-monitor', 'synthetic_error')
        ledger.intent('77:1', {'proof': 'synthetic'})
        ledger.close()
        telegram = mock.Mock(); telegram.send.return_value = {'status': 'sent', 'receipt': 'synthetic'}
        w = mod.Worker(self.state, self.gw, self.deadline, telegram=telegram, clock=daytime)
        try:
            with mod.lock(self.state / 'delivery-worker.lock') as singleton:
                w.singleton_fd = singleton.fileno()
                self.assertEqual(w.service_auxiliary('errors')['status'], 'sent')
                with mock.patch.object(mod.router, 'run_json', return_value={'status': 'confirmed'}) as seen_run:
                    self.assertEqual(w.service_auxiliary('seen')['status'], 'confirmed')
                    self.assertIn('77:1', seen_run.call_args.args[0])
                    self.assertIn('--worker-lock-fd', seen_run.call_args.args[0])
                    self.assertEqual(seen_run.call_args.kwargs['pass_fds'], (singleton.fileno(),))
                with mock.patch.object(mod.router.authorized_work, 'service', return_value={'status': 'sent'}) as service:
                    self.assertEqual(w.service_auxiliary('work')['status'], 'sent')
                    service.assert_called_once()
            telegram.send.assert_called_once()
            ledger = mod.router.Ledger(self.state)
            try:
                self.assertEqual(ledger.db.execute('SELECT status FROM errors WHERE id=?', (eid,)).fetchone()[0], 'sent')
            finally:
                ledger.close()
        finally:
            w.close()

    def test_seen_pending_cursor_advances_past_unready_item(self):
        ledger = mod.router.Ledger(self.state)
        ledger.intent('77:1', {'proof': 'synthetic-1'})
        ledger.intent('77:2', {'proof': 'synthetic-2'})
        ledger.close()
        w = self.worker()
        try:
            with mod.lock(self.state / 'delivery-worker.lock') as singleton, \
                    mock.patch.object(mod.router, 'run_json', return_value={'status': 'not_ready'}) as action:
                w.singleton_fd = singleton.fileno()
                w.service_auxiliary('seen'); w.service_auxiliary('seen')
            self.assertIn('77:1', action.call_args_list[0].args[0])
            self.assertIn('77:2', action.call_args_list[1].args[0])
        finally:
            w.close()

    def test_worker_lock_fd_rejects_unheld_and_foreign_descriptors(self):
        from agent_mail_lifecycle import owns_worker_lock
        path = self.state / 'delivery-worker.lock'
        with path.open('a') as unheld:
            self.assertFalse(owns_worker_lock(self.state, unheld.fileno()))
        with mod.lock(path) as held:
            self.assertTrue(owns_worker_lock(self.state, held.fileno()))
            with path.open('a') as foreign:
                self.assertFalse(owns_worker_lock(self.state, foreign.fileno()))

    def test_worker_owned_aux_rejects_legacy_direct_error_and_seen(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('aux_delivery_owner', '\"worker\"')")
        ledger = mod.router.Ledger(self.state)
        ledger.error('mail-monitor', 'synthetic_error')
        telegram, client = mock.Mock(), mock.Mock()
        daytime = lambda: datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        try:
            self.assertEqual(ledger.dispatch_error(telegram, daytime)['status'], 'worker_owned')
            self.assertEqual(ledger.dispatch_error(telegram, daytime, owner='worker')['status'], 'worker_owned')
            telegram.send.assert_not_called()
            import agent_mail_seen as seen
            with self.assertRaisesRegex(seen.SeenError, 'seen_owner_mismatch'):
                seen.apply_seen(client, {'key': '77:1', 'uid': 1}, {'proof': 'synthetic'}, ledger)
            client.select.assert_not_called()
        finally:
            ledger.close()

    def test_invalid_aux_owner_fails_closed(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('aux_delivery_owner', 'not-json')")
        ledger = mod.router.Ledger(self.state)
        telegram = mock.Mock()
        try:
            self.assertEqual(ledger.dispatch_error(telegram)['status'], 'owner_mismatch')
            telegram.send.assert_not_called()
        finally:
            ledger.close()
        w = self.worker()
        try:
            with self.assertRaisesRegex(mod.router.MailError, 'aux_owner_invalid'):
                w.next_lane()
        finally:
            w.close()

    def test_seen_cli_rejects_legacy_owner_before_credential_or_login(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('aux_delivery_owner', '\"worker\"')")
        import agent_mail_content as content
        import agent_mail_snapshot as snapshot
        output = io.StringIO()
        with mock.patch.object(content, 'messages_at', return_value=[{'key': '77:1', 'uid': 1}]), \
                mock.patch.object(snapshot, 'load_profile') as credentials, \
                mock.patch.object(content.imaplib, 'IMAP4_SSL') as client, redirect_stdout(output):
            rc = content.main(['--state-dir', str(self.state), 'seen', '--key', '77:1', '--apply'])
        self.assertEqual(rc, 1)
        self.assertEqual(json.loads(output.getvalue())['error'], 'seen_owner_mismatch')
        credentials.assert_not_called(); client.assert_not_called()

    def test_tick_effects_does_not_service_worker_owned_paths(self):
        store = mod.router.Store(self.state / 'mail.sqlite3', {})
        store.bootstrap({'cursor': {'uidvalidity': '77', 'last_uid': 0}})
        with store.db:
            store.put('notify_delivery_owner', 'worker')
            store.put('aux_delivery_owner', 'worker')
        store.db.close()
        snapshot = {'status': 'ok', 'uidvalidity': '77', 'messages': [],
                    'next_cursor': {'uidvalidity': '77', 'last_uid': 0}, 'has_more': False}
        output = io.StringIO()
        with mock.patch.object(mod.router, 'routes_at', return_value={}), \
                mock.patch.object(mod.router, 'poll', return_value=snapshot), \
                mock.patch.object(mod.router.Ledger, 'dispatch_error') as errors, \
                mock.patch.object(mod.router.authorized_work, 'service') as work, redirect_stdout(output):
            rc = mod.router.main(['--state-dir', str(self.state), 'tick', '--effects'])
        self.assertEqual(rc, 0)
        result = json.loads(output.getvalue())
        self.assertEqual(result['error_dispatch']['status'], 'worker_owned')
        self.assertEqual(result['dispatch'], [{'status': 'quiet'}])
        errors.assert_not_called(); work.assert_not_called()

    def test_preflight_failure_does_not_starve_other_effects(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("UPDATE effects SET target='agent:main:other' WHERE id='b'")
        def validate(route, target):
            if target == 'agent:main:main':
                raise mod.router.MailError('route_validation_incomplete')
        self.gw.validate = validate
        result = mod.run(self.state, self.gw, self.deadline, max_effects=3)
        self.assertEqual(result, ['preflight_failed', 'sent', 'quiet'])
        self.assertEqual(self.rows()[0][1], 'pending')
        self.assertEqual(self.rows()[1][1], 'sent')
        self.assertEqual(len(self.gw.sent), 1)

    def test_owner_transitions_require_order_and_reverse_order(self):
        store = mod.router.Store(self.state / 'mail.sqlite3', {})
        store.db.close()
        def cli(command, target):
            output = io.StringIO()
            with mock.patch.object(mod.router, 'routes_at', return_value={}), redirect_stdout(output):
                rc = mod.router.main(['--state-dir', str(self.state), command, '--owner', target])
            return rc, json.loads(output.getvalue())
        self.assertEqual(cli('aux-owner', 'worker')[0], 1)
        self.assertEqual(cli('notify-owner', 'worker')[0], 0)
        self.assertEqual(cli('aux-owner', 'worker')[0], 0)
        self.assertEqual(cli('context-owner', 'legacy')[0], 1)
        self.assertEqual(cli('notify-owner', 'legacy')[0], 1)
        self.assertEqual(cli('aux-owner', 'legacy')[0], 0)
        self.assertEqual(cli('notify-owner', 'legacy')[0], 0)
        self.assertEqual(cli('context-owner', 'legacy')[0], 0)

    def test_rpc_timeout_is_bounded(self):
        g = mod.BoundedGateway(time.monotonic() + 10, 3)
        with mock.patch.object(mod.router, 'run_json', return_value={}) as call:
            g.call('chat.inject', {})
        self.assertLessEqual(call.call_args.kwargs['timeout'], 3)
        self.assertIn('--timeout', call.call_args.args[0])


if __name__ == '__main__': unittest.main()
