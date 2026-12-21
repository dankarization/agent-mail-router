"""Bounded maintenance; no network, mailbox, shared sidecar or sends."""
import io
import json
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock, patch
import test_agent_mail_router as routing
m = routing.m


class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name)
        connect = sqlite3.connect
        # In-memory database retains production SQL/transactions without disk fsync.
        with patch.object(m.sqlite3, 'connect', lambda *a, **k: connect(':memory:')), patch.object(m.os, 'chmod'):
            self.store = m.Store(self.path / 'mail.sqlite3', {})
        self.gw = Mock()
        self.gw.find.return_value = None
        self.tg = Mock()
        self.now = routing.DAY
        self.alert_patch = patch.object(m, 'record_error', return_value={'status': 'retained'})
        self.alert = self.alert_patch.start()
        self.addCleanup(self.alert_patch.stop)

    def tearDown(self):
        self.store.db.close()
        self.tmp.cleanup()

    def unknown(self, key):
        with self.store.db:
            self.store.db.execute('INSERT INTO effects VALUES (?,?,?,?,?,?,?)',
                                  (key, 'summary', 'context', 'synthetic-target', 'unknown', None, 'ack_unknown'))

    def dispatch(self, seconds=0, **kwargs):
        return self.store.dispatch_one(self.gw, self.tg, lambda: self.now + timedelta(seconds=seconds), **kwargs)

    def test_idle_absence_cooldown_and_fairness(self):
        for key in ('a', 'b', 'c'): self.unknown(key)
        self.assertEqual(self.dispatch()['status'], 'quiet')
        for sec in (0, 1, 30, 59): self.dispatch(sec)
        self.assertEqual(self.gw.find.call_count, 1)
        self.dispatch(60); self.dispatch(120); self.dispatch(180); self.dispatch(299)
        self.assertEqual([c.args[1] for c in self.gw.find.call_args_list], ['MAIL-a', 'MAIL-b', 'MAIL-c'])
        self.dispatch(300)
        self.assertEqual(self.gw.find.call_args.args[1], 'MAIL-a')
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM effects WHERE status='unknown'").fetchone()[0], 3)
        self.tg.send.assert_not_called(); self.gw.inject.assert_not_called()

    def test_exception_is_safe_and_cooldown_survives_new_store(self):
        self.unknown('a')
        self.gw.find.side_effect = RuntimeError('private mail text must not escape')
        out = self.dispatch()
        self.assertEqual(out['error'], 'context_reconcile_failed')
        self.alert.assert_called_once_with(self.path, 'mail-delivery', 'context_reconcile_failed', 'a')
        self.assertNotIn('private', json.dumps(out))
        self.assertEqual(self.store.db.execute('SELECT error FROM context_reconciliation').fetchone()[0], 'context_reconcile_exception')
        self.assertEqual(self.store.status()['context_reconciliation'][0]['outcome'], 'error')
        # A new Store object reads persisted reservations, not process globals.
        connect = sqlite3.connect
        reopened = connect(':memory:')
        self.store.db.backup(reopened)
        with patch.object(m.sqlite3, 'connect', return_value=reopened), patch.object(m.os, 'chmod'):
            other = m.Store(self.path / 'reopened.sqlite3', {})
        try:
            other.dispatch_one(self.gw, self.tg, lambda: self.now + timedelta(seconds=1))
        finally:
            other.db.close()
        self.assertEqual(self.gw.find.call_count, 1)
        self.assertEqual(self.store.db.execute('SELECT status FROM effects').fetchone()[0], 'unknown')

    def test_positive_receipt_only_no_replay(self):
        self.unknown('a'); self.gw.find.return_value = 'verified-receipt'
        self.assertEqual(self.dispatch()['status'], 'reconciled')
        self.dispatch(600)
        self.assertEqual(self.gw.find.call_count, 1)
        self.assertEqual(tuple(self.store.db.execute('SELECT status,receipt FROM effects').fetchone()), ('sent', 'verified-receipt'))
        self.gw.inject.assert_not_called()

    def test_deadline_defers_without_reserving_or_lookup(self):
        self.unknown('a')
        with patch.object(m.time, 'monotonic', return_value=100):
            self.assertEqual(self.dispatch(deadline=102)['status'], 'deferred')
        self.gw.find.assert_not_called()
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM context_reconciliation').fetchone()[0], 0)

    def test_signal_not_swallowed_but_reservation_retained(self):
        self.unknown('a'); self.gw.find.side_effect = m.TickDeadline()
        with self.assertRaises(m.TickDeadline): self.dispatch()
        self.assertEqual(self.store.db.execute('SELECT status FROM effects').fetchone()[0], 'unknown')
        self.assertGreater(self.store.get('context_reconcile_after'), self.now.timestamp())

    def test_pending_delivery_always_wins(self):
        self.unknown('a')
        route = {'id': 'synthetic', 'parent': 'synthetic-target', 'fallback': True}
        summary = {'route_snapshot': route}
        with self.store.db:
            self.store.db.execute('INSERT INTO summaries VALUES (?,?,?)', ('s', 'synthetic', json.dumps(summary)))
            self.store.db.execute('INSERT INTO effects VALUES (?,?,?,?,?,?,?)', ('notify', 's', 'notify', 'synthetic-target', 'pending', None, None))
        self.tg.send.return_value = {'status': 'sent', 'receipt': 'notify-receipt'}
        with patch.object(self.store, 'render', return_value='synthetic summary'):
            self.assertEqual(self.dispatch()['status'], 'sent')
        self.gw.find.assert_not_called(); self.tg.send.assert_called_once()

    def test_history_transport_cap(self):
        with patch.object(m, 'run_json', return_value={'sessionKey': 't', 'messages': []}) as run:
            self.assertIsNone(m.Gateway().find('t', 'MAIL-a'))
        self.assertLessEqual(run.call_args.kwargs['timeout'], 2)

    def test_subprocess_error_does_not_expose_output(self):
        with patch.object(m.subprocess, 'run', return_value=Mock(returncode=9, stdout=b'private', stderr=b'private')):
            with self.assertRaises(m.MailError) as error: m.run_json(['synthetic'])
        self.assertEqual(str(error.exception), 'command_failed')
        self.assertEqual(error.exception.diagnostic, {'exit_code': 9})

    def test_tick_lookup_failure_retains_new_batch_and_cursor(self):
        routes = m.routes_at(routing.ROOT / 'examples/routes.example.json')
        self.store.routes = {k:v for k,v in routes.items() if not v.get('fallback')}
        self.store.routes['alpha']['message_ids'] = ['<alpha@test.local>']
        with self.store.db:
            self.store.db.execute('INSERT INTO anchors VALUES (?,?)', ('<alpha@test.local>', 'alpha'))
        self.unknown('old')
        self.gw.find.side_effect = m.MailError('command_failed_or_timeout')
        ledger = Mock(); ledger.dispatch_error.return_value = {'status': 'quiet'}
        ledger.db.execute.return_value.fetchone.return_value = None
        output = io.StringIO()
        real_open = m.os.open
        def local_open(path, *args, **kwargs):
            if str(path).startswith('/dev/shm/'): raise PermissionError('sidecar forbidden')
            return real_open(path, *args, **kwargs)
        with patch.object(m, 'Store', return_value=self.store), patch.object(m, 'Ledger', return_value=ledger), \
             patch.object(m, 'routes_at', return_value=self.store.routes), patch.object(m, 'Gateway', return_value=self.gw), \
             patch.object(m, 'Telegram', return_value=self.tg), patch.object(m.os, 'open', side_effect=local_open), \
             patch.object(m, 'poll', return_value=routing.snap([routing.msg(1, reply='<alpha@test.local>')])), \
             patch.object(self.store, 'status', return_value={}), \
             patch.object(ledger, 'status', return_value={}), \
             patch.object(m.authorized_work, 'service', return_value={'status':'disabled'}), \
             patch.object(m, 'utcnow', return_value=self.now), redirect_stdout(output):
            # Keep the in-memory connection inspectable after main closes Store.
            original = self.store.db
            class ConnectionProxy:
                def __getattr__(self, key): return getattr(original, key)
                def __enter__(self): return original.__enter__()
                def __exit__(self, *args): return original.__exit__(*args)
                def close(self): pass
            self.store.db = ConnectionProxy()
            try: rc = m.main(['--state-dir', str(self.path), 'tick', '--effects', '--trigger-state-json', '{"cursor":{"uidvalidity":"77","last_uid":0}}'])
            finally: self.store.db = original
        out = json.loads(output.getvalue())
        self.assertEqual(rc, 0, out)
        self.assertTrue(out['fire'], out); self.assertEqual(out['state']['cursor']['last_uid'], 1)
        self.assertEqual(out['dispatch'][0]['error'], 'context_reconcile_failed')
        self.assertEqual(out['status'], 'degraded')

    def test_cli_exit_projects_phase_not_exception_text(self):
        output = io.StringIO()
        real_open = m.os.open
        def local_open(path, *args, **kwargs):
            if str(path).startswith('/dev/shm/'): raise PermissionError('sidecar forbidden')
            return real_open(path, *args, **kwargs)
        with patch.object(m, 'Ledger', side_effect=RuntimeError('private@example.invalid')), \
             patch.object(m, 'record_error', return_value={'status': 'retained'}), \
             patch.object(m.os, 'open', side_effect=local_open), redirect_stdout(output):
            rc = m.main(['--state-dir', str(self.path), 'tick'])
        out = json.loads(output.getvalue())
        self.assertEqual(rc, 1)
        self.assertEqual(out['phase'], 'ledger_init')
        self.assertEqual(out['error'], 'mail_runtime_failed')
        self.assertNotIn('private', output.getvalue())

    def test_alert_record_failure_cannot_discard_mail_response(self):
        self.unknown('a')
        self.gw.find.side_effect = OSError('private transport detail')
        self.alert.side_effect = OSError('private storage detail')
        out = self.dispatch()
        self.assertEqual(out['error_outbox']['error'], 'reconcile_alert_record_failed')
        self.assertEqual(self.store.status()['context_reconciliation'][0]['outcome'], 'error')
        self.assertNotIn('private', json.dumps(out))
