#!/usr/bin/env python3
"""Isolated POSIX process checks; fake Gateway and synthetic SQLite only.

Run separately from scripts/check.py, whose audit guard forbids subprocesses.
"""
import json
import io
import multiprocessing as mp
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
os.environ['MAIL_ROUTER_CONFIG'] = str(ROOT / 'examples/settings.example.json')
sys.path[:0] = [str(ROOT / 'tools'), str(ROOT / 'tools/tests')]
import agent_mail_delivery_worker as worker
import agent_mail_lifecycle as lifecycle
import agent_mail_seen as seen
import agent_mail_work as work
import test_agent_mail_work as work_fixtures


class BlockingGateway:
    def __init__(self, connection, stage='rpc'):
        self.connection = connection
        self.stage = stage

    def validate(self, route, target):
        if self.stage == 'pre_intent':
            self.connection.send(('pre_intent', target))
            self.connection.recv()
        return None

    def inject(self, target, text):
        self.connection.send(('rpc_started', target))
        if self.connection.recv() != 'ack':
            raise RuntimeError('fake disconnect')
        return 'synthetic-receipt'


def child(state, connection, stage):
    original_finish = worker.Worker.finish
    def finish_after_receipt(instance, effect_id, receipt=None, status=None, error=None):
        if stage == 'receipt':
            connection.send(('receipt', effect_id))
            connection.recv()
        return original_finish(instance, effect_id, receipt, status, error)
    try:
        with patch.object(worker.Worker, 'finish', finish_after_receipt):
            result = worker.run(Path(state), BlockingGateway(connection, stage), time.monotonic() + 180, max_effects=1)
        connection.send(('result', result))
    finally:
        connection.close()


def blocked_tick(state, connection):
    def fake_poll(cursor):
        connection.send('poll_started')
        connection.recv()
        return {'status': 'ok', 'uidvalidity': '77', 'messages': [],
                'next_cursor': cursor, 'has_more': False}
    output = io.StringIO()
    try:
        with patch.object(worker.router, 'poll', side_effect=fake_poll), \
                patch.object(worker.router, 'routes_at', return_value={}), redirect_stdout(output):
            result = worker.router.main(['--state-dir', str(state), 'tick'])
        connection.send((result, json.loads(output.getvalue())['status']))
    finally:
        connection.close()


class BlockingTelegram:
    def __init__(self, connection):
        self.connection = connection
    def send(self, route, text):
        self.connection.send('telegram_started')
        self.connection.recv()
        return {'status': 'sent', 'receipt': 'synthetic-telegram'}


def notify_child(state, connection):
    try:
        with patch.object(worker.router, 'Telegram', return_value=BlockingTelegram(connection)), \
                patch.object(worker.router, 'day', return_value=True):
            result = worker.run(Path(state), BlockingGateway(connection), time.monotonic() + 180, max_effects=1)
        connection.send(result)
    finally:
        connection.close()


def error_child(state, connection):
    ledger = lifecycle.Ledger(Path(state))
    try:
        ledger.dispatch_error(BlockingTelegram(connection), lambda: datetime(2026, 12, 6, 10, tzinfo=timezone.utc))
    finally:
        ledger.close(); connection.close()


class BlockingWorkGateway:
    def __init__(self, connection):
        self.connection = connection
    def validate(self, *args):
        pass
    def call(self, method, params):
        self.connection.send('work_started'); self.connection.recv()
        return {'status': 'started', 'runId': 'synthetic-work'}


def work_child(state, policy, connection):
    try:
        work.service(Path(state), BlockingWorkGateway(connection), unittest.mock.Mock(),
                     lambda: datetime(2026, 12, 6, 10, tzinfo=timezone.utc), lambda _: True, Path(policy))
    finally:
        connection.close()


class FakeSeenIMAP:
    def __init__(self, state, connection=None):
        self.state, self.connection = Path(state), connection
    def select(self, *args, **kwargs):
        return 'OK', []
    def response(self, name):
        return name, [b'77']
    def uid(self, command, uid, fields, value=None):
        flag = self.state / 'synthetic-seen-flag'
        if command == 'STORE':
            with flag.open('a') as out:
                out.write('store\n'); out.flush(); os.fsync(out.fileno())
            if self.connection:
                self.connection.send('seen_store_started'); self.connection.recv()
            return 'OK', []
        flags = r'\Seen' if flag.exists() else ''
        return 'OK', [f'1 (UID 1 FLAGS ({flags}))'.encode()]


def seen_child(state, connection):
    ledger = lifecycle.Ledger(Path(state))
    try:
        seen.apply_seen(FakeSeenIMAP(state, connection), {'key': '77:1', 'uid': 1}, {'proof': 'synthetic'}, ledger)
    finally:
        ledger.close(); connection.close()


class ProcessChecks(unittest.TestCase):
    def setUp(self):
        scratch = Path(os.environ.get('MAIL_ROUTER_TEST_SCRATCH', str(ROOT / '.local'))).resolve()
        scratch.mkdir(exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(prefix='mail-process-', dir=scratch)
        self.state = Path(self.tmp.name)
        db = worker.router.Store(self.state / 'mail.sqlite3', {})
        summary = {'route_snapshot': {'parent': 'agent:main:main', 'title': 'Test'},
                   'summary': 'summary', 'details': 'details', 'next': 'next', 'sources': []}
        db.bootstrap({'cursor': {'uidvalidity': '77', 'last_uid': 0}})
        with db.db:
            db.put('context_delivery_owner', 'worker')
        with db.db:
            db.db.execute('INSERT INTO summaries VALUES (?,?,?)', ('s', 'r', json.dumps(summary)))
            db.db.execute('INSERT INTO effects VALUES (?,?,?,?,?,NULL,NULL)', ('a', 's', 'context', 'agent:main:main', 'pending'))
        db.db.close()
        self.process = None
        self.connection = None

    def tearDown(self):
        if self.process and self.process.is_alive():
            self.process.kill(); self.process.join(30)
        if self.connection:
            self.connection.close()
        self.tmp.cleanup()

    def launch(self, stage='rpc'):
        self.connection, remote = mp.get_context('fork').Pipe()
        self.process = mp.get_context('fork').Process(target=child, args=(str(self.state), remote, stage))
        self.process.start(); remote.close()
        self.assertTrue(self.connection.poll(90), 'fake gateway did not start')
        self.assertEqual(self.connection.recv(), ('pre_intent' if stage == 'pre_intent' else 'rpc_started', 'agent:main:main'))

    def rows(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            return db.execute('SELECT id,status,receipt FROM effects ORDER BY id').fetchall()

    def test_blocked_rpc_allows_another_store_and_singleton_fences(self):
        self.launch()
        store = worker.router.Store(self.state / 'mail.sqlite3', {})
        try:
            self.assertEqual(self.rows(), [('a', 'inflight', None)])
            with store.db:
                store.db.execute("INSERT INTO effects VALUES ('b','s','context','agent:main:main','pending',NULL,NULL)")
            with self.assertRaises(BlockingIOError):
                worker.run(self.state, BlockingGateway(None), time.monotonic() + 60, max_effects=1)
            # Legacy dispatch cannot take the second pending context either.
            legacy_gateway, legacy_telegram = unittest.mock.Mock(), unittest.mock.Mock()
            self.assertEqual(store.dispatch_one(legacy_gateway, legacy_telegram), {'status': 'quiet'})
            legacy_gateway.inject.assert_not_called()
            legacy_gateway.find.assert_not_called()
            # Ownership cannot be transferred while this worker owns the RPC.
            output = io.StringIO()
            with patch.object(worker.router, 'routes_at', return_value={}), redirect_stdout(output):
                self.assertEqual(worker.router.main(['--state-dir', str(self.state), 'context-owner', '--owner', 'legacy']), 1)
            self.assertEqual(store.get('context_delivery_owner'), 'worker')
        finally:
            store.db.close()
        timings = []
        for uid in (1, 2):
            message = {'uid': uid, 'key': f'77:{uid}', 'message_id': f'<m{uid}@test.local>',
                       'sender': worker.router.SENDERS[0], 'to': 'router@example.invalid',
                       'subject': 'synthetic', 'body': '', 'in_reply_to': '', 'references': ''}
            snapshot = {'status': 'ok', 'uidvalidity': '77', 'messages': [message],
                        'next_cursor': {'uidvalidity': '77', 'last_uid': uid}, 'has_more': False}
            output = io.StringIO(); started = time.monotonic()
            with patch.object(worker.router, 'poll', return_value=snapshot), \
                    patch.object(worker.router, 'routes_at', return_value={}), redirect_stdout(output):
                self.assertEqual(worker.router.main(['--state-dir', str(self.state), 'tick']), 0)
            timings.append(time.monotonic() - started)
            self.assertEqual(json.loads(output.getvalue())['state']['cursor']['last_uid'], uid)
        print('synthetic blocked-RPC sequential tick seconds:', timings, flush=True)
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            self.assertEqual(db.execute('SELECT count(*) FROM mail').fetchone()[0], 2)
        self.connection.send('ack')
        self.assertTrue(self.connection.poll(90)); self.assertEqual(self.connection.recv(), ('result', ['sent']))
        self.process.join(90); self.assertEqual(self.process.exitcode, 0)
        self.assertEqual(self.rows(), [('a', 'sent', 'synthetic-receipt'), ('b', 'pending', None)])

    def test_notify_killed_after_send_is_unknown_and_not_replayed(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("UPDATE effects SET status='sent' WHERE id='a'")
            db.execute("INSERT INTO meta VALUES ('notify_delivery_owner', '\"worker\"')")
            db.execute("INSERT INTO effects VALUES ('n','s','notify','agent:main:main','pending',NULL,NULL)")
        self.connection, remote = mp.get_context('fork').Pipe()
        self.process = mp.get_context('fork').Process(target=notify_child, args=(self.state, remote))
        self.process.start(); remote.close()
        self.assertTrue(self.connection.poll(30)); self.assertEqual(self.connection.recv(), 'telegram_started')
        self.process.kill(); self.process.join(30); self.assertEqual(self.process.exitcode, -signal.SIGKILL)
        with patch.object(worker.router, 'day', return_value=True), patch.object(worker.router, 'Telegram') as transport:
            self.assertEqual(worker.run(self.state, BlockingGateway(None), time.monotonic() + 60, max_effects=1), ['quiet'])
            transport.return_value.send.assert_not_called()
        self.assertEqual(self.rows()[-1], ('n', 'unknown', None))

    def test_error_killed_after_send_is_unknown_and_lock_fences_others(self):
        ledger = lifecycle.Ledger(self.state); eid = ledger.error('mail-monitor', 'fake_failure')
        self.connection, remote = mp.get_context('fork').Pipe()
        self.process = mp.get_context('fork').Process(target=error_child, args=(self.state, remote))
        self.process.start(); remote.close()
        self.assertTrue(self.connection.poll(30)); self.assertEqual(self.connection.recv(), 'telegram_started')
        transport = unittest.mock.Mock()
        self.assertEqual(ledger.dispatch_error(transport, lambda: datetime(2026, 12, 6, 10, tzinfo=timezone.utc))['status'], 'busy')
        output = io.StringIO()
        with patch.object(worker.router, 'record_error', return_value=None), redirect_stdout(output):
            self.assertEqual(worker.router.main(['--state-dir', str(self.state), 'resolve-error', '--id', eid, '--receipt', 'synthetic', '--outcome', 'not-sent']), 1)
        self.process.kill(); self.process.join(30); self.assertEqual(self.process.exitcode, -signal.SIGKILL)
        self.assertEqual(ledger.dispatch_error(transport, lambda: datetime(2026, 12, 6, 10, tzinfo=timezone.utc))['status'], 'quiet')
        self.assertEqual(ledger.db.execute('SELECT status FROM errors WHERE id=?', (eid,)).fetchone()[0], 'unknown')
        output = io.StringIO()
        with patch.object(worker.router, 'record_error', return_value=None), redirect_stdout(output):
            self.assertEqual(worker.router.main(['--state-dir', str(self.state), 'resolve-error', '--id', eid, '--receipt', 'synthetic', '--outcome', 'not-sent']), 1)
        self.assertEqual(json.loads(output.getvalue())['error'], 'error_unknown_not_retryable')
        transport.send.assert_not_called(); ledger.close()

    def test_work_killed_after_handoff_is_unknown_and_not_replayed(self):
        old_temp = tempfile.tempdir
        tempfile.tempdir = str(Path(os.environ.get('MAIL_ROUTER_TEST_SCRATCH', str(ROOT / '.local'))).resolve())
        fixture = work_fixtures.WorkTests()
        fixture.setUp()
        try:
            fixture.offer()
            self.connection, remote = mp.get_context('fork').Pipe()
            self.process = mp.get_context('fork').Process(target=work_child, args=(fixture.state, fixture.pp, remote))
            self.process.start(); remote.close()
            self.assertTrue(self.connection.poll(30)); self.assertEqual(self.connection.recv(), 'work_started')
            self.assertEqual(fixture.dispatch()['status'], 'busy')
            self.process.kill(); self.process.join(30); self.assertEqual(self.process.exitcode, -signal.SIGKILL)
            fixture.dispatch()
            fixture.gw.call.assert_not_called()
            state = work.State(fixture.state)
            try:
                owner = state.db.execute("SELECT status FROM work_outbox WHERE kind='owner'").fetchone()
                self.assertEqual(owner['status'], 'unknown')
                self.assertEqual(state.db.execute('SELECT status FROM work_tasks').fetchone()[0], 'handoff_unknown')
            finally:
                state.close()
        finally:
            fixture.tearDown(); tempfile.tempdir = old_temp

    def test_seen_killed_after_store_rechecks_flag_without_duplicate(self):
        self.connection, remote = mp.get_context('fork').Pipe()
        self.process = mp.get_context('fork').Process(target=seen_child, args=(self.state, remote))
        self.process.start(); remote.close()
        self.assertTrue(self.connection.poll(30)); self.assertEqual(self.connection.recv(), 'seen_store_started')
        self.process.kill(); self.process.join(30); self.assertEqual(self.process.exitcode, -signal.SIGKILL)
        ledger = lifecycle.Ledger(self.state)
        try:
            receipt = seen.apply_seen(FakeSeenIMAP(self.state), {'key': '77:1', 'uid': 1}, {'proof': 'synthetic'}, ledger)
            self.assertEqual(receipt['command'], 'already_seen_verified')
            self.assertEqual((self.state / 'synthetic-seen-flag').read_text().splitlines(), ['store'])
        finally:
            ledger.close()

    def test_overlapping_ticks_do_not_poll_twice_or_advance_cursor(self):
        self.connection, remote = mp.get_context('fork').Pipe()
        self.process = mp.get_context('fork').Process(target=blocked_tick, args=(self.state, remote))
        self.process.start(); remote.close()
        self.assertTrue(self.connection.poll(30)); self.assertEqual(self.connection.recv(), 'poll_started')
        output = io.StringIO()
        with patch.object(worker.router, 'routes_at', return_value={}), \
                patch.object(worker.router, 'poll', side_effect=AssertionError('overlap polled')), redirect_stdout(output):
            self.assertEqual(worker.router.main(['--state-dir', str(self.state), 'tick']), 1)
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            self.assertEqual(json.loads(db.execute("SELECT value FROM meta WHERE key='cursor'").fetchone()[0])['last_uid'], 0)
        self.connection.send('continue')
        self.assertTrue(self.connection.poll(30)); self.assertEqual(self.connection.recv(), (0, 'ok'))
        self.process.join(30); self.assertEqual(self.process.exitcode, 0)

    def test_seen_subprocess_inherits_only_real_worker_lock(self):
        code = ("import sys,json;sys.path.insert(0,sys.argv[1]);"
                "from agent_mail_lifecycle import owns_worker_lock;"
                "print(json.dumps({'held':owns_worker_lock(sys.argv[2],int(sys.argv[3]))}))")
        with worker.lock(self.state / 'delivery-worker.lock') as held:
            argv = [sys.executable, '-c', code, str(ROOT / 'tools'), str(self.state), str(held.fileno())]
            yes = worker.router.run_json(argv, timeout=5, pass_fds=(held.fileno(),))
            no = worker.router.run_json(argv, timeout=5)
        self.assertEqual(yes, {'held': True})
        self.assertEqual(no, {'held': False})

    def test_slow_gateway_cli_is_killed_at_rpc_timeout(self):
        fake = self.state / 'fake-gateway-cli'
        fake.write_text('#!/usr/bin/env python3\nimport time\ntime.sleep(20)\n')
        fake.chmod(0o700)
        gateway = worker.BoundedGateway(time.monotonic() + 10, 2)
        started = time.monotonic()
        with patch.object(worker.router, 'CLI', str(fake)):
            with self.assertRaisesRegex(worker.router.MailError, 'command_failed_or_timeout'):
                gateway.call('chat.inject', {})
        elapsed = time.monotonic() - started
        print('synthetic slow CLI timeout seconds:', round(elapsed, 3), flush=True)
        self.assertLess(elapsed, 5)

    def test_cold_quiet_tick_with_fake_snapshot_under_exec_bound(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('notify_delivery_owner', '\"worker\"')")
            db.execute("INSERT INTO meta VALUES ('aux_delivery_owner', '\"worker\"')")
        fake = self.state / 'fake-quiet-python'
        snapshot = {'status': 'ok', 'uidvalidity': '77', 'messages': [],
                    'next_cursor': {'uidvalidity': '77', 'last_uid': 0}, 'has_more': False}
        fake.write_text('#!/usr/bin/env python3\nprint(' + repr(json.dumps(snapshot)) + ')\n')
        fake.chmod(0o700)
        code = ("import sys; sys.path.insert(0, sys.argv[1])\n"
                "import agent_mail_router as r\n"
                "from unittest.mock import patch\n"
                "r.sys.executable = sys.argv[3]\n"
                "with patch.object(r, 'routes_at', return_value={}):\n"
                "    raise SystemExit(r.main(['--state-dir', sys.argv[2], 'tick', '--effects']))\n")
        started = time.monotonic()
        result = subprocess.run([sys.executable, '-c', code, str(ROOT / 'tools'), str(self.state), str(fake)],
                                capture_output=True, text=True, timeout=19, check=False)
        elapsed = time.monotonic() - started
        self.assertEqual(result.returncode, 0, result.stderr)
        event = json.loads(result.stdout)
        self.assertIs(event['fire'], False)
        self.assertEqual(event['state']['cursor']['last_uid'], 0)
        self.assertLess(elapsed, 19)
        print('synthetic cold quiet tick seconds:', round(elapsed, 3), flush=True)

    def test_worker_owned_tick_aborts_slow_poll_before_exec_19s(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('notify_delivery_owner', '\"worker\"')")
            db.execute("INSERT INTO meta VALUES ('aux_delivery_owner', '\"worker\"')")
        fake = self.state / 'fake-python'; pid_path = self.state / 'fake-python.pid'
        fake.write_text('#!/usr/bin/env python3\nimport os,time\n' +
                        'open(' + repr(str(pid_path)) + ',"w").write(str(os.getpid()))\n' +
                        'time.sleep(60)\n')
        fake.chmod(0o700)
        code = ("import sys; sys.path.insert(0, sys.argv[1])\n"
                "import agent_mail_router as r\n"
                "from unittest.mock import patch\n"
                "r.sys.executable = sys.argv[3]\n"
                "with patch.object(r, 'routes_at', return_value={}):\n"
                "    raise SystemExit(r.main(['--state-dir', sys.argv[2], 'tick', '--effects']))\n")
        started = time.monotonic(); reaped = False
        try:
            result = subprocess.run([sys.executable, '-c', code, str(ROOT / 'tools'), str(self.state), str(fake)],
                                    capture_output=True, text=True, timeout=19, check=False)
            elapsed = time.monotonic() - started
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(json.loads(result.stdout)['error'], 'mail_snapshot_failed')
            self.assertLess(elapsed, 19)
            pid = int(pid_path.read_text())
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)  # interrupted poll subprocess was reaped
            reaped = True
            with sqlite3.connect(self.state / 'mail.sqlite3') as db:
                self.assertEqual(json.loads(db.execute("SELECT value FROM meta WHERE key='cursor'").fetchone()[0])['last_uid'], 0)
            print('synthetic cold slow worker-owned tick seconds:', round(elapsed, 3), flush=True)
        finally:
            if not reaped and pid_path.exists():
                # On external-timeout failure, clean up only the exact fake
                # executable, never a recycled PID belonging to another process.
                pid = int(pid_path.read_text())
                try:
                    args = Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
                    if os.fsencode(fake) in args:
                        os.kill(pid, signal.SIGKILL)
                except (FileNotFoundError, ProcessLookupError):
                    pass

    def test_real_minute_spacing_intake_while_worker_rpc_blocked(self):
        with sqlite3.connect(self.state / 'mail.sqlite3') as db:
            db.execute("INSERT INTO meta VALUES ('notify_delivery_owner', '\"worker\"')")
            db.execute("INSERT INTO meta VALUES ('aux_delivery_owner', '\"worker\"')")
        self.launch()
        snapshot = {'status': 'ok', 'uidvalidity': '77', 'messages': [],
                    'next_cursor': {'uidvalidity': '77', 'last_uid': 0}, 'has_more': False}
        def tick():
            output = io.StringIO()
            with patch.object(worker.router, 'poll', return_value=snapshot), \
                    patch.object(worker.router, 'routes_at', return_value={}), redirect_stdout(output):
                rc = worker.router.main(['--state-dir', str(self.state), 'tick', '--effects'])
            event = json.loads(output.getvalue())
            self.assertEqual(rc, 0); self.assertFalse(event['fire'])
        started = time.monotonic(); tick()
        delay = started + 60 - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        tick(); elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, 60)
        self.assertTrue(self.process.is_alive())
        with self.assertRaises(BlockingIOError):
            worker.run(self.state, BlockingGateway(None), time.monotonic() + 30, max_effects=1)
        self.connection.send('ack')
        self.assertTrue(self.connection.poll(30)); self.assertEqual(self.connection.recv(), ('result', ['sent']))
        self.process.join(30); self.assertEqual(self.process.exitcode, 0)
        print('synthetic real minute spacing seconds:', round(elapsed, 3), flush=True)

    def test_simultaneous_tick_does_not_starve_worker(self):
        self.connection, tick_remote = mp.get_context('fork').Pipe()
        self.process = mp.get_context('fork').Process(target=blocked_tick, args=(self.state, tick_remote))
        self.process.start(); tick_remote.close()
        self.assertTrue(self.connection.poll(30)); self.assertEqual(self.connection.recv(), 'poll_started')
        worker_parent, worker_remote = mp.get_context('fork').Pipe()
        delivery = mp.get_context('fork').Process(target=child, args=(str(self.state), worker_remote, 'rpc'))
        delivery.start(); worker_remote.close()
        try:
            self.assertFalse(worker_parent.poll(.25), 'worker passed a held runtime lock')
            self.connection.send('continue')
            self.assertTrue(self.connection.poll(30)); self.assertEqual(self.connection.recv(), (0, 'ok'))
            self.assertTrue(worker_parent.poll(30)); self.assertEqual(worker_parent.recv(), ('rpc_started', 'agent:main:main'))
            worker_parent.send('ack')
            self.assertTrue(worker_parent.poll(30)); self.assertEqual(worker_parent.recv(), ('result', ['sent']))
            delivery.join(30); self.assertEqual(delivery.exitcode, 0)
            self.process.join(30); self.assertEqual(self.process.exitcode, 0)
        finally:
            if delivery.is_alive():
                delivery.kill(); delivery.join(30)
            worker_parent.close()

    def test_kill_before_intent_remains_pending(self):
        self.launch('pre_intent'); self.process.kill(); self.process.join(90)
        self.assertEqual(self.process.exitcode, -signal.SIGKILL)
        class NoSend:
            def validate(self, *_): raise RuntimeError('stop before intent')
        self.assertEqual(worker.run(self.state, NoSend(), time.monotonic() + 90, max_effects=1), ['preflight_failed'])
        self.assertEqual(self.rows(), [('a', 'pending', None)])

    def test_kill_after_receipt_before_commit_remains_unknown(self):
        self.launch('receipt'); self.connection.send('ack')
        self.assertTrue(self.connection.poll(90)); self.assertEqual(self.connection.recv(), ('receipt', 'a'))
        self.process.kill(); self.process.join(90)
        self.assertEqual(self.process.exitcode, -signal.SIGKILL)
        class NoSend:
            def validate(self, *_): raise AssertionError('unknown must not retry')
        self.assertEqual(worker.run(self.state, NoSend(), time.monotonic() + 90, max_effects=1, recover_only=True), ['recovered'])
        self.assertEqual(worker.run(self.state, NoSend(), time.monotonic() + 90, max_effects=1), ['quiet'])
        self.assertEqual(self.rows(), [('a', 'unknown', None)])
        ledger = lifecycle.Ledger(self.state)
        try:
            self.assertEqual(ledger.db.execute("SELECT count(*) FROM errors WHERE code='effect_ack_unknown'").fetchone()[0], 1)
        finally:
            ledger.close()

    def test_kill_during_rpc_recovers_unknown_without_resend(self):
        self.launch(); os.kill(self.process.pid, signal.SIGKILL); self.process.join(90)
        self.assertEqual(self.process.exitcode, -signal.SIGKILL)
        class NoSend:
            def validate(self, *_): raise AssertionError('unknown must not retry')
        self.assertEqual(worker.run(self.state, NoSend(), time.monotonic() + 90, max_effects=1), ['quiet'])
        self.assertEqual(self.rows(), [('a', 'unknown', None)])


if __name__ == '__main__':
    (ROOT / '.local').mkdir(exist_ok=True)
    unittest.main(verbosity=2)
