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
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
os.environ['MAIL_ROUTER_CONFIG'] = str(ROOT / 'examples/settings.example.json')
sys.path.insert(0, str(ROOT / 'tools'))
import agent_mail_delivery_worker as worker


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
    def finish_after_receipt(instance, effect_id, receipt=None):
        if stage == 'receipt':
            connection.send(('receipt', effect_id))
            connection.recv()
        return original_finish(instance, effect_id, receipt)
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
        self.assertEqual(worker.run(self.state, NoSend(), time.monotonic() + 90, max_effects=1), ['quiet'])
        self.assertEqual(self.rows(), [('a', 'unknown', None)])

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
