#!/usr/bin/env python3
"""Synthetic SQLite backup/migration/rollback against a locally available baseline.

Uses git show on MAIL_ROUTER_MIGRATION_BASE (default 12005c6), current dependency modules, mock transports and disposable files only.
No live state, mailbox, scheduler, network or credentials are read.
"""
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import types
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
os.environ['MAIL_ROUTER_CONFIG'] = str(ROOT / 'examples/settings.example.json')
sys.path.insert(0, str(ROOT / 'tools'))
import agent_mail_router as router
import agent_mail_delivery_worker as worker


def baseline_module(filename):
    source = subprocess.check_output(['git', 'show', os.environ.get('MAIL_ROUTER_MIGRATION_BASE', '12005c6') + ':tools/' + filename], cwd=ROOT, text=True)
    module = types.ModuleType('synthetic_legacy_' + filename.removesuffix('.py'))
    module.__file__ = str(ROOT / 'tools' / filename)
    exec(compile(source, module.__file__, 'exec'), module.__dict__)
    return module


def backup(source, destination):
    with sqlite3.connect(source) as src, sqlite3.connect(destination) as dst:
        src.backup(dst)
        assert dst.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class MigrationTest(unittest.TestCase):
    def test_legacy_backup_upgrade_unknown_fence_and_safe_rollback(self):
        scratch = Path(os.environ.get('MAIL_ROUTER_TEST_SCRATCH', str(ROOT / '.local')))
        scratch.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix='mail-migration-', dir=scratch) as tmp:
            root = Path(tmp); old = root / 'original'; new = root / 'copy'; old.mkdir(); new.mkdir()
            baseline = baseline_module('agent_mail_router.py')
            baseline_work = baseline_module('agent_mail_work.py')
            baseline_lifecycle = baseline_module('agent_mail_lifecycle.py')
            legacy = baseline.Store(old / 'mail.sqlite3', {})
            summary = {'route_snapshot': {'parent': 'agent:main:main', 'title': 'Synthetic'},
                       'summary': 'summary', 'details': 'details', 'next': 'next', 'sources': []}
            with legacy.db:
                legacy.put('cursor', {'uidvalidity': '77', 'last_uid': 41})
                legacy.db.execute("INSERT INTO batches VALUES ('batch', '[]', NULL)")
                legacy.db.execute('INSERT INTO summaries VALUES (?,?,?)', ('s', 'r', json.dumps(summary)))
                legacy.db.executemany('INSERT INTO effects VALUES (?,?,?,?,?,?,?)', [
                    ('sent', 's', 'context', 'agent:main:main', 'sent', 'old-receipt', None),
                    ('worker', 's', 'context', 'agent:main:main', 'pending', None, None),
                    ('old-unknown', 's', 'context', 'agent:main:other', 'unknown', None, 'old-unknown')])
            legacy.db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            legacy.db.close()
            old_work = baseline_work.State(old)
            with old_work.db:
                old_work.db.execute('INSERT INTO work_tasks VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                    ('task', '77:42', 'synthetic-identity', 'synthetic-body', 'batch', 'agent:main:main',
                     '{}', '{}', 'synthetic request', 'queued', 'synthetic-time'))
                old_work.db.execute('INSERT INTO work_outbox VALUES (?,?,?,?,?,?,?)',
                    ('work-pending', 'task', 'owner', 'handoff', '{}', 'pending', None))
            old_work.db.execute('PRAGMA wal_checkpoint(TRUNCATE)'); old_work.close()
            old_lifecycle = baseline_lifecycle.Ledger(old)
            error_id = old_lifecycle.error('mail-monitor', 'synthetic_failure')
            with old_lifecycle.db:
                old_lifecycle.db.execute("UPDATE errors SET status='unknown',delivery_error='synthetic' WHERE id=?", (error_id,))
            old_lifecycle.intent('77:42', {'proof': 'synthetic'})
            old_lifecycle.db.execute('PRAGMA wal_checkpoint(TRUNCATE)'); old_lifecycle.close()
            sources = [old / name for name in ('mail.sqlite3', 'work.sqlite3', 'lifecycle.sqlite3')]
            hashes = {source.name: sha(source) for source in sources}
            for source in sources:
                backup(source, new / source.name)
                self.assertEqual(sha(source), hashes[source.name])
            state = new
            def cli(*args):
                output = io.StringIO()
                with patch.object(router, 'routes_at', return_value={}), redirect_stdout(output):
                    rc = router.main(['--state-dir', str(state), *args])
                return rc, json.loads(output.getvalue())
            for name in ('context-owner', 'notify-owner', 'aux-owner'):
                self.assertEqual(cli(name, '--owner', 'worker')[0], 0)
            gateway = Mock()
            gateway.validate.return_value = None
            gateway.inject.side_effect = TimeoutError('synthetic')
            self.assertEqual(worker.run(state, gateway, time.monotonic() + 30, recover_only=True), ['recovered'])
            gateway.validate.assert_not_called(); gateway.inject.assert_not_called()
            with sqlite3.connect(state / 'work.sqlite3') as db:
                self.assertEqual(db.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='work_delivery_meta'").fetchone()[0], 1)
            self.assertEqual(worker.run(state, gateway, time.monotonic() + 30, max_effects=1), ['unknown'])
            # In the actual legacy revision the effect-only marker can match an
            # earlier attempt; demonstrate on a SECOND disposable copy only.
            unsafe = root / 'unsafe'; unsafe.mkdir(); backup(state / 'mail.sqlite3', unsafe / 'mail.sqlite3')
            old_reader = baseline.Store(unsafe / 'mail.sqlite3', {})
            try:
                fake_history = Mock(); fake_history.find.return_value = 'stale-synthetic-receipt'
                result = old_reader.dispatch_one(fake_history, Mock(), lambda: baseline.datetime.fromisoformat('2026-12-06T12:00:00+00:00'))
                self.assertEqual(result['status'], 'reconciled')
                self.assertEqual(old_reader.db.execute("SELECT receipt FROM effects WHERE id='worker'").fetchone()[0], 'stale-synthetic-receipt')
            finally:
                old_reader.db.close()
            # The new handoff forbids returning to the old owner while any
            # worker-origin unknown survives, even after aux/notify rollback.
            self.assertEqual(cli('aux-owner', '--owner', 'legacy')[0], 0)
            self.assertEqual(cli('notify-owner', '--owner', 'legacy')[0], 0)
            rc, out = cli('context-owner', '--owner', 'legacy')
            self.assertEqual((rc, out['error']), (1, 'worker_uncertain_blocks_legacy'))
            rc, out = cli('resolve', '--effect', 'worker', '--outcome', 'not-sent', '--receipt', 'synthetic')
            self.assertEqual((rc, out['error']), (1, 'context_worker_uncertain_not_retryable'))
            # Positive receipt here is synthetic test evidence, not a real proof.
            self.assertEqual(cli('resolve', '--effect', 'worker', '--outcome', 'sent', '--receipt', 'positive-synthetic')[0], 0)
            rc, out = cli('context-owner', '--owner', 'legacy')
            self.assertEqual((rc, out['error']), (1, 'context_unknown_blocks_legacy'))
            # A pre-existing ambiguous context also requires positive proof.
            self.assertEqual(cli('resolve', '--effect', 'old-unknown', '--outcome', 'sent', '--receipt', 'old-positive-synthetic')[0], 0)
            self.assertEqual(cli('context-owner', '--owner', 'legacy')[0], 0)
            old_reader = baseline.Store(state / 'mail.sqlite3', {})
            try:
                self.assertEqual(old_reader.get('cursor'), {'uidvalidity': '77', 'last_uid': 41})
                self.assertEqual(old_reader.db.execute("SELECT result FROM batches WHERE id='batch'").fetchone()[0], None)
                rows = {r['id']: (r['status'], r['receipt']) for r in old_reader.db.execute('SELECT * FROM effects')}
                self.assertEqual(rows['sent'], ('sent', 'old-receipt'))
                self.assertEqual(rows['worker'], ('sent', 'positive-synthetic'))
                self.assertEqual(rows['old-unknown'], ('sent', 'old-positive-synthetic'))
                self.assertEqual(old_reader.db.execute('PRAGMA integrity_check').fetchone()[0], 'ok')
            finally:
                old_reader.db.close()
            rollback_work = baseline_work.State(state)
            try:
                self.assertEqual(rollback_work.db.execute("SELECT status FROM work_outbox WHERE id='work-pending'").fetchone()[0], 'pending')
                self.assertEqual(rollback_work.db.execute("SELECT status FROM work_tasks WHERE id='task'").fetchone()[0], 'queued')
                self.assertEqual(rollback_work.db.execute('PRAGMA integrity_check').fetchone()[0], 'ok')
            finally:
                rollback_work.close()
            rollback_lifecycle = baseline_lifecycle.Ledger(state)
            try:
                self.assertEqual(rollback_lifecycle.db.execute('SELECT status FROM errors WHERE id=?', (error_id,)).fetchone()[0], 'unknown')
                self.assertEqual(rollback_lifecycle.db.execute("SELECT status FROM seen WHERE key='77:42'").fetchone()[0], 'pending')
                self.assertEqual(rollback_lifecycle.db.execute('PRAGMA integrity_check').fetchone()[0], 'ok')
            finally:
                rollback_lifecycle.close()
            for source in sources:
                self.assertEqual(sha(source), hashes[source.name])


if __name__ == '__main__':
    unittest.main(verbosity=2)
