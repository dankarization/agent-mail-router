"""Synthetic test of the reported tick --effects / completion API shape.

Not a copy of, or proof about, the actual scheduler payload/model wrapper.
"""
import base64
import io
import json
import sys
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'tools'), str(ROOT / 'tools/tests')]
import agent_mail_delivery_worker as worker
import test_agent_mail_router as fixtures


class TriggerContractTest(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.RoutingTests()
        self.fixture.setUp()
        f = self.fixture
        with f.db.db:
            for kind in ('context', 'notify', 'aux'):
                f.db.put(kind + '_delivery_owner', 'worker')
        self.router = worker.router

    def tearDown(self):
        self.fixture.tearDown()

    def cli(self, *args, snapshot=None):
        output = io.StringIO(); f = self.fixture
        with patch.object(self.router, 'routes_at', return_value=f.routes), \
                patch.object(self.router, 'poll', return_value=snapshot), \
                patch.object(self.router, 'Gateway', return_value=f.gw), \
                patch.object(self.router, 'Telegram', return_value=f.tg), \
                patch.object(self.router.Ledger, 'dispatch_error') as errors, \
                patch.object(self.router.authorized_work, 'service') as work, \
                patch('agent_mail_seen.queue_if_ready', return_value=False), redirect_stdout(output):
            rc = self.router.main(['--state-dir', f.tmp.name, *args])
        errors.assert_not_called(); work.assert_not_called()
        return rc, json.loads(output.getvalue())

    def test_timeout_after_durable_ingest_reemits_batch_without_duplicate(self):
        f = self.fixture
        message = fixtures.msg(1, reply='<alpha@test.local>')
        with patch.object(self.router.Store, 'reroute', side_effect=self.router.MailError('runtime_deadline')):
            rc, response = self.cli('tick', '--effects', snapshot=fixtures.snap([message]))
        self.assertEqual((rc, response['error']), (1, 'runtime_deadline'))
        self.assertEqual(f.db.get('cursor')['last_uid'], 1)
        self.assertEqual(f.db.db.execute('SELECT count(*) FROM mail').fetchone()[0], 1)
        rc, event = self.cli('tick', '--effects', snapshot=fixtures.snap([], 1))
        self.assertEqual(rc, 0)
        self.assertIs(event['fire'], True)
        self.assertRegex(event['batch']['batch_id'], r'^[a-f0-9]{32}$')
        self.assertGreater(len(event['batch']['topics']), 0)
        self.assertEqual(event['state']['cursor']['last_uid'], 1)
        self.assertEqual(f.db.db.execute('SELECT count(*) FROM mail').fetchone()[0], 1)
        f.gw.inject.assert_not_called(); f.tg.send.assert_not_called()

    def test_worker_owned_tick_preserves_terminal_main_deadline(self):
        f = self.fixture
        message = fixtures.msg(1, reply='<alpha@test.local>')
        with patch.object(self.router.Store, 'ingest', side_effect=self.router.TickDeadline()), \
                patch.object(self.router, 'record_error') as record:
            rc, event = self.cli('tick', '--effects', snapshot=fixtures.snap([message]))
        self.assertEqual((rc, event['error']), (1, 'runtime_deadline'))
        self.assertEqual(f.db.get('cursor')['last_uid'], 0)
        self.assertEqual(f.db.db.execute('SELECT count(*) FROM mail').fetchone()[0], 0)
        record.assert_not_called()
        f.gw.inject.assert_not_called(); f.tg.send.assert_not_called()

    def test_effects_tick_fired_batch_completion_retry_and_quiet(self):
        f = self.fixture
        message = fixtures.msg(1, reply='<alpha@test.local>')
        rc, event = self.cli('tick', '--effects', '--trigger-state-json', json.dumps({}), snapshot=fixtures.snap([message]))
        self.assertEqual(rc, 0)
        self.assertIs(event['fire'], True)
        self.assertRegex(event['batch']['batch_id'], r'^[a-f0-9]{32}$')
        self.assertGreater(len(event['batch']['topics']), 0)
        self.assertEqual(event['state']['cursor']['last_uid'], 1)
        self.assertEqual(event['batch']['topics'][0]['route_id'], 'alpha')
        self.assertEqual(event['dispatch'], [{'status': 'quiet'}])
        self.assertEqual(event['error_dispatch']['status'], 'worker_owned')
        f.gw.inject.assert_not_called(); f.tg.send.assert_not_called()
        # Stand-in for summarizer output; this is not an actual model or wrapper.
        result = [fixtures.result('alpha')]
        encoded = base64.b64encode(json.dumps(result).encode()).decode()
        rc, stored = self.cli('complete', '--batch', event['batch']['batch_id'], '--result-json', json.dumps(result))
        self.assertEqual(rc, 0)
        self.assertEqual((stored['status'], stored['completion_status'], stored['terminal'], stored['next_action']),
                         ('stored', 'stored', True, 'NO_REPLY'))
        effects_before = f.db.db.execute('SELECT count(*) FROM effects').fetchone()[0]
        rc, replay = self.cli('complete', '--batch', event['batch']['batch_id'], '--result-b64', encoded)
        self.assertEqual(rc, 0)
        self.assertEqual(replay['completion_status'], 'already_completed')
        self.assertEqual(f.db.db.execute('SELECT count(*) FROM effects').fetchone()[0], effects_before)
        with patch.object(self.router, 'Telegram', return_value=f.tg), patch.object(self.router, 'day', return_value=True):
            self.assertTrue(all(x == 'sent' for x in worker.run(Path(f.tmp.name), f.gw, time.monotonic() + 30, max_effects=effects_before)))
        self.assertEqual(f.tg.send.call_count, 1)
        rc, quiet = self.cli('tick', '--effects', '--trigger-state-json', json.dumps(event['state']), snapshot=fixtures.snap([], 1))
        self.assertEqual(rc, 0); self.assertIs(quiet['fire'], False)
        self.assertEqual(quiet['state']['cursor']['last_uid'], 1)


if __name__ == '__main__':
    unittest.main()
