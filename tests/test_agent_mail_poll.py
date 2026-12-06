"""Offline polling contracts; all IMAP and delivery dependencies are mocks."""
import importlib.util
import io
import json
import sys
import time
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools'))
spec = importlib.util.spec_from_file_location('snapshot_test_support', ROOT / 'tools/tests/test_agent_mail_snapshot.py')
support = importlib.util.module_from_spec(spec)
spec.loader.exec_module(support)
mail = support.mail

class PollTests(unittest.TestCase):
    def test_quiet_has_no_search_fetch_or_model(self):
        client = support.FakeIMAP(1)
        start = time.perf_counter()
        with patch.object(mail, 'read_message', side_effect=AssertionError('unexpected work')):
            result, code = mail.snapshot(client, {'uidvalidity': '77', 'last_uid': 1})
        elapsed = time.perf_counter() - start
        self.assertEqual((code, result['messages'], result['has_more']), (0, [], False))
        self.assertEqual(client.calls, [('EXAMINE',)])
        self.assertLess(elapsed, 1)
        print(f'mock quiet snapshot: {elapsed * 1000:.3f} ms')

    def test_quiet_does_not_hide_pending_batch(self):
        spec = importlib.util.spec_from_file_location('router_test_support', ROOT / 'tools/tests/test_agent_mail_router.py')
        helpers = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(helpers)
        router = helpers.m
        with tempfile.TemporaryDirectory() as directory:
            routes = router.routes_at(ROOT / 'examples/routes.example.json')
            routes['alpha']['message_ids'] = ['<alpha@test.local>']
            store = router.Store(Path(directory) / 'mail.sqlite3', routes)
            try:
                store.bootstrap({'cursor': {'uidvalidity': '77', 'last_uid': 0}})
                store.ingest(helpers.snap([helpers.msg(1, reply='<alpha@test.local>')]))
                first = store.batch()
                self.assertIsNotNone(first)
                quiet, _ = mail.snapshot(support.FakeIMAP(1), store.get('cursor'))
                store.ingest(quiet)
                self.assertEqual(store.batch()['batch_id'], first['batch_id'])
            finally:
                store.db.close()

    def test_sparse_window_and_boundary_arrival(self):
        client = support.FakeIMAP(1)
        client.high = 8193
        client.messages[4097] = dict(client.messages[1])
        client.messages[8193] = dict(client.messages[1])
        cursor = {'uidvalidity': '77', 'last_uid': 1}
        seen = []
        while True:
            result, _ = mail.snapshot(client, cursor)
            seen += [m['uid'] for m in result['messages']]
            cursor = result['next_cursor']
            if not result['has_more']:
                break
        self.assertEqual(seen, [4097, 8193])
        self.assertEqual(cursor['last_uid'], 8193)
        for call in client.calls:
            if call[0] == 'SEARCH':
                low, high = map(int, call[3].split(':'))
                self.assertLessEqual(high - low + 1, mail.SEARCH_UID_WINDOW)

    def test_no_skip_when_window_exceeds_batch(self):
        client = support.FakeIMAP(12)
        first, _ = mail.snapshot(client, limit=10)
        second, _ = mail.snapshot(client, first['next_cursor'], limit=10)
        self.assertTrue(first['has_more'])
        self.assertEqual(first['next_cursor']['last_uid'], 10)
        self.assertEqual([m['uid'] for m in second['messages']], [11, 12])

    def test_reset_and_boundary_arrivals(self):
        client = support.FakeIMAP(1, '88')
        reset, code = mail.snapshot(client, {'uidvalidity': '77', 'last_uid': 1})
        self.assertEqual(code, 3)
        self.assertIsNone(reset['next_cursor'])
        client = support.FakeIMAP(1)
        def arrive(c):
            c.messages[2] = dict(c.messages[1]); c.high = 2
        client.before_search = arrive
        first, _ = mail.snapshot(client)
        client.before_search = None
        second, _ = mail.snapshot(client, first['next_cursor'])
        self.assertEqual([m['uid'] for m in first['messages']], [1])
        self.assertEqual([m['uid'] for m in second['messages']], [2])

    def test_error_timeout_never_returns_cursor(self):
        for error, expected in [(mail.SnapshotError('timeout'), 'timeout'), (OSError('private'), 'mail_check_failed')]:
            output = io.StringIO()
            with patch.object(mail, 'load_profile', side_effect=error), redirect_stdout(output):
                self.assertEqual(mail.main(['--cursor', '{"uidvalidity":"77","last_uid":0}']), 1)
            response = json.loads(output.getvalue())
            self.assertEqual(response['error'], expected)
            self.assertNotIn('next_cursor', response)

    def test_search_outside_window_fails_closed(self):
        client = support.FakeIMAP(1)
        client.high = 9000
        client.uid = Mock(return_value=('OK', [b'9000']))
        with self.assertRaisesRegex(mail.SnapshotError, 'search_outside_snapshot'):
            mail.snapshot(client)

if __name__ == '__main__':
    unittest.main()
