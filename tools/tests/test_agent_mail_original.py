"""Verified quote contract; invented identities, local fixtures, no transports."""
import html
import io
import json
import re
import runpy
import tempfile
import unittest
from contextlib import redirect_stdout
from email.message import EmailMessage
from pathlib import Path
from unittest.mock import Mock, patch

import agent_mail_content as content
import agent_mail_original as original
import agent_mail_settings as settings
from test_agent_mail_router import m, msg, snap, result, DAY, NIGHT
from test_agent_mail_snapshot import mail, FakeIMAP


class OriginalTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.route = {'id': 'general', 'title': 'Synthetic personal inbox', 'parent': settings.ERROR_PARENT, 'chat_id': settings.ERROR_CHAT, 'thread_id': settings.ERROR_THREAD, 'fallback': True, 'children': [], 'message_ids': [], 'task_refs': []}
        self.allowed = {k: self.route[k] for k in ('parent', 'chat_id', 'thread_id')}
        self.allowed['route_id'] = self.route['id']
        self.policy = patch.object(settings, 'ORIGINAL_QUOTE_DESTINATION', self.allowed)
        self.policy.start()
        # These fixtures exercise the separate/overflow presentation.
        separate = patch.object(original, "combined_notification", return_value=None)
        separate.start()
        self.addCleanup(separate.stop)
        self.content_patch = patch.object(m, 'CONTENT_ROOT', self.root / 'content')
        self.content_patch.start()
        self.store = m.Store(self.root / 'mail.sqlite3', {self.route['id']: self.route})
        self.store.bootstrap({'cursor': {'uidvalidity': '77', 'last_uid': 0}})
        self.gateway, self.telegram = Mock(), Mock()
        self.gateway.inject.return_value = 'synthetic-context'
        self.telegram.send.return_value = {'status': 'sent', 'receipt': 'synthetic-receipt'}

    def tearDown(self):
        self.store.db.close()
        self.content_patch.stop()
        self.policy.stop()
        self.tmp.cleanup()

    def accept(self, uid=1, kind='result'):
        message = msg(uid)
        self.store.ingest(snap([message]))
        batch = self.store.batch()
        self.store.complete(batch['batch_id'], [result(self.route['id'], kind)])
        return message, batch

    def mime(self, message, text, subtype='plain', attachment=False):
        mailobj = EmailMessage()
        mailobj['From'] = message['sender']
        mailobj['Message-ID'] = message['message_id']
        mailobj.set_content(text, subtype=subtype)
        if attachment:
            mailobj.add_alternative('<p>alternative only</p>', subtype='html')
            mailobj.add_attachment(b'attachment only', maintype='text', subtype='plain', filename='fixture.txt')
        root = self.root / 'content'
        job = root / content.identity(message)
        job.mkdir(parents=True)
        raw = job / 'original.eml'
        raw.write_bytes(mailobj.as_bytes())
        content.materialize(raw, job, message, root)
        return root, raw

    def send_primary(self):
        for kind in ('context', 'notify'):
            self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['kind'], kind)

    def test_disabled_by_default_no_quote_effect_or_body_read(self):
        with patch.object(settings, 'ORIGINAL_QUOTE_DESTINATION', None), patch.object(original, 'original_quotes', side_effect=AssertionError('no body read')):
            self.accept()
        self.assertEqual([r[0] for r in self.store.db.execute('select kind from effects')], ['context', 'notify'])

    def test_late_manifest_at_dispatch_and_no_context_leak(self):
        message, batch = self.accept()
        payload = json.loads(self.store.db.execute('select payload from summaries').fetchone()[0])
        self.assertIsNone(payload['original_jobs']['0']['quotes'])
        self.mime(message, 'verified <& /approve, literal data')
        self.send_primary()
        self.assertNotIn('verified', self.gateway.inject.call_args.args[1])
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'sent')
        self.assertIn('verified &lt;&amp; /approve', self.telegram.send.call_args.args[1])
        self.assertEqual(self.telegram.send.call_args.args[0]['chat_id'], self.allowed['chat_id'])
        self.assertEqual(self.telegram.send.call_args.args[0]['thread_id'], self.allowed['thread_id'])
        self.store.complete(batch['batch_id'], [result(self.route['id'])])
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'quiet')

    def test_missing_at_dispatch_checked_once_not_waited_forever(self):
        self.accept()
        self.send_primary()
        with patch.object(original, 'original_quotes', wraps=original.original_quotes) as read:
            self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)
            self.assertIn('недоступен', self.telegram.send.call_args.args[1])
            self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)
            self.assertEqual(read.call_count, 1)
        self.accept(2)
        self.send_primary()

    def test_primary_notification_precedes_older_quote(self):
        self.accept()
        self.send_primary()
        self.accept(2)
        with patch.object(original, 'original_quotes', side_effect=AssertionError('quote cannot delay primary')):
            self.send_primary()

    def test_ack_remains_context_only(self):
        self.accept(kind='ack')
        self.assertEqual([r[0] for r in self.store.db.execute('select kind from effects')], ['context'])

    def test_quote_waits_for_daylight(self):
        self.accept()
        self.send_primary()
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: NIGHT)['status'], 'quiet')
        self.assertEqual(self.telegram.send.call_count, 1)

    def test_quote_unknown_no_retry_on_restart(self):
        self.accept()
        self.send_primary()
        self.telegram.send.return_value = {'status': 'unknown', 'error': 'telegram_ack_unknown'}
        with self.assertRaises(m.MailError):
            self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)
        self.store.db.close()
        self.store = m.Store(self.root / 'mail.sqlite3', {self.route['id']: self.route})
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'quiet')
        self.assertEqual(self.telegram.send.call_count, 2)

    def test_unconfirmed_notify_never_sends_original(self):
        self.accept()
        with self.store.db:
            self.store.db.execute("update effects set status='unknown' where kind in ('context','notify')")
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'unavailable')
        self.telegram.send.assert_not_called()

    def test_tampered_coordinates_or_target_fail_closed(self):
        self.accept()
        self.send_primary()
        sid, payload = self.store.db.execute('select id,payload from summaries').fetchone()
        for field in ('parent', 'chat_id', 'thread_id', 'target'):
            with self.subTest(field=field), self.store.db:
                summary = json.loads(payload)
                self.store.db.execute("update effects set status='pending',target=? where kind='original:0'", (self.route['parent'],))
                if field == 'target':
                    self.store.db.execute("update effects set target='invalid' where kind='original:0'")
                else:
                    summary['route_snapshot'][field] = 'invalid'
                self.store.db.execute('update summaries set payload=? where id=?', (json.dumps(summary), sid))
            with patch.object(original, 'original_quotes', side_effect=AssertionError('must not read')):
                self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'rejected')
        self.assertEqual(self.telegram.send.call_count, 1)

    def test_policy_revocation_and_other_routes(self):
        for change in ({'children': ['synthetic-child']}, {'fallback': False}, {'id': 'another'}, {'parent': 'agent:main:telegram:group:-1009000000001:topic:1'}):
            self.assertFalse(original.personal_route(dict(self.route, **change)))
        self.accept()
        self.send_primary()
        with patch.object(settings, 'ORIGINAL_QUOTE_DESTINATION', None):
            self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'rejected')

    def test_fallback_never_redirects_original(self):
        self.accept()
        self.send_primary()
        sid = self.store.db.execute('select id from summaries').fetchone()[0]
        with self.store.db:
            self.store.db.execute('insert into delivery_fallbacks values (?,?,?)', (sid, json.dumps(self.route), '[]'))
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'rejected')

    def test_plain_multipart_escape_exact(self):
        message = msg(1)
        value = ('😀 literal <& /approve\n') * 300
        root, _ = self.mime(message, value, attachment=True)
        quotes = original.original_quotes(root, message)
        decoded = ''.join(html.unescape(re.search(r'<blockquote expandable>(.*)</blockquote>', q, re.S)[1]) for q in quotes)
        self.assertEqual(decoded, value)
        self.assertNotIn('alternative only', ''.join(quotes))
        self.assertNotIn('attachment only', ''.join(quotes))
        self.assertTrue(1 < len(quotes) <= 5)

    def test_html_and_integrity_refusal(self):
        message = msg(1)
        root, raw = self.mime(message, '<p>A &amp; B</p><script>hidden()</script>', subtype='html')
        quotes = ''.join(original.original_quotes(root, message))
        self.assertIn('A &amp; B', quotes)
        self.assertNotIn('hidden()', quotes)
        raw.write_bytes(b'altered')
        self.assertIn('недоступен', ''.join(original.original_quotes(root, message)))

    def test_oversized_source_only_five_effects_explicit_partial(self):
        message, _ = self.accept()
        root, raw = self.mime(message, ('😀 <& literal\n') * 1500)
        self.assertEqual(self.store.db.execute("select count(*) from effects where kind like 'original:%'").fetchone()[0], 1)
        self.send_primary()
        for _ in range(5):
            self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'sent')
        self.assertEqual(self.store.db.execute("select count(*) from effects where kind like 'original:%'").fetchone()[0], 5)
        self.assertIn('Неполный текст', self.telegram.send.call_args.args[1])
        self.assertIn('сохранён локально', self.telegram.send.call_args.args[1])
        self.assertTrue(raw.is_file())
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'quiet')

    def test_empty_ingest_no_redundant_writes_but_pagination_updates(self):
        empty = snap([], 0)
        with patch.object(self.store, 'put', side_effect=AssertionError('redundant write')):
            self.assertIsNone(self.store.ingest(empty))
        empty['has_more'] = True
        self.store.ingest(empty)
        self.assertTrue(self.store.get('has_more'))

    def test_empty_tick_skips_semantic_preflight_and_transports(self):
        output = io.StringIO()
        self.store.db.close()
        with patch.object(m, 'poll', return_value=snap([], 0)), patch.object(m, 'routes_at', return_value={self.route['id']: self.route}), patch.object(m, 'Gateway', return_value=self.gateway), patch.object(m, 'Telegram', return_value=self.telegram), patch('agent_mail_routing_integration.observe_new_ingest', side_effect=AssertionError('empty preflight')), redirect_stdout(output):
            code = m.main(['--state-dir', self.tmp.name, 'tick', '--semantic-preflight'])
        self.assertEqual(code, 0)
        self.assertFalse(json.loads(output.getvalue())['fire'])
        self.telegram.send.assert_not_called()
        self.gateway.inject.assert_not_called()
        self.store = m.Store(self.root / 'mail.sqlite3', {self.route['id']: self.route})


class ProfileTests(unittest.TestCase):
    def test_selected_complete_family_and_real_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'profile'
            with patch.object(mail, 'ENV_PATH', path):
                path.write_text('AGENT_MAIL_USER=' + settings.ACCOUNT + '\nAGENT_MAIL_HOST=imap.example.invalid\nAGENT_MAIL_PASS=synthetic\n')
                self.assertEqual(mail.load_profile()['AGENT_MAIL_USER'], settings.ACCOUNT)
                path.write_text('LOCAL_MAIL_USER=' + settings.ACCOUNT + '\nLOCAL_MAIL_HOST=imap.example.invalid\nLOCAL_MAIL_PASS=synthetic\n')
                with self.assertRaisesRegex(mail.SnapshotError, 'mailbox_identity_mismatch'):
                    mail.load_profile()
                with patch.object(mail, 'PROFILE_KEY_PREFIX', 'LOCAL_MAIL_'):
                    self.assertEqual(mail.load_profile()['AGENT_MAIL_HOST'], 'imap.example.invalid')
                    path.write_text('LOCAL_MAIL_USER=' + settings.ACCOUNT + '\nAGENT_MAIL_HOST=imap.example.invalid\nAGENT_MAIL_PASS=synthetic\n')
                    with self.assertRaisesRegex(mail.SnapshotError, 'mail_profile_incomplete'):
                        mail.load_profile()
                    path.write_text('LOCAL_MAIL_USER=wrong@example.invalid\nLOCAL_MAIL_HOST=imap.example.invalid\nLOCAL_MAIL_PASS=synthetic\n')
                    with self.assertRaisesRegex(mail.SnapshotError, 'mailbox_identity_mismatch'):
                        mail.load_profile()

    def test_invalid_profile_is_fixed_error(self):
        with patch.object(mail.Path, 'read_text', return_value='not-an-assignment'):
            with self.assertRaisesRegex(mail.SnapshotError, 'mail_profile_invalid'):
                mail.load_profile()

    def test_empty_snapshot_has_no_fetch(self):
        fake = FakeIMAP(count=0)
        payload, code = mail.snapshot(fake, {'uidvalidity': '77', 'last_uid': 0})
        self.assertEqual(code, 0)
        self.assertEqual(payload['messages'], [])
        self.assertFalse(any(call[0] == 'FETCH' for call in fake.calls))

    def test_configuration_rejects_group_quote_or_bad_prefix(self):
        for addition in ({'original_quote_destination': {'route_id': 'general', 'parent': 'agent:main:telegram:group:-1009000000001:topic:1', 'chat_id': '-1009000000001', 'thread_id': '1'}}, {'profile_key_prefix': 'invalid prefix'}):
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / 'settings.json'
                path.write_text(json.dumps(dict(settings.CONFIG, **addition)))
                with patch.dict('os.environ', {'MAIL_ROUTER_CONFIG': str(path)}):
                    with self.assertRaises(ValueError):
                        runpy.run_path(settings.__file__)
