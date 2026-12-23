"""Synthetic display-only boundaries. No external transports or mailbox."""
import html
import json
import re
import unittest
from email.message import EmailMessage
from unittest.mock import patch
import agent_mail_original as original
from test_agent_mail_original import OriginalTests
from test_agent_mail_router import m, DAY, msg

class CombinedTests(OriginalTests):
    # Do not inherit the separate-mode tests; same synthetic setup only.
    def run(self, result=None):
        return unittest.TestCase.run(self, result)

    def setUp(self):
        super().setUp()
        self.combine = patch.object(original, 'combined_notification', wraps=REAL_COMBINE)
        self.combine.start()
        self.addCleanup(self.combine.stop)

    def test_combined_two_sibling_quotes_and_no_repeat(self):
        message, batch = self.accept()
        self.mime(message, 'Fresh <& data 😀')
        self.send_primary()
        text = self.telegram.send.call_args.args[1]
        self.assertEqual(text.count('<blockquote expandable>'), 2)
        self.assertIn('Fresh &lt;&amp; data 😀', text)
        self.assertNotIn('Fresh', self.gateway.inject.call_args.args[1])
        self.assertLessEqual(len(html.unescape(re.sub('<[^>]*>', '', text)).encode('utf-16-le')) // 2, 4000)
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'quiet')
        self.assertEqual(self.telegram.send.call_count, 1)
        self.store.complete(batch['batch_id'], [__import__('test_agent_mail_router').result(self.route['id'])])
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'quiet')

    def test_combined_unknown_restart_no_second_original(self):
        message, _ = self.accept()
        self.mime(message, 'body')
        self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)
        self.telegram.send.return_value = {'status': 'unknown', 'error': 'telegram_ack_unknown'}
        with patch.object(m, 'record_error', return_value={}), self.assertRaises(m.MailError):
            self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)
        self.store.db.close()
        self.store = m.Store(self.root / 'mail.sqlite3', {self.route['id']: self.route})
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'quiet')
        self.assertEqual(self.telegram.send.call_count, 1)

    def test_overflow_falls_back_limited(self):
        message, _ = self.accept()
        self.mime(message, '😀<&' * 14000)
        self.send_primary()
        self.assertEqual(self.telegram.send.call_args.args[1].count('<blockquote expandable>'), 1)
        for _ in range(5):
            self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'sent')
        self.assertIn('Неполный текст', self.telegram.send.call_args.args[1])
        self.assertEqual(self.store.dispatch_one(self.gateway, self.telegram, lambda: DAY)['status'], 'quiet')

    def test_notify_target_tamper_never_bundles(self):
        message, _ = self.accept()
        self.mime(message, 'PRIVATE BODY')
        with self.store.db:
            self.store.db.execute("update effects set target='invalid' where kind='notify'")
        self.send_primary()
        self.assertNotIn('PRIVATE BODY', self.telegram.send.call_args.args[1])

    def test_notify_coordinates_revoked_no_original_read(self):
        message, _ = self.accept()
        self.mime(message, 'PRIVATE BODY')
        sid, payload = self.store.db.execute('select id,payload from summaries').fetchone()
        summary=json.loads(payload); summary['route_snapshot']['chat_id']='invalid'
        with self.store.db:
            self.store.db.execute('update summaries set payload=? where id=?',(json.dumps(summary),sid))
        with patch.object(original, 'original_quotes', side_effect=AssertionError('no read')):
            self.send_primary()
        self.assertNotIn('PRIVATE BODY',self.telegram.send.call_args.args[1])

    def test_deferred_retry_uses_frozen_body_and_no_duplicate(self):
        message, _ = self.accept(); self.mime(message, 'first body')
        self.store.dispatch_one(self.gateway,self.telegram,lambda:DAY)
        self.telegram.send.return_value={'status':'deferred'}
        self.assertEqual(self.store.dispatch_one(self.gateway,self.telegram,lambda:DAY)['status'],'pending')
        first=self.telegram.send.call_args.args[1]
        self.telegram.send.return_value={'status':'sent','receipt':'ok'}
        with patch.object(original,'original_quotes',side_effect=AssertionError('frozen')):
            self.store.dispatch_one(self.gateway,self.telegram,lambda:DAY)
        self.assertEqual(first,self.telegram.send.call_args.args[1])
        self.assertEqual(self.store.dispatch_one(self.gateway,self.telegram,lambda:DAY)['status'],'quiet')

    def test_verified_mime_parent_tail_is_display_only(self):
        parent=msg(900); text='Long parent paragraph for verified matching. With signature.\n-- \nSender'
        self.mime(parent,text)
        child=msg(901)
        root,raw=self.mime(child,'Fresh answer.\n\nOn Tue, Sender wrote:\n'+ '\n'.join('> '+line for line in text.splitlines()))
        from email import policy
        from email.parser import BytesParser
        from agent_mail_content import materialize
        mailobj=BytesParser(policy=policy.default).parsebytes(raw.read_bytes())
        mailobj['In-Reply-To']=parent['message_id'];mailobj['References']=parent['message_id']
        raw.write_bytes(mailobj.as_bytes());materialize(raw,raw.parent,child,root)
        before=raw.read_bytes()
        quote=''.join(original.original_quotes(root,child,lambda mid:parent))
        self.assertIn('Fresh answer.',quote);self.assertIn('скрыт',quote);self.assertNotIn('Long parent paragraph',quote)
        self.assertEqual(raw.read_bytes(),before)
        self.assertNotIn('скрыт',''.join(original.original_quotes(root,child,lambda mid:None)))
        with patch.object(self.store,'original_parent',side_effect=RuntimeError('local evidence unavailable')):
            self.assertNotIn('скрыт',''.join(original.original_quotes(root,child,self.store.original_parent)))

# Avoid rerunning inherited legacy tests in combined mode.
for name in list(vars(OriginalTests)):
    if name.startswith('test_') and name not in CombinedTests.__dict__:
        setattr(CombinedTests, name, None)
REAL_COMBINE = original.combined_notification

class TailTests(unittest.TestCase):
    value = 'Original paragraph long enough for strict verification.\nSecond line.\n\n-- \nSender signature'
    def headers(self):
        h = EmailMessage(); h['Message-ID'] = '<child@example.invalid>'
        h['In-Reply-To'] = '<parent@example.invalid>'; h['References'] = '<parent@example.invalid>'
        return h
    def parent(self):
        h = EmailMessage(); h['Message-ID'] = '<parent@example.invalid>'
        return self.value, True, h
    def reply(self):
        return 'Fresh answer.\n\nOn Tue, Example\n <sender@example.invalid> wrote:\n' + '\n'.join('> ' + x for x in self.value.splitlines()) + '\n'
    def test_verified_tail_wrapping_empty_quotes_signature(self):
        value, hidden = original.hide_verified_tail(self.reply(), self.headers(), self.parent())
        self.assertTrue(hidden); self.assertIn('Fresh answer.', value)
        self.assertIn('скрыт', value); self.assertNotIn('Sender signature', value)
        wrapped = self.reply().replace('Original paragraph long enough', 'Original paragraph\n> long enough')
        self.assertTrue(original.hide_verified_tail(wrapped, self.headers(), self.parent())[1])
    def test_missing_headers_wrong_parent_mismatch_inline_nested_html_code_preserved(self):
        for value in [self.reply() + 'Fresh after quote', self.reply().replace('> Second', 'inline answer\n> Second'), self.reply().replace('> Second', '>> Second'), self.reply().replace('> Second', '> <b>Second</b>'), self.reply().replace('> Second', '> ```Second'), self.reply().replace('> Second', '>     code'), self.reply().replace('Second', 'different'), '> arbitrary\n> quote']:
            with self.subTest(case=value[:12]):
                self.assertEqual(original.hide_verified_tail(value, self.headers(), self.parent()), (value, False))
        duplicate=self.headers(); duplicate['In-Reply-To']='<other@example.invalid>'
        self.assertFalse(original.hide_verified_tail(self.reply(), duplicate, self.parent())[1])
        self.assertFalse(original.hide_verified_tail(self.reply(), EmailMessage(), self.parent())[1])
        self.assertFalse(original.hide_verified_tail(self.reply(), self.headers(), None)[1])
    def test_utf16_entity_boundary(self):
        jobs={'0':{'quotes':['<blockquote expandable>'+'😀'*1990+'</blockquote>']}}
        self.assertIsNone(original.combined_notification('x'*19, jobs))
        self.assertIsNotNone(original.combined_notification('x'*18, jobs))

# Imported fixture base is not a second discovered test suite.
del OriginalTests
