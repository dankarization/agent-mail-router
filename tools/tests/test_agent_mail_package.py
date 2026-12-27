import base64
import copy
import email.policy
from email.message import EmailMessage
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import agent_mail_package as m

class PackageTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);self.root=Path(self.temp.name)
        self.source={'sender':'buyer@example.invalid','message_id':'<one@example.invalid>'}
    def make(self, html=False, attachment=True):
        mail=EmailMessage();mail['From']=self.source['sender'];mail['Message-ID']=self.source['message_id'];mail['Subject']='Untrusted order'
        if html:
            mail.set_content('<p>Заказ продуктов</p><a href="https://example.invalid/order?a=1&amp;b=2">link</a><img src="cid:photo"><img src="https://example.invalid/remote">',subtype='html')
        else:
            mail.set_content('Full order 😀\nhttps://example.invalid/item')
            mail.add_alternative('<b>Full alternative</b>',subtype='html')
        if attachment:
            mail.add_attachment(b'\x89PNG\r\n\x00',maintype='image',subtype='png',filename='../../photo.png',cid='<photo>',disposition='inline')
            mail.add_attachment(b'\x00\xffPDF',maintype='application',subtype='pdf',filename='invoice.pdf')
        raw=mail.as_bytes(policy=email.policy.SMTP);self.path=self.root/'original.eml';self.path.write_bytes(raw)
        self.manifest={'key':'77:12','source':self.source,'original':{'path':str(self.path),'bytes':len(raw),'sha256':m.digest(raw)}}
        return m.build(self.root,self.manifest,self.source)
    def test_full_mime(self):
        p=self.make();self.assertTrue(p['complete']);self.assertEqual(len(p['parts']),4);self.assertIn('Full order 😀',p['text']);self.assertEqual(len(p['links']),1)
        for part in p['parts']:
            data=m.read_part(self.root,self.manifest,self.source,p['digest'],part['id']);self.assertEqual(m.digest(base64.b64decode(data['base64'])),part['sha256'])
    def test_html_links_and_inline(self):
        p=self.make(True);self.assertIn('https://example.invalid/order?a=1&b=2',p['links']);self.assertFalse(p['remote_fetched']);self.assertIn('<photo>',[v['content_id'] for v in p['parts']])
    def test_bad_source(self):
        self.make()
        with self.assertRaises(m.PackageError):m.build(self.root,self.manifest,dict(self.source,sender='other@example.invalid'))
    def test_tampered(self):
        self.make();self.path.write_bytes(b'changed')
        with self.assertRaises(m.PackageError):m.build(self.root,self.manifest,self.source)
    def test_outside_path(self):
        self.make();self.manifest['original']['path']=str(self.root.parent/'outside.eml')
        with self.assertRaises((m.PackageError,OSError)):m.build(self.root,self.manifest,self.source)
    def test_handle_digest_and_path(self):
        p=self.make()
        for token,part in [('0'*64,'0'),(p['digest'],'../0'),(p['digest'],'999')]:
            with self.assertRaises(m.PackageError):m.read_part(self.root,self.manifest,self.source,token,part)
    def test_stable(self):
        p=self.make();self.assertEqual(p,m.build(self.root,self.manifest,self.source))
    def test_no_loss_long_text(self):
        mail=EmailMessage();mail['From']=self.source['sender'];mail['Message-ID']=self.source['message_id'];text='long 😀'*20000;mail.set_content(text)
        raw=mail.as_bytes();self.path=self.root/'raw';self.path.write_bytes(raw);meta={'key':'77:1','source':self.source,'original':{'path':str(self.path),'bytes':len(raw),'sha256':m.digest(raw)}}
        self.assertEqual(m.build(self.root,meta,self.source)['text'].rstrip(),text)
    def test_unsafe_links(self):
        self.assertFalse(m.url('file:///etc/passwd'));self.assertFalse(m.url('https://user:pass@example.invalid'));self.assertFalse(m.url('javascript:alert(1)'))
    def test_invalid_base64(self):
        self.make();raw=b'From: buyer@example.invalid\nMessage-ID: <one@example.invalid>\nContent-Type: text/plain\nContent-Transfer-Encoding: base64\n\n%%%';self.path.write_bytes(raw);self.manifest['original'].update(bytes=len(raw),sha256=m.digest(raw))
        with self.assertRaises(m.PackageError):m.build(self.root,self.manifest,self.source)
    def test_duplicate_identity(self):
        self.make();raw=self.path.read_bytes();raw=b'From: buyer@example.invalid\r\n'+raw;self.path.write_bytes(raw);self.manifest['original'].update(bytes=len(raw),sha256=m.digest(raw))
        with self.assertRaises(m.PackageError):m.build(self.root,self.manifest,self.source)

if __name__=='__main__':unittest.main()
