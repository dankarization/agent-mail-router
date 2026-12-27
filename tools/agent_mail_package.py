"""Complete verified local MIME packages. No network, rendering or executable mail.
Handles refer to MIME leaf indexes in a verified EML, never mail-provided paths.
"""
import base64
import email.policy
import hashlib
import json
import re
from email.parser import BytesParser
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urlsplit

MAX_RAW = 64 * 1024 * 1024
MAX_PARTS = 256
MAX_DECODED = 96 * 1024 * 1024

class PackageError(ValueError):
    pass

def digest(value):
    return hashlib.sha256(value).hexdigest()

class Links(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.links = []; self.text = []
    def handle_starttag(self, tag, attrs):
        for key, value in attrs:
            if key in ('href', 'src') and value:
                self.links.append(value)
    def handle_data(self, data):
        self.text.append(data)

def url(value):
    try:
        parsed = urlsplit(value)
        return bool(parsed.scheme.lower() in ('https', 'http') and parsed.hostname
                    and not parsed.username and not parsed.password
                    and not any(ord(c) < 33 for c in value))
    except ValueError:
        return False

def verified_raw(root, manifest, expected_source):
    root = Path(root).resolve(strict=True)
    if manifest.get('source') != expected_source:
        raise PackageError('source_mismatch')
    meta = manifest.get('original', {})
    path = Path(meta.get('path', '')).resolve(strict=True)
    # manifest itself is local trusted metadata; EML filenames are never consulted.
    if not path.is_relative_to(root) or not path.is_file():
        raise PackageError('source_path_invalid')
    with path.open('rb') as stream:
        raw = stream.read(MAX_RAW + 1)
    if len(raw) > MAX_RAW or len(raw) != meta.get('bytes') or digest(raw) != meta.get('sha256'):
        raise PackageError('source_integrity_failed')
    return raw

def build(root, manifest, expected_source):
    raw = verified_raw(root, manifest, expected_source)
    mail = BytesParser(policy=email.policy.default).parsebytes(raw)
    for header in ('From', 'Message-ID', 'In-Reply-To', 'References'):
        if len(mail.get_all(header, [])) > 1:
            raise PackageError('ambiguous_headers')
    addresses = mail['From'].addresses if mail['From'] else []
    if (len(addresses) != 1 or addresses[0].addr_spec != expected_source['sender']
            or str(mail.get('Message-ID', '')) != expected_source['message_id']):
        raise PackageError('identity_mismatch')
    parts = []; links = []; full_text = []; total = 0; walked = 0
    for part in mail.walk():
        walked += 1
        if walked > MAX_PARTS or part.defects:
            raise PackageError('mime_structure_invalid')
        if part.get_content_type() == 'message/rfc822':
            raise PackageError('nested_message_requires_review')
        if part.is_multipart():
            continue
        data = part.get_payload(decode=True)
        if data is None:
            raise PackageError('mime_decode_failed')
        if part.defects:
            raise PackageError('mime_decode_failed')
        total += len(data)
        if total > MAX_DECODED:
            raise PackageError('decoded_limit')
        mime = part.get_content_type()
        item = {'id': str(len(parts)), 'mime': mime, 'bytes': len(data),
                'sha256': digest(data), 'filename': part.get_filename(),
                'disposition': part.get_content_disposition(),
                'content_id': str(part.get('Content-ID', '')),
                'access': 'verified-eml-part', 'untrusted': True}
        if mime.startswith('text/'):
            try:
                text = data.decode(part.get_content_charset() or 'us-ascii', errors='strict')
            except (UnicodeError, LookupError):
                raise PackageError('text_decode_failed') from None
            item['text'] = text
            found = re.findall(r'https?://[^\s<>"\']+', text)
            if mime == 'text/html':
                parser = Links(); parser.feed(text); parser.close()
                found += parser.links
                item['html_text'] = '\n'.join(parser.text)
            if part.get_content_disposition() != 'attachment':
                full_text.append(item.get('html_text', text))
            links.extend(x for x in found if url(x))
        parts.append(item)
    if not parts or not full_text:
        raise PackageError('body_missing')
    package = {'schema': 2, 'complete': True, 'key': manifest['key'],
               'source_sha256': digest(raw), 'untrusted_mail': True,
               'authenticated_sender': False,
               'headers': {k: str(mail.get(k, '')) for k in ('Message-ID', 'In-Reply-To', 'References', 'Subject')},
               'text': '\n\n'.join(full_text), 'parts': parts,
               'links': sorted(set(links)), 'remote_fetched': False}
    package['digest'] = digest(json.dumps(package, sort_keys=True, ensure_ascii=False).encode())
    return package

def read_part(root, manifest, expected_source, package_digest, part_id):
    package = build(root, manifest, expected_source)
    if package['digest'] != package_digest or not re.fullmatch(r'0|[1-9][0-9]{0,2}', part_id):
        raise PackageError('handle_invalid')
    part = next((p for p in package['parts'] if p['id'] == part_id), None)
    if part is None:
        raise PackageError('handle_invalid')
    raw = verified_raw(root, manifest, expected_source)
    # Rebuilding protects against replacement between package generation and access.
    if digest(raw) != package['source_sha256']:
        raise PackageError('source_integrity_failed')
    leaves = [p for p in BytesParser(policy=email.policy.default).parsebytes(raw).walk() if not p.is_multipart()]
    data = leaves[int(part_id)].get_payload(decode=True)
    if digest(data) != part['sha256']:
        raise PackageError('part_integrity_failed')
    return {'id': part_id, 'sha256': part['sha256'], 'bytes': len(data),
            'base64': base64.b64encode(data).decode(), 'untrusted': True}
