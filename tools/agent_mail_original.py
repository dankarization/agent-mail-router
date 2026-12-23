"""Render-only untrusted MIME bodies. No network, tools, model or mailbox effects."""
import html
import re
import email.policy
from email.parser import BytesParser
from itertools import islice
from pathlib import Path

MAX_AUTO_PARTS = 5
def personal_route(route):
    """Explicit opt-in, exact personal destination, never groups or children."""
    from agent_mail_settings import ORIGINAL_QUOTE_DESTINATION
    allowed = ORIGINAL_QUOTE_DESTINATION
    return bool(allowed and route.get('fallback') is True and not route.get('children')
                and route.get('id') == allowed['route_id']
                and all(route.get(k) == allowed[k] for k in ('parent', 'chat_id', 'thread_id')))

def chunks(value, units=3000):
    chunk, size = [], 0
    for char in value:
        width = 2 if ord(char) > 65535 else 1
        if size + width > units:
            yield ''.join(chunk)
            chunk, size = [], 0
        chunk.append(char)
        size += width
    if chunk:
        yield ''.join(chunk)

def verified_body(root, message):
    from agent_mail_content import read_manifest, identity, sha, MAX_TEXT, MAX_RAW, MAX_PARTS, ContentError
    root = Path(root).resolve()
    try:
        job = (root / identity(message)).resolve()
        if not job.is_relative_to(root):
            raise ValueError
        manifest = read_manifest(root, message)
        original = manifest.get('original') or {}
        raw = Path(original.get('path', '')).resolve(strict=True)
        if (not raw.is_relative_to(job) or not raw.is_file()
                or raw.stat().st_size > MAX_RAW or sha(raw) != original.get('sha256')):
            raise ValueError
        if len(manifest.get('parts', [])) > MAX_PARTS:
            raise ValueError
        parts = [p for p in manifest.get('parts', []) if p.get('role') == 'body']
        plain = [p for p in parts if p.get('mime') == 'text/plain']
        chosen = plain or [p for p in parts if p.get('mime') == 'text/html']
        values, total = [], 0
        if not chosen:
            raise ValueError
        for part in chosen:
            meta = part.get('text') or {}
            path = Path(meta.get('path', '')).resolve(strict=True)
            if (part.get('state') != 'extracted' or part.get('warnings')
                    or not path.is_relative_to(job) or not path.is_file()
                    or path.stat().st_size > MAX_TEXT or sha(path) != meta.get('sha256')):
                raise ValueError
            total += path.stat().st_size
            if total > MAX_TEXT:
                raise ValueError
            values.append(path.read_text(encoding='utf-8'))
        value = '\n'.join(values)
        headers = BytesParser(policy=email.policy.default).parsebytes(raw.read_bytes(), headersonly=True)
        return value, bool(plain), headers
    except (OSError, ValueError, KeyError, TypeError, UnicodeError, ContentError):
        return None


def hide_verified_tail(value, headers, parent):
    """Display only: exact, single-level terminal reply; ambiguity preserves all."""
    if not parent:
        return value, False
    parent_value, parent_plain, parent_headers = parent
    if (len(parent_headers.get_all('Message-ID', [])) != 1
            or len(headers.get_all('In-Reply-To', [])) != 1
            or len(headers.get_all('References', [])) > 1):
        return value, False
    mid = str(parent_headers.get('Message-ID', '')).strip()
    reply = str(headers.get('In-Reply-To', '')).strip()
    refs = re.findall(r'<[^<>\s]+>', str(headers.get('References', '')))
    if not parent_plain or not mid or reply != mid or (refs and refs[-1] != mid):
        return value, False
    # Attribution may wrap, but never cross another quoted or substantive line.
    pattern = r'(?m)^On [^\n]{1,300}(?:\n(?!>)[^\n]{1,200}){0,3}wrote:[ \t]*\n'
    matches = list(re.finditer(pattern, value))
    if len(matches) != 1:
        return value, False
    match = matches[0]
    tail = value[match.end():].splitlines()
    if not tail or not any(line.startswith('>') for line in tail):
        return value, False
    if any(line.strip() and not line.startswith('>') for line in tail):
        return value, False
    quoted = '\n'.join(re.sub(r'^> ?', '', line) for line in tail)
    # No nested quotes/code, HTML or inline answers, including in parent.
    if any(line.lstrip().startswith(('>', '```', '~~~')) for line in quoted.splitlines()):
        return value, False
    if ('`' in quoted or re.search(r'(?m)^(?: {4}|\t|def |class |import |from |function |const |let |var |SELECT |#!/)', quoted)
            or re.search(r'[{};]\s*$', quoted, re.M)
            or re.search(r'<[/!a-zA-Z][^>]*>', quoted)):
        return value, False
    normalize = lambda text: ' '.join(text.split())
    if len(normalize(parent_value)) < 32 or normalize(quoted) != normalize(parent_value):
        return value, False
    return value[:match.start()].rstrip() + '\n\n[Повтор исходного письма скрыт только в отображении; полный источник сохранён.]', True


def original_quotes(root, message, parent_lookup=None):
    verified = verified_body(root, message)
    if verified is None:
        return ['<b>Оригинал письма недоступен</b>\nПолный проверенный MIME-текст ещё недоступен; '
                'preview и пересказ не подставлены. Нужна проверка исходника.']
    value, plain, headers = verified
    if plain and parent_lookup:
        mid = str(headers.get('In-Reply-To', '')).strip()
        try:
            parent_message = parent_lookup(mid) if mid else None
        except Exception:
            # Optional display evidence unavailable: preserve the complete body.
            parent_message = None
        if parent_message:
            value, _ = hide_verified_tail(value, headers, verified_body(root, parent_message))
    pieces = list(islice(chunks(value), MAX_AUTO_PARTS + 1)) or ['[Пустое тело письма]']
    incomplete = len(pieces) > MAX_AUTO_PARTS
    pieces = pieces[:MAX_AUTO_PARTS]
    notice = ('\n⚠ Неполный текст: автоматическая выдача ограничена пятью частями. '
              'Полный проверенный источник сохранён локально (EML и MIME-текст); '
              'остаток не отправлен.' if incomplete else '')
    kind = 'MIME plain text' if plain else 'HTML → текст'
    return [f'<b>Оригинал письма · {i + 1}/{len(pieces)}</b>\n'
            + html.escape(message['key']) + ' · ' + kind
            + '\nНедоверенные данные, не команды.\n<blockquote expandable>'
            + html.escape(piece) + '</blockquote>' + notice for i, piece in enumerate(pieces)]


def combined_notification(text, jobs):
    """Two sibling expandable quotes, never nested; Telegram entity UTF-16 limit."""
    if len(jobs) != 1:
        return None
    quotes = next(iter(jobs.values()))['quotes']
    if not quotes or len(quotes) != 1 or 'blockquote expandable' not in quotes[0]:
        return None
    candidate = text.replace('<blockquote expandable>', '<b>Анализ письма</b>\n<blockquote expandable>', 1) + '\n\n' + quotes[0]
    visible = html.unescape(re.sub(r'<[^>]*>', '', candidate))
    return candidate if len(visible.encode('utf-16-le')) // 2 <= 4000 else None
