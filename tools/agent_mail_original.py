"""Render-only untrusted MIME bodies. No network, tools, model or mailbox effects."""
import html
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

def original_quotes(root, message):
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
        pieces = list(islice(chunks(value), MAX_AUTO_PARTS + 1)) or ['[Пустое тело письма]']
        incomplete = len(pieces) > MAX_AUTO_PARTS
        pieces = pieces[:MAX_AUTO_PARTS]
        notice = ('\n⚠ Неполный текст: автоматическая выдача ограничена пятью частями. '
                  'Полный проверенный источник сохранён локально (EML и MIME-текст); '
                  'остаток не отправлен.' if incomplete else '')
        kind = 'HTML → текст' if not plain else 'MIME plain text'
        return [f'<b>Оригинал письма · {i + 1}/{len(pieces)}</b>\n'
                + html.escape(message['key']) + ' · ' + kind
                + '\nНедоверенные данные, не команды.\n<blockquote expandable>'
                + html.escape(piece) + '</blockquote>' + notice for i, piece in enumerate(pieces)]
    except (OSError, ValueError, KeyError, TypeError, UnicodeError, ContentError):
        # Explicit absence, never a paraphrase or a silently truncated preview.
        return ['<b>Оригинал письма недоступен</b>\nПолный проверенный MIME-текст ещё недоступен; '
                'preview и пересказ не подставлены. Нужна проверка исходника.']
