#!/usr/bin/env python3
"""Offline process check of saved wrapper excerpt; router path alone is replaced.

The excerpt was provided read-only by main for revision
sha256:Gl3yAqogw-YSTev0hkj5VIUBDcCjVc8HqgAe37TpSVY. The stub records argv;
it is not the production router or the summarizer.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

WRAPPER = r'''import json, os, re, subprocess, sys
batch = sys.argv[1]
if not re.fullmatch(r'[a-f0-9]{32}', batch):
    raise SystemExit('batch_id_invalid')
try:
    topics = json.loads(os.environ['MAIL_SUMMARY_JSON'])
except json.JSONDecodeError as exc:
    print(json.dumps({'status':'error','error':'summary_json_invalid','retryable':True,'next_action':'correct_result_only','validation':{'line':exc.lineno,'column':exc.colno,'position':exc.pos}}))
    raise SystemExit(1)
result = subprocess.run([sys.executable, '/home/dankar/.openclaw/workspace/main/tools/syncopia_agent_mail_router.py', 'complete', '--batch', batch, '--result-json', json.dumps(topics, ensure_ascii=False)], check=False)
raise SystemExit(result.returncode)
'''

class WrapperTest(unittest.TestCase):
    def test_wrapper_subprocess_contract(self):
        scratch = os.environ.get('MAIL_ROUTER_TEST_SCRATCH')
        with tempfile.TemporaryDirectory(prefix='mail-wrapper-', dir=scratch) as temp:
            root = Path(temp); stub = root / 'router.py'; record = root / 'argv.json'
            stub.write_text("import json, os, sys\nopen(os.environ['RECORD'], 'w').write(json.dumps(sys.argv[1:]))\nraise SystemExit(int(os.environ.get('STUB_RC', '0')))\n")
            code = WRAPPER.replace("'/home/dankar/.openclaw/workspace/main/tools/syncopia_agent_mail_router.py'", repr(str(stub)))
            self.assertNotEqual(code, WRAPPER)
            env = dict(os.environ, RECORD=str(record))
            batch = 'a' * 32
            def run(b, summary, rc=0):
                e = dict(env, MAIL_SUMMARY_JSON=summary, STUB_RC=str(rc))
                return subprocess.run([sys.executable, '-c', code, b], env=e, text=True, capture_output=True, timeout=10)
            topics = [{'summary': 'ქართული "quotes" \\ $HOME $(touch nowhere)\n'}]
            result = run(batch, json.dumps(topics, ensure_ascii=False))
            self.assertEqual(result.returncode, 0, result.stderr)
            argv = json.loads(record.read_text())
            self.assertEqual(argv[:4], ['complete', '--batch', batch, '--result-json'])
            self.assertEqual(json.loads(argv[4]), topics)
            record.unlink()
            result = run('bad', '[]')
            self.assertNotEqual(result.returncode, 0); self.assertIn('batch_id_invalid', result.stderr)
            self.assertFalse(record.exists())
            result = run(batch, '["bad\x08"]')
            self.assertEqual(result.returncode, 1)
            self.assertEqual(json.loads(result.stdout)['error'], 'summary_json_invalid')
            self.assertFalse(record.exists())
            self.assertEqual(run(batch, '[]', rc=7).returncode, 7)
            self.assertFalse((root / 'nowhere').exists())

if __name__ == '__main__':
    unittest.main(verbosity=2)
