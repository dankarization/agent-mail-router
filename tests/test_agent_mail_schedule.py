"""Inert 60s scheduler fixture; no scheduler is installed or invoked."""
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class ScheduleFixtureTest(unittest.TestCase):
    def test_disabled_fixture_separates_intake_from_delivery(self):
        data = json.loads((ROOT / 'examples/mail-schedule.example.json').read_text())
        self.assertIs(data['enabled'], False)
        tasks = {row['id']: row for row in data['tasks']}
        self.assertEqual(set(tasks), {'mail-intake', 'mail-delivery'})
        for row in tasks.values():
            self.assertEqual(row['period_seconds'], 60)
            self.assertEqual(row['overlap'], 'skip')
            self.assertIn('<STATE_DIR>', row['argv'])
            self.assertIn('<STATE_DIR>/routes.json', row['argv'])
        self.assertEqual(tasks['mail-intake']['argv'][-1], 'tick')
        self.assertNotIn('--effects', tasks['mail-intake']['argv'])
        self.assertIn('tools/agent_mail_delivery_worker.py', tasks['mail-delivery']['argv'])
        self.assertIn('--budget', tasks['mail-delivery']['argv'])


if __name__ == '__main__':
    unittest.main()
