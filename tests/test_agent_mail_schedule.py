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

    def test_virtual_sixty_second_schedule_skips_worker_overlap_not_intake(self):
        data = json.loads((ROOT / 'examples/mail-schedule.example.json').read_text())
        interval = {row['id']: row['period_seconds'] for row in data['tasks']}
        starts = {'mail-intake': [], 'mail-delivery': []}
        busy_until = {'mail-intake': 0, 'mail-delivery': 0}
        durations = {'mail-intake': 19, 'mail-delivery': 150}
        for now in range(0, 301, 60):
            for kind in starts:
                self.assertEqual(now % interval[kind], 0)
                if now >= busy_until[kind]:
                    starts[kind].append(now)
                    busy_until[kind] = now + durations[kind]
        self.assertEqual(starts['mail-intake'], [0, 60, 120, 180, 240, 300])
        self.assertEqual(starts['mail-delivery'], [0, 180])


if __name__ == '__main__':
    unittest.main()
