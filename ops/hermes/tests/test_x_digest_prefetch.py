import contextlib
import importlib.util
import io
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

spec = importlib.util.spec_from_file_location('x_digest_prefetch', Path(__file__).resolve().parents[1] / 'x_digest_prefetch.py')
assert spec is not None and spec.loader is not None
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
TZ = ZoneInfo('Asia/Jerusalem')


class DigestWindowTests(unittest.TestCase):
    def window(self, date, hour, minute=0):
        return m.digest_window(datetime.fromisoformat(date).replace(hour=hour, minute=minute, tzinfo=TZ))

    def test_schedule_and_midnight(self):
        for date, hour, minute, start, end, title in [
            ('2026-10-29', 7, 59, '2026-10-28T08:00:00+02:00', '2026-10-28T15:00:00+02:00', 'X digest (08–15 Israel)'),
            ('2026-10-29', 0, 0, '2026-10-28T08:00:00+02:00', '2026-10-28T15:00:00+02:00', 'X digest (08–15 Israel)'),
            ('2026-10-29', 8, 0, '2026-10-28T15:00:00+02:00', '2026-10-29T08:00:00+02:00', 'X digest (15–08 Israel)'),
            ('2026-10-29', 14, 59, '2026-10-28T15:00:00+02:00', '2026-10-29T08:00:00+02:00', 'X digest (15–08 Israel)'),
            ('2026-10-29', 15, 0, '2026-10-29T08:00:00+02:00', '2026-10-29T15:00:00+02:00', 'X digest (08–15 Israel)'),
            ('2026-10-29', 23, 59, '2026-10-29T08:00:00+02:00', '2026-10-29T15:00:00+02:00', 'X digest (08–15 Israel)'),
        ]:
            with self.subTest(date=date, hour=hour, minute=minute):
                a, b, local_a, local_b, label = self.window(date, hour, minute)
                self.assertEqual((local_a.isoformat(), local_b.isoformat(), label), (start, end, title))
                self.assertEqual((a, b), (local_a.astimezone(timezone.utc), local_b.astimezone(timezone.utc)))

    def test_dst_spring_and_fall(self):
        for date, hours, start_offset, end_offset in [('2026-03-27', 16, 2, 3), ('2026-10-25', 18, 3, 2)]:
            with self.subTest(date=date):
                start, end, local_start, local_end, _ = self.window(date, 8)
                self.assertEqual((end - start).total_seconds() / 3600, hours)
                self.assertEqual(local_start.utcoffset().total_seconds() / 3600, start_offset)
                self.assertEqual(local_end.utcoffset().total_seconds() / 3600, end_offset)

    def test_sql_boundaries_partition_adjacent_windows(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / 'test.sqlite3')
            accounts = Path(tmp) / 'accounts.yaml'
            accounts.write_text('accounts:\n  - handle: fixture\n    category: Base\n')
            con = sqlite3.connect(db)
            con.execute('CREATE TABLE tweets (created_at_utc TEXT, category TEXT, text TEXT, priority TEXT, favorite_count INTEGER, views_count INTEGER, handle TEXT, url TEXT, retweet_count INTEGER)')
            con.execute('CREATE TABLE state (key TEXT, value TEXT)')
            for stamp in ['2026-10-28T13:00:00+00:00', '2026-10-28T13:00:01+00:00', '2026-10-29T06:00:00+00:00', '2026-10-29T06:00:01+00:00', '2026-10-29T13:00:00+00:00', '2026-10-29T13:00:01+00:00']:
                con.execute('INSERT INTO tweets VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)', (stamp, 'Base', 'base agent release long enough for selection', 'normal', 0, 0, stamp, stamp, 0))
            con.commit()
            con.close()
            def run(hour):
                out = io.StringIO()
                with patch.object(m, 'DB_PATH', db), patch.object(m, 'ACCOUNTS_FILE', str(accounts)), patch.object(m, 'digest_window', return_value=self.window('2026-10-29', hour)), contextlib.redirect_stdout(out):
                    m.main()
                return json.loads(out.getvalue())
            morning, afternoon = run(8), run(15)
            self.assertEqual([p['handle'] for p in morning['selected_posts_by_category']['Base']], ['2026-10-29T06:00:00+00:00', '2026-10-28T13:00:01+00:00'])
            self.assertEqual([p['handle'] for p in afternoon['selected_posts_by_category']['Base']], ['2026-10-29T13:00:00+00:00', '2026-10-29T06:00:01+00:00'])
            self.assertEqual((morning['raw_posts_checked'], afternoon['raw_posts_checked']), (2, 2))


if __name__ == '__main__':
    unittest.main()
