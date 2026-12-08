import contextlib
import importlib.util
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from datetime import datetime, timezone

SCRIPT = Path(__file__).resolve().parents[1] / 'x_digest_prefetch.py'
spec = importlib.util.spec_from_file_location('health_prefetch', SCRIPT)
assert spec is not None and spec.loader is not None
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)


class HealthTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = str(Path(self.tmp.name) / 'x.sqlite3')
        self.accounts = Path(self.tmp.name) / 'accounts.yaml'
        self.accounts.write_text('accounts:\n  - handle: alice\n    category: Base\n  - handle: bob\n    category: AI\n')
        self.con = sqlite3.connect(self.db)
        self.addCleanup(self.con.close)
        self.con.execute('CREATE TABLE tweets (created_at_utc TEXT, category TEXT, text TEXT, priority TEXT, favorite_count INTEGER, views_count INTEGER, handle TEXT, url TEXT, retweet_count INTEGER)')
        self.con.execute('CREATE TABLE state (key TEXT PRIMARY KEY, value TEXT)')
        self.end = datetime(2026, 12, 8, 13, tzinfo=timezone.utc)
        self.start = datetime(2026, 12, 8, 6, tzinfo=timezone.utc)
        self.set('collector:last_run_utc', '2026-12-08T13:03:00+00:00')
        self.set('last_seen_at:alice', '2026-12-08T13:02:30+00:00')
        self.set('last_seen_at:bob', '2026-12-08T13:02:40+00:00')

    def set(self, k, v):
        self.con.execute('INSERT OR REPLACE INTO state VALUES (?,?)', (k, v))
        self.con.commit()

    def run_prefetch(self):
        out = io.StringIO()
        window = (self.start, self.end, self.start, self.end, 'X digest (08–15 Israel)')
        with patch.object(p, 'DB_PATH', self.db), patch.object(p, 'ACCOUNTS_FILE', str(self.accounts)), patch.object(p, 'digest_window', return_value=window), contextlib.redirect_stdout(out):
            p.main()
        return json.loads(out.getvalue())

    def health(self, **kw):
        h = dict(started_at_utc='2026-12-08T13:02:00+00:00', finished_at_utc='2026-12-08T13:03:00+00:00', total=2, succeeded=2, failed=0, status='ok', error_counts={}, failed_handles=[], fetched=0, upserted=0)
        h.update(kw)
        self.set('collector:last_health', json.dumps(h))

    def test_accounts_count_from_actual_config(self):
        self.assertEqual(self.run_prefetch()['accounts_count'], 2)

    def test_no_removed_categories_or_historical_rows(self):
        for cat in ['Solana', 'Venice', 'Base']:
            self.con.execute('INSERT INTO tweets VALUES (?,?,?,?,?,?,?,?,?)', ('2026-12-08T12:00:00+00:00', cat, 'agent funding announcement long enough for digest', 'high', 10, 200, 'alice', 'https://x.com/alice/status/1', 0))
        self.con.commit()
        d = self.run_prefetch()
        self.assertEqual(list(d['selected_posts_by_category']), ['Base', 'Polymarket', 'Perps', 'AI'])
        self.assertEqual(d['raw_posts_checked'], 1)
        self.assertNotIn('Solana', str(d['format_rules']))
        self.assertNotIn('Venice', str(d['format_rules']))

    def test_structured_partial_health_and_compact_errors(self):
        self.health(succeeded=1, failed=1, status='degraded', error_counts={'http_500': 1}, failed_handles=['bob'])
        d = self.run_prefetch()
        self.assertEqual(d['collector_health']['status'], 'degraded')
        self.assertEqual(d['collector_health']['succeeded'], 1)
        self.assertIn('http_500', d['collector_last_errors'])

    def test_structured_full_failure_not_empty_success(self):
        self.health(succeeded=0, failed=2, status='failed', error_counts={'http_500': 2}, failed_handles=['alice','bob'])
        d = self.run_prefetch()
        self.assertEqual(d['collector_health']['status'], 'failed')
        self.assertTrue(d['collector_last_errors'])

    def test_stale_collector_is_not_healthy_even_without_errors(self):
        self.set('collector:last_run_utc', '2026-12-08T06:03:00+00:00')
        d = self.run_prefetch()
        self.assertEqual(d['collector_health']['status'], 'stale')
        self.assertIn('stale', d['collector_last_errors'])

    def test_legacy_errors_use_success_checkpoints_not_truncated_lines(self):
        self.set('collector:last_errors', '\n'.join('bob: HTTPError: HTTP Error 500' for _ in range(20)))
        self.set('last_seen_at:bob', '2026-12-08T06:02:00+00:00')
        d = self.run_prefetch()
        self.assertEqual(d['collector_health']['succeeded'], 1)
        self.assertEqual(d['collector_health']['failed'], 1)
        self.assertEqual(d['collector_health']['status'], 'degraded')

    def test_invalid_health_fails_closed(self):
        self.set('collector:last_health', '{bad')
        d = self.run_prefetch()
        self.assertEqual(d['collector_health']['status'], 'unknown')
        self.assertTrue(d['collector_last_errors'])

    def test_missing_database_does_not_create_file(self):
        target = str(Path(self.tmp.name) / 'missing.sqlite3')
        with patch.object(p, 'DB_PATH', target), self.assertRaises(sqlite3.OperationalError):
            p.main()
        self.assertFalse(Path(target).exists())

    def test_empty_success_is_different_from_failure(self):
        self.health()
        d = self.run_prefetch()
        self.assertEqual(d['collector_health']['status'], 'ok')
        self.assertEqual(d['raw_posts_checked'], 0)
        self.assertEqual(d['collector_last_errors'], '')

    def test_prefetch_does_not_modify_database(self):
        before = Path(self.db).read_bytes()
        self.run_prefetch()
        self.assertEqual(before, Path(self.db).read_bytes())


if __name__ == '__main__':
    unittest.main()
