import contextlib
import importlib.util
import io
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlparse

STAGED = Path(__file__).resolve().parents[1] / 'x_digest_collect_fast.py'
spec = importlib.util.spec_from_file_location('staged_collector', STAGED)
assert spec is not None and spec.loader is not None
c = importlib.util.module_from_spec(spec)
spec.loader.exec_module(c)


def account(handle):
    return dict(handle=handle, label=handle, category='test', priority='normal')


def response(data):
    obj = io.BytesIO(json.dumps(data).encode())
    return obj


def http(code):
    return HTTPError('https://provider/?secret=DO_NOT_LOG', code, 'DO_NOT_LOG', {}, io.BytesIO(b'DO_NOT_LOG'))


class Clock:
    def __init__(self):
        self.value = 0
        self.sleeps = []
    def monotonic(self):
        return self.value
    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.value += seconds


class FetchTests(unittest.TestCase):
    def fetch(self, effects, last='99', deadline=210):
        clock = Clock()
        with patch.object(c, 'urlopen', side_effect=effects) as net, patch.object(c.time, 'monotonic', clock.monotonic), patch.object(c.time, 'sleep', clock.sleep):
            try:
                result = c.fetch_account(account('alice'), last, 'DO_NOT_LOG', deadline)
            except Exception as exc:
                result = exc
        return result, net, clock

    def test_default_concurrency(self):
        self.assertEqual(c.MAX_WORKERS, 6)

    def test_empty_success_and_since_id(self):
        result, net, clock = self.fetch([response({'tweets': []})])
        self.assertEqual(result, (account('alice'), []))
        self.assertEqual(net.call_count, 1)
        self.assertEqual(clock.sleeps, [])
        query = parse_qs(urlparse(net.call_args.args[0].full_url).query)
        self.assertEqual(query, {'query': ['from:alice -filter:replies since_id:99'], 'type': ['Latest']})

    def test_transient_retry_budget_and_spacing(self):
        for code in (429, 500, 502, 503, 504):
            with self.subTest(code=code):
                result, net, clock = self.fetch([http(code), http(code), response({'tweets': []})])
                self.assertIsInstance(result, Exception)
                self.assertEqual(net.call_count, 2)
                self.assertEqual(len(clock.sleeps), 1)
                self.assertTrue(5 <= clock.sleeps[0] <= 7)
                self.assertNotIn('DO_NOT_LOG', str(result))

    def test_timeout_retry_can_recover(self):
        for exc in (TimeoutError('DO_NOT_LOG'), URLError(TimeoutError('DO_NOT_LOG'))):
            result, net, clock = self.fetch([exc, response({'tweets': []})])
            self.assertEqual(result, (account('alice'), []))
            self.assertEqual(net.call_count, 2)

    def test_auth_and_nontransient_errors_never_retry(self):
        for exc in (http(400), http(401), http(403), http(404), http(501), URLError('DO_NOT_LOG'), ValueError('DO_NOT_LOG')):
            with self.subTest(exc=type(exc).__name__):
                result, net, clock = self.fetch([exc, response({'tweets': []})])
                self.assertIsInstance(result, Exception)
                self.assertEqual(net.call_count, 1)
                self.assertEqual(clock.sleeps, [])
                self.assertNotIn('DO_NOT_LOG', str(result))

    def test_invalid_payload_not_empty_success(self):
        for payload in ({}, {'tweets': None}, {'tweets': {}}, {'tweets': 'bad'}, [], None):
            result, net, _ = self.fetch([response(payload)])
            self.assertIsInstance(result, Exception)
            self.assertEqual(net.call_count, 1)

    def test_expired_deadline_never_calls_http(self):
        result, net, _ = self.fetch([], deadline=0)
        self.assertIsInstance(result, Exception)
        net.assert_not_called()

    def test_insufficient_retry_time_does_not_sleep_or_request(self):
        result, net, clock = self.fetch([http(500)], deadline=4)
        self.assertIsInstance(result, Exception)
        self.assertEqual(net.call_count, 1)
        self.assertEqual(clock.sleeps, [])
        self.assertLessEqual(net.call_args.kwargs['timeout'], 4)


class MainTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db = str(Path(self.temp.name) / 'test.sqlite3')
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.object(c, 'DB_PATH', self.db))
        self.stack.enter_context(patch.object(c, 'api_key', return_value='DO_NOT_LOG'))
        # Never permit accidental live HTTP in a main test.
        self.net = self.stack.enter_context(patch.object(c, 'urlopen', side_effect=AssertionError('unexpected HTTP')))
        self.stack.enter_context(patch.object(c, 'MAX_WORKERS', 1))

    def state(self):
        with contextlib.closing(sqlite3.connect(self.db)) as con:
            return dict(con.execute('SELECT key,value FROM state'))

    def run_main(self, handles, effects):
        out, err = io.StringIO(), io.StringIO()
        with patch.object(c, 'load_accounts', return_value=[account(h) for h in handles]), patch.object(c, 'fetch_account', side_effect=effects), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = c.main()
        self.assertEqual(out.getvalue(), '')
        self.assertNotIn('DO_NOT_LOG', err.getvalue())
        return rc, err.getvalue()

    def check_health(self, status, total, succeeded, failed, fetched=0, upserted=0):
        state = self.state()
        health = json.loads(state['collector:last_health'])
        self.assertEqual(set(health), {'started_at_utc', 'finished_at_utc', 'total', 'succeeded', 'failed', 'status', 'fetched', 'upserted', 'error_counts', 'failed_handles'})
        self.assertEqual((health['status'], health['total'], health['succeeded'], health['failed'], health['fetched'], health['upserted']), (status, total, succeeded, failed, fetched, upserted))
        self.assertLessEqual(health['started_at_utc'], health['finished_at_utc'])
        self.assertEqual(state['collector:last_run_utc'], health['finished_at_utc'])
        self.assertEqual(state['collector:last_mode'], 'fast_parallel')
        self.assertEqual(sum(health['error_counts'].values()), failed)
        self.assertEqual(len(health['failed_handles']), failed)
        return health

    def test_empty_feed_is_success(self):
        rc, err = self.run_main(['a'], [(account('a'), [])])
        self.assertEqual(rc, 0)
        self.assertEqual(err, '')
        self.check_health('ok', 1, 1, 0)
        self.assertEqual(self.state()['collector:last_errors'], '')

    def test_partial_preserves_success_and_failed_checkpoint(self):
        con = c.open_db(); c.init_db(con)
        c.set_state(con, 'last_seen_id:b', '77'); con.commit(); con.close()
        tweet = {'id_str': '100', 'full_text': 'kept', 'created_at': '2026-12-08T00:00:00Z'}
        rc, err = self.run_main(['a', 'b'], [(account('a'), [tweet]), RuntimeError('DO_NOT_LOG')])
        self.assertEqual(rc, 2)
        self.assertTrue(err)
        self.check_health('degraded', 2, 1, 1, 1, 1)
        state = self.state()
        self.assertEqual(state['last_seen_id:a'], '100')
        self.assertEqual(state['last_seen_id:b'], '77')
        self.assertNotIn('last_seen_at:b', state)
        with contextlib.closing(sqlite3.connect(self.db)) as con:
            self.assertEqual(con.execute('SELECT text FROM tweets').fetchall(), [('kept',)])

    def test_all_45_errors_retained(self):
        handles = ['a' + str(i) for i in range(45)]
        rc, err = self.run_main(handles, [http(500) for _ in handles])
        self.assertEqual(rc, 1)
        self.assertTrue(err)
        health = self.check_health('failed', 45, 0, 45)
        self.assertEqual(set(health['failed_handles']), set(handles))
        self.assertEqual(health['error_counts'], {'http_500': 45})
        lines = self.state()['collector:last_errors'].splitlines()
        self.assertEqual(len(lines), 45)
        self.assertTrue(all(len(line) <= 300 for line in lines))
        self.assertNotIn('DO_NOT_LOG', '\n'.join(lines))

    def test_deadline_covers_active_and_queued_work(self):
        release = threading.Event()
        self.addCleanup(release.set)
        def blocked(*args):
            release.wait(2)
            return args[0], []
        with patch.object(c, 'COLLECTION_TIMEOUT', 0.02, create=True):
            rc, err = self.run_main(['a', 'b', 'c'], blocked)
        release.set()
        self.assertEqual(rc, 1)
        health = self.check_health('failed', 3, 0, 3)
        self.assertEqual(health['error_counts'], {'deadline': 3})
        self.assertNotIn('last_seen_at:a', self.state())

    def test_deadline_bounds_standalone_process_with_stuck_http(self):
        import subprocess
        import sys
        script = '''
import importlib.util, sys, threading
from pathlib import Path
spec = importlib.util.spec_from_file_location('isolated', sys.argv[1])
c = importlib.util.module_from_spec(spec); spec.loader.exec_module(c)
c.DB_PATH = sys.argv[2]
c.COLLECTION_TIMEOUT = 0.03
c.MAX_WORKERS = 1
c.api_key = lambda: 'FAKE_TEST_KEY'
c.load_accounts = lambda: [dict(handle='a',label='a',category='',priority='normal')]
def stuck(*args, **kwargs):
    threading.Event().wait(60)
c.urlopen = stuck
sys.exit(c.main())
'''
        result = subprocess.run([sys.executable, '-c', script, str(STAGED), self.db], capture_output=True, text=True, timeout=3)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, '')
        self.assertIn('failed=1/1', result.stderr)
        self.check_health('failed', 1, 0, 1)

    def test_real_fetch_partial_with_http_mock_and_fake_clock(self):
        clock = Clock()
        replies = [response({'tweets': []}), http(500), http(500)]
        self.net.side_effect = replies
        with patch.object(c, 'load_accounts', return_value=[account('a'), account('b')]), patch.object(c.time, 'monotonic', clock.monotonic), patch.object(c.time, 'sleep', clock.sleep), contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()) as out:
            rc = c.main()
        self.assertEqual(rc, 2)
        self.assertEqual(out.getvalue(), '')
        self.assertEqual(self.net.call_count, 3)
        self.check_health('degraded', 2, 1, 1)
        self.assertNotIn('last_seen_at:b', self.state())

    def test_malformed_tweet_rolls_back_whole_account(self):
        tweet = {'id_str': '100', 'full_text': 'must roll back'}
        rc, _ = self.run_main(['a'], [(account('a'), [tweet, None])])
        self.assertEqual(rc, 1)
        self.check_health('failed', 1, 0, 1)
        with contextlib.closing(sqlite3.connect(self.db)) as con:
            self.assertEqual(con.execute('SELECT COUNT(*) FROM tweets').fetchone()[0], 0)
        self.assertNotIn('last_seen_id:a', self.state())

    def test_missing_api_key_returns_error(self):
        with patch.object(c, 'api_key', return_value=''), contextlib.redirect_stderr(io.StringIO()) as err:
            rc = c.main()
        self.assertEqual(rc, 1)
        self.assertIn('SOCIALDATA_KEY missing', err.getvalue())


if __name__ == '__main__':
    unittest.main()
