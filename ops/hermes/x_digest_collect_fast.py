#!/usr/bin/env python3
import json
import os
import sqlite3
import sys
import time
import random
from collections import Counter
from queue import Queue, Empty
from threading import Thread
from urllib.error import HTTPError, URLError
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import yaml

PROJECT = Path('/tmp/x-web3-digest')
HERMES_HOME = Path(os.environ.get('HERMES_HOME', Path.home() / '.hermes')).expanduser()
DB_PATH = os.environ.get('X_DIGEST_DB_PATH', str(HERMES_HOME / 'data/x_digest.sqlite3'))
# Keep the account list in durable Hermes data, not /tmp. /tmp is lost on reboot,
# which broke catch-up runs after server downtime.
ACCOUNTS_FILE = os.environ.get('X_DIGEST_ACCOUNTS_FILE', str(HERMES_HOME / 'data/x_digest_accounts.yaml'))
MAX_WORKERS = int(os.environ.get('X_DIGEST_COLLECT_WORKERS', '6'))
COLLECTION_TIMEOUT = 210.0
REQUEST_TIMEOUT = int(os.environ.get('X_DIGEST_REQUEST_TIMEOUT', '25'))
# Cost-control default: use since_id deltas and fetch only new tweets.
# Set X_DIGEST_REFRESH_LATEST=1 only for temporary metric refresh runs when
# outlier scoring needs updated engagement metrics and SocialData budget allows it.
REFRESH_LATEST = os.environ.get('X_DIGEST_REFRESH_LATEST', '').strip().lower() in {'1', 'true', 'yes'}
INCREMENTAL_ONLY = not REFRESH_LATEST
SOCIALDATA_BASE = 'https://api.socialdata.tools/twitter/search'


def now_utc_iso():
    return datetime.now(timezone.utc).isoformat()


def read_secret(path):
    p = Path(path).expanduser()
    return p.read_text().strip() if p.exists() else ''


def api_key():
    key = os.environ.get('SOCIALDATA_KEY', '').strip()
    return key or read_secret('~/.hermes/secrets/socialdata_api_key') or read_secret('~/.openclaw/secrets/socialdata_api_key')


def load_accounts():
    data = yaml.safe_load(Path(ACCOUNTS_FILE).read_text()) or {}
    out = []
    for a in data.get('accounts') or []:
        if not a.get('handle'):
            continue
        out.append({
            'handle': str(a['handle']).lstrip('@'),
            'label': str(a.get('label') or a['handle']).lstrip('@'),
            'category': str(a.get('category') or ''),
            'priority': str(a.get('priority') or 'normal'),
        })
    return out


def open_db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.execute('PRAGMA journal_mode=WAL')
    con.execute('PRAGMA busy_timeout=30000')
    return con


def init_db(con):
    con.execute('''
        CREATE TABLE IF NOT EXISTS tweets (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            handle TEXT NOT NULL,
            label TEXT NOT NULL,
            category TEXT,
            priority TEXT,
            tweet_id TEXT NOT NULL,
            created_at_utc TEXT NOT NULL,
            text TEXT NOT NULL,
            url TEXT NOT NULL,
            is_reply INTEGER NOT NULL DEFAULT 0,
            is_retweet INTEGER NOT NULL DEFAULT 0,
            is_quote INTEGER NOT NULL DEFAULT 0,
            favorite_count INTEGER DEFAULT 0,
            retweet_count INTEGER DEFAULT 0,
            reply_count INTEGER DEFAULT 0,
            quote_count INTEGER DEFAULT 0,
            views_count INTEGER DEFAULT 0,
            raw_json TEXT,
            inserted_at_utc TEXT NOT NULL,
            last_collected_at_utc TEXT,
            UNIQUE(handle, tweet_id)
        )
    ''')
    cols = {r[1] for r in con.execute('PRAGMA table_info(tweets)')}
    if 'last_collected_at_utc' not in cols:
        con.execute('ALTER TABLE tweets ADD COLUMN last_collected_at_utc TEXT')
    con.execute('CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
    con.commit()


def get_state(con, key, default=''):
    row = con.execute('SELECT value FROM state WHERE key = ?', (key,)).fetchone()
    return row[0] if row else default


def set_state(con, key, value):
    con.execute('INSERT INTO state(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value', (key, value))


class CollectionError(RuntimeError):
    """Only a fixed safe category, never provider text or request headers."""


def error_code(exc):
    if isinstance(exc, CollectionError):
        return str(exc)
    if isinstance(exc, HTTPError):
        return f'http_{int(exc.code)}'
    if isinstance(exc, TimeoutError) or (isinstance(exc, URLError) and isinstance(exc.reason, TimeoutError)):
        return 'timeout'
    if isinstance(exc, URLError):
        return 'network'
    return 'internal_error'


def fetch_account(account, last_id, key, deadline=None):
    if deadline is None:
        deadline = time.monotonic() + COLLECTION_TIMEOUT
    handle = account['handle']
    query = f'from:{handle} -filter:replies'
    if INCREMENTAL_ONLY and last_id:
        query += f' since_id:{last_id}'
    url = SOCIALDATA_BASE + '?' + urlencode({'query': query, 'type': 'Latest'})
    req = Request(url, headers={'Authorization': f'Bearer {key}', 'Accept': 'application/json'})
    for attempt in range(2):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise CollectionError('deadline')
        try:
            with urlopen(req, timeout=min(REQUEST_TIMEOUT, remaining)) as resp:
                try:
                    data = json.loads(resp.read().decode())
                except (ValueError, UnicodeError):
                    raise CollectionError('invalid_response') from None
            if not isinstance(data, dict) or not isinstance(data.get('tweets'), list):
                raise CollectionError('invalid_response')
            if time.monotonic() >= deadline:
                raise CollectionError('deadline')
            return account, data['tweets']
        except Exception as exc:
            code = error_code(exc)
            if isinstance(exc, HTTPError):
                exc.close()
            retryable = code in {'http_429', 'http_500', 'http_502', 'http_503', 'http_504', 'timeout'}
            if attempt == 1 or not retryable:
                raise CollectionError(code) from None
            delay = 5.0 + random.uniform(0.0, 2.0)
            if deadline - time.monotonic() <= delay:
                raise CollectionError('deadline') from None
            time.sleep(delay)


def parse_dt(value):
    if not value:
        return now_utc_iso()
    return datetime.fromisoformat(value.replace('Z', '+00:00')).astimezone(timezone.utc).isoformat()


def metric_int(tw, *keys):
    for key in keys:
        value = tw.get(key)
        if value not in (None, ''):
            try:
                return int(value)
            except (TypeError, ValueError):
                continue
    return 0


def save_tweets(con, account, tweets):
    upserted = 0
    max_seen = 0
    handle = account['handle']
    for tw in tweets:
        text = (tw.get('full_text') or tw.get('text') or '').strip()
        tweet_id = str(tw.get('id_str') or tw.get('id') or '')
        if not text or not tweet_id:
            continue
        if tw.get('in_reply_to_status_id_str') or tw.get('retweeted_status'):
            continue
        if tweet_id.isdigit():
            max_seen = max(max_seen, int(tweet_id))
        collected_at = now_utc_iso()
        cur = con.execute('''
            INSERT INTO tweets(
                handle,label,category,priority,tweet_id,created_at_utc,text,url,
                is_reply,is_retweet,is_quote,favorite_count,retweet_count,reply_count,quote_count,views_count,
                raw_json,inserted_at_utc,last_collected_at_utc
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(handle, tweet_id) DO UPDATE SET
                label=excluded.label,
                category=excluded.category,
                priority=excluded.priority,
                text=excluded.text,
                url=excluded.url,
                is_quote=excluded.is_quote,
                favorite_count=excluded.favorite_count,
                retweet_count=excluded.retweet_count,
                reply_count=excluded.reply_count,
                quote_count=excluded.quote_count,
                views_count=excluded.views_count,
                raw_json=excluded.raw_json,
                last_collected_at_utc=excluded.last_collected_at_utc
        ''', (
            handle, account['label'], account['category'], account['priority'], tweet_id,
            parse_dt(tw.get('tweet_created_at') or tw.get('created_at')), text,
            f'https://x.com/{handle}/status/{tweet_id}',
            1 if tw.get('in_reply_to_status_id_str') else 0,
            1 if tw.get('retweeted_status') else 0,
            1 if tw.get('is_quote_status') else 0,
            metric_int(tw, 'favorite_count', 'likes', 'like_count'),
            metric_int(tw, 'retweet_count', 'retweets'),
            metric_int(tw, 'reply_count', 'replies'),
            metric_int(tw, 'quote_count', 'quotes'),
            metric_int(tw, 'views_count', 'view_count', 'views', 'impression_count'),
            json.dumps(tw, ensure_ascii=False), collected_at, collected_at
        ))
        upserted += cur.rowcount
    if max_seen:
        set_state(con, f'last_seen_id:{handle}', str(max_seen))
    set_state(con, f'last_seen_at:{handle}', now_utc_iso())
    return upserted


def main():
    started_at = now_utc_iso()
    deadline = time.monotonic() + COLLECTION_TIMEOUT
    key = api_key()
    if not key:
        print('SOCIALDATA_KEY missing', file=sys.stderr)
        return 1
    accounts = load_accounts()
    con = open_db()
    init_db(con)
    last_ids = {a['handle']: get_state(con, f"last_seen_id:{a['handle']}", '') for a in accounts}
    errors = {}
    succeeded = 0
    upserted_total = 0
    fetched_total = 0
    work = Queue()
    results = Queue()
    for index, account in enumerate(accounts):
        work.put((index, account))

    def worker():
        # Workers never touch SQLite. Daemon threads allow the CLI to exit at
        # the deadline even if DNS/socket read ignores urllib's socket timeout.
        # Late results are discarded; queued work never starts after deadline.
        while time.monotonic() < deadline:
            try:
                index, account = work.get_nowait()
            except Empty:
                return
            try:
                _, tweets = fetch_account(account, last_ids[account['handle']], key, deadline)
                results.put((index, tweets, None))
            except Exception as exc:
                results.put((index, None, error_code(exc)))

    for _ in range(min(max(1, MAX_WORKERS), len(accounts))):
        Thread(target=worker, daemon=True).start()
    pending = set(range(len(accounts)))
    while pending:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            index, tweets, code = results.get(timeout=remaining)
        except Empty:
            break
        pending.remove(index)
        if code:
            errors[index] = code
            continue
        # A malformed tweet must not partially persist or advance checkpoints.
        con.execute('SAVEPOINT account_save')
        try:
            count = save_tweets(con, accounts[index], tweets)
            con.execute('RELEASE account_save')
            con.commit()
            upserted_total += count
            fetched_total += len(tweets)
            succeeded += 1
        except Exception as exc:
            con.execute('ROLLBACK TO account_save')
            con.execute('RELEASE account_save')
            errors[index] = error_code(exc)
    for index in pending:
        errors[index] = 'deadline'
    finished_at = now_utc_iso()
    failed = len(errors)
    status = 'degraded' if failed and succeeded else 'failed' if failed else 'ok'
    health = {
        'started_at_utc': started_at, 'finished_at_utc': finished_at,
        'total': len(accounts), 'succeeded': succeeded, 'failed': failed,
        'status': status, 'fetched': fetched_total, 'upserted': upserted_total,
        'error_counts': dict(Counter(errors.values())),
        'failed_handles': [accounts[i]['handle'] for i in sorted(errors)],
    }
    # Fixed categories only: no exception strings, URLs, headers or bodies.
    lines = [f"{accounts[i]['handle'][:100].replace(chr(10), '').replace(chr(13), '')}: {errors[i]}" for i in sorted(errors)]
    set_state(con, 'collector:last_run_utc', finished_at)
    set_state(con, 'collector:last_mode', 'fast_parallel')
    set_state(con, 'collector:last_errors', '\n'.join(lines))
    set_state(con, 'collector:last_health', json.dumps(health, ensure_ascii=False))
    con.commit()
    con.close()
    if failed:
        print(f'X collector {status}: failed={failed}/{len(accounts)}; upserted={upserted_total}; fetched={fetched_total}', file=sys.stderr)
    return (2 if succeeded else 1) if failed else 0


if __name__ == '__main__':
    sys.exit(main())

