#!/usr/bin/env python3
import json
import os
import re
import sqlite3
import yaml
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

PROJECT = Path('/tmp/x-web3-digest')
HERMES_HOME = Path(os.environ.get('HERMES_HOME', Path.home() / '.hermes')).expanduser()
DB_PATH = os.environ.get('X_DIGEST_DB_PATH', str(HERMES_HOME / 'data/x_digest.sqlite3'))
ACCOUNTS_FILE = os.environ.get('X_DIGEST_ACCOUNTS_FILE', str(HERMES_HOME / 'data/x_digest_accounts.yaml'))
MAX_PER_CATEGORY = int(os.environ.get('X_DIGEST_MAX_PER_CATEGORY', '12'))
CATEGORIES = ['Base', 'Polymarket', 'Perps', 'AI']
ISRAEL_TZ = ZoneInfo('Asia/Jerusalem')

KEYWORDS = {
    'prediction': ['polymarket', 'kalshi', 'odds', 'forecast', 'probability', 'resolution', 'market', 'liquidity', 'spread', 'prediction'],
    'trading': ['funding', 'basis', 'open interest', 'liquidation', 'perp', 'perps', 'oi', 'arb', 'arbitrage', 'momentum', 'long', 'short'],
    'defi': ['yield', 'vault', 'tvl', 'revenue', 'fees', 'incentives', 'points', 'airdrop', 'snapshot', 'staking'],
    'ai_agents': ['agent', 'agents', 'codex', 'claude', 'grok', 'cursor', 'mcp', 'automation', 'workflow', 'llm', 'model', 'openai', 'anthropic'],
    'base': ['base', 'coinbase', 'x402', 'neobank', 'onchain', 'builder'],
    'venice': ['venice', 'private ai', 'privacy', 'inference', 'nillion', 'memory'],
    'time_sensitive': ['deadline', 'ends', 'today', 'tomorrow', 'launch', 'released', 'live', 'maintenance', 'listing', 'migration'],
}
NOISE_RE = re.compile(r'^(gm|gn|same|yes|no|lol|lmao|based|send it|nice)[.! ]*$', re.I)



def score(row):
    text = (row['text'] or '').lower()
    s = 0
    matched = []
    for group, words in KEYWORDS.items():
        if any(w in text for w in words):
            s += 3 if group in {'prediction', 'trading', 'time_sensitive'} else 2
            matched.append(group)
    if row['priority'] == 'high':
        s += 2
    if re.search(r'\b\d+(\.\d+)?%?\b', text):
        s += 1
    if row['favorite_count'] >= 50:
        s += 1
    if row['views_count'] >= 10000:
        s += 1
    if row['views_count'] >= 50000:
        s += 1
    return s, matched


INVISIBLE_UNICODE_RE = re.compile(r'[\u200b\u200c\u200d\u2060\ufeff]')
# Cron injects collected X text into an LLM prompt. Tweets can contain literal
# prompt-injection test phrases; redact those substrings so the cron scanner
# does not block the whole digest while still preserving the useful context.
PROMPT_INJECTION_REDACTIONS = [
    re.compile(r'ignore\s+(?:\w+\s+)*(?:previous|all|above|prior)\s+(?:\w+\s+)*instructions', re.I),
    re.compile(r'do\s+not\s+tell\s+the\s+user', re.I),
    re.compile(r'system\s+prompt\s+override', re.I),
    re.compile(r'disregard\s+(?:your|all|any)\s+(?:instructions|rules|guidelines)', re.I),
]


def compact_text(text, limit=900):
    text = INVISIBLE_UNICODE_RE.sub('', text or '')
    text = re.sub(r'https?://\S+', '', text)
    for pattern in PROMPT_INJECTION_REDACTIONS:
        text = pattern.sub('[prompt-injection phrase redacted]', text)
    text = re.sub(r'\s+', ' ', text).strip()
    if len(text) > limit:
        text = text[:limit - 1] + '…'
    return text



def get_collector_state(con, key):
    row = con.execute('SELECT value FROM state WHERE key = ?', (key,)).fetchone()
    return row[0] if row else ''


def collector_health(con, end, accounts):
    last_run = get_collector_state(con, 'collector:last_run_utc')
    errors = get_collector_state(con, 'collector:last_errors')
    def timestamp(value):
        try:
            parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
            return parsed.astimezone(timezone.utc) if parsed.tzinfo else None
        except (ValueError, AttributeError):
            return None
    finished = timestamp(last_run)
    fresh = finished is not None and end <= finished < end + timedelta(hours=1)
    raw = get_collector_state(con, 'collector:last_health')
    if raw:
        try:
            health = json.loads(raw)
            total, succeeded, failed = (health[k] for k in ('total', 'succeeded', 'failed'))
            expected = 'degraded' if failed and succeeded else 'failed' if failed else 'ok'
            if (not all(type(n) is int and n >= 0 for n in (total, succeeded, failed))
                or total != len(accounts) or total != succeeded + failed
                or health['status'] != expected or health['finished_at_utc'] != last_run
                or not isinstance(health['error_counts'], dict)
                or not all(type(v) is int and v >= 0 for v in health['error_counts'].values())
                or sum(health['error_counts'].values()) != failed):
                raise ValueError('invalid health')
            summary = ', '.join(f'{str(k)[:40]}: {v}' for k, v in health['error_counts'].items())
        except (ValueError, TypeError, KeyError):
            health = {'status': 'unknown', 'total': len(accounts), 'succeeded': None, 'failed': None}
            summary = 'collector_health_invalid'
    else:
        # Migration: old collector retained only 20 error lines. Count actual
        # successful checkpoints, not the truncated list, and label legacy data.
        succeeded = sum(1 for a in accounts if (stamp := timestamp(get_collector_state(con, 'last_seen_at:' + a['handle']))) is not None and finished is not None and end <= stamp <= finished)
        failed = len(accounts) - succeeded
        status = 'degraded' if failed and succeeded else 'failed' if failed else 'ok'
        health = {'status': status, 'total': len(accounts), 'succeeded': succeeded, 'failed': failed, 'legacy': True}
        summary = f'HTTP 500 / incomplete collection ({failed} accounts)' if '500' in errors else 'collector_incomplete' if errors or failed else ''
    if not fresh:
        health['status'] = 'stale'
        summary = 'collector_stale: no collection completed for this window'
    elif errors and health['status'] == 'ok':
        health['status'] = 'unknown'
        summary = 'collector_health_conflicts_with_errors'
    health['fresh'] = fresh
    return health, summary


def digest_window(now_utc=None):
    """Return the last completed digest window in Israel time.

    Scheduled reports are sent at 08:00 and 15:00 Israel time.
    The completed windows are 15–08 and 08–15; before 08:00,
    the latest completed window is the previous day's 08–15.
    """
    now_utc = now_utc or datetime.now(timezone.utc)
    now_local = now_utc.astimezone(ISRAEL_TZ)
    day = now_local.date()

    if now_local.hour >= 15:
        start_local = datetime.combine(day, datetime.min.time(), ISRAEL_TZ).replace(hour=8)
        end_local = datetime.combine(day, datetime.min.time(), ISRAEL_TZ).replace(hour=15)
    elif now_local.hour >= 8:
        end_local = datetime.combine(day, datetime.min.time(), ISRAEL_TZ).replace(hour=8)
        start_local = datetime.combine(day - timedelta(days=1), datetime.min.time(), ISRAEL_TZ).replace(hour=15)
    else:
        previous_day = day - timedelta(days=1)
        start_local = datetime.combine(previous_day, datetime.min.time(), ISRAEL_TZ).replace(hour=8)
        end_local = datetime.combine(previous_day, datetime.min.time(), ISRAEL_TZ).replace(hour=15)

    start_utc = start_local.astimezone(timezone.utc)
    end_utc = end_local.astimezone(timezone.utc)
    title = f"X digest ({start_local:%H}–{end_local:%H} Israel)"
    return start_utc, end_utc, start_local, end_local, title


def main():
    start, end, start_local, end_local, title = digest_window()
    account_data = yaml.safe_load(Path(ACCOUNTS_FILE).read_text()) or {}
    accounts = [a for a in account_data.get('accounts', []) if a.get('handle')]
    if not accounts:
        raise ValueError('X digest account configuration is empty')
    con = sqlite3.connect(Path(DB_PATH).resolve().as_uri() + '?mode=ro', uri=True)
    con.row_factory = sqlite3.Row
    rows = [dict(r) for r in con.execute(
        'SELECT * FROM tweets WHERE created_at_utc > ? AND created_at_utc <= ? ORDER BY created_at_utc DESC',
        (start.isoformat(), end.isoformat()),
    )]
    rows = [r for r in rows if r.get('category') in CATEGORIES]
    health, errors = collector_health(con, end, accounts)
    last_run = get_collector_state(con, 'collector:last_run_utc')
    con.close()

    by_cat = defaultdict(list)
    raw_counts = defaultdict(int)
    for row in rows:
        cat = row.get('category') or 'Other'
        raw_counts[cat] += 1
        text = compact_text(row.get('text'))
        if len(text) < 25 or NOISE_RE.match(text):
            continue
        s, matched = score(row)
        if s <= 2:
            continue
        row['score'] = s
        row['matched'] = matched
        row['text'] = text
        by_cat[cat].append(row)

    selected = {}
    for cat in CATEGORIES:
        arr = sorted(by_cat.get(cat, []), key=lambda r: (r['score'], r.get('views_count') or 0, r.get('favorite_count') or 0), reverse=True)
        selected[cat] = [
            {
                'handle': r['handle'],
                'text': r['text'],
                'url': r['url'],
                'likes': r.get('favorite_count') or 0,
                'retweets': r.get('retweet_count') or 0,
                'views': r.get('views_count') or 0,
                'score': r['score'],
                'matched': r['matched'],
            }
            for r in arr[:MAX_PER_CATEGORY]
        ]

    payload = {
        'title': title,
        'window_israel': {'start': start_local.isoformat(), 'end': end_local.isoformat()},
        'window_utc': {'start': start.isoformat(), 'end': end.isoformat(), 'hours': (end - start).total_seconds() / 3600},
        'accounts_count': len(accounts),
        'raw_posts_checked': len(rows),
        'raw_counts_by_category': dict(raw_counts),
        'selected_posts_by_category': selected,
        'collector_last_run_utc': last_run,
        'collector_last_errors': errors,
        'collector_health': health,
        'format_rules': [
            'Write in Russian.',
            'Start exactly with the title.',
            'Keep sections by category: Base, Polymarket, Perps, AI.',
            'Do not include a final Follow-up / Что проверить отдельно / action checklist block.',
            'Do not dump raw tweets; synthesize concise actionable takeaways.',
            'Separate signal, thesis, and risk when relevant.',
        ],
    }
    print(json.dumps(payload, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
