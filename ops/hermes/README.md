# Hermes X/Web3 digest runtime

These adapters are the versioned source for the live Hermes collector/prefetch. The repository-root application is a separate older deployment path; editing it alone does not update Hermes cron.

## Install scope

- Copy `x_digest_collect_fast.py` and `x_digest_prefetch.py` into the active default profile's `$HERMES_HOME/scripts/`.
- Apply `digest_prompt.txt` to the EXISTING `x-web3-digest` through `cronjob_manage update`; set `skills=[]`, `enabled_toolsets=[]`. Preserve the existing model inheritance, delivery and schedule.
- Collector: existing `x-web3-digest-collector`, script-only, `02 08,15` Asia/Jerusalem. Digest: `07 08,15`. The two completed source windows are `(15:00,08:00]` and `(08:00,15:00]`; DST is named-zone aware.
- Collector delivery and failure delivery are `local`: detailed failure remains in cron/state; the digest gives one compact source-health notice instead of duplicate collector alerts.
- Do not overwrite another profile or publish tests. No daemon restart is required: each cron invocation reads its script afresh.

## Configuration

- `X_DIGEST_DB_PATH`: default `$HERMES_HOME/data/x_digest.sqlite3`; runtime DB, never commit it.
- `X_DIGEST_ACCOUNTS_FILE`: default `$HERMES_HOME/data/x_digest_accounts.yaml`; existing source configuration stays untouched.
- `SOCIALDATA_KEY`: existing environment/secret-file resolution; never log it.
- `X_DIGEST_COLLECT_WORKERS`: default 6 (previously 12).
- `X_DIGEST_REQUEST_TIMEOUT`: default 25 seconds; limited by remaining collection budget.
- `X_DIGEST_REFRESH_LATEST`: default off. Preserve incremental `since_id` cost control. At most two attempts per account, transient HTTP 429/500/502/503/504 or timeouts only. Retry delay 5–7 seconds; no full-collector rerun.

## Health contract

`state[collector:last_health]` records start/finish, account totals, successes/failures, `ok/degraded/failed`, fetched/upserted counts and categorized failures. Existing state keys remain supported. All bounded per-account errors are retained, not just the last 20.

- Exit 0: every configured account successfully queried; valid `tweets=[]` is not a failure.
- Exit 2: partial failure; successful records/checkpoints are retained, failed checkpoints unchanged.
- Exit 1: complete failure or missing API key. Other startup/SQLite errors also remain nonzero.
- Quiet stdout; concise safe stderr on error. Raw provider bodies/request credentials are not logged.
- Six daemon queue workers share a 210-second collection deadline. Threads never write SQLite and late results are discarded. Socket/DNS hangs cannot keep the standalone process alive indefinitely. Persistence/SQLite locks are outside this collection budget.
- The prefetch opens SQLite read-only and validates structured health. During migration, it derives legacy successes from per-account timestamps, not the previously truncated error list. Fresh collection must finish in the hour following the completed window boundary. Corrupt/missing-current health is not healthy.
- Prefetch reports the actual configured account count; only Base/Polymarket/Perps/AI appear in the report. Historical excluded-category rows remain untouched in SQLite.

## Verification

```sh
python -m unittest discover -s ops/hermes/tests -p 'test_x_digest*.py' -v
```

Tests use isolated databases and mocked external boundaries, not live API requests or Telegram publication. They cover retry limits, auth no-retry, response shape, deadlines, partial/full failures, checkpoint preservation, safe diagnostics, actual account counting, removed categories, readonly behavior, legacy migration and adjacent/DST windows.

A live read-only prefetch plus a tool-free model preview proves formatting and source-health plumbing, not upstream availability or Telegram delivery. The next scheduled collection/digest must be checked separately. Do not clear historic cron errors or mark upstream HTTP 500 fixed based on offline tests.

## Known retained constraints

- SocialData availability remains an external dependency; lower concurrency/backoff are mitigation, not a proven cure.
- The existing single-page incremental collector has no pagination/backfill guarantee, and missing source-window posts can remain missing. This repair does not claim exhaustive X coverage.
- Missing-key/startup failures can leave the prior health record unchanged; freshness validation prevents next-window reuse as healthy.
- Jev removal is scoped to this digest, not a global edit of other scheduled reports.
