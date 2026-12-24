# LiveTestsStale

**Severity:** warning · **Fires when:** the live tests haven't finished a run in 8 days, passed or failed · **Comes from:** live-tests (lakehouse/live_tests.py), through the Pushgateway

## What it means

The weekly test of the running lakehouse has stopped happening. Nothing is known to be broken, but nobody has checked.

## What to check

1. `docker compose --profile core ps live-tests` and `docker compose --profile core logs --tail 100 live-tests`.
2. Does the Pushgateway answer? The timer waits when it can't tell when the last run was (TargetDown would say so).
3. Did a run start and never end? The log shows tests but no line starting `live-tests:` after them.

## How to fix it

- The service isn't running: `docker compose --profile core up -d live-tests` (named, so the loader doesn't run).
- Run them now: `docker compose --profile core exec -T live-tests python lakehouse/live_tests.py --now`.

## When it clears

When a run finishes, passed or failed. A failed one raises LiveTestsFailed instead.
