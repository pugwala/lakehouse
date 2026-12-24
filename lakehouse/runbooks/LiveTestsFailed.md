# LiveTestsFailed

**Severity:** warning · **Fires when:** the last run of the live tests failed · **Comes from:** live-tests (lakehouse/live_tests.py), through the Pushgateway

## What it means

Every Sunday at 09:00 Central, `lakehouse/acceptance` tests the running lakehouse end to end. At least one test failed,
none could run, or the suite got stuck and was stopped after an hour. Something may be broken that no other alert
watches.

## What to check

1. What failed: `docker compose --profile core logs --tail 200 live-tests`. The last lines name each failed test.
2. Is another alert firing? Several tests want a lakehouse where nothing is, so fix that one first.
3. Did today's `daily_lake` succeed? Many tests read what it built.

## How to fix it

- Fix what the failed test describes; its first lines say what it checks.
- Then run them again: `docker compose --profile core exec -T live-tests python lakehouse/live_tests.py --now` (about 7
  minutes). Use that and not `pytest`: it records the outcome, and holds this alert meanwhile so the tests that want
  a quiet lakehouse can pass.
- A test that fails only now and then is a problem with the test: fix it, or people stop reading this alert.

## When it clears

When a run passes. It also goes quiet while a run is in progress, for two hours at most, so a "Resolved" notice on a
Sunday morning may only mean the next run has started.
