# CubeDown

**Severity:** critical · **Fires when:** Cube hasn't said it's ready for 5 minutes · **Comes from:** blackbox, asking Cube's own `/readyz` on the Compose network (`monitoring/prometheus/prometheus.yml`)

## What it means

Cube is stopped, or running but unable to answer queries. The dashboards, the analyst Jupyter and the AI agent all get
their numbers from it, so they fail, even though their own pages still open and SiteDown stays quiet. The lake itself
and the daily load are fine.

## What to check

1. `docker compose --profile core ps cube` and `docker compose --profile core logs --tail 100 cube`.
2. Is catalog-pg up? Cube reads the lake's catalog from it (see PostgresDown).
3. Did the model just change? A mistake in `lakehouse/cube/model/` stops Cube compiling it, and the log names the file:
   `git log --oneline -5 -- cube`.

## How to fix it

- It stopped or hangs: `docker compose --profile core restart cube`.
- A model mistake: undo or fix the change, then restart Cube, which rereads its model only at start.
- `bash scripts/bootstrap.sh --check` then confirms the masks still match OpenMetadata.

## When it clears

When Cube says it's ready again, at the next probe (every 30 seconds).
