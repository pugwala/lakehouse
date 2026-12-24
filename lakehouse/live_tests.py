"""The weekly live tests: run lakehouse/acceptance against the running stack, on a timer of its own.

    docker compose --profile core exec -T live-tests python lakehouse/live_tests.py --now     # run them now
    docker compose --profile core logs live-tests                                             # what the last run said

The live-tests service runs this with no arguments: Sundays at 09:00 Central, after the morning's jobs. It isn't a
Dagster job because the tests start Dagster runs and wait for them, and Dagster runs one thing at a time, so the job
would wait for itself; and a test of Dagster shouldn't need Dagster.

A run is due when nothing has finished since the last scheduled time. So a VM that was off on Sunday runs them once
it's back, and a new install gets its first run half an hour after it starts, when setup is done.

Each run pushes when it started and whether it passed. LiveTestsFailed and LiveTestsStale read that, and hold off while
a run is in progress (for two hours at most, so a run that dies can't mute them): several tests want a lakehouse where
nothing is firing, and last week's failure would fail this week's run too. So always run them with --now, which does
the same, rather than with pytest.
"""
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from prometheus_client.parser import text_string_to_metric_families

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
from lakehouse.metrics import PUSHGATEWAY, push  # noqa: E402

SUITE = REPO / "lakehouse" / "acceptance"
ZONE = ZoneInfo("America/Chicago")
SUNDAY, HOUR = 6, 9
WARM_UP = 30 * 60          # after the service starts: setup may still be loading things
GIVE_UP = 60 * 60          # the suite takes about 7 minutes; past this it's stuck
QUIET_WITHIN = 10 * 60     # how long its own alerts may take to clear
OWN_ALERTS = {"LiveTestsFailed", "LiveTestsStale"}
ALERTMANAGER = "http://alertmanager:9093/alertmanager"


# ---- When ---------------------------------------------------------------------------------------------------
def last_scheduled(now: datetime) -> datetime:
    """The latest Sunday 09:00 Central that isn't in the future."""
    then = (now - timedelta(days=(now.weekday() - SUNDAY) % 7)).replace(hour=HOUR, minute=0, second=0, microsecond=0)
    return then if then <= now else then - timedelta(days=7)


def is_due(now: datetime, finished: float | None) -> bool:
    """Whether nothing has finished since the last scheduled time. finished is in epoch seconds, 0 for never and None
    for unknown, when it's safer to wait than to run them over and over."""
    return finished is not None and finished < last_scheduled(now).timestamp()


def last_finished() -> float | None:
    """When a run last finished, passed or failed, from the Pushgateway; 0 if none has, None if it can't say."""
    try:
        text = requests.get(f"{PUSHGATEWAY}/metrics", timeout=10)
        text.raise_for_status()
    except requests.RequestException:
        return None
    names = {f"lakehouse_live_tests_last_{end}_timestamp_seconds" for end in ("success", "failure")}
    return max((s.value for f in text_string_to_metric_families(text.text) for s in f.samples if s.name in names), default=0.0)


# ---- A run ----------------------------------------------------------------------------------------------------
def firing() -> set[str]:
    """Names of the alerts Alertmanager holds as active."""
    alerts = requests.get(f"{ALERTMANAGER}/api/v2/alerts", params={"active": "true"}, timeout=30).json()
    return {a["labels"]["alertname"] for a in alerts}


def wait_for_quiet():
    """Wait for this suite's own alerts to clear, now that a run has started. Anything else firing is a real finding,
    so it isn't waited for. If they don't clear in time the run goes ahead, and its failures say what's firing."""
    deadline = time.time() + QUIET_WITHIN
    while time.time() < deadline:
        try:
            if not firing() & OWN_ALERTS:
                return
        except (requests.RequestException, ValueError):
            return      # no Alertmanager to ask: the suite will say so better than this can
        time.sleep(15)


def run_suite(suite: Path = SUITE, give_up: float = GIVE_UP) -> dict:
    """Run the suite, its output going to the log. It's good only if tests really ran and none failed: a suite that
    skipped everything, found nothing or got stuck proves nothing."""
    started = time.time()
    with tempfile.TemporaryDirectory() as folder:
        report = Path(folder) / "report.xml"
        try:
            code = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", f"--junitxml={report}",
                                   str(suite)], cwd=REPO, timeout=give_up).returncode
        except subprocess.TimeoutExpired:
            code = None
        cases = list(ET.parse(report).getroot().iter("testcase")) if report.exists() else []
    failed = [c for c in cases if c.find("failure") is not None or c.find("error") is not None]
    skipped = [c for c in cases if c.find("skipped") is not None]
    passed = len(cases) - len(failed) - len(skipped)
    names = [f"{c.get('classname')}::{c.get('name')}" for c in failed]
    if code is None:
        names = [f"stopped: still running after {give_up / 60:.0f} minutes"]
    return {"passed": passed, "failed": len(failed), "good": code == 0 and passed > 0 and not failed, "names": names,
            "seconds": round(time.time() - started, 1)}


def tell(samples: list):
    """Push samples about the live tests; a push that fails only goes in the log, as everywhere else."""
    if error := push("lakehouse_live_tests", samples):
        print(f"live-tests: {error}", flush=True)


def run() -> bool:
    """One run: say it started, wait for its own alerts to clear, run the suite, and record how it went."""
    tell([("lakehouse_live_tests_last_start_timestamp_seconds", "When the live tests last started.", time.time(), {})])
    wait_for_quiet()
    result = run_suite()
    end = "success" if result["good"] else "failure"
    tell([(f"lakehouse_live_tests_last_{end}_timestamp_seconds", f"When the live tests last ended in {end}.", time.time(), {}),
          ("lakehouse_live_tests_passed", "Live tests that passed in the last run.", result["passed"], {}),
          ("lakehouse_live_tests_failed", "Live tests that failed in the last run.", result["failed"], {}),
          ("lakehouse_live_tests_seconds", "How long the last live test run took.", result["seconds"], {})])
    print(f"live-tests: {'passed' if result['good'] else 'FAILED'}: {result['passed']} passed, {result['failed']} failed "
          f"in {result['seconds']:.0f}s", *result["names"], sep="\n  ", flush=True)
    return result["good"]


def loop():
    """Run them whenever they're due, checking once a minute. It remembers its own last run too, so a Pushgateway that
    never got the outcome doesn't start another."""
    mine = 0.0
    time.sleep(WARM_UP)
    while True:
        pushed = last_finished()
        if is_due(datetime.fromtimestamp(time.time(), ZONE), None if pushed is None else max(pushed, mine)):
            run()
            mine = time.time()
        time.sleep(60)


if __name__ == "__main__":
    if sys.argv[1:] == ["--now"]:
        sys.exit(0 if run() else 1)
    if sys.argv[1:]:
        sys.exit(__doc__)
    loop()
