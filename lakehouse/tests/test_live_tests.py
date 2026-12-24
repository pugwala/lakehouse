"""The weekly live tests' timer (lakehouse/live_tests.py): when it runs, what counts as passing, and what it records.
    pytest -q lakehouse/tests/test_live_tests.py     # no stack needed: CI runs this

The suite it runs, lakehouse/acceptance, needs the whole stack, so here it runs small stand-in suites instead. The
alerts on what it records are played forward in time by promtool (monitoring/prometheus/tests/alerts.yml, in
ci/checks.sh).
"""
import re
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from lakehouse import live_tests

LAKEHOUSE = Path(__file__).resolve().parents[1]
SERVICES = yaml.safe_load((LAKEHOUSE / "compose.yaml").read_text())["services"]


def central(text: str) -> datetime:
    """A time in Central, from "2026-12-27 09:00"."""
    return datetime.fromisoformat(text).replace(tzinfo=live_tests.ZONE)


# ---- When ---------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("now, due", [
    ("2026-12-27 09:00", "2026-12-27 09:00"),    # a Sunday, on the dot
    ("2026-12-27 08:59", "2026-12-20 09:00"),    # a minute early: last week's
    ("2026-12-26 23:00", "2026-12-20 09:00"),    # Saturday
    ("2026-12-28 00:05", "2026-12-27 09:00"),    # Monday
    ("2027-03-14 09:00", "2027-03-14 09:00"),    # the day the clocks go forward: still 9 on the wall
])
def test_it_runs_sundays_at_nine(now, due):
    """After housekeeping (03:30), daily_lake (05:00) and the notebooks (06:00)."""
    assert live_tests.last_scheduled(central(now)) == central(due)


@pytest.mark.parametrize("finished, due", [
    ("2026-12-20 09:08", True),      # last Sunday's: this Sunday's is due
    ("2026-12-27 09:08", False),     # this Sunday's is done
    ("2026-12-24 15:00", True),      # run by hand on Thursday: Sunday's still runs
    ("1970-01-01 00:00", True),      # never
])
def test_a_missed_run_is_made_up(finished, due):
    """Due means nothing has finished since the last scheduled time, so a VM that was off on Sunday runs it later."""
    assert live_tests.is_due(central("2026-12-29 12:00"), central(finished).timestamp()) is due


def test_it_waits_when_it_cant_tell():
    """With the Pushgateway unreachable nobody knows when it last ran, so it doesn't start one over and over."""
    assert live_tests.is_due(central("2026-12-29 12:00"), None) is False


class Clock:
    """Time that only moves when the timer sleeps, and stops the timer when it's up."""

    def __init__(self, monkeypatch, start: str, hours: float):
        """Start the clock and put it in place of the real one."""
        self.now, self.end, self.runs = central(start).timestamp(), central(start).timestamp() + hours * 3600, []
        monkeypatch.setattr(live_tests.time, "time", lambda: self.now)
        monkeypatch.setattr(live_tests.time, "sleep", self.sleep)

    def sleep(self, seconds):
        """Move on, or stop."""
        self.now += seconds
        if self.now > self.end:
            raise StopIteration

    def run(self):
        """In place of a real run: takes eight minutes."""
        self.runs.append(datetime.fromtimestamp(self.now, live_tests.ZONE).strftime("%a %H:%M"))
        self.now += 480
        return True


@pytest.mark.parametrize("pushed, runs", [
    (lambda c: 0.0, ["Fri 12:30", "Sun 09:00"]),                              # new: once warmed up, then Sundays
    (lambda c: central("2026-12-20 09:08").timestamp(), ["Sun 09:00"]),       # nothing missed: just Sundays
    (lambda c: None, []),                                                     # no Pushgateway: wait
])
def test_the_timer_runs_once_each_time_its_due(monkeypatch, pushed, runs):
    """Started on a Friday and left for a week. The outcome never reaches the Pushgateway here, and it still doesn't
    run again and again: it remembers its own runs."""
    clock = Clock(monkeypatch, "2026-12-25 12:00", 7 * 24 - 1)
    monkeypatch.setattr(live_tests, "last_finished", lambda: pushed(clock))
    monkeypatch.setattr(live_tests, "run", clock.run)
    with pytest.raises(StopIteration):
        live_tests.loop()
    assert clock.runs == runs


# ---- What counts as passing -----------------------------------------------------------------------------------
PASS, FAIL = "def test_ok():\n    pass\n", "def test_broken():\n    assert False\n"


@pytest.mark.parametrize("body, passed, failed, good", [
    (PASS, 1, 0, True),
    (PASS + FAIL, 1, 1, False),
    ("import nothing_like_this\n", 0, 1, False),                                               # can't even load
    ("import pytest\n@pytest.mark.skip\ndef test_later():\n    pass\n", 0, 0, False),          # nothing really ran
    ("", 0, 0, False),                                                                         # nothing to run
    (PASS + "import time\ndef test_stuck():\n    time.sleep(60)\n", 0, 0, False),              # never ends
])
def test_only_tests_that_ran_and_passed_count(tmp_path, body, passed, failed, good):
    """A run is good when tests ran and none failed. Skipping everything, finding nothing or hanging isn't."""
    (tmp_path / "test_small.py").write_text(body)
    result = live_tests.run_suite(tmp_path, give_up=20 if "sleep" not in body else 4)
    assert (result["passed"], result["failed"], result["good"]) == (passed, failed, good), result
    assert ("test_broken" in " ".join(result["names"])) == ("test_broken" in body)


# ---- What it records --------------------------------------------------------------------------------------------
@pytest.mark.parametrize("good", [True, False])
def test_a_run_says_it_started_then_how_it_ended(monkeypatch, good):
    """The start goes out before the wait for its own alerts to clear, and before any test: that's what holds them. The
    end goes to the success time or the failure time, never both."""
    happened = []
    monkeypatch.setattr(live_tests, "push", lambda group, samples: happened.append({s[0]: s[2] for s in samples}))
    monkeypatch.setattr(live_tests, "wait_for_quiet", lambda: happened.append("quiet"))
    monkeypatch.setattr(live_tests, "run_suite", lambda: happened.append("suite") or
                        {"passed": 450, "failed": 0 if good else 4, "good": good, "names": [], "seconds": 420.0})
    assert live_tests.run() is good
    assert list(happened[0]) == ["lakehouse_live_tests_last_start_timestamp_seconds"] and happened[1:3] == ["quiet", "suite"]
    ended = {f"lakehouse_live_tests_last_{'success' if good else 'failure'}_timestamp_seconds"}
    assert {k for k in happened[3] if "timestamp" in k} == ended
    assert happened[3]["lakehouse_live_tests_failed"] == (0 if good else 4)


def test_it_waits_only_for_its_own_alerts(monkeypatch):
    """Its own two alerts have to clear first, or the tests that want a quiet lakehouse would fail because of them. Any
    other alert is a real finding, so it doesn't wait for those, and it gives up waiting after a while."""
    showing = [{"LiveTestsFailed", "DiskFilling"}, {"LiveTestsStale"}, {"DiskFilling"}]
    monkeypatch.setattr(live_tests, "firing", lambda: showing.pop(0) if len(showing) > 1 else showing[0])
    slept = []
    monkeypatch.setattr(live_tests.time, "sleep", slept.append)
    live_tests.wait_for_quiet()
    assert len(slept) == 2 and showing == [{"DiskFilling"}]
    clock = Clock(monkeypatch, "2026-12-27 09:00", 24)
    monkeypatch.setattr(live_tests, "firing", lambda: {"LiveTestsStale"})
    live_tests.wait_for_quiet()
    assert clock.now - central("2026-12-27 09:00").timestamp() <= live_tests.QUIET_WITHIN + 60


# ---- Wired up ----------------------------------------------------------------------------------------------------
def test_the_service_can_do_what_running_them_by_hand_can():
    """The same image, folders and settings as jupyter, where the suite is run by hand, but not Jupyter's own token.
    The base image's health check asks for a Jupyter, so it's off."""
    mine, jupyter = SERVICES["live-tests"], SERVICES["jupyter"]
    assert mine["image"] == jupyter["image"] and mine["volumes"] == jupyter["volumes"]
    assert mine["environment"] == {k: v for k, v in jupyter["environment"].items() if k != "JUPYTER_TOKEN"}
    assert mine["entrypoint"][-1] == "lakehouse/live_tests.py" and mine["healthcheck"] == {"disable": True}
    assert "ports" not in mine and "docker.sock" not in str(mine["volumes"])


def test_dagster_doesnt_run_them():
    """The suite starts Dagster runs and waits for them, and Dagster runs one thing at a time: as a job it would wait
    for itself."""
    dagster = yaml.safe_load((LAKEHOUSE / "orchestration" / "dagster.yaml").read_text())
    assert dagster["run_coordinator"]["config"]["max_concurrent_runs"] == 1
    assert "acceptance" not in (LAKEHOUSE / "orchestration" / "definitions.py").read_text().split('"""', 2)[2]
    assert "live_tests" not in (LAKEHOUSE / "orchestration" / "definitions.py").read_text()


def test_the_alerts_hold_long_enough_for_the_longest_run():
    """A run in progress holds its own alerts for as long as it can possibly take, and no more than a few hours."""
    rules = {r["alert"]: r for g in yaml.safe_load((LAKEHOUSE / "monitoring" / "prometheus" / "rules" / "lakehouse.yml")
                                                   .read_text())["groups"] for r in g["rules"]}
    for name in live_tests.OWN_ALERTS:
        held = int(re.search(r"last_start_timestamp_seconds > time\(\) - (\d+) \* 3600", rules[name]["expr"])[1]) * 3600
        assert live_tests.QUIET_WITHIN + live_tests.GIVE_UP < held <= 3 * 3600, name
