"""Tests for what cube/sync_masks.py says about every table Cube serves, not only gold.fct_offender_record.

    pytest -q lakehouse/tests/test_mask_coverage.py      (offline: the repo's model files, no OpenMetadata, no Cube)

sync_masks.py rewrites one cube's masks (offender_records). A steward can tag a column Sensitivity.Restricted on any
table, though, and Cube serves columns of a dozen. A restricted column that another cube serves unmasked must be
reported and fail the check: "in step" may only be said when no restricted column gets out. Reported, not rewritten,
because masking a member other cubes and views are built on is a person's decision.

Covered here: which lake column each Cube member reads (read from the model files, computed members and views
included), which restricted ones come out unmasked, and the exit code and message, with OpenMetadata's answer faked.
"""
import importlib.util
from pathlib import Path

import pytest
import yaml

CUBE = Path(__file__).resolve().parents[1] / "cube"
spec = importlib.util.spec_from_file_location("sync_masks", CUBE / "sync_masks.py")
sync_masks = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sync_masks)

FCT = "gold.fct_offender_record"
GOLD = yaml.safe_load((CUBE.parent / "dbt" / "models" / "gold" / "schema.yml").read_text())["models"]
RESTRICTED_TODAY = {FCT: {c["name"] for m in GOLD if m["name"] == "fct_offender_record" for c in m["columns"]
                          if (c.get("meta") or {}).get("sensitivity") == "restricted"}}   # what dbt seeds the tag from


def model(tmp_path, text):
    """A model folder holding one file with this YAML."""
    folder = tmp_path / "model"
    folder.mkdir()
    (folder / "m.yml").write_text(text)
    return [folder]


def test_the_model_today_lets_no_restricted_column_out():
    """The columns dbt restricts today are all masked, in every cube and view that serves their table."""
    assert len(RESTRICTED_TODAY[FCT]) == 6
    assert sync_masks.unmasked(RESTRICTED_TODAY) == []


def test_every_cube_that_reads_the_lake_is_covered():
    """Each cube names the lake tables it reads, so none can serve a column unseen."""
    tables = set(sync_masks.tables_served())
    assert {FCT, "gold.dq_scorecard", "gold.trust_test", "mart_custody.custody_snapshot_monthly",
            "mart_readiness.period_readiness", "world_gold.dim_person", "world_gold.fct_incident",
            "world_gold.incident_report_redacted", "world_silver.exceptions"} <= tables


def test_a_column_restricted_on_another_table_is_reported():
    """A steward restricts the common name on world_gold.dim_person: world_people serves it for real."""
    assert sync_masks.unmasked({"world_gold.dim_person": {"common_name"}}) == \
        ["world_people.common_name (world_gold.dim_person.common_name)"]


def test_a_measure_over_a_restricted_column_is_reported():
    """A sum gives a restricted column away as surely as a dimension does."""
    assert "world_damage.damage_cost_usd (world_gold.fct_damage.cost_usd)" in \
        sync_masks.unmasked({"world_gold.fct_damage": {"cost_usd"}})


def test_a_count_of_distinct_keys_is_not_a_leak():
    """Counting people reads their key and shows only how many, so a restricted key may still be counted."""
    assert sync_masks.unmasked({"world_gold.fct_charge": {"person_key"}}) == []


def test_a_count_filtered_on_a_restricted_column_is_reported(tmp_path):
    """How many records have one race is that race's number, so a count's filter gives the column away."""
    folders = model(tmp_path, """
cubes:
  - name: c
    sql_table: lake.gold.t
    measures:
      - {name: total, type: count}
      - {name: one_race, type: count, filters: [{sql: "{CUBE}.race = 'X'"}]}
    segments:
      - {name: only_one_race, sql: "{CUBE}.race = 'X'"}
""")
    assert sync_masks.unmasked({"gold.t": {"race"}}, folders) == ["c.one_race (gold.t.race)", "c.only_one_race (gold.t.race)"]


def test_a_computed_member_is_covered(tmp_path):
    """A member built from an expression counts for every column named in it, whole names only."""
    folders = model(tmp_path, """
cubes:
  - name: c
    sql_table: lake.gold.t
    dimensions:
      - {name: label, sql: "{CUBE}.surname || '-' || {CUBE}.city", type: string}
      - {name: town, sql: city, type: string}
""")
    assert sync_masks.unmasked({"gold.t": {"surname"}}, folders) == ["c.label (gold.t.surname)"]
    assert sync_masks.unmasked({"gold.t": {"name"}}, folders) == []


def test_a_masked_member_is_fine(tmp_path):
    """A mask needs both halves: the mask itself and the policy that applies it to everyone."""
    text = """
cubes:
  - name: c
    sql_table: lake.gold.t
    dimensions:
      - {name: race, sql: race, type: string, mask: {sql: "'***'"}}
    access_policy:
      - group: "*"
        member_level: {excludes: [race]}
        member_masking: {includes: [race]}
"""
    assert sync_masks.unmasked({"gold.t": {"race"}}, model(tmp_path, text)) == []
    (tmp_path / "model" / "m.yml").write_text(text.split("    access_policy:")[0])
    assert sync_masks.unmasked({"gold.t": {"race"}}, [tmp_path / "model"]) == ["c.race (gold.t.race)"]


def test_a_member_nobody_can_ask_for_is_fine(tmp_path):
    """A dimension marked public: false can't be queried. A hidden cube's members still can, through a view."""
    text = """
cubes:
  - name: c
    sql_table: lake.gold.t
    public: false
    dimensions:
      - {name: a, sql: a, type: string, public: false}
      - {name: b, sql: b, type: string}
"""
    assert sync_masks.unmasked({"gold.t": {"a", "b"}}, model(tmp_path, text)) == ["c.b (gold.t.b)"]


MASKED_CUBE = """
cubes:
  - name: c
    sql_table: lake.gold.t
    dimensions:
      - {name: race, sql: race, type: string, mask: {sql: "'***'"}}
      - {name: born, sql: born, type: time, public: false}
      - {name: id, sql: id, type: number, primary_key: true}
    access_policy:
      - group: "*"
        member_level: {excludes: [race]}
        member_masking: {includes: [race]}
"""


def test_a_view_does_not_inherit_its_cubes_mask(tmp_path):
    """Cube treats a view as its own security boundary: the cube's member policy is skipped, so a masked member
    comes out for real through a view that has no masking policy of its own (server-core 1.8.3, CompilerApi)."""
    view = """
views:
  - name: v
    cubes:
      - {join_path: c, includes: [race]}
"""
    assert sync_masks.unmasked({"gold.t": {"race"}}, model(tmp_path, MASKED_CUBE + view)) == ["v.race (gold.t.race)"]
    policy = """    access_policy:
      - group: "*"
        member_level: {excludes: [race]}
        member_masking: {includes: [race]}
"""
    (tmp_path / "model" / "m.yml").write_text(MASKED_CUBE + view + policy)
    assert sync_masks.unmasked({"gold.t": {"race"}}, [tmp_path / "model"]) == []


def test_a_view_exposes_its_cubes_private_members(tmp_path):
    """public: false on a cube's member doesn't carry into a view that includes it, by name or with "*"."""
    named = "views: [{name: v, cubes: [{join_path: c, includes: [born]}]}]\n"
    assert sync_masks.unmasked({"gold.t": {"born"}}, model(tmp_path, MASKED_CUBE)) == []
    (tmp_path / "model" / "m.yml").write_text(MASKED_CUBE + named)
    assert sync_masks.unmasked({"gold.t": {"born"}}, [tmp_path / "model"]) == ["v.born (gold.t.born)"]
    star = 'views: [{name: v, cubes: [{join_path: a.c, prefix: true, includes: "*", excludes: [race]}]}]\n'
    (tmp_path / "model" / "m.yml").write_text(MASKED_CUBE + star)
    assert sync_masks.unmasked({"gold.t": {"born", "race", "id"}}, [tmp_path / "model"]) == \
        ["v.c_born (gold.t.born)", "v.c_id (gold.t.id)"]


def test_a_member_built_on_another_member_is_covered(tmp_path):
    """{race_label} and {other.col} are followed to the columns behind them, in this cube or another."""
    folders = model(tmp_path, MASKED_CUBE + """
  - name: d
    sql_table: lake.gold.u
    dimensions:
      - {name: label, sql: "{c}.race || '!'", type: string}
      - {name: again, sql: "UPPER({label})", type: string}
      - {name: word, sql: "'race'", type: string}
""")
    assert sync_masks.unmasked({"gold.t": {"race"}}, folders) == ["d.again (gold.t.race)", "d.label (gold.t.race)"]


def test_a_cube_built_on_a_query_is_covered(tmp_path):
    """A cube over a SELECT reads every lake table the query names."""
    folders = model(tmp_path, """
cubes:
  - name: r
    sql: "SELECT * FROM lake.mart_readiness.period_readiness WHERE product = 'x'"
    dimensions:
      - {name: waiting_on, sql: waiting_on, type: string}
""")
    assert sync_masks.unmasked({"mart_readiness.period_readiness": {"waiting_on"}}, folders) == \
        ["r.waiting_on (mart_readiness.period_readiness.waiting_on)"]


class Reply:
    """A requests reply with this status and JSON."""

    def __init__(self, body, status=200):
        """Keep the body and the status."""
        self.body, self.status_code = body, status

    def json(self):
        """The body, as requests gives it."""
        return self.body

    def raise_for_status(self):
        """Fail on an error status, as requests does."""
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


def test_openmetadata_is_asked_about_each_table(monkeypatch):
    """Tags are read per table. A table OpenMetadata doesn't have is skipped, but never the fact table."""
    monkeypatch.setenv("OM_MCP_PASSWORD", "x")
    monkeypatch.setattr(sync_masks.requests, "post", lambda *a, **k: Reply({"accessToken": "t"}))
    held = {FCT: [("race_code", ["Sensitivity.Restricted"]), ("gender", [])],
            "world_gold.dim_person": [("common_name", ["PIIType.Name", "Sensitivity.Restricted"])]}

    def get(url, **_):
        """OpenMetadata's table lookup over held."""
        columns = held.get(url.rsplit("/lakehouse.lake.", 1)[1] if "/lakehouse.lake." in url else "")
        return Reply({"columns": [{"name": n, "tags": [{"tagFQN": t} for t in tags]} for n, tags in columns]}) \
            if columns else Reply({}, 404)

    monkeypatch.setattr(sync_masks.requests, "get", get)
    assert sync_masks.restricted_in_openmetadata([FCT, "gold.trust_test", "world_gold.dim_person"]) == \
        {FCT: {"race_code"}, "world_gold.dim_person": {"common_name"}}
    held.pop(FCT)
    with pytest.raises(RuntimeError):
        sync_masks.restricted_in_openmetadata([FCT])


@pytest.mark.parametrize("args", [["--check"], []])
def test_an_unmasked_column_fails_the_run_and_is_named(args, tmp_path, monkeypatch, capsys):
    """With or without --check, the last line names the member and the exit code is 1: the daily run warns and
    bootstrap.sh fails, where both used to say "in step"."""
    copy = tmp_path / "offender_records.yml"
    copy.write_text(sync_masks.MODEL.read_text())
    monkeypatch.setattr(sync_masks, "restricted_in_openmetadata",
                        lambda tables: {**RESTRICTED_TODAY, "world_gold.dim_person": {"common_name"}})
    assert sync_masks.main([*args, "--model", str(copy)]) == 1
    last = capsys.readouterr().out.strip().splitlines()[-1]
    assert "world_people.common_name" in last and "in step" not in last


def test_in_step_is_said_only_when_everything_is(tmp_path, monkeypatch, capsys):
    """Today's tags: nothing to rewrite, nothing getting out, exit 0. OpenMetadata is asked about every table."""
    asked = []
    monkeypatch.setattr(sync_masks, "restricted_in_openmetadata", lambda tables: asked.extend(tables) or RESTRICTED_TODAY)
    assert sync_masks.main(["--check"]) == 0
    assert "in step" in capsys.readouterr().out
    assert {FCT, "world_gold.dim_person", "mart_custody.custody_snapshot_monthly"} <= set(asked)


def test_a_mask_change_is_still_announced_first(tmp_path, monkeypatch, capsys):
    """bootstrap.sh restarts Cube when the output starts with "Cube masks: updated", so that line must stay first
    even when another cube's column is reported after it."""
    copy = tmp_path / "offender_records.yml"
    copy.write_text(sync_masks.MODEL.read_text())
    monkeypatch.setattr(sync_masks, "restricted_in_openmetadata", lambda tables: {
        FCT: RESTRICTED_TODAY[FCT] | {"gender"}, "world_gold.dim_person": {"common_name"}})
    assert sync_masks.main(["--model", str(copy)]) == 1
    out = capsys.readouterr().out
    assert out.startswith("Cube masks: updated (mask gender)") and "world_people.common_name" in out
