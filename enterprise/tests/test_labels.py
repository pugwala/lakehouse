"""Labels that have to be earned (enterprise/labels.py and 03c_labels), run for real on open-source Spark.

    pytest -q enterprise/tests/test_labels.py     # about a minute; needs Java 17 and Spark 4 or newer

Two things are tested. The matcher, which finds record numbers by comparing a column with the ID list, runs exactly as
it does on Databricks, against columns built to fool it. The gate, which keeps a table closed until somebody has
labeled every column, needs row filters, masks, tags and policies, which open-source Spark doesn't have. The Unity
class below stands in for those: it reads the notebook's own statements and rebuilds each table as a view that runs
the notebook's own filter and mask functions, so "closed" here means a query really returned nothing.
Not testable here, only on a workspace: whether Databricks accepts the statements, how long a tag takes to reach a
policy, governed tags, account groups, and who else is signed in.
"""
import importlib.metadata
import json
import os
import re
import shutil
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
TRACK = REPO / "enterprise"
sys.path.insert(0, str(TRACK))
sys.path.insert(0, str(REPO / "course1"))

import helpers  # noqa: E402
import labels  # noqa: E402
import settings  # noqa: E402

TOP = settings.LABEL_LEVELS[-1]


def can_run_spark() -> bool:
    """Java, and Spark 4. On GitHub always True, so a missing package fails there instead of skipping."""
    if os.environ.get("CI"):
        return True
    try:
        version = importlib.metadata.version("pyspark")
    except importlib.metadata.PackageNotFoundError:
        return False
    return shutil.which("java") is not None and int(version.split(".")[0]) >= 4


needs_spark = pytest.mark.skipif(not can_run_spark(), reason="needs Java and Spark 4 or newer")


# ---- What counts as proof -------------------------------------------------------------------------------
def seen(values=5_000, on_list=0, by_chance=0.0, last_name_agrees=0, looks_like_id=0, hidden=0) -> dict:
    """What a scan counted in one column."""
    return dict(values=values, on_list=on_list, by_chance=by_chance, last_name_agrees=last_name_agrees,
                looks_like_id=looks_like_id, hidden=hidden, kind="offender_number")


@pytest.mark.parametrize("finding, counted", [
    ("IDs", seen(on_list=4_720, by_chance=330)),                               # a real ID column
    ("IDs", seen(on_list=190, by_chance=8)),                                   # one note in 25 has an ID in it
    ("IDs", seen(values=6, on_list=6, by_chance=.4)),                          # a very short table, all IDs
    ("none", seen(on_list=330, by_chance=328, looks_like_id=5_000)),           # lookalikes, matching only by luck
    ("none", seen(looks_like_id=5_000)),                                       # the right length, never on the list
    ("look", seen(on_list=12, by_chance=.3)),                                  # a dozen in 5,000: a leak or luck?
    ("look", seen(on_list=5_000, by_chance=4_990)),                            # the list is too full to tell by number
    ("IDs", seen(on_list=5_000, by_chance=4_990, last_name_agrees=4_900)),     # too full, but the names agree
    ("look", seen(values=6)),                                                  # too few to rule anything out
    ("look", seen(values=60, on_list=60, by_chance=48)),                       # so few that a fairly full list hides them
    ("look", seen(values=0)),                                                  # nothing in it yet
    ("look", seen(hidden=5_000)),                                              # masked from whoever is scanning
])
def test_what_the_evidence_is_worth(finding, counted):
    """More matches than luck explains is proof; the same number of matches as luck isn't; and anything the scan can't
    tell goes to a person instead of passing."""
    assert labels.judge(counted)[0] == finding, labels.judge(counted)


EVIDENCE = [{"column": "ref", "finding": "IDs", "why": ""}, {"column": "ticket", "finding": "none", "why": ""},
            {"column": "remarks", "finding": "look", "why": ""}]


@pytest.mark.parametrize("decisions, before, problem", [
    ({"ref": TOP, "ticket": "public", "remarks": ("sensitive", "read 50 of them")}, {}, None),
    ({"ref": TOP, "ticket": "public"}, {}, "remarks"),                                         # one left out
    ({"ref": "public", "ticket": "public", "remarks": TOP}, {}, "ref"),                        # against the evidence
    ({"ref": ("public", "retired numbers"), "ticket": "public", "remarks": (TOP, "safest")}, {}, None),
    ({"ref": TOP, "ticket": "public", "remarks": "public"}, {}, "remarks"),                    # needs a person's reason
    ({"ref": TOP, "ticket": "secret", "remarks": (TOP, "safest")}, {}, "secret"),              # not one of the levels
    ({"ref": TOP, "ticket": "public", "remarks": (TOP, "safest"), "typo": TOP}, {}, "typo"),   # no such column
    ({"ref": TOP, "ticket": "public", "remarks": (TOP, "safest")}, {"ticket": "confidential"}, "ticket"),   # lowered
    ({"ref": (TOP, " ")}, {"ticket": "public", "remarks": TOP}, None),                         # only the new column
])
def test_what_a_steward_may_decide(decisions, before, problem):
    """Every column needs a level from the list. Going below the last decision needs a reason, and so does going below
    the top level where the scan found record numbers or couldn't tell."""
    problems = labels.review(EVIDENCE, decisions, before)
    assert (problems == []) if problem is None else (len(problems) == 1 and problem in problems[0]), problems


# ---- A stand-in for Unity Catalog ---------------------------------------------------------------------------
class Unity:
    """The parts of Unity Catalog the gate uses. An intake table is kept under another name, and what readers get is a
    view of it that applies the row filter, the policy and the masks the notebook set, by calling its own functions."""

    def __init__(self, spark):
        """Nothing in it yet."""
        self.spark, self.tables, self.policy, self.statements = spark, {}, None, []

    def rebuild(self, table):
        """The view readers get: masked columns, and no rows unless the gate's function says so."""
        t = self.tables[table]
        gate = t["filter"]
        if self.policy and t["tags"].get(self.policy["tag"]) != self.policy["value"]:
            gate = self.policy["gate"]
        columns = ", ".join(f"{t['masks'][c]}({c}) AS {c}" if c in t["masks"] else c
                            for c in self.spark.table(f"lnl_raw.{table}").columns)
        self.spark.sql(f"CREATE OR REPLACE VIEW lnl_test_intake.{table} AS SELECT {columns} FROM lnl_raw.{table}"
                       + (f" WHERE {gate}" if gate else ""))

    def information_schema(self):
        """What Databricks' information_schema says about the intake tables, as two temporary views."""
        rows = [("lnl_test_intake", t, f.name, f.dataType.simpleString())
                for t in self.tables for f in self.spark.table(f"lnl_raw.{t}").schema]
        self.spark.createDataFrame(rows or [("", "", "", "")], "table_schema STRING, table_name STRING, "
                                   "column_name STRING, full_data_type STRING").createOrReplaceTempView("info_columns")
        rows = [("lnl_test_intake", t, "MANAGED", v["created"]) for t, v in self.tables.items()]
        self.spark.createDataFrame(rows or [("", "", "", None)], "table_schema STRING, table_name STRING, "
                                   "table_type STRING, created TIMESTAMP").createOrReplaceTempView("info_tables")

    def alter(self, table, change):
        """One ALTER TABLE on an intake table. A change it doesn't know fails the test."""
        t = self.tables[table]
        if m := re.fullmatch(r"SET ROW FILTER (\S+) ON \((.*)\)", change):
            t["filter"] = f"{m[1]}({m[2]})"
        elif change == "DROP ROW FILTER":
            t["filter"] = None
        elif m := re.fullmatch(r"ALTER COLUMN (\w+) SET MASK (\S+)", change):
            t["masks"][m[1]] = m[2]
        elif m := re.fullmatch(r"ALTER COLUMN (\w+) DROP MASK", change):
            del t["masks"][m[1]]
        elif m := re.fullmatch(r"(?:ALTER COLUMN (\w+) )?SET TAGS \('(\w+)' = '(\w+)'\)", change):
            (t["tags"] if m[1] is None else t["columns"].setdefault(m[1], {}))[m[2]] = m[3]
        elif m := re.fullmatch(r"ADD COLUMN (\w+) (\w+)", change):
            self.spark.sql(f"ALTER TABLE lnl_raw.{table} ADD COLUMNS ({m[1]} {m[2]})")
        else:
            raise AssertionError(f"the stand-in doesn't know: {change}")

    def sql(self, statement, quiet=False):
        """In place of helpers.sql: what only Databricks has is handled here, everything else runs on Spark."""
        text = helpers.textwrap.dedent(statement).strip()
        self.statements.append(text)
        mine = r"spark_catalog\.lnl_test_intake\.(\w+)"
        if m := re.fullmatch(rf"ALTER TABLE {mine} (.*)", text, re.S):
            self.alter(m[1], m[2])
            return self.rebuild(m[1])
        if m := re.match(rf"DROP TABLE IF EXISTS {mine}", text):
            self.tables.pop(m[1], None)
            self.spark.sql(f"DROP VIEW IF EXISTS lnl_test_intake.{m[1]}")
            return self.spark.sql(f"DROP TABLE IF EXISTS lnl_raw.{m[1]}")
        if m := re.match(rf"CREATE TABLE {mine}", text):
            self.spark.sql(text.replace("spark_catalog.lnl_test_intake.", "lnl_raw.", 1))
            self.tables[m[1]] = {"filter": None, "tags": {}, "masks": {}, "columns": {},
                                 "created": self.spark.sql("SELECT current_timestamp()").first()[0]}
            return self.rebuild(m[1])
        if text.startswith("CREATE OR REPLACE POLICY"):
            m = re.search(r"ON SCHEMA spark_catalog\.lnl_test_intake\b.*ROW FILTER (\S+)\s+TO `account users`\s+FOR TABLES\s+"
                          r"WHEN NOT has_tag_value\('(\w+)', '(\w+)'\)\s+USING COLUMNS \((.*)\)$", text, re.S)
            self.policy = {"gate": f"{m[1]}({m[4]})", "tag": m[2], "value": m[3]}
            return [self.rebuild(t) for t in self.tables]
        if m := re.fullmatch(r"DELETE FROM (\S+) WHERE (.*)", text, re.S):
            keep = self.spark.sql(f"SELECT * FROM {m[1]} WHERE NOT ({m[2]})")
            keep = self.spark.createDataFrame(keep.collect(), keep.schema)
            return keep.write.mode("overwrite").insertInto(m[1])
        if m := re.match(r"CREATE OR REPLACE TABLE (\S+)", text):
            self.spark.sql(f"DROP TABLE IF EXISTS {m[1]}")
            text = text.replace("CREATE OR REPLACE TABLE", "CREATE TABLE", 1)
        if "information_schema." in text:
            self.information_schema()
            text = text.replace("spark_catalog.information_schema.", "info_")
        return self.spark.sql(text)


# ---- Spark, and what 01 to 03 leave behind ----------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    """A local Spark session holding silver and 03's mask."""
    from pyspark.sql import SparkSession
    from lnl import env, spark_pipeline
    env.generate()
    session = (SparkSession.builder.master("local[2]").appName("labels").config("spark.ui.enabled", "false")
               .config("spark.driver.memory", "2g").config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse"))).getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    for schema in ["lnl_test", "lnl_raw"]:
        session.sql(f"CREATE SCHEMA {schema}")
    deliveries = session.read.options(header=True, escape='"', inferSchema=False).csv(str(env.paths()["data"]))
    spark_pipeline.silver(deliveries).where("_id_problem IS NULL").write.saveAsTable("lnl_test.silver_offenders")
    session.sql("CREATE FUNCTION lnl_test.mask_restricted(value STRING) RETURNS STRING RETURN 'RESTRICTED'")
    yield session
    session.stop()


@pytest.fixture(scope="module", params=["", "label_review"], ids=["one table at a time", "by policy"])
def ran(request, spark):
    """03c_labels run top to bottom, once closing tables one at a time and once with an admin's governed tag and a
    policy: (its Unity Catalog, its names, what it printed, what it displayed)."""
    spark.sql("DROP SCHEMA IF EXISTS lnl_test_intake CASCADE")
    for table in ["label_staff", "label_decisions", "id_list"]:
        spark.sql(f"DROP TABLE IF EXISTS lnl_test.{table}")
    for table in ["visit_log", "supply_orders"]:
        spark.sql(f"DROP TABLE IF EXISTS lnl_raw.{table}")
    unity, printed, shown = Unity(spark), [], []
    patch = pytest.MonkeyPatch()
    patch.setattr(helpers, "_on_databricks", lambda: True)
    patch.setattr(helpers, "sql", unity.sql)
    for name, value in {"ENTERPRISE_CATALOG": "spark_catalog", "ENTERPRISE_SCHEMA": "lnl_test",
                        "REVIEW_TAG": request.param}.items():
        patch.setattr(settings, name, value)
    patch.setattr("importlib.reload", lambda module: module)   # the notebook reloads helpers; keep the stand-in
    patch.chdir(TRACK)
    say = lambda *a, **k: printed.append(" ".join(map(str, a)))
    scope = {"spark": spark, "print": say, "display": lambda df: shown.append([r.asDict() for r in df.collect()])}
    patch.setattr("builtins.print", say)                        # and what the helpers print
    try:
        for cell in json.loads((TRACK / "03c_labels.ipynb").read_text())["cells"]:
            if cell["cell_type"] == "code":
                exec(compile("".join(cell["source"]), "03c_labels", "exec"), scope)
        yield unity, scope["N"], "\n".join(printed), shown
    finally:
        patch.undo()


# ---- The matcher, against columns built to fool it -------------------------------------------------------------------
def compare(spark, rows: str, id_list: str) -> dict:
    """What the matcher finds in a table made by a query: {column: finding}."""
    spark.sql("DROP TABLE IF EXISTS lnl_test.fooled")
    spark.sql(f"CREATE TABLE lnl_test.fooled AS {rows}")
    columns = {f.name: f.dataType.simpleString() for f in spark.table("lnl_test.fooled").schema}
    return {e["column"]: e["finding"] for e in labels.compare("lnl_test.fooled", columns, id_list)}


@pytest.fixture(scope="module")
def crowded(spark):
    """An ID list that fills 60% of its range, far fuller than the course's 7%, so chance matches are common; and a
    block of 2,000 numbers in it with no gaps at all, as when numbers are given out in order."""
    spark.sql("""CREATE TABLE lnl_test.crowded AS
        SELECT 'offender_number' AS kind, CAST(3000000 + id AS STRING) AS number, array(concat('NAME', id % 997)) AS last_names
        FROM range(100000) WHERE pmod(xxhash64(id), 100) < 60 OR id < 2000""")
    return "lnl_test.crowded"


@needs_spark
def test_it_tells_ids_from_lookalikes_when_six_numbers_in_ten_are_taken(spark, crowded):
    """At that density a fixed cutoff can't work: random numbers match the list 60% of the time. Taking out what chance
    explains still separates a real column, and one with only a fifth real IDs, from numbers that aren't."""
    found = compare(spark, f"""
        SELECT number AS real, lpad(number, 10, '0') AS padded, concat(number, '.0') AS from_excel,
               concat(substr(number, 1, 3), '-', substr(number, 4)) AS dashed, CAST(number AS BIGINT) AS as_a_number,
               CASE WHEN pmod(xxhash64(number, 1), 5) = 0 THEN number ELSE CAST(3000000 + pmod(xxhash64(number, 2), 100000) AS STRING) END AS a_fifth_real,
               CAST(3000000 + pmod(xxhash64(number, 3), 100000) AS STRING) AS random_in_range,
               CAST(3010000 + row_number() OVER (ORDER BY number) AS STRING) AS in_sequence,
               CAST(700000 + pmod(xxhash64(number, 4), 90000) AS INT) AS invoice, DATE'2026-01-01' AS day, true AS yes
        FROM (SELECT * FROM {crowded} ORDER BY xxhash64(number) LIMIT 8000)""", crowded)
    ids = {"real", "padded", "from_excel", "dashed", "as_a_number", "a_fifth_real"}
    assert {c for c, f in found.items() if f == "IDs"} == ids
    assert {c for c, f in found.items() if f == "look"} == set()


@needs_spark
@pytest.mark.parametrize("name, finding", [("concat('NAME', CAST(number AS INT) % 1000000 % 997)", "IDs"), ("'SOMEBODY'", "look")])
def test_where_every_number_is_taken_the_name_decides(spark, crowded, name, finding):
    """In a block with no gaps every number is on the list, so matching proves nothing. The last name in the same row
    settles it, and without one the column goes to a person rather than passing."""
    found = compare(spark, f"SELECT number, {name} AS who FROM {crowded} WHERE number < 3002000", crowded)
    assert found["number"] == finding


# ---- The notebook, run both ways --------------------------------------------------------------------------------------
@needs_spark
def test_the_notebook_runs_and_every_check_in_it_passes(ran):
    """No cell fails and every line of its own checks is a tick."""
    _, _, printed, shown = ran
    assert printed.count("✅") >= 6 and shown
    assert [line for line in printed.splitlines() if "⚠️" in line] == []


@needs_spark
def test_it_finds_the_ids_the_column_names_dont_mention(ran, spark):
    """The three columns that hold record numbers, and none of the lookalikes, though every lookalike has the right
    number of digits."""
    unity, n, _, _ = ran
    labels.staff(n, True)
    unity.tables["visit_log"]["masks"], masks = {}, unity.tables["visit_log"]["masks"]   # as the scan saw it
    unity.rebuild("visit_log")
    found = {e["column"]: e for table in ["visit_log", "supply_orders"] for e in labels.scan(n, table)}
    unity.tables["visit_log"]["masks"] = masks
    unity.rebuild("visit_log")
    labels.staff(n, False)
    assert {c for c, e in found.items() if e["finding"] == "IDs"} == {"ref", "badge", "note"}
    for lookalike in ["ticket", "locker", "filed", "order_no"]:
        assert found[lookalike]["looks_like_id"] == found[lookalike]["values"] > 1_000, lookalike


@needs_spark
def test_somebody_else_labeling_doesnt_open_it_for_you(ran, spark):
    """The gate asks whether you are on the list, and for this job, not whether anyone is."""
    _, n, _, _ = ran
    spark.sql("INSERT INTO lnl_test.label_staff VALUES ('somebody.else', 'labeler'), (current_user(), 'another job')")
    assert labels.rows_visible(n, "supply_orders") == 0
    labels.staff(n, True)
    assert labels.rows_visible(n, "supply_orders") == 2_000
    labels.staff(n, False)
    assert labels.rows_visible(n, "supply_orders") == 0


@needs_spark
def test_the_masks_go_on_before_the_table_opens(ran):
    """If a mask can't be set, the approval stops there and the table is still closed."""
    unity, _, _, _ = ran
    opens = next(i for i, s in enumerate(unity.statements) if s.endswith(("DROP ROW FILTER", "= 'approved')")))
    masked = [i for i, s in enumerate(unity.statements[:opens]) if "SET MASK" in s]
    assert len(masked) == 3


@needs_spark
def test_a_closed_table_shows_nothing_and_an_open_one_hides_its_ids(ran, spark):
    """At the end: visit_log, closed again by its new column, and supply_orders, never labeled, return no rows to
    somebody who isn't labeling. Labeling the new column opens visit_log, and its ID columns say RESTRICTED."""
    unity, n, _, _ = ran
    assert labels.rows_visible(n, "visit_log") == labels.rows_visible(n, "supply_orders") == 0
    evidence = [{"column": c, "finding": "none", "why": ""} for c in labels.intake_tables(n)["visit_log"]["columns"]]
    new = [c for c in unity.tables["visit_log"]["columns"]]
    missing = {c for c in labels.intake_tables(n)["visit_log"]["columns"]} - set(new)
    labels.approve(n, "visit_log", evidence, {c: "sensitive" for c in missing})
    rows = spark.table("lnl_test_intake.visit_log").select("ref", "badge", "note").distinct().collect()
    assert [tuple(r) for r in rows] == [("RESTRICTED",) * 3] and labels.rows_visible(n, "visit_log") == 5_000
    assert labels.rows_visible(n, "supply_orders") == 0


@needs_spark
def test_a_table_made_again_has_to_be_labeled_again(ran):
    """Decisions belong to the table they were made about, not to whatever has its name now."""
    unity, n, _, _ = ran
    assert labels.decided(n, "visit_log")
    unity.sql("DROP TABLE IF EXISTS spark_catalog.lnl_test_intake.visit_log")
    unity.sql("CREATE TABLE spark_catalog.lnl_test_intake.visit_log AS SELECT '1' AS ref")
    assert labels.decided(n, "visit_log") == {}
    assert labels.recheck(n) == {} and labels.rows_visible(n, "visit_log") == 0


@needs_spark
def test_an_approval_that_is_refused_changes_nothing(ran):
    """No decision recorded, no tag set, still closed."""
    unity, n, _, _ = ran
    before = len(unity.statements)
    evidence = [{"column": "ref", "finding": "IDs", "why": "all on the list"}]
    with pytest.raises(ValueError, match="ref"):
        labels.approve(n, "visit_log", evidence, {"ref": "public"})
    assert not [s for s in unity.statements[before:] if s.startswith("ALTER")]
    assert labels.decided(n, "visit_log") == {} and labels.rows_visible(n, "visit_log") == 0


@needs_spark
def test_the_job_fails_when_an_approved_table_gains_a_column(ran):
    """The daily job's check: quiet about a table still waiting for its first labels, a failure when a table people were
    using has a new column."""
    unity, n, _, _ = ran
    code = "\n".join("".join(c["source"]) for c in json.loads((TRACK / "tasks" / "validate_quality.ipynb").read_text())["cells"])
    check = code[code.index("if spark.catalog.tableExists"):code.index("table = spark.createDataFrame(results")]   # so it's saved
    scope = {"spark": unity.spark, "N": n, "fq": n["fq"], "lab": labels, "print": print}

    def run():
        """The check's one result: (name, value, limit, passed, detail)."""
        results = []
        exec(check, scope | {"record": lambda *a: results.append(a)})
        return results[0]

    assert run()[3] is True
    labels.approve(n, "visit_log", [{"column": "ref", "finding": "IDs", "why": ""}], {"ref": TOP})
    assert run()[3] is True
    unity.sql("ALTER TABLE spark_catalog.lnl_test_intake.visit_log ADD COLUMN extra STRING")
    name, count, _, passed, detail = run()
    assert (count, passed) == (1, False) and "visit_log" in detail and "extra" in detail


def test_an_id_column_that_isnt_text_gets_a_mask_of_its_own_type(monkeypatch):
    """A mask has to return its column's type, so 03's text mask can't go on a number: it gets one that shows nothing."""
    said = []
    monkeypatch.setattr(helpers, "sql", lambda text, quiet=False: said.append(" ".join(text.split())))
    n = {"fq": "c.s", "restricted_group": "readers"}
    assert labels.mask_for(n, "string") == "c.s.mask_restricted" and said == []
    assert labels.mask_for(n, "decimal(12,2)") == "c.s.mask_restricted_decimal_12_2"
    assert said == ["CREATE OR REPLACE FUNCTION c.s.mask_restricted_decimal_12_2(value decimal(12,2)) "
                    "RETURNS decimal(12,2) RETURN CASE WHEN is_account_group_member('readers') THEN value END"]


def test_the_policy_closes_everything_not_marked_approved(monkeypatch):
    """The policy names what's open, not what's closed, so a table nobody tagged is closed too."""
    said = []
    monkeypatch.setattr(helpers, "sql", lambda text, quiet=False: said.append(" ".join(text.split())))
    monkeypatch.setattr(settings, "REVIEW_TAG", "label_review")
    labels.start_closed({"fq": "c.s", "intake": "c.s_intake"})
    (policy,) = [s for s in said if "POLICY" in s]
    assert "ON SCHEMA c.s_intake" in policy and "WHEN NOT has_tag_value('label_review', 'approved')" in policy
    assert not [s for s in said if "GOVERNED TAG" in s]        # account-wide, so an admin's to create
