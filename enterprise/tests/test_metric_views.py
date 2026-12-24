"""The Databricks track's metric view (enterprise/03b_metric_views), run for real on open-source Spark.

    pytest -q enterprise/tests/test_metric_views.py     # about 45 seconds; needs Java 17 and Spark 4.2 or newer

Open-source Spark runs metric views too, in an older format of the same YAML (0.1): no display names, synonyms or
number formats, no joins, and no measure built on another. The test writes the last two out in full. So everything but
the labels is tested here on course 1's 100,000 records: the notebook runs top to bottom, its measures equal what Cube
serves at home, and nothing restricted or personal gets out through a field or a measure.
Not testable here, only on a workspace: display names, synonyms and formats, account groups, grants, tags and Genie.
"""
import importlib.metadata
import json
import os
import re
import shutil
import sys
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
TRACK = REPO / "enterprise"
sys.path.insert(0, str(TRACK))
sys.path.insert(0, str(REPO / "course1"))

import helpers  # noqa: E402
import settings  # noqa: E402

VIEW = yaml.safe_load((TRACK / "metric_views" / "offender_metrics.yml").read_text())
FACTS = (TRACK / "metric_views" / "offender_facts.sql").read_text()
CUBE = yaml.safe_load((REPO / "lakehouse" / "cube" / "model" / "offender_records.yml").read_text())["cubes"][0]
RESTRICTED = set(CUBE["access_policy"][0]["member_masking"]["includes"])   # what the home build masks
PERSONAL = {"last_name", "first_name", "alias", "date_of_birth", "conduct_notes"}
ONLY_IN_1_1 = {"display_name", "synonyms", "format", "comment"}


def can_run_metric_views() -> bool:
    """Java, and a Spark new enough. On GitHub always True, so a missing package fails there instead of skipping."""
    if os.environ.get("CI"):
        return True
    try:
        version = importlib.metadata.version("pyspark")
    except importlib.metadata.PackageNotFoundError:
        return False
    return shutil.which("java") is not None and tuple(map(int, version.split(".")[:2])) >= (4, 2)


needs_spark = pytest.mark.skipif(not can_run_metric_views(), reason="needs Java and Spark 4.2 or newer")


# ---- The definitions, checked as files ----------------------------------------------------------------
def words(text) -> set[str]:
    """Every name in a piece of SQL, quoted text left out."""
    return set(re.findall(r"\w+", re.sub(r"'[^']*'", " ", str(text))))


def test_the_definition_is_in_the_format_databricks_documents():
    """Version 1.1, a source in the track's schema, a comment on everything, and at most 10 synonyms per entry."""
    assert str(VIEW["version"]) == "1.1" and VIEW["source"] == "CATALOG.SCHEMA.offender_facts"
    names = [entry["name"] for entry in VIEW["fields"] + VIEW["measures"]]
    assert len(names) == len(set(names))
    for entry in VIEW["fields"] + VIEW["measures"]:
        assert entry.get("comment") and entry.get("display_name"), entry["name"]
        assert len(entry.get("synonyms", [])) <= 10, entry["name"]


def test_it_has_every_measure_cube_serves_at_home():
    """The same names in both places, so a number learned at home means the same thing at work."""
    assert {m["name"] for m in CUBE["measures"]} <= {m["name"] for m in VIEW["measures"]}


def test_every_restricted_column_is_masked_under_the_metric_view():
    """Databricks takes no policy on a metric view, so the mask belongs to its source: offender_facts passes each
    column the home build restricts through mask_restricted, and otherwise only asks whether one is missing."""
    for column in RESTRICTED:
        assert re.search(rf"mask_restricted\({column}\)\s+AS {column}\b", FACTS), column
    rest = re.sub(r"--.*|CATALOG\.SCHEMA\.mask_restricted\(\w+\)\s+AS \w+|\w+ IS (NOT )?NULL", " ", FACTS)
    bare = words(rest)
    assert not bare & RESTRICTED


def test_nothing_personal_reaches_the_facts():
    """No names, aliases, birth dates or notes, under their raw names or their standardized ones."""
    columns = words(re.sub(r"--.*", " ", FACTS))
    assert not columns & (PERSONAL | {f"{c}_std" for c in PERSONAL})


def test_no_measure_gives_a_restricted_column_away():
    """A count filtered on one race is that race's number, so no measure may name a restricted column."""
    for measure in VIEW["measures"]:
        assert not words(measure["expr"]) & RESTRICTED, measure["name"]


def test_a_persons_number_is_counted_and_never_shown():
    """sid_number is there to count people; it isn't a field anyone can list."""
    assert not any("sid_number" in words(f["expr"]) or "offender_number" in words(f["expr"]) for f in VIEW["fields"])


def test_analysts_see_no_restricted_column_in_the_published_view_either():
    """03_governance's offenders_analyst follows the home build's analyst path: gang (STG) columns masked like race
    and religion, and aliases instead of real names."""
    code = "\n".join("".join(c["source"]) for c in json.loads((TRACK / "03_governance.ipynb").read_text())["cells"]
                     if c["cell_type"] == "code")
    view = code.split("offenders_analyst", 1)[1].split("FROM {N['fq']}.silver_offenders", 1)[0]
    unmasked = words(re.sub(r"THEN \w+ ELSE 'RESTRICTED' END AS \w+", " ", view))
    assert not unmasked & RESTRICTED
    assert not unmasked & {"last_name", "first_name", "last_name_std", "first_name_std"} and "alias" in unmasked


@pytest.mark.parametrize("version, ready", [("18.1", True), ("17.3", True), ("17.2", False), ("16.4", False),
                                            ("client.4.9", True), ("", True)])
def test_the_runtime_check_knows_what_can_run_it(version, ready):
    """Serverless (no version, or client.N) and 17.3 or newer can; older clusters can't."""
    assert helpers.metric_views_ready(version)[0] is ready


# ---- The notebook, run ----------------------------------------------------------------------------------
def open_source(text: str) -> str:
    """The same definition in the older format open-source Spark reads: no labels, fields called dimensions, the join
    written as the query it stands for (every source row, with the one joined row's columns beside it), and a measure
    built on other measures written out in full."""
    view = yaml.safe_load(text)
    (join,) = view["joins"]
    joined = re.compile(rf"\b{join['name']}\.(\w+)")
    columns = sorted({c for f in view["fields"] for c in joined.findall(f["expr"])})
    query = (f"SELECT source.*, {', '.join(f'{join['name']}.{c} AS {join['name']}__{c}' for c in columns)} "
             f"FROM {view['source']} source LEFT JOIN {join['source']} {join['name']} ON {join['on']}")

    formula = {m["name"]: m["expr"] for m in view["measures"]}
    for m in view["measures"]:
        m["expr"] = re.sub(r"MEASURE\((\w+)\)", lambda found: f"({formula[found[1]]})", m["expr"])

    def entries(kind):
        """Each field or measure without its labels, a joined column under its name in the query."""
        return [{k: joined.sub(rf"{join['name']}__\1", str(v)) for k, v in e.items() if k not in ONLY_IN_1_1}
                for e in view[kind]]

    return yaml.safe_dump({"version": "0.1", "source": query, "dimensions": entries("fields"),
                           "measures": entries("measures")}, sort_keys=False, width=1000)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    """A local Spark session holding what 01 to 03 leave behind: silver, the data owner's lists,
    a reference table and the mask."""
    from pyspark.sql import SparkSession
    from lnl import domains, env, spark_pipeline
    env.generate()
    session = (SparkSession.builder.master("local[2]").appName("metric-views").config("spark.ui.enabled", "false")
               .config("spark.driver.memory", "2g").config("spark.sql.shuffle.partitions", "4")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse"))).getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    session.sql("CREATE SCHEMA lnl_test")
    deliveries = session.read.options(header=True, escape='"', inferSchema=False).csv(str(env.paths()["data"]))
    spark_pipeline.silver(deliveries).where("_id_problem IS NULL").write.saveAsTable("lnl_test.silver_offenders")
    silver = session.table("lnl_test.silver_offenders")
    for name in ["domain_exceptions", "conversion_exceptions", "offense_violence_conflicts"]:
        getattr(spark_pipeline, name)(silver).write.saveAsTable(f"lnl_test.gold_{name}")
    session.createDataFrame(domains.reference("nibrs_offenses")).write.saveAsTable("lnl_test.ref_nibrs_offenses")
    session.sql("CREATE FUNCTION lnl_test.mask_restricted(value STRING) RETURNS STRING RETURN 'RESTRICTED'")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def ran(spark):
    """03b_metric_views run top to bottom in that session, as a member of no restricted group: (what it printed,
    what it displayed). Only Databricks itself is stood in for: display(), the workspace check and the YAML's format."""
    patch = pytest.MonkeyPatch()
    patch.setattr(helpers, "_on_databricks", lambda: True)
    patch.setattr(settings, "ENTERPRISE_CATALOG", "spark_catalog")
    patch.setattr(settings, "ENTERPRISE_SCHEMA", "lnl_test")
    real, printed, shown = helpers.metric_view_sql, [], []

    def older_format(n, name):
        """The notebook's own CREATE statement, its YAML in the older format."""
        start, body, end = real(n, name).split("$$")
        return f"{start}$$\n{open_source(body)}$${end}"

    patch.setattr(helpers, "metric_view_sql", older_format)
    patch.setattr("importlib.reload", lambda module: module)   # the notebook reloads helpers; keep the stand-in
    patch.chdir(TRACK)
    scope = {"spark": spark, "display": lambda df: shown.append([r.asDict() for r in df.collect()]),
             "print": lambda *a, **k: printed.append(" ".join(map(str, a)))}
    patch.setattr("builtins.print", scope["print"])            # and what the helpers print
    try:
        for cell in json.loads((TRACK / "03b_metric_views.ipynb").read_text())["cells"]:
            if cell["cell_type"] == "code":
                exec(compile("".join(cell["source"]), "03b_metric_views", "exec"), scope)
    finally:
        patch.undo()
    return "\n".join(printed), shown


@needs_spark
def test_the_notebook_runs_and_every_check_in_it_passes(ran):
    """No cell fails, and its own comparison with hand-written SQL is all ticks. The tag statement is the one thing
    open-source Spark refuses, and the notebook carries on without it, as it does where a tag isn't allowed."""
    printed, shown = ran
    assert printed.count("✅") >= len(VIEW["measures"]) and shown
    assert [line for line in printed.splitlines() if "⚠️" in line and "Tag not set" not in line] == []


@needs_spark
def test_it_shows_why_people_cant_be_added_up(ran):
    """The notebook's point: people summed over units is more than there are, because some have records in several."""
    printed, _ = ran
    summed, real = [int(n.replace(",", "")) for n in re.search(r"([\d,]+) if you add up .*?([\d,]+) if", printed).groups()]
    assert summed > real == 86_879


@needs_spark
def test_outside_the_group_every_restricted_field_says_so(spark, ran):
    """Grouping by a restricted field gives one row, RESTRICTED, with everyone in it: nothing to infer from."""
    for column in sorted(RESTRICTED):
        rows = spark.sql(f"SELECT {column}, MEASURE(record_count) FROM lnl_test.offender_metrics GROUP BY ALL").collect()
        assert [tuple(r) for r in rows] == [("RESTRICTED", 100_000)], column


@needs_spark
def test_joining_offense_names_neither_drops_nor_doubles_a_record(spark, ran):
    """One reference row per offense code, so counts by offense add back up to every record."""
    rows = spark.sql("SELECT offense, MEASURE(record_count) AS n FROM lnl_test.offender_metrics GROUP BY ALL").collect()
    assert sum(r.n for r in rows) == 100_000 and len(rows) > 10


def cube_sql(measure: dict) -> str:
    """A Cube measure as the SQL it runs."""
    column = str(measure.get("sql", "")).replace("{CUBE}.", "")
    where = " AND ".join(f["sql"].replace("{CUBE}.", "") for f in measure.get("filters", []))
    call = {"count": "count(*)", "count_distinct": f"count(DISTINCT {column})", "sum": f"sum({column})",
            "avg": f"avg({column})"}[measure["type"]]
    return f"{call} FILTER (WHERE {where})" if where else call


@needs_spark
@pytest.mark.parametrize("by", [None, "custody_level", "unit_code", "offense_against"])
def test_the_same_numbers_as_the_home_lakehouse(spark, ran, by):
    """Cube's measures on the home lake's gold fact table and the metric view's on Databricks' silver, asked for the
    same slices of the same 100,000 records, agree on every one."""
    from lakehouse import lake
    names = [m["name"] for m in CUBE["measures"]]
    group = f"coalesce({by}, '-')" if by else "'all'"
    con = lake.lake_connect(read_only=True)
    try:
        home = {r[0]: r[1:] for r in con.execute(
            f"SELECT {group}, {', '.join(cube_sql(m) for m in CUBE['measures'])} FROM lake.gold.fct_offender_record "
            "GROUP BY 1").fetchall()}
    finally:
        con.close()
    field = f"{by}, " if by else ""
    work = {(r[0] or "-") if by else "all": tuple(r)[1:] if by else tuple(r) for r in spark.sql(
        f"SELECT {field}{', '.join(f'MEASURE({n})' for n in names)} FROM lnl_test.offender_metrics GROUP BY ALL").collect()}
    assert set(home) == set(work) and home
    for key, numbers in home.items():
        for name, a, b in zip(names, numbers, work[key]):
            assert (a is None and b is None) or float(a) == pytest.approx(float(b), rel=1e-9), (by, key, name)
