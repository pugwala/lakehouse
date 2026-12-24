"""Labels that have to be earned: close new tables, find record numbers by comparing columns with the ID list, and
record who decided what. 03c_labels walks through it; tasks/validate_quality runs recheck() after every refresh.

The gate. A table in the intake schema shows no rows until every column in it has a label somebody approved. One
function decides (closed_until_approved: only people listed in label_staff see anything). It's attached by a policy on
the schema when settings.REVIEW_TAG names a governed tag an admin made, and to one table at a time when it doesn't. Both
use the same function because Databricks refuses a table with two different row filters.

The matcher. A column of 8-digit numbers might be offender numbers, invoices or dates, and its name may not say. So
each number is looked up in the list of real ones. Some lookalikes will be on the list by luck, so the count that
matters is how many more matched than luck explains: for each number, luck is the share of its neighbors (the same
thousand) that are taken.
"""
import math
import re
import time

import helpers as ent
import settings

APPROVED, WAITING = "approved", "waiting"            # the governed tag's two values
SKIPPED_TYPES = ("date", "timestamp", "boolean", "binary")   # can't hold a record number, so they aren't scanned
MASKED = "RESTRICTED"                                # what 03's mask shows


# ---- The gate ------------------------------------------------------------------------------------------------
def start_closed(n: dict):
    """Make the intake schema, who may read a closed table, the record of decisions, and the function that keeps a
    table closed. With a governed tag to go by, a policy applies that function to every table not marked approved."""
    ent.sql(f"CREATE SCHEMA IF NOT EXISTS {n['intake']} COMMENT 'New tables, closed until every column is labeled (mock data)'")
    ent.sql(f"CREATE TABLE IF NOT EXISTS {n['fq']}.label_staff (user_name STRING, job STRING) "
            "COMMENT 'Who may read a table that is still closed'")
    ent.sql(f"""
        CREATE TABLE IF NOT EXISTS {n['fq']}.label_decisions (
            table_name STRING, column_name STRING, level STRING, reason STRING, finding STRING, evidence STRING,
            decided_by STRING, decided_at TIMESTAMP)
        COMMENT 'Every label decision ever made: added to, never changed'""")
    ent.sql(f"""
        CREATE OR REPLACE FUNCTION {n['fq']}.closed_until_approved(needed STRING) RETURNS BOOLEAN
        RETURN EXISTS (SELECT 1 FROM {n['fq']}.label_staff s WHERE s.user_name = current_user() AND s.job = needed)""")
    if settings.REVIEW_TAG:
        ent.sql(f"""
            CREATE OR REPLACE POLICY closed_until_approved ON SCHEMA {n['intake']}
            COMMENT 'No rows from a table until its labels are approved'
            ROW FILTER {n['fq']}.closed_until_approved TO `account users`
            FOR TABLES WHEN NOT has_tag_value('{settings.REVIEW_TAG}', '{APPROVED}')
            USING COLUMNS ('labeler')""")


def close(n: dict, table: str):
    """Close one intake table. Under the policy it only needs to not be marked approved."""
    ent.sql(f"ALTER TABLE {n['intake']}.{table} " + (
        f"SET TAGS ('{settings.REVIEW_TAG}' = '{WAITING}')" if settings.REVIEW_TAG else
        f"SET ROW FILTER {n['fq']}.closed_until_approved ON ('labeler')"))


def open_up(n: dict, table: str):
    """Open one intake table to everyone who has been granted it."""
    ent.sql(f"ALTER TABLE {n['intake']}.{table} " + (
        f"SET TAGS ('{settings.REVIEW_TAG}' = '{APPROVED}')" if settings.REVIEW_TAG else "DROP ROW FILTER"))


def staff(n: dict, labeling: bool):
    """Put yourself on the list of people who may read closed tables, or take yourself off it."""
    ent.sql(f"DELETE FROM {n['fq']}.label_staff WHERE user_name = current_user()", quiet=True)
    if labeling:
        ent.sql(f"INSERT INTO {n['fq']}.label_staff VALUES (current_user(), 'labeler')", quiet=True)


def wait_until(n: dict, table: str, is_open: bool, minutes: int = 10) -> bool:
    """Wait for a table to be open or closed to you. A row filter works at once; a tag can take a few minutes to reach
    the policy that reads it."""
    deadline = time.time() + minutes * 60
    while (rows_visible(n, table) > 0) != is_open and time.time() < deadline:
        time.sleep(15)
    return (rows_visible(n, table) > 0) == is_open


def rows_visible(n: dict, table: str) -> int:
    """How many rows of an intake table you get right now."""
    return ent.sql(f"SELECT count(*) AS n FROM {n['intake']}.{table}", quiet=True).first().n


# ---- The matcher ------------------------------------------------------------------------------------------------
def build_id_list(n: dict, where: str = "true"):
    """The list columns are compared with: each record number once, with the last names it belongs to. It holds what
    it protects, so in real use it's as restricted as anything it finds."""
    ent.sql(f"""
        CREATE OR REPLACE TABLE {n['fq']}.id_list
        COMMENT 'Every record number, to find them in other tables. As restricted as what it finds'
        AS SELECT kind, number, collect_set(upper(trim(last_name_std))) AS last_names
        FROM (SELECT last_name_std, stack(2, 'offender_number', ltrim('0', CAST(offender_number AS STRING)),
                                             'sid_number', ltrim('0', CAST(sid_number AS STRING))) AS (kind, number)
              FROM {n['fq']}.silver_offenders WHERE {where})
        WHERE number IS NOT NULL GROUP BY kind, number""")


def compare(table: str, columns: dict, id_list: str) -> list[dict]:
    """Compare every column of a table with the ID list, reading every row: a leak can be one row in thousands. columns
    is {name: type}. For each column: how many values it has, how many hold a number on the list, how many would by
    luck, how often that number's last name is in the same row, and what that amounts to (judge)."""
    scanned = [c for c, kind in columns.items() if not kind.lower().startswith(SKIPPED_TYPES)]
    counted = {}
    if scanned:
        cells = ", ".join(f"struct('{c}' AS name, CAST(`{c}` AS STRING) AS value)" for c in scanned)
        # A number is a run of digits. Runs joined by dashes are also tried as one, and leading zeros don't count.
        rows = ent.sql(f"""
            WITH ids AS (SELECT kind, number, last_names FROM {id_list}),
            lengths AS (SELECT min(length(number)) AS shortest, max(length(number)) AS longest FROM ids),
            neighbors AS (SELECT kind, CAST(number AS BIGINT) DIV 1000 AS thousand, count(*) / 1000 AS taken FROM ids GROUP BY ALL),
            cells AS (
                SELECT monotonically_increasing_id() AS cell, c.name, c.value, words
                FROM (SELECT cells, transform(cells, x -> upper(trim(x.value))) AS words FROM (SELECT array({cells}) AS cells FROM {table}))
                LATERAL VIEW explode(cells) AS c WHERE trim(c.value) <> ''),
            numbers AS (
                SELECT cell, name, words, run, ltrim('0', run) AS number, value = '{MASKED}' AS hidden
                FROM cells LATERAL VIEW OUTER explode(array_union(
                    regexp_extract_all(value, '[0-9]+', 0),
                    transform(regexp_extract_all(value, '[0-9]+(-[0-9]+)+', 0), x -> replace(x, '-', '')))) AS run),
            by_cell AS (
                SELECT cell, name, k.kind, any_value(hidden) AS hidden,
                       coalesce(max(length(run) BETWEEN shortest AND longest + 1), false) AS looks_like_id,
                       max(ids.number IS NOT NULL) AS on_list,
                       least(1, sum(coalesce(taken, 0))) AS by_chance,
                       coalesce(max(arrays_overlap(last_names, words)), false) AS last_name_agrees
                FROM numbers CROSS JOIN lengths CROSS JOIN (SELECT DISTINCT kind FROM ids) k
                LEFT JOIN ids USING (kind, number)
                LEFT JOIN neighbors b ON b.kind = k.kind AND b.thousand = try_cast(number AS BIGINT) DIV 1000
                GROUP BY cell, name, k.kind)
            SELECT name, kind, count(*) AS values, count_if(looks_like_id) AS looks_like_id, count_if(on_list) AS on_list,
                   CAST(sum(by_chance) AS DOUBLE) AS by_chance, count_if(last_name_agrees) AS last_name_agrees, count_if(hidden) AS hidden
            FROM by_cell GROUP BY name, kind""", quiet=True).collect()
        for row in rows:      # of the two kinds of number, the one this column matches best
            best = counted.get(row["name"])
            if best is None or row["on_list"] - row["by_chance"] > best["on_list"] - best["by_chance"]:
                counted[row["name"]] = row.asDict()
    found = []
    for column, kind in columns.items():
        nothing = dict(values=0, looks_like_id=0, on_list=0, by_chance=0.0, last_name_agrees=0, hidden=0, kind="")
        seen = {k: v for k, v in counted.get(column, nothing).items() if k != "name"}
        finding, why = judge(seen) if column in scanned else ("none", f"a {kind} can't hold a record number")
        found.append({"column": column, **seen, "finding": finding, "why": why})
    return found


def judge(seen: dict) -> tuple[str, str]:
    """What the counts for one column prove, and why in words: 'IDs' (more of them are on the list than luck explains),
    'none', or 'look' (the counts can't tell, so a person has to)."""
    values, on_list, luck = seen["values"], seen["on_list"], seen["by_chance"]
    if values == 0:
        return "look", "it's empty, so there's nothing to go by yet"
    if seen["hidden"] * 2 >= values:
        return "look", "it's masked from whoever ran this scan"
    matched = f"{on_list:,} of {values:,} values are on the list, {luck:,.0f} expected by luck"
    margin = 4 * math.sqrt(luck) + 3             # luck stays within about four standard deviations; 3 is for tiny counts
    if on_list > luck + margin:
        if on_list - luck >= .01 * (values - luck):
            return "IDs", f"{matched} ({seen['kind']})"
        return "look", f"{matched}: too few to be the point of the column, too many to ignore"
    if (values - luck) / 2 <= margin:            # even a column half full of IDs wouldn't stand out here
        if seen["last_name_agrees"] * 2 >= values:
            return "IDs", f"{matched}, but the last name agrees on {seen['last_name_agrees']:,}"
        return "look", f"{matched}: too few values, or too full a list, to tell by number"
    return "none", matched + (", though most are the right length" if seen["looks_like_id"] * 2 >= values else "")


def scan(n: dict, table: str) -> list[dict]:
    """Compare one intake table with the ID list. You have to be on label_staff: a closed table looks empty otherwise."""
    return compare(f"{n['intake']}.{table}", intake_tables(n)[table]["columns"], f"{n['fq']}.id_list")


# ---- Decisions -----------------------------------------------------------------------------------------------------
def intake_tables(n: dict) -> dict:
    """The tables in the intake schema: {table: {'created', 'columns': {name: type}}}."""
    schema = n["intake"].split(".")[1]
    tables = {}
    for row in ent.sql(f"""
            SELECT t.table_name, t.created, c.column_name, c.full_data_type
            FROM {n['catalog']}.information_schema.tables t
            JOIN {n['catalog']}.information_schema.columns c ON c.table_schema = t.table_schema AND c.table_name = t.table_name
            WHERE t.table_schema = '{schema}' AND t.table_type <> 'VIEW'""", quiet=True).collect():
        tables.setdefault(row.table_name, {"created": row.created, "columns": {}})["columns"][row.column_name] = row.full_data_type
    return tables


def decided(n: dict, table: str) -> dict:
    """The level each column has now: {column: level}, from the latest decision about it. A decision made before the
    table was last created was about another table, so it doesn't count."""
    rows = ent.sql(f"""
        SELECT column_name, max_by(level, decided_at) AS level FROM {n['fq']}.label_decisions
        WHERE table_name = '{table}' AND decided_at >= (
            SELECT max(created) FROM {n['catalog']}.information_schema.tables
            WHERE table_schema = '{n['intake'].split('.')[1]}' AND table_name = '{table}')
        GROUP BY column_name""", quiet=True).collect()
    return {row.column_name: row.level for row in rows}


def level_and_reason(decision) -> tuple[str, str]:
    """A decision is a level, or (level, reason)."""
    level, reason = (decision, "") if isinstance(decision, str) else decision
    return level, reason.strip()


def review(evidence: list[dict], decisions: dict, before: dict) -> list[str]:
    """What's wrong with a set of decisions; an empty list means nothing. Every column needs a level. A reason is needed
    to go below the level a column already has, and to go below the top one where the scan found record numbers or
    couldn't tell."""
    levels, top = settings.LABEL_LEVELS, settings.LABEL_LEVELS[-1]
    findings = {e["column"]: e for e in evidence}
    problems = [f"{c}: there's no such column" for c in decisions if c not in findings]
    for column, e in findings.items():
        if column not in decisions:
            if column not in before:
                problems.append(f"{column}: no label")
            continue
        level, reason = level_and_reason(decisions[column])
        if level not in levels:
            problems.append(f"{column}: {level!r} isn't one of {', '.join(levels)}")
        elif reason:
            continue
        elif e["finding"] == "IDs" and level != top:
            problems.append(f"{column}: it holds record numbers ({e['why']}), so anything below {top} needs a reason")
        elif e["finding"] == "look" and level != top:
            problems.append(f"{column}: the scan couldn't tell ({e['why']}), so anything below {top} needs a reason")
        elif column in before and levels.index(level) < levels.index(before[column]):
            problems.append(f"{column}: it's {before[column]} now, so lowering it needs a reason")
    return problems


def mask_for(n: dict, data_type: str) -> str:
    """The mask for a column of this type: 03's for text, and one that shows nothing for any other type, since a mask
    has to return the type it was given."""
    name = f"{n['fq']}.mask_restricted"
    if data_type.lower() == "string":
        return name
    name += "_" + re.sub(r"\W+", "_", data_type.lower()).strip("_")
    ent.sql(f"CREATE OR REPLACE FUNCTION {name}(value {data_type}) RETURNS {data_type} "
            f"RETURN CASE WHEN is_account_group_member('{n['restricted_group']}') THEN value END")
    return name


def approve(n: dict, table: str, evidence: list[dict], decisions: dict):
    """Record a person's decision on every column, then label, mask and open the table, in that order, so it's never
    open without its masks. Refused, with nothing changed, if review() finds a problem."""
    from pyspark.sql import functions as F
    before = decided(n, table)
    if problems := review(evidence, decisions, before):
        raise ValueError(f"{table} stays closed:\n- " + "\n- ".join(problems))
    top, types = settings.LABEL_LEVELS[-1], intake_tables(n)[table]["columns"]
    findings = {e["column"]: e for e in evidence}
    rows = [(table, c, *level_and_reason(d), findings[c]["finding"], findings[c]["why"]) for c, d in decisions.items()]
    for _, column, level, *_ in rows:
        alter = f"ALTER TABLE {n['intake']}.{table} ALTER COLUMN {column}"
        if level == top:
            ent.sql(f"{alter} SET MASK {mask_for(n, types[column])}", quiet=True)
        elif before.get(column) == top:
            ent.sql(f"{alter} DROP MASK", quiet=True)
        ent.set_tags(f"{alter} SET TAGS ('sensitivity' = '{level}')")
    (ent._spark().createDataFrame(rows, "table_name STRING, column_name STRING, level STRING, reason STRING, finding STRING, evidence STRING")
        .withColumn("decided_by", F.expr("current_user()")).withColumn("decided_at", F.current_timestamp())
        .write.mode("append").saveAsTable(f"{n['fq']}.label_decisions"))
    open_up(n, table)
    print(f"{table} is open. Masked: {', '.join(c for _, c, level, *_ in rows if level == top) or 'nothing'}.")


def recheck(n: dict) -> dict:
    """Close every intake table with a column nobody has labeled, and return the ones people were already using:
    {table: [its new columns]}. A table still waiting for its first labels is closed too, but isn't news."""
    reopened = {}
    for table, about in intake_tables(n).items():
        labeled = decided(n, table)
        missing = [c for c in about["columns"] if c not in labeled]
        if missing:
            close(n, table)
            if labeled:
                reopened[table] = missing
    return reopened
