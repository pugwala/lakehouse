"""Make Cube mask exactly the columns OpenMetadata tags Sensitivity.Restricted: Phase 5's tags-to-masks loop.

    docker compose --profile core exec -T -u "$(id -u):users" jupyter python lakehouse/cube/sync_masks.py [--check]

OpenMetadata is where "restricted" gets decided: om_sync.py seeds the tag from dbt's meta.sensitivity, and a steward
can add it in the UI. This reads the tagged columns of gold.fct_offender_record (as the read-only mcp-reader) and
rewrites the offender_records access policy so every group but restricted_reader gets those columns masked, giving a
newly restricted dimension its mask. It edits lines in place, so the model's comments survive. Cube reads its model
at start (CUBEJS_DEV_MODE is off), so restart cube after a change; bootstrap.sh does. --check only compares.
--restricted a,b uses that list instead of asking OpenMetadata, and --model edits another copy (both for tests).
A dimension that loses its tag loses its mask too, so untagging a column puts the file back as it was.
The -u runs it as the repo's owner, since jupyter's own user can't write the repo's files, in the users group, the
only way into /home/jovyan where the repo is mounted.

Only offender_records is rewritten, but every table Cube serves is checked. If a column tagged Restricted comes out
of any other cube, a measure, or a view (Cube skips a cube's masks when it's reached through a view), this names the
member and exits 1, with or without --check. What to do about it is a person's call: mask it there, drop the member,
or take the tag off.
"""
import argparse
import base64
import os
import re
import sys
from pathlib import Path

import requests
import yaml

MODEL = Path(__file__).resolve().parent / "model" / "offender_records.yml"
OM = os.environ.get("OM_URL", "http://openmetadata-server:8585/openmetadata") + "/api/v1"
FOLDERS = [MODEL.parent, MODEL.parent.parent / "course1"]   # every model folder cube.js can load
LAKE = "lakehouse.lake."   # OpenMetadata's name for the lake: service.database.
FCT = "gold.fct_offender_record"
RESTRICTED = "Sensitivity.Restricted"
CUBE = "offender_records"
MASK = ["        mask:",
        """          sql: "'***'"   # a SQL literal: Cube's YAML compiler reads a bare string as a template and gets null"""]


def restricted_in_openmetadata(tables):
    """{table: its columns tagged Sensitivity.Restricted}, read as the read-only mcp-reader. A table OpenMetadata
    doesn't have carries no tags (Trust Test with course 1's add-on off), except the fact table, which must be there."""
    r = requests.post(f"{OM}/users/login", timeout=30, json={
        "email": "mcp-reader@open-metadata.org",
        "password": base64.b64encode(os.environ["OM_MCP_PASSWORD"].encode()).decode()})
    r.raise_for_status()
    out = {}
    for table in tables:
        t = requests.get(f"{OM}/tables/name/{LAKE}{table}", params={"fields": "columns,tags"}, timeout=30,
                         headers={"Authorization": f"Bearer {r.json()['accessToken']}"})
        if t.status_code == 404 and table != FCT:
            continue
        t.raise_for_status()
        out[table] = {c["name"] for c in t.json()["columns"]
                      if any(x["tagFQN"] == RESTRICTED for x in c.get("tags") or [])}
    return out


def masked_for_everyone(entry):
    """The members a cube's or view's "*" policy masks: kept out of its real values and listed for masking."""
    for policy in entry.get("access_policy") or []:
        if policy.get("group") == "*":
            hidden = (policy.get("member_level") or {}).get("excludes") or []
            return set(hidden) & set((policy.get("member_masking") or {}).get("includes") or [])
    return set()


def reads(cube, sql, cubes, seen=()):
    """The (table, word) pairs a piece of a cube's SQL can read. {CUBE}.col and a bare col are the cube's own table's,
    {other}.col the other cube's, {member} whatever that member reads; quoted text isn't a column."""
    sql, out = re.sub(r"'[^']*'", " ", str(sql)), set()
    for ref, column in re.findall(r"\{([\w.]+)\}(?:\.(\w+))?", sql):
        parts = ref.split(".")
        owner = cubes.get(cube["name"] if parts[0] == "CUBE" else parts[0])
        if owner and column:
            out |= {(t, column) for t in owner["tables"]}
        elif (owner is None or len(parts) > 1) and ref not in seen:   # a member: this cube's, or the one it names
            home, member = owner or cube, home_member((owner or cube), parts[-1])
            out |= member_reads(home, member, cubes, (*seen, ref)) if member else set()
    words = re.findall(r"\w+", re.sub(r"\{[\w.]+\}(\.\w+)?", " ", sql))
    tables = cube["tables"] | set(re.findall(r"\blake\.(\w+\.\w+)", sql))
    return out | {(t, w) for t in tables for w in words}


def home_member(cube, name):
    """A cube's member with this name, or None."""
    return next((m for m in cube["members"] if m["name"] == name), None)


def member_reads(cube, member, cubes, seen=()):
    """The (table, word) pairs a member shows something of. Its filters count: a tally of one race is that race's
    number. What a count counts doesn't: how many people there are gives nobody away."""
    parts = [f["sql"] for f in member.get("filters") or []]
    if not str(member.get("type")).startswith("count"):
        parts.append(member.get("sql", ""))
    return set().union(*(reads(cube, sql, cubes, seen) for sql in parts)) if parts else set()


def load_model(folders=None, texts=None):
    """({cube name: cube}, [views]) from the model files. texts: {file name: text to use instead of the file's}.
    Each cube gets its lake tables ("tables") and its dimensions, measures and segments in one list ("members")."""
    cubes, views = {}, []
    for path in sorted(f for folder in folders or FOLDERS for f in folder.glob("*.yml")):
        doc = yaml.safe_load((texts or {}).get(path.name) or path.read_text()) or {}
        views += doc.get("views") or []
        for cube in doc.get("cubes") or []:
            source = cube.get("sql_table") or cube.get("sql") or ""
            cube["tables"] = set(re.findall(r"\blake\.(\w+\.\w+)", source))
            cube["members"] = [m for kind in ("dimensions", "measures", "segments") for m in cube.get(kind) or []]
            cubes[cube["name"]] = cube
    return cubes, views


def served(folders=None, texts=None):
    """Every (table, word) a query to Cube can get at unmasked, as [{"member", "table", "column"}].

    A cube's member counts unless it is masked or private (public: false, or a primary key not made public). A hidden
    cube's members count as well, since hidden cubes are there for views to use. A view is its own boundary in Cube:
    the cube's mask and public: false stop at it, so what it includes counts unless the view masks it itself."""
    cubes, views = load_model(folders, texts)
    out = set()
    for cube in cubes.values():
        masked = masked_for_everyone(cube)
        for m in cube["members"]:
            private = not m.get("public", not m.get("primary_key"))
            if not private and not ("mask" in m and m["name"] in masked):
                out |= {(f"{cube['name']}.{m['name']}", t, c) for t, c in member_reads(cube, m, cubes)}
        if "sql" in cube:   # a cube over a query: a column the query names can come out under another name
            query = re.sub(r"\blake\.\w+\.\w+", " ", cube["sql"])
            out |= {(f"{cube['name']} (its query)", t, c) for t, c in reads(cube, query, cubes)}
    direct = {member for member, _, _ in out}
    for view in views:
        masked = masked_for_everyone(view)
        for part in view.get("cubes") or []:
            source = part["join_path"].split(".")[-1]
            cube = cubes[source]
            wanted = part.get("includes") or []
            if wanted == "*":
                wanted = [m["name"] for m in cube["members"] if m["name"] not in (part.get("excludes") or [])]
            for want in wanted:
                name, alias = (want["name"], want.get("alias") or want["name"]) if isinstance(want, dict) else (want, want)
                shown = f"{part.get('alias') or source}_{alias}" if part.get("prefix") else alias
                member = home_member(cube, name)
                if member is None or f"{source}.{name}" in direct or ("mask" in member and shown in masked):
                    continue
                out |= {(f"{view['name']}.{shown}", t, c) for t, c in member_reads(cube, member, cubes)}
    return [{"member": m, "table": t, "column": c} for m, t, c in sorted(out)]


def unmasked(restricted, folders=None, texts=None):
    """["member (table.column)"] for each restricted column Cube serves for real. restricted: {table: columns}."""
    return [f"{s['member']} ({s['table']}.{s['column']})" for s in served(folders, texts)
            if s["column"] in restricted.get(s["table"], ())]


def tables_served(folders=None):
    """Every lake table a cube reads, so a tag on any of them is looked up."""
    return sorted(set().union({FCT}, *(c["tables"] for c in load_model(folders)[0].values())))


def policy_line(lines, start, end, key):
    """Index of the one '<key>: [...]' list line in the "*" policy (restricted_reader's 'includes: "*"' isn't a list)."""
    hits = [i for i in range(start, end) if re.fullmatch(rf" {{10}}{key}: \[.*\]", lines[i])]
    if len(hits) != 1:
        sys.exit(f"sync_masks: expected one '{key}: [...]' line in the {CUBE} access policy, found {len(hits)}")
    return hits[0]


def rewrite(text, restricted):
    """(new model text, columns masked before, columns masked now): the "*" policy lists exactly the restricted
    dimensions, in model order, and exactly those have a mask, so the file depends only on the restricted set."""
    lines = text.split("\n")
    start = lines.index(f"  - name: {CUBE}")
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("  - name: ")), len(lines))
    d0 = next(i for i in range(start, end) if lines[i] == "    dimensions:")
    d1 = next(i for i in range(d0 + 1, end) if re.match(r" {4}\S", lines[i]))
    heads = [i for i in range(d0 + 1, d1) if lines[i].startswith("      - name: ")]
    names = [lines[i].split(": ", 1)[1].strip() for i in heads]
    now = [n for n in names if n in restricted]
    excludes, includes = (policy_line(lines, start, end, k) for k in ("excludes", "includes"))
    was = set(re.findall(r"\w+", lines[includes].split(":", 1)[1]))
    for i in (excludes, includes):
        lines[i] = f"{lines[i].split(':')[0]}: [{', '.join(now)}]"
    for n, (i, name) in reversed(list(enumerate(zip(heads, names)))):   # bottom up, so earlier indexes hold
        nxt = heads[n + 1] if n + 1 < len(heads) else d1
        mask = next((j for j in range(i, nxt) if lines[j].startswith("        mask:")), None)
        if name in restricted and mask is None:
            last = max(j for j in range(i, nxt) if lines[j].strip())
            lines[last + 1:last + 1] = MASK
        elif name not in restricted and mask is not None:   # the mask: line and the lines indented under it
            stop = next((j for j in range(mask + 1, nxt) if not lines[j].startswith(" " * 10)), nxt)
            del lines[mask:stop]
    return "\n".join(lines), was, set(now)


def from_option(text):
    """{table: columns} from --restricted: a bare column is the fact table's, schema.table.column any other's."""
    out = {FCT: set()}
    for item in filter(None, text.split(",")):
        table, _, column = item.rpartition(".")
        out.setdefault(table or FCT, set()).add(column)
    return out


def main(argv=None):
    """Compare (--check) or rewrite the model, then look for restricted columns served anywhere else. The last line
    printed sums it up. Exits 1 when --check finds the model behind, or when a restricted column gets out."""
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--check", action="store_true", help="compare only; exit 1 if the model is behind OpenMetadata")
    p.add_argument("--model", type=Path, default=MODEL, help="the Cube model file to edit")
    p.add_argument("--restricted", help="comma-separated columns (or schema.table.column) to treat as restricted, "
                                        "instead of asking OpenMetadata")
    a = p.parse_args(argv)
    restricted = from_option(a.restricted) if a.restricted is not None else restricted_in_openmetadata(tables_served())
    text = a.model.read_text()
    new, was, now = rewrite(text, restricted.get(FCT, set()))
    out = unmasked(restricted, texts={MODEL.name: new})   # with the rewrite made, so only what it can't fix is left
    behind = a.check and new != text
    if new != text:
        change = "; ".join(filter(None, [now - was and "mask " + ", ".join(sorted(now - was)),
                                         was - now and "unmask " + ", ".join(sorted(was - now))])) or "add missing masks"
        if a.check:
            print(f"Cube masks: behind OpenMetadata ({change}); run cube/sync_masks.py, then restart cube")
        else:
            a.model.write_text(new)
            print(f"Cube masks: updated ({change}); restart cube to apply")
    elif not out:
        print(f"Cube masks: in step with OpenMetadata ({len(now)} restricted columns masked, none served elsewhere)")
    if out:
        print(f"Cube masks: {len(out)} restricted served UNMASKED: {', '.join(out)}; mask it there, drop the member, "
              "or untag the column")
    return 1 if behind or out else 0


if __name__ == "__main__":
    sys.exit(main())
