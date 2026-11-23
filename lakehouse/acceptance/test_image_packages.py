"""Acceptance tests for packages the Jupyter image deliberately leaves out or swaps.

    docker compose --profile core exec -T jupyter pytest -q lakehouse/acceptance/test_image_packages.py

dagster-dbt asks for sqlglot[rs], which pulls in sqlglotrs: a Rust parser its authors no longer maintain. sqlglot
imports it whenever it is installed and prints a DeprecationWarning (in notebooks, in Dagster logs, in pytest). Its
replacement, sqlglotc, comes with the same extra, so the Dockerfile uninstalls sqlglotrs and sqlglot uses sqlglotc.
"""
import subprocess
import sys
from importlib.util import find_spec


def test_sqlglotrs_is_not_installed():
    """The unmaintained Rust parser is gone from the image."""
    assert find_spec("sqlglotrs") is None


def test_sqlglot_imports_without_a_deprecation_warning():
    """Importing sqlglot, as jupysql and dagster-dbt do, warns about nothing; a fresh interpreter, so no cache."""
    run = subprocess.run(
        [sys.executable, "-W", "error::DeprecationWarning", "-c", "import sqlglot"],
        capture_output=True, text=True,
    )
    assert run.returncode == 0, run.stderr


def test_sqlglot_still_parses_with_its_c_parser():
    """sqlglotc is installed and sqlglot still parses DuckDB SQL the way the lakehouse writes it.

    sqlglotc has no module of its own: it puts compiled copies of sqlglot's modules beside them, so the check is on
    the installed distribution, not an import.
    """
    from importlib.metadata import version

    import sqlglot

    assert version("sqlglotc") == sqlglot.__version__
    tree = sqlglot.parse_one("SELECT count(*) FROM lake.gold.dim_person", read="duckdb")
    assert tree.find(sqlglot.exp.Table).name == "dim_person"
