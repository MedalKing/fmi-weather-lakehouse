"""Export the Tableau dashboard extract: dbt's station_month_anomaly model as a CSV.

Two sources, the same SQL:

- ``databricks`` (the default): reads the table that ``dbt build`` wrote on the SQL
  warehouse, ``<catalog>.<schema>.station_month_anomaly``. Needs the dbt environment
  (dbt/requirements.txt brings databricks-sql-connector) and the same variables as
  dbt/profiles.yml: DATABRICKS_HOST, DATABRICKS_TOKEN, DBT_DATABRICKS_HTTP_PATH.
- ``local``: reads the gold Delta tables under a local directory (the output of the
  local pipeline, data/delta by default) with delta-rs, and runs the dbt project's own
  model SQL in DuckDB. The models' Jinja is rendered here with ``ref``, ``source`` and
  ``var``, which is all they use. With ``--check``, it also runs the singular tests in
  dbt/tests and fails if any returns a row.

    pip install -r dbt/requirements.txt                       # databricks
    pip install duckdb==2.0.1 deltalake==1.7.0 jinja2 pyyaml  # local
    python scripts/export_dashboard_extract.py --source databricks
    python scripts/export_dashboard_extract.py --source local --delta-dir data/delta --check

The CSV goes to dashboard/station_month_anomaly.csv by default.
"""

from __future__ import annotations

import argparse
import csv
import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DBT = ROOT / "dbt"
MODEL = "station_month_anomaly"
GOLD_TABLES = ("gold_daily", "gold_dq", "gold_baselines", "gold_features")
ORDER_BY = "fmisid, month_start"


def export_databricks(out: Path, catalog: str, schema: str) -> int:
    from databricks import sql

    host = os.environ["DATABRICKS_HOST"].removeprefix("https://").rstrip("/")
    with (
        sql.connect(
            server_hostname=host,
            http_path=os.environ["DBT_DATABRICKS_HTTP_PATH"],
            access_token=os.environ["DATABRICKS_TOKEN"],
        ) as conn,
        conn.cursor() as cur,
    ):
        cur.execute(f"select * from {catalog}.{schema}.{MODEL} order by {ORDER_BY}")
        columns = [d[0] for d in cur.description]
        return write_csv(out, columns, cur.fetchall())


def dbt_vars() -> dict:
    import yaml

    return yaml.safe_load((DBT / "dbt_project.yml").read_text())["vars"]


def render(path: Path, variables: dict, config: dict | None = None) -> str:
    """A model or singular test's SQL with ref/source/var resolved to DuckDB views.

    ``config(...)`` renders to nothing; its arguments go into ``config`` if given.
    """
    import jinja2

    def set_config(**kwargs) -> str:
        if config is not None:
            config.update(kwargs)
        return ""

    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    return env.from_string(path.read_text()).render(
        ref=lambda name: name,
        source=lambda _source, table: table,
        var=lambda name, default=None: variables.get(name, default),
        config=set_config,
    )


def model_files() -> dict[str, Path]:
    return {p.stem: p for p in sorted((DBT / "models").rglob("*.sql"))}


def create_views(con, variables: dict) -> None:
    """Every dbt model as a view, in dependency order (refs found in the SQL)."""
    models = model_files()
    deps = {
        name: set(re.findall(r"ref\('(\w+)'\)", path.read_text())) & models.keys()
        for name, path in models.items()
    }
    done: set[str] = set()
    while len(done) < len(models):
        ready = [m for m in models if m not in done and deps[m] <= done]
        if not ready:
            raise RuntimeError(f"cyclic refs among {sorted(models.keys() - done)}")
        for name in ready:
            con.execute(f"create view {name} as {render(models[name], variables)}")
            done.add(name)


def export_local(out: Path, delta_dir: Path, check: bool) -> int:
    import duckdb
    from deltalake import DeltaTable

    con = duckdb.connect()
    for table in GOLD_TABLES:
        arrow = DeltaTable(str(delta_dir / table)).to_pyarrow_table(engine="datafusion")
        con.register(f"{table}_arrow", arrow)
        con.execute(f"create table {table} as select * from {table}_arrow")
        con.unregister(f"{table}_arrow")
    variables = dbt_vars()
    create_views(con, variables)

    if check:
        failed = 0
        for test in sorted((DBT / "tests").glob("*.sql")):
            config: dict = {}
            sql = render(test, variables, config)
            rows = con.execute(f"select count(*) from ({sql})").fetchone()[0]
            warn = config.get("severity") == "warn"
            status = "PASS" if rows == 0 else "WARN" if warn else "FAIL"
            print(f"{status} {test.stem} ({rows} rows)")
            failed += rows > 0 and not warn
        if failed:
            raise SystemExit(f"{failed} singular test(s) failed")

    result = con.execute(f"select * from {MODEL} order by {ORDER_BY}")
    columns = [d[0] for d in result.description]
    return write_csv(out, columns, result.fetchall())


def write_csv(out: Path, columns: list[str], rows) -> int:
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        n = 0
        for row in rows:
            # Booleans as true/false and nulls as empty fields: Tableau reads both.
            writer.writerow(
                ["" if v is None else str(v).lower() if isinstance(v, bool) else v for v in row]
            )
            n += 1
    return n


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", choices=["databricks", "local"], default="databricks")
    parser.add_argument("--out", type=Path, default=ROOT / "dashboard" / f"{MODEL}.csv")
    parser.add_argument("--catalog", default=os.environ.get("DBT_CATALOG", "workspace"))
    parser.add_argument("--schema", default=os.environ.get("DBT_SCHEMA", "fmi_weather_dbt"))
    parser.add_argument("--delta-dir", type=Path, default=ROOT / "data" / "delta")
    parser.add_argument("--check", action="store_true", help="local: run dbt's singular tests")
    args = parser.parse_args(argv)

    if args.source == "databricks":
        n = export_databricks(args.out, args.catalog, args.schema)
    else:
        n = export_local(args.out, args.delta_dir, args.check)
    print(f"{n} rows -> {args.out}")
    sys.stdout.flush()


if __name__ == "__main__":
    main()
