# Runs the analytical queries of dbt/analyses (the Project 1 business questions, adapted to
# the warehouse) and prints each result as a Markdown table, for the README:
#   python -m bikeability.warehouse.analyses > results.md

from __future__ import annotations

import argparse
import sys
from decimal import Decimal

from bikeability.warehouse import dbt
from bikeability.warehouse.db import WarehouseSettings, connect

# Questions of Project 1 that need sources not loaded yet.
NOT_LOADED = {
    "bq05": "BQ5 - Which busy, fast roads have no separation between bikes and cars? (data not loaded yet: Criter car counts)",
    "bq06": "BQ6 - Where are the steep climbs with no Vélo'v nearby? (data not loaded yet: slopes)",
}


def _title(sql: str, name: str) -> str:
    """First comment line of the query, without the leading dashes."""
    for line in sql.splitlines():
        if line.startswith("--"):
            return line.lstrip("- ").strip()
    return name


def _cell(value) -> str:
    if value is None:
        return ""
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float):
        text = f"{value:.3f}".rstrip("0").rstrip(".")
        return f"{value:,.1f}".replace(",", " ") if abs(value) >= 10000 else text
    if isinstance(value, int):  # thousands separated, but not years or small counts
        return f"{value:,}".replace(",", " ") if abs(value) >= 10000 else str(value)
    return str(value).replace("|", "\\|")


def markdown_table(columns: list[str], rows: list[tuple]) -> str:
    if not rows:
        return "_No rows._"
    lines = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    lines += ["| " + " | ".join(_cell(v) for v in row) + " |" for row in rows]
    return "\n".join(lines)


def run(dwh: WarehouseSettings) -> str:
    dbt.run(["compile", "--select", "resource_type:analysis"], dwh)
    compiled = dbt.project_dir() / "target" / "compiled" / "bikeability" / "analyses"
    queries = {path.stem: path.read_text(encoding="utf-8") for path in sorted(compiled.glob("*.sql"))}
    sections = []
    with connect(dwh) as conn, conn.cursor() as cur:
        for name in sorted([*queries, *NOT_LOADED]):
            if name in NOT_LOADED:
                sections.append(f"**{NOT_LOADED[name]}**")
                continue
            cur.execute(queries[name])
            columns = [c.name for c in cur.description]
            sections.append(f"**{_title(queries[name], name)}**  \n`dbt/analyses/{name}.sql`\n\n"
                            + markdown_table(columns, cur.fetchall()))
    return "\n\n".join(sections) + "\n"


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description="Run dbt/analyses and print Markdown tables").parse_args(argv)
    sys.stdout.write(run(WarehouseSettings.from_env()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
