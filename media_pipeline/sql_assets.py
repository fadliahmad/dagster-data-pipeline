"""Turns a file in sql/<schema>/<table>.sql into a Dagster asset."""

import re
from collections.abc import Mapping
from pathlib import Path

import dagster as dg

from media_pipeline.warehouse import Warehouse, write

SQL = Path(__file__).parent / "sql"


def check_specs(table: str, checks: Mapping[str, str]) -> list[dg.AssetCheckSpec]:
    return [dg.AssetCheckSpec(name, asset=table.split("."), blocking=True) for name in checks]


def key_checks(table: str, column: str) -> dict[str, str]:
    return {
        f"{column}_unique": f"select count({column}) - count(distinct {column}) from {table}",
        **not_null(table, column),
    }


def not_null(table: str, *columns: str) -> dict[str, str]:
    return {f"{c}_not_null": f"select count(*) from {table} where {c} is null" for c in columns}


def accepted_values(table: str, column: str, *values: str) -> dict[str, str]:
    allowed = ", ".join(f"'{value}'" for value in values)
    return {f"{column}_accepted": f"select count(*) from {table} where {column} not in ({allowed})"}


def unique_rows(table: str, *columns: str) -> dict[str, str]:
    group = ", ".join(columns)
    return {
        "one_row_per_" + "_".join(columns): f"""
            select count(*) from (select 1 from {table} group by {group} having count(*) > 1)"""
    }


def upstream_tables(table: str, sql: str) -> list[str]:
    code = re.sub(r"--.*", "", sql)
    found = set(re.findall(r"\b(?:from|join)\s+((?:bronze|silver|gold)\.\w+)", code, re.IGNORECASE))
    return sorted(found - {table})


def sql_asset(
    table: str,
    description: str,
    checks: Mapping[str, str],
    *,
    group: str,
    keeps_history: bool = False,
    automation_condition: dg.AutomationCondition | None = None,
) -> dg.AssetsDefinition:
    """The dependencies come from the tables that the SQL reads.

    The file holds one SELECT that rebuilds the table. With `keeps_history`
    it holds complete statements that update the table instead.
    """
    schema, name = table.split(".")
    sql = (SQL / schema / f"{name}.sql").read_text()

    @dg.asset(
        key=[schema, name],
        description=description,
        group_name=group,
        kinds={"duckdb", "sql"},
        deps=[upstream.split(".") for upstream in upstream_tables(table, sql)],
        check_specs=check_specs(table, checks),
        # Lets the asset take part in a backfill of the partitioned bronze tables.
        backfill_policy=dg.BackfillPolicy.single_run(),
        automation_condition=automation_condition,
    )
    def build(warehouse: Warehouse):
        statement = sql if keeps_history else f"create or replace table {table} as\n{sql}"
        with warehouse.connect() as con:
            yield from write(con, table, statement, checks)

    return build
