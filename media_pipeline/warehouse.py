"""The DuckDB warehouse, and the one way every asset writes to it."""

import os
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager

import dagster as dg
import duckdb

LAKE = "s3://media-lake/ads"


class Warehouse(dg.ConfigurableResource):
    path: str
    lock_timeout_seconds: int = 120

    @contextmanager
    def connect(self) -> Iterator[duckdb.DuckDBPyConnection]:
        con = self._open()
        try:
            con.execute("set timezone = 'UTC'")
            for schema in ("bronze", "silver", "gold"):
                con.execute(f"create schema if not exists {schema}")
            yield con
        finally:
            con.close()

    def _open(self) -> duckdb.DuckDBPyConnection:
        # DuckDB allows one writer. Wait for it instead of failing, for example
        # when a backfill from the terminal meets a scheduled run.
        deadline = time.monotonic() + self.lock_timeout_seconds
        while True:
            try:
                return duckdb.connect(self.path)
            except duckdb.IOException as error:
                if "lock" not in str(error) or time.monotonic() > deadline:
                    raise
                time.sleep(1)


def attach_neon(con: duckdb.DuckDBPyConnection) -> None:
    # The empty string makes libpq read PGHOST, PGUSER, PGPASSWORD and so on, which
    # keeps the password out of the SQL text and therefore out of error messages.
    con.execute("load postgres")
    con.execute("attach '' as neon (type postgres, read_only)")


def attach_lake(con: duckdb.DuckDBPyConnection) -> None:
    def quoted(name: str) -> str:
        return "'" + os.environ[name].replace("'", "''") + "'"

    con.execute("load httpfs")
    con.execute(f"""
        create or replace secret lake (
            type s3, url_style 'path', use_ssl false, region 'us-east-1'
            , endpoint {quoted("S3_ENDPOINT")}
            , key_id {quoted("S3_ACCESS_KEY")}
            , secret {quoted("S3_SECRET_KEY")}
        )""")


def write(
    con: duckdb.DuckDBPyConnection, table: str, statement: str, checks: Mapping[str, str]
) -> Iterator[dg.AssetCheckResult | dg.MaterializeResult]:
    """Run a statement that writes `table`, and commit only if every check passes.

    A check is a query that returns the number of problems. If one fails, the table
    keeps its previous content and the assets that depend on it do not run.
    """
    con.begin()
    try:
        con.execute(statement)
        problems = {name: con.execute(query).fetchone()[0] for name, query in checks.items()}
        rows = con.execute(f"select count(*) from {table}").fetchone()[0]
    except Exception:
        con.rollback()
        raise

    results = [
        # NULL means the check could not compare anything, which is not a pass.
        dg.AssetCheckResult(check_name=name, passed=count == 0, metadata={"problems": str(count)})
        for name, count in problems.items()
    ]
    failed = [name for name, count in problems.items() if count != 0]
    if failed:
        con.rollback()
        yield from results
        raise dg.Failure(f"{table} was not updated. Failed checks: {', '.join(failed)}", allow_retries=False)

    con.commit()
    yield dg.MaterializeResult(metadata={"dagster/row_count": rows}, check_results=results)
