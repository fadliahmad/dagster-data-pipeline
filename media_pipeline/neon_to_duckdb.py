"""Flow 1: media platform tables from Neon PostgreSQL."""

from functools import partial

import dagster as dg

from media_pipeline.sql_assets import (
    accepted_values,
    check_specs,
    key_checks,
    not_null,
    sql_asset,
    unique_rows,
)
from media_pipeline.warehouse import Warehouse, attach_neon, write

GROUP = "neon_to_duckdb"
SOURCE = "postgresql_media_data"

days = dg.DailyPartitionsDefinition(start_date="2016-01-01")
# Neon suspends when idle, so the first connection can fail while it wakes up.
retry = dg.RetryPolicy(max_retries=2, delay=10)


def full_copy(name: str, *, has_id: bool = True, query: str | None = None, deps=()) -> dg.AssetsDefinition:
    table = f"bronze.{name}"
    checks = key_checks(table, "id") if has_id else {}

    @dg.asset(
        key=["bronze", name],
        description=f"Full copy of {name}." if query is None else query,
        group_name=GROUP,
        kinds={"postgres", "duckdb"},
        deps=deps,
        check_specs=check_specs(table, checks),
        backfill_policy=dg.BackfillPolicy.single_run(),
        retry_policy=retry,
    )
    def copy(warehouse: Warehouse):
        source = query or f"select * from {SOURCE}.{name}"
        with warehouse.connect() as con:
            attach_neon(con)
            yield from write(
                con,
                table,
                f"create or replace table {table} as from postgres_query('neon', $${source}$$)",
                checks,
            )

    return copy


def incremental(name: str, changed_at: str) -> dg.AssetsDefinition:
    """Rows changed in the partition window, merged on id. Safe to repeat."""
    table = f"bronze.{name}"
    checks = key_checks(table, "id")

    @dg.asset(
        key=["bronze", name],
        description=f"Rows of {name} by change date, merged on id.",
        group_name=GROUP,
        kinds={"postgres", "duckdb"},
        partitions_def=days,
        check_specs=check_specs(table, checks),
        # A range of days becomes one query, so ten years load in one run.
        backfill_policy=dg.BackfillPolicy.single_run(),
        retry_policy=retry,
    )
    def load(context: dg.AssetExecutionContext, warehouse: Warehouse):
        window = context.partition_time_window
        source = f"""
            select * from {SOURCE}.{name}
            where {changed_at} >= '{window.start.isoformat()}'
                and {changed_at} < '{window.end.isoformat()}'"""
        with warehouse.connect() as con:
            attach_neon(con)
            con.execute(f"create temp table changed as from postgres_query('neon', $${source}$$)")
            context.log.info(f"{con.execute('select count(*) from changed').fetchone()[0]} rows changed")
            yield from write(
                con,
                table,
                f"""
                create table if not exists {table} as from changed limit 0;
                merge into {table} using changed using (id)
                when matched then update
                when not matched then insert;""",
                checks,
            )

    return load


# A soft delete sets deleted_at but not updated_at, so both count as a change.
articles = incremental("articles", "greatest(updated_at, deleted_at)")

bronze = [
    articles,
    incremental("comments", "greatest(updated_at, deleted_at)"),
    incremental("page_views", "viewed_at"),
    # Used to find hard deletes. After articles, so a new article never looks deleted.
    full_copy("article_ids", query=f"select id from {SOURCE}.articles", deps=[articles]),
    full_copy("authors"),
    full_copy("users"),
    full_copy("categories"),
    full_copy("tags"),
    full_copy("article_categories", has_id=False),
    full_copy("article_tags", has_id=False),
]

model = partial(sql_asset, group=GROUP)

silver = [
    model(
        "silver.std_articles",
        "Articles with plain-text content, word count and status.",
        key_checks("silver.std_articles", "article_id")
        | accepted_values("silver.std_articles", "article_status", "draft", "published", "deleted")
        | {
            "changes_not_before_creation": """
                select count(*) from silver.std_articles
                where updated_at < created_at or deleted_at < created_at"""
        },
    ),
    model(
        "silver.cdc_article_hard_deletes",
        "Articles in the warehouse that no longer exist in the source.",
        key_checks("silver.cdc_article_hard_deletes", "article_id")
        | {
            # A larger drop is more likely a broken source, so gold is not updated.
            "at_most_10_percent_gone": """
                select count(*) from (select count(*) as gone from silver.cdc_article_hard_deletes)
                where gone > 0.10 * (select count(*) from silver.std_articles)"""
        },
    ),
    model(
        "silver.std_authors",
        "Authors with clean names, and one canonical id per person.",
        key_checks("silver.std_authors", "author_id"),
    ),
    model(
        "silver.scd_authors",
        "SCD Type 2 history of authors, such as a move from contributor to staff.",
        {
            "one_current_version_per_author": """
                select count(*) from (
                    select 1 from silver.scd_authors
                    where is_current group by author_id having count(*) > 1)"""
        },
        keeps_history=True,
    ),
    model(
        "silver.std_users",
        "Readers with standard gender, birth year and city.",
        key_checks("silver.std_users", "user_id")
        | accepted_values("silver.std_users", "gender", "male", "female", "unknown"),
    ),
    model(
        "silver.std_categories",
        "Categories with their parent name.",
        key_checks("silver.std_categories", "category_id"),
    ),
    model(
        "silver.std_comments",
        "Reader comments and replies.",
        key_checks("silver.std_comments", "comment_id"),
    ),
    model(
        "silver.std_page_views",
        "Deduplicated page views with bot flag, device and traffic channel.",
        key_checks("silver.std_page_views", "page_view_id")
        | not_null("silver.std_page_views", "article_id")
        | unique_rows("silver.std_page_views", "session_id", "article_id", "viewed_at"),
    ),
]

gold = [
    model(
        "gold.dim_authors",
        "One row per person, plus Unknown.",
        key_checks("gold.dim_authors", "author_key"),
    ),
    model(
        "gold.dim_users",
        "Readers without names or emails.",
        key_checks("gold.dim_users", "user_id"),
    ),
    model(
        "gold.dim_articles",
        "Articles with author, primary category and tags.",
        key_checks("gold.dim_articles", "article_id")
        | not_null("gold.dim_articles", "author_key")
        | {
            "author_exists": """
                select count(*) from gold.dim_articles as a
                anti join gold.dim_authors as d on a.author_key = d.author_key"""
        },
    ),
    model(
        "gold.fct_page_views",
        "One row per page view by a person.",
        key_checks("gold.fct_page_views", "page_view_id")
        | accepted_values("gold.fct_page_views", "traffic_channel", "direct", "search", "social", "other"),
    ),
    model(
        "gold.fct_comments",
        "One row per comment.",
        key_checks("gold.fct_comments", "comment_id"),
    ),
    model(
        "gold.agg_article_daily",
        "Views, sessions and comments per article per day (WIB).",
        unique_rows("gold.agg_article_daily", "date_wib", "article_id")
        | {
            "views_match_fact_table": """
                select (select coalesce(sum(view_count), 0) from gold.agg_article_daily)
                    - (select count(*) from gold.fct_page_views
                       where article_id in (select article_id from gold.dim_articles))"""
        },
    ),
    model(
        "gold.agg_author_monthly",
        "Output and engagement per author per month (WIB).",
        not_null("gold.agg_author_monthly", "month_wib", "author_key")
        | unique_rows("gold.agg_author_monthly", "month_wib", "author_key"),
    ),
]

job = dg.define_asset_job(
    GROUP,
    selection=dg.AssetSelection.groups(GROUP),
    description="Load one day from Neon and rebuild silver and gold.",
)

# 01:00 UTC, for the UTC day that just ended.
schedule = dg.build_schedule_from_partitioned_job(
    job, hour_of_day=1, default_status=dg.DefaultScheduleStatus.RUNNING
)

assets = [*bronze, *silver, *gold]
