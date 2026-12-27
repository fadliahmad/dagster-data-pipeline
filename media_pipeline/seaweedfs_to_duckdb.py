"""Flow 2: ad spend CSV files that the marketing team drops in SeaweedFS."""

import json
from functools import partial

import dagster as dg
import duckdb

from media_pipeline.sql_assets import (
    accepted_values,
    check_specs,
    key_checks,
    not_null,
    sql_asset,
    unique_rows,
)
from media_pipeline.warehouse import LAKE, Warehouse, attach_lake, write

GROUP = "seaweedfs_to_duckdb"


def csv_files(name: str, description: str, query: str, checks: dict[str, str]) -> dg.AssetsDefinition:
    table = f"bronze.{name}"

    @dg.asset(
        key=["bronze", name],
        description=description,
        group_name=GROUP,
        kinds={"s3", "csv", "duckdb"},
        check_specs=check_specs(table, checks),
    )
    def load(warehouse: Warehouse):
        with warehouse.connect() as con:
            attach_lake(con)
            yield from write(con, table, f"create or replace table {table} as {query}", checks)

    return load


bronze = [
    csv_files(
        "ad_campaigns",
        "Campaign list from campaigns.csv.",
        f"""
        from read_csv('{LAKE}/campaigns.csv', header = true, columns = {{
            'campaign_id': 'VARCHAR', 'campaign_name': 'VARCHAR', 'platform': 'VARCHAR'
        }})""",
        key_checks("bronze.ad_campaigns", "campaign_id"),
    ),
    csv_files(
        "ad_spend",
        "All monthly spend files. A new file is picked up by its name, with no code change.",
        f"""
        from read_csv('{LAKE}/ad_spend_*.csv', header = true, filename = 'source_file', columns = {{
            'date': 'DATE', 'campaign_id': 'VARCHAR', 'impressions': 'BIGINT'
            , 'clicks': 'BIGINT', 'spend_idr': 'BIGINT'
        }})""",
        not_null("bronze.ad_spend", "date", "campaign_id"),
    ),
]

model = partial(sql_asset, group=GROUP)

silver = [
    model(
        "silver.std_ad_spend",
        "One row per campaign per day, with the platform mapped to a traffic channel.",
        not_null("silver.std_ad_spend", "traffic_channel", "spend_idr")
        | accepted_values("silver.std_ad_spend", "traffic_channel", "search", "social")
        | unique_rows("silver.std_ad_spend", "spend_date", "campaign_id")
        | {"spend_not_negative": "select count(*) from silver.std_ad_spend where spend_idr < 0"},
    ),
]

gold = [
    model(
        "gold.agg_channel_monthly",
        "Ad spend (SeaweedFS) next to site traffic (Neon) per channel per month.",
        {
            "spend_matches_silver": """
                select (select sum(spend_idr) from gold.agg_channel_monthly)
                    - (select sum(spend_idr) from silver.std_ad_spend)"""
        },
        # Reads both flows, so it also refreshes when flow 1 brings new page views.
        automation_condition=dg.AutomationCondition.eager(),
    ),
]

job = dg.define_asset_job(
    GROUP,
    selection=dg.AssetSelection.groups(GROUP),
    description="Load the CSV files from SeaweedFS and rebuild the channel report.",
)


def lake_files() -> list[tuple[str, int, str]]:
    with duckdb.connect() as con:
        attach_lake(con)
        return con.execute(f"""
            select filename, size, last_modified::varchar
            from read_blob('{LAKE}/*.csv') order by filename""").fetchall()


@dg.sensor(job=job, minimum_interval_seconds=30, default_status=dg.DefaultSensorStatus.RUNNING)
def new_ad_files(context: dg.SensorEvaluationContext):
    """Starts flow 2 when a CSV file is added, replaced or removed."""
    if not context.instance.get_latest_materialization_event(dg.AssetKey(["gold", "fct_page_views"])):
        return dg.SkipReason("Flow 1 has not run yet, and the channel report needs its page views.")

    files = lake_files()
    names = [name.rsplit("/", 1)[-1] for name, _, _ in files]
    if "campaigns.csv" not in names or not any(name.startswith("ad_spend_") for name in names):
        return dg.SkipReason("Waiting for campaigns.csv and at least one ad_spend_*.csv.")

    state = json.dumps(files)
    if state == context.cursor:
        return dg.SkipReason("No file changes.")
    return dg.SensorResult(run_requests=[dg.RunRequest()], cursor=state)


# Evaluates the automation condition of agg_channel_monthly.
refresh_channel_report = dg.AutomationConditionSensorDefinition(
    "refresh_channel_report",
    target=dg.AssetSelection.groups(GROUP),
    default_status=dg.DefaultSensorStatus.RUNNING,
)

assets = [*bronze, *silver, *gold]
