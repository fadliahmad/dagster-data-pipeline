import dagster as dg

from media_pipeline import neon_to_duckdb, seaweedfs_to_duckdb
from media_pipeline.warehouse import Warehouse

defs = dg.Definitions(
    assets=[*neon_to_duckdb.assets, *seaweedfs_to_duckdb.assets],
    jobs=[neon_to_duckdb.job, seaweedfs_to_duckdb.job],
    schedules=[neon_to_duckdb.schedule],
    sensors=[seaweedfs_to_duckdb.new_ad_files, seaweedfs_to_duckdb.refresh_channel_report],
    resources={"warehouse": Warehouse(path=dg.EnvVar("WAREHOUSE_PATH"))},
    # DuckDB allows one writer, so assets run one after another in one process.
    executor=dg.in_process_executor,
)
