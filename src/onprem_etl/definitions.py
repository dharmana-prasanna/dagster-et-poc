from __future__ import annotations

from dagster import (
    Definitions,
    ScheduleDefinition,
    define_asset_job,
    load_assets_from_modules,
)

from . import assets
from .resources.oracle import oracle_resource


all_assets = load_assets_from_modules([assets])

daily_extract_job = define_asset_job("daily_extract_job", selection=all_assets)

daily_schedule = ScheduleDefinition(
    job=daily_extract_job,
    cron_schedule="0 2 * * *",  # every day at 02:00
    run_config={
        "ops": {
            "extracted_raw": {"config": {"sql_path": "sql/sample_query.sql"}},
            "write_extracts": {"config": {"output_dir": "./extracts"}},
            "update_status": {
                "config": {
                    "enable": True,
                    "status_table": "EXTRACT_STATUS",
                    "id_column": "ID",
                    "status_column": "STATUS",
                    "status_value": "EXTRACTED",
                    "id_source_column": "id",
                    "batch_size": 1000,
                }
            },
        }
    },
)

defs = Definitions(
    assets=all_assets,
    resources={
        "oracle": oracle_resource.configured({}),
    },
    schedules=[daily_schedule],
    jobs=[daily_extract_job],
)

