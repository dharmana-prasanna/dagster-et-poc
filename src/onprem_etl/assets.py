from __future__ import annotations

from pathlib import Path
from typing import Dict

import pandas as pd
from dagster import AssetIn, Output, asset, MetadataValue, Field

from .resources.oracle import query_to_dataframe


@asset(
    required_resource_keys={"oracle"},
    description="Extract rows from Oracle using provided SQL text path",
    config_schema={"sql_path": Field(str, default_value="sql/sample_query.sql")},
)
def extracted_raw(oracle, context) -> pd.DataFrame:
    sql_path = Path(context.op_config.get("sql_path", "sql/sample_query.sql"))
    if not sql_path.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_path}")
    sql_text = sql_path.read_text()
    df = query_to_dataframe(oracle, sql_text)
    context.log.info(f"Extracted {len(df)} rows from Oracle")
    return df


@asset(description="Apply simple transformations to the raw DataFrame")
def transformed_df(extracted_raw: pd.DataFrame) -> pd.DataFrame:
    df = extracted_raw.copy()
    # Example transformation: standardize column names to snake_case
    df.columns = [str(c).strip().lower().replace(" ", "_") for c in df.columns]
    return df


@asset(
    ins={"transformed_df": AssetIn()},
    description="Write transformed data to local filesystem as CSV and Parquet",
    config_schema={"output_dir": Field(str, default_value="./extracts")},
)
def write_extracts(context, transformed_df: pd.DataFrame) -> Output[Dict[str, str]]:
    out_dir = Path(context.op_config.get("output_dir", "./extracts"))
    out_dir.mkdir(parents=True, exist_ok=True)

    csv_path = out_dir / "extract.csv"
    parquet_path = out_dir / "extract.parquet"

    transformed_df.to_csv(csv_path, index=False)
    transformed_df.to_parquet(parquet_path, index=False)

    return Output(
        {"csv": str(csv_path), "parquet": str(parquet_path)},
        metadata={
            "rows": MetadataValue.int(len(transformed_df)),
            "csv_path": MetadataValue.path(str(csv_path)),
            "parquet_path": MetadataValue.path(str(parquet_path)),
        },
    )


@asset(
    required_resource_keys={"oracle"},
    ins={"transformed_df": AssetIn()},
    description="Update status table for successfully extracted records",
    config_schema={
        "enable": Field(bool, default_value=True),
        "status_table": Field(str, default_value="EXTRACT_STATUS"),
        "id_column": Field(str, default_value="ID"),
        "status_column": Field(str, default_value="STATUS"),
        "status_value": Field(str, default_value="EXTRACTED"),
        "id_source_column": Field(str, default_value="id"),
        "batch_size": Field(int, default_value=1000),
    },
)
def update_status(context, oracle, transformed_df: pd.DataFrame) -> int:
    if not context.op_config.get("enable", True):
        context.log.info("update_status disabled; skipping")
        return 0

    from .resources.oracle import batch_update_status

    id_col = context.op_config.get("id_source_column", "id")
    if id_col not in transformed_df.columns:
        raise ValueError(f"id_source_column '{id_col}' not found in transformed_df columns")

    ids = transformed_df[id_col].dropna().tolist()
    if not ids:
        context.log.info("No IDs to update status for")
        return 0

    updated = batch_update_status(
        oracle,
        table_name=context.op_config.get("status_table", "EXTRACT_STATUS"),
        id_column=context.op_config.get("id_column", "ID"),
        status_column=context.op_config.get("status_column", "STATUS"),
        status_value=context.op_config.get("status_value", "EXTRACTED"),
        ids=ids,
        batch_size=int(context.op_config.get("batch_size", 1000)),
    )

    context.log.info(f"Updated status for {updated} rows")
    return updated

