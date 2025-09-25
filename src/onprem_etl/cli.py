from __future__ import annotations

import os
from pathlib import Path

import click
from dagster import Definitions, materialize

from .definitions import defs as default_defs


def _load_dotenv_if_present(env_file: Path) -> None:
    try:
        from dotenv import load_dotenv

        if env_file.exists():
            load_dotenv(env_file)
    except Exception:
        # optional dependency already declared; if not present, proceed
        pass


@click.group()
def main():
    """CLI for running the on-prem Oracle ETL pipeline."""


@main.command()
@click.option("--sql-path", type=click.Path(exists=True, dir_okay=False), default="sql/sample_query.sql")
@click.option("--output-dir", type=click.Path(file_okay=False), default="./extracts")
@click.option("--enable-status/--no-enable-status", default=True, show_default=True, help="Enable Oracle status updates after write")
@click.option("--status-table", default="EXTRACT_STATUS", show_default=True)
@click.option("--status-id-column", default="ID", show_default=True)
@click.option("--status-column", default="STATUS", show_default=True)
@click.option("--status-value", default="EXTRACTED", show_default=True)
@click.option("--status-id-source-column", default="id", show_default=True)
@click.option("--status-batch-size", default=1000, type=int, show_default=True)
@click.option("--env-file", type=click.Path(exists=False, dir_okay=False), default=".env", show_default=True)
def run(
    sql_path: str,
    output_dir: str,
    enable_status: bool,
    status_table: str,
    status_id_column: str,
    status_column: str,
    status_value: str,
    status_id_source_column: str,
    status_batch_size: int,
    env_file: str,
):
    """Run the ETL once, extracting via SQL and writing outputs locally."""

    _load_dotenv_if_present(Path(env_file))

    defs: Definitions = default_defs
    result = materialize(
        assets=defs.get_assets(),
        resources=defs.get_resources(),
        run_config={
            "ops": {
                "extracted_raw": {"config": {"sql_path": sql_path}},
                "write_extracts": {"config": {"output_dir": output_dir}},
                "update_status": {
                    "config": {
                        "enable": enable_status,
                        "status_table": status_table,
                        "id_column": status_id_column,
                        "status_column": status_column,
                        "status_value": status_value,
                        "id_source_column": status_id_source_column,
                        "batch_size": status_batch_size,
                    }
                },
            }
        },
        raise_on_error=True,
    )
    asset_materializations = {
        e.asset_key.path[-1]: e for e in result.get_asset_materialization_events()
    }
    write_meta = asset_materializations.get("write_extracts")
    if write_meta:
        click.echo("Wrote extracts:")
        for k, v in write_meta.materialization.metadata.items():
            click.echo(f"  {k}: {getattr(v, 'value', v)}")
    else:
        click.echo("Completed run, but no write_extracts materialization found.")


if __name__ == "__main__":
    main()

