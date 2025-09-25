"""On-prem ETL sample using Dagster and Oracle.

This package contains:
- Dagster assets to extract data from Oracle, transform with pandas, and write extracts
- A reusable Oracle resource
- A CLI entrypoint to run the pipeline locally
"""

from .definitions import defs  # re-export for `dagster dev -m onprem_etl`

__all__ = ["defs"]

