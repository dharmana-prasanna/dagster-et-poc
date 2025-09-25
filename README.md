# On-Prem ETL with Dagster and Oracle

Minimal, installable sample to extract from Oracle, transform with pandas, and write CSV/Parquet extracts. Works on RHEL and macOS.

## Quickstart
1. Create venv and install: `python -m venv .venv`; `source .venv/bin/activate`; `pip install --upgrade pip`; `pip install .[dev]`
2. Copy `env.example` to `.env` and fill Oracle variables.
3. Run once: `onprem-etl run --sql-path sql/sample_query.sql --output-dir ./extracts --env-file .env`
4. Or run the UI: `dagster dev -m onprem_etl`

See `env.example` for environment variables and `sql/sample_query.sql` for a template query.

### Updating status in Oracle
The pipeline can update a separate status table for successfully extracted records.

- CLI flags (defaults shown):
```bash
onprem-etl run \
  --sql-path sql/sample_query.sql \
  --output-dir ./extracts \
  --enable-status \
  --status-table EXTRACT_STATUS \
  --status-id-column ID \
  --status-column STATUS \
  --status-value EXTRACTED \
  --status-id-source-column id \
  --status-batch-size 1000 \
  --env-file .env
```

- Schedule defaults are set in `onprem_etl/definitions.py` under `daily_schedule.run_config`.

Ensure the `status_table` exists with columns matching `id_column` and `status_column`.

## Execution sequence (CLI run)

```mermaid
sequenceDiagram
  autonumber
  participant U as User
  participant CLI as onprem-etl (CLI)
  participant Env as dotenv
  participant D as Dagster (materialize)
  participant OR as Oracle Resource
  participant DB as Oracle DB
  participant EX as Asset: extracted_raw
  participant TR as Asset: transformed_df
  participant WR as Asset: write_extracts
  participant US as Asset: update_status
  participant FS as Filesystem

  U->>CLI: onprem-etl run --sql-path ... --output-dir ... --env-file .env
  CLI->>Env: load .env (ORACLE_* vars)
  CLI->>D: materialize(assets, run_config)

  D->>OR: build resource
  OR->>OR: init_oracle_client_if_needed()
  OR->>DB: connect(user, password, dsn)
  DB-->>OR: connection
  OR-->>D: connection ready

  D->>EX: execute with config.sql_path
  EX->>FS: read sql file (sql/sample_query.sql)
  EX->>DB: execute query_to_dataframe(sql)
  DB-->>EX: rows + columns
  EX-->>D: pandas.DataFrame

  D->>TR: transform(df)
  TR-->>D: transformed DataFrame

  D->>WR: write extracts(output_dir)
  WR->>FS: write extract.csv
  WR->>FS: write extract.parquet
  WR-->>D: materialization metadata (rows, paths)

  D->>US: update_status(ids from transformed_df, config)
  US->>DB: executemany UPDATE status_table ... (array bind, batches)
  DB-->>US: rows affected
  US-->>D: updated count

  D-->>CLI: run success + metadata
  CLI-->>U: print file paths and row count
```
