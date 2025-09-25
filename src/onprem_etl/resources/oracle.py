from __future__ import annotations

import contextlib
from typing import Iterator

import oracledb
import pandas as pd
from dagster import resource

from ..config import OracleSettings


def _init_oracle_client_if_needed(settings: OracleSettings) -> None:
    if settings.thick_mode:
        # If thick mode is enabled and client lib dir provided, initialize explicitly. Otherwise
        # the library will attempt to auto-detect.
        if settings.client_lib_dir:
            oracledb.init_oracle_client(lib_dir=settings.client_lib_dir)
        else:
            oracledb.init_oracle_client()


@contextlib.contextmanager
def connect_oracle(settings: OracleSettings):
    _init_oracle_client_if_needed(settings)
    connection = oracledb.connect(
        user=settings.user,
        password=settings.password,
        dsn=settings.build_dsn(),
    )
    try:
        yield connection
    finally:
        try:
            connection.close()
        except Exception:
            pass


@resource(description="Provides an Oracle DBAPI connection using python-oracledb")
def oracle_resource(_):
    settings = OracleSettings.from_env()
    with connect_oracle(settings) as connection:
        yield connection


def query_to_dataframe(connection: oracledb.Connection, query_text: str) -> pd.DataFrame:
    with connection.cursor() as cursor:
        cursor.execute(query_text)
        rows = cursor.fetchall()
        column_names = [desc[0] for desc in cursor.description]
    data_frame = pd.DataFrame(rows, columns=column_names)
    return data_frame


def batch_update_status(
    connection: oracledb.Connection,
    *,
    table_name: str,
    id_column: str,
    status_column: str,
    status_value: str,
    ids: list,
    batch_size: int = 1000,
) -> int:
    """Update status for many IDs using array binding.

    Returns number of rows affected (as reported by cursor.rowcount, cumulative across batches).
    """
    # Basic validation to avoid SQL injection through identifiers
    import re

    ident_re = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
    for ident in (table_name, id_column, status_column):
        if not ident_re.match(ident):
            raise ValueError(f"Invalid identifier: {ident}")

    total = 0
    sql = f"UPDATE {table_name} SET {status_column} = :status WHERE {id_column} = :id"
    with connection.cursor() as cursor:
        for start in range(0, len(ids), batch_size):
            chunk = ids[start : start + batch_size]
            binds = [{"status": status_value, "id": _id} for _id in chunk]
            cursor.executemany(sql, binds)
            total += cursor.rowcount or 0
        connection.commit()
    return total

