"""Connection to the PostgreSQL warehouse.

In Airflow the settings come from the Airflow Connection ``bikeability_dwh``
(type Postgres; Schema = database name; Extra ``{"dwh_schema": "gold"}``), see
:meth:`WarehouseSettings.from_airflow_connection`. On the command line they come from
environment variables (the project's .env file or the shell):

DWH_HOST      default localhost
DWH_PORT      default WAREHOUSE_PORT (port of the project's warehouse container), else 5434
DWH_DB        default WAREHOUSE_DB, else bikeability (created on first use)
DWH_SCHEMA    default WAREHOUSE_SCHEMA, else gold
DWH_USER      default WAREHOUSE_USER (required)
DWH_PASSWORD  default WAREHOUSE_PASSWORD (required)
DWH_ADMIN_DB  default postgres (database used to create DWH_DB)
"""

from __future__ import annotations

import io
import logging
import os
import re
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Iterator

import pandas as pd
import psycopg2
from psycopg2 import sql

import bikeability.config  # noqa: F401  (loads the project's .env file)

log = logging.getLogger(__name__)

_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")


@dataclass(frozen=True)
class WarehouseSettings:
    host: str
    port: int
    dbname: str
    schema: str
    user: str
    password: str
    admin_db: str

    @classmethod
    def from_values(cls, *, host: str | None, port: int | str | None, dbname: str | None, schema: str | None,
                    user: str | None, password: str | None, source: str) -> WarehouseSettings:
        """Settings with defaults for the empty values; `source` names where they come from (errors)."""
        if not user or not password:
            raise RuntimeError(f"warehouse login or password missing in {source}")
        settings = cls(
            host=host or "localhost",
            port=int(port or 5434),
            dbname=dbname or "bikeability",
            schema=schema or "gold",
            user=user,
            password=password,
            admin_db=os.environ.get("DWH_ADMIN_DB") or "postgres",
        )
        for name in (settings.dbname, settings.schema):
            if not _IDENTIFIER.match(name):
                raise ValueError(f"invalid database / schema name: {name!r}")
        return settings

    @classmethod
    def from_env(cls) -> WarehouseSettings:
        """Settings from the DWH_* environment variables, else the WAREHOUSE_* variables of the
        project's docker compose stack (its warehouse published on localhost:WAREHOUSE_PORT)."""
        env = os.environ.get
        return cls.from_values(
            host=env("DWH_HOST"), port=env("DWH_PORT") or env("WAREHOUSE_PORT"),
            dbname=env("DWH_DB") or env("WAREHOUSE_DB"), schema=env("DWH_SCHEMA") or env("WAREHOUSE_SCHEMA"),
            user=env("DWH_USER") or env("WAREHOUSE_USER"), password=env("DWH_PASSWORD") or env("WAREHOUSE_PASSWORD"),
            source="the DWH_* / WAREHOUSE_* environment variables (see .env.example)")

    @classmethod
    def from_airflow_connection(cls, conn) -> WarehouseSettings:
        """Settings from an Airflow Connection (host, port, schema = database, login, password,
        extra {"dwh_schema": ...})."""
        return cls.from_values(
            host=conn.host, port=conn.port, dbname=conn.schema, schema=conn.extra_dejson.get("dwh_schema"),
            user=conn.login, password=conn.password, source=f"the Airflow connection '{conn.conn_id}'")

    def describe(self) -> str:
        return f"postgresql://{self.user}@{self.host}:{self.port}/{self.dbname} (schema {self.schema})"


def _connect(settings: WarehouseSettings, dbname: str):
    return psycopg2.connect(host=settings.host, port=settings.port, dbname=dbname,
                            user=settings.user, password=settings.password, connect_timeout=10)


def ensure_database(settings: WarehouseSettings) -> bool:
    """Create the warehouse database if it does not exist. True when created."""
    conn = _connect(settings, settings.admin_db)
    conn.autocommit = True  # CREATE DATABASE cannot run in a transaction
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (settings.dbname,))
            if cur.fetchone():
                return False
            cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(settings.dbname)))
            log.info("Created database %s", settings.dbname)
            return True
    finally:
        conn.close()


@contextmanager
def connect(settings: WarehouseSettings) -> Iterator:
    """Connection to the warehouse with search_path = schema; commits on success,
    rolls back on error (each loader runs in one transaction)."""
    conn = _connect(settings, settings.dbname)
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(settings.schema)))
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def copy_dataframe(cur, df: pd.DataFrame, table: str) -> int:
    """Bulk-load `df` into `table` (columns in the same order) with COPY."""
    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False, na_rep="\\N")
    buffer.seek(0)
    columns = sql.SQL(", ").join(map(sql.Identifier, df.columns))
    statement = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, NULL '\\N')").format(
        sql.Identifier(table), columns)
    cur.copy_expert(statement.as_string(cur), buffer)
    return len(df)
