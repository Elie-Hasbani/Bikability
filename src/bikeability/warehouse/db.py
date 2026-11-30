"""Connection to the PostgreSQL warehouse.

Environment variables (from the project's .env file or the container environment):

DWH_HOST      default localhost (from the Airflow containers: host.docker.internal)
DWH_PORT      default 5434 (port of the course OLAP container db_olap)
DWH_DB        default bikeability (created on first use)
DWH_SCHEMA    default gold
DWH_USER      required
DWH_PASSWORD  required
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
    def from_env(cls) -> WarehouseSettings:
        missing = [name for name in ("DWH_USER", "DWH_PASSWORD") if not os.environ.get(name)]
        if missing:
            raise RuntimeError(f"warehouse credentials missing: set {missing} (see .env.example)")
        settings = cls(
            host=os.environ.get("DWH_HOST") or "localhost",
            port=int(os.environ.get("DWH_PORT") or 5434),
            dbname=os.environ.get("DWH_DB") or "bikeability",
            schema=os.environ.get("DWH_SCHEMA") or "gold",
            user=os.environ["DWH_USER"],
            password=os.environ["DWH_PASSWORD"],
            admin_db=os.environ.get("DWH_ADMIN_DB") or "postgres",
        )
        for name in (settings.dbname, settings.schema):
            if not _IDENTIFIER.match(name):
                raise ValueError(f"invalid database / schema name: {name!r}")
        return settings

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
