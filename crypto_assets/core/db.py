# 2026.12.18 — Shared DuckDB -> Postgres Connection & SQL Helpers
from __future__ import annotations

import os
import re
import threading
from contextlib import contextmanager
from typing import Iterator

import duckdb
import polars as pl

DB_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
DB_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
DB_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
DB_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))

_SYMBOL_RE = re.compile(r"^[A-Za-z0-9_.:/\-]+$")
_CONN_LOCK = threading.Lock()
_duck_conn: duckdb.DuckDBPyConnection | None = None


def sql_lit(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def is_valid_symbol(symbol: str | None) -> bool:
    return bool(symbol and _SYMBOL_RE.match(symbol))


def safe_symbols(symbols) -> list[str]:
    return [s for s in dict.fromkeys(symbols or []) if is_valid_symbol(s)]


def get_duck_conn() -> duckdb.DuckDBPyConnection:
    global _duck_conn
    if _duck_conn is not None:
        return _duck_conn

    with _CONN_LOCK:
        if _duck_conn is None:
            conn = duckdb.connect()
            try:
                try:
                    conn.execute("LOAD postgres;")
                except Exception:
                    conn.execute("INSTALL postgres; LOAD postgres;")
                dsn = f"dbname={DB_NAME} user={DB_USER} password={DB_PASS} host={DB_HOST} port={DB_PORT}"
                conn.execute(f"ATTACH {sql_lit(dsn)} AS pg (TYPE POSTGRES);")
                _duck_conn = conn
            except Exception:
                conn.close()
                raise
    return _duck_conn


@contextmanager
def duck_cursor() -> Iterator[duckdb.DuckDBPyConnection]:
    with get_duck_conn().cursor() as local_conn:
        yield local_conn


def pg_pl(sql: str) -> pl.DataFrame:
    with duck_cursor() as local_conn:
        return local_conn.sql(f"SELECT * FROM postgres_query('pg', {sql_lit(sql)})").pl()
