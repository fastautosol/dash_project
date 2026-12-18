# 2026.12.18 — Unified DuckDB SQL Silver Layer + Polars Data Engine
from __future__ import annotations

import logging
import re
import threading
import time
from typing import Callable

import polars as pl

from .config import ExchangeConfig
from .db import duck_cursor, pg_pl, safe_symbols, sql_lit
from .indicators import empty_chart_payload, process_symbol_candles_polars

log = logging.getLogger(__name__)

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")
_TRADFI_TYPES = frozenset({"tradfi", "stock", "stocks", "equity", "equities", "forex", "commodity", "index"})

_SORTABLE_COLS = frozenset({
    "turnover24h",
    "r15", "r30", "r1h", "r24h",
    "oi_usdt", "oi_chg_15m", "oi_chg_1h",
    "funding",
})


def _safe_ident(name: str) -> str:
    if not _IDENT_RE.match(name):
        raise ValueError(f"Érvénytelen SQL azonosító: {name!r}")
    return f'"{name}"'


def _safe_table(name: str) -> str:
    if not _TABLE_RE.match(name):
        raise ValueError(f"Érvénytelen SQL táblanév: {name!r}")
    return ".".join(_safe_ident(part) for part in name.split("."))


def _split_table(name: str) -> tuple[str, str]:
    if "." in name:
        schema, table = name.split(".", 1)
        return schema, table
    return "public", name


def _pick_col(cols: set[str], candidates: tuple[str, ...]) -> str | None:
    lower_map = {c.lower(): c for c in cols}
    for cand in candidates:
        if cand in cols:
            return cand
        if cand.lower() in lower_map:
            return lower_map[cand.lower()]
    return None


class ExchangeDataEngine:
    def __init__(
        self,
        cfg: ExchangeConfig,
        asset_type_provider: Callable[[], dict[str, str]] | None = None,
        screener_ttl_sec: float = 3.0,
        asset_ttl_sec: float = 300.0,
    ) -> None:
        self.cfg = cfg
        self._asset_type_provider = asset_type_provider
        self._screener_ttl_sec = screener_ttl_sec
        self._asset_ttl_sec = asset_ttl_sec

        self._lock = threading.Lock()
        self._table_cols: dict[str, set[str]] = {}
        self._screener_cache: tuple[float, pl.DataFrame] | None = None
        self._asset_cache: tuple[float, dict[str, str]] | None = None

    def _get_table_columns(self, table_name: str) -> set[str]:
        with self._lock:
            cached = self._table_cols.get(table_name)
        if cached is not None:
            return cached

        schema, table = _split_table(table_name)
        sql = (
            "SELECT column_name "
            "FROM information_schema.columns "
            f"WHERE table_schema = {sql_lit(schema)} AND table_name = {sql_lit(table)}"
        )
        df = pg_pl(sql)
        cols = set(df["column_name"].to_list()) if df.height > 0 else set()
        if cols:
            with self._lock:
                self._table_cols[table_name] = cols
        return cols

    def _col_expr(self, cols: set[str], candidates: tuple[str, ...], alias: str, sql_type: str = "DOUBLE PRECISION") -> str:
        found = _pick_col(cols, candidates)
        if found:
            return f"{_safe_ident(found)}::{sql_type} AS {_safe_ident(alias)}"
        return f"NULL::{sql_type} AS {_safe_ident(alias)}"

    def _build_bronze_candles_sql(self, symbols: list[str] | None, hours: int) -> str:
        cols = self._get_table_columns(self.cfg.candles_table)
        table_sql = _safe_table(self.cfg.candles_table)

        select_parts = [
            "symbol::TEXT AS symbol",
            "timestamp::TIMESTAMPTZ AS timestamp",
            self._col_expr(cols, ("open",), "open"),
            self._col_expr(cols, ("high",), "high"),
            self._col_expr(cols, ("low",), "low"),
            self._col_expr(cols, ("close",), "close"),
            self._col_expr(cols, ("volume",), "volume"),
            self._col_expr(cols, ("turnover_24h", "turnover24h"), "turnover_24h"),
            self._col_expr(cols, (self.cfg.price_24h_col, "price_24h_pcnt", "price24hpcnt"), "price_24h_raw"),
            self._col_expr(cols, ("spread_bps", "spreadbps"), "spread_bps"),
            self._col_expr(cols, ("max_leverage", "max_lev"), "max_leverage"),
        ]

        if self.cfg.has_mark_price_col:
            select_parts.append(self._col_expr(cols, ("mark_price", "markprice"), "mark_price"))
        else:
            select_parts.append("NULL::DOUBLE PRECISION AS mark_price")

        if self.cfg.has_funding_col:
            select_parts.append(self._col_expr(cols, ("funding", "funding_rate", "fundingrate"), "funding"))
        else:
            select_parts.append("NULL::DOUBLE PRECISION AS funding")

        if self.cfg.oi_mode == "inline":
            select_parts.append(self._col_expr(cols, ("oi", "open_interest"), "oi"))
            select_parts.append(self._col_expr(cols, ("oi_value", "oi_usdt", "open_interest_usdt"), "oi_value"))
        else:
            select_parts.append("NULL::DOUBLE PRECISION AS oi")
            select_parts.append("NULL::DOUBLE PRECISION AS oi_value")

        if self.cfg.market_type_col:
            select_parts.append(self._col_expr(cols, (self.cfg.market_type_col,), "market_type", "TEXT"))
        else:
            select_parts.append("NULL::TEXT AS market_type")

        where = [f"timestamp >= NOW() - INTERVAL '{max(1, int(hours))} hours'"]
        cleaned = safe_symbols(symbols) if symbols else []
        if cleaned:
            sym_list = ", ".join(sql_lit(s) for s in cleaned)
            where.append(f"symbol IN ({sym_list})")

        return (
            f"SELECT {', '.join(select_parts)} "
            f"FROM {table_sql} "
            f"WHERE {' AND '.join(where)}"
        )

    def _build_bronze_oi_sql(self, symbols: list[str] | None, hours: int) -> str | None:
        if self.cfg.oi_mode != "snapshot" or not self.cfg.oi_snapshot_table:
            return None

        cols = self._get_table_columns(self.cfg.oi_snapshot_table)
        table_sql = _safe_table(self.cfg.oi_snapshot_table)
        oi_col_expr = self._col_expr(
            cols,
            (self.cfg.oi_snapshot_col, "open_interest_usdt", "oi_value", "oi_usdt"),
            "snap_oi_value",
        )
        oi_base_expr = self._col_expr(cols, ("oi", "open_interest"), "snap_oi")

        where = [f"timestamp >= NOW() - INTERVAL '{max(2, int(hours) + 1)} hours'"]
        cleaned = safe_symbols(symbols) if symbols else []
        if cleaned:
            sym_list = ", ".join(sql_lit(s) for s in cleaned)
            where.append(f"symbol IN ({sym_list})")

        return (
            f"SELECT symbol::TEXT AS symbol, timestamp::TIMESTAMPTZ AS timestamp, {oi_base_expr}, {oi_col_expr} "
            f"FROM {table_sql} "
            f"WHERE {' AND '.join(where)}"
        )

    def fetch_raw_candles_pl(
        self,
        symbols: list[str] | None = None,
        hours: int | None = None,
    ) -> pl.DataFrame:
        """Egységesített silver OHLCV (+ OI, funding, mark_price) Polars DataFrame."""
        lookback_hours = int(hours or self.cfg.fetch_hours)
        bronze_sql = self._build_bronze_candles_sql(symbols, lookback_hours)
        oi_sql = self._build_bronze_oi_sql(symbols, lookback_hours)

        with duck_cursor() as con:
            if oi_sql:
                silver_sql = f"""
                    WITH bronze_c AS (
                        SELECT * FROM postgres_query('pg', {sql_lit(bronze_sql)})
                    ),
                    bronze_oi AS (
                        SELECT
                            symbol,
                            timestamp,
                            snap_oi,
                            snap_oi_value
                        FROM postgres_query('pg', {sql_lit(oi_sql)})
                        ORDER BY symbol, timestamp
                    ),
                    dedup_c AS (
                        SELECT *
                        FROM bronze_c
                        QUALIFY ROW_NUMBER() OVER (
                            PARTITION BY symbol, timestamp ORDER BY timestamp DESC
                        ) = 1
                    )
                    SELECT
                        c.symbol,
                        c.timestamp,
                        c.open,
                        c.high,
                        c.low,
                        c.close,
                        c.volume,
                        c.turnover_24h,
                        c.price_24h_raw,
                        c.spread_bps,
                        c.max_leverage,
                        c.mark_price,
                        c.funding,
                        c.market_type,
                        COALESCE(c.oi, s.snap_oi) AS oi,
                        COALESCE(c.oi_value, s.snap_oi_value) AS oi_value
                    FROM dedup_c c
                    ASOF LEFT JOIN bronze_oi s
                        ON c.symbol = s.symbol AND c.timestamp >= s.timestamp
                    ORDER BY c.symbol, c.timestamp
                """
            else:
                silver_sql = f"""
                    SELECT
                        symbol,
                        timestamp,
                        open,
                        high,
                        low,
                        close,
                        volume,
                        turnover_24h,
                        price_24h_raw,
                        spread_bps,
                        max_leverage,
                        mark_price,
                        funding,
                        market_type,
                        oi,
                        oi_value
                    FROM postgres_query('pg', {sql_lit(bronze_sql)})
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY symbol, timestamp ORDER BY timestamp DESC
                    ) = 1
                    ORDER BY symbol, timestamp
                """
            return con.sql(silver_sql).pl()

    def fetch_candles(
        self,
        symbols: list[str],
        max_candles: int | None = None,
        hours: int | None = None,
    ) -> dict[str, dict]:
        cleaned = safe_symbols(symbols)
        if not cleaned:
            return {}

        raw = self.fetch_raw_candles_pl(symbols=cleaned, hours=hours)
        if raw.height == 0:
            return {s: empty_chart_payload() for s in cleaned}

        limit = int(max_candles or self.cfg.max_candles)
        grouped = raw.partition_by("symbol", as_dict=True, maintain_order=True)
        out: dict[str, dict] = {}
        for sym in cleaned:
            sub = grouped.get((sym,))
            out[sym] = process_symbol_candles_polars(sub, max_candles=limit) if sub is not None else empty_chart_payload()
        return out

    def get_asset_type_map(self, force: bool = False) -> dict[str, str]:
        now = time.monotonic()
        with self._lock:
            if not force and self._asset_cache and (now - self._asset_cache[0]) < self._asset_ttl_sec:
                return self._asset_cache[1]

        mapping: dict[str, str] = {}
        if self._asset_type_provider is not None:
            try:
                provided = self._asset_type_provider() or {}
                for sym, atype in provided.items():
                    mapping[str(sym)] = "tradfi" if str(atype).strip().lower() in _TRADFI_TYPES else "crypto"
            except Exception as exc:
                log.warning("[%s] asset_type_provider hiba: %s", self.cfg.exchange_id, exc)

        if self.cfg.market_type_col:
            cols = self._get_table_columns(self.cfg.candles_table)
            mt_col = _pick_col(cols, (self.cfg.market_type_col,))
            if mt_col:
                table_sql = _safe_table(self.cfg.candles_table)
                sql = (
                    f"SELECT DISTINCT ON (symbol) symbol::TEXT AS symbol, "
                    f"{_safe_ident(mt_col)}::TEXT AS market_type "
                    f"FROM {table_sql} "
                    f"WHERE timestamp >= NOW() - INTERVAL '24 hours' "
                    f"ORDER BY symbol, timestamp DESC"
                )
                try:
                    df = pg_pl(sql)
                    for row in df.iter_rows(named=True):
                        sym = str(row["symbol"])
                        mt = str(row["market_type"] or "").strip().lower()
                        mapping[sym] = "tradfi" if mt in _TRADFI_TYPES else mapping.get(sym, "crypto")
                except Exception as exc:
                    log.warning("[%s] market_type lekérdezés hiba: %s", self.cfg.exchange_id, exc)

        with self._lock:
            self._asset_cache = (now, mapping)
        return mapping

    def get_tradfi_symbols(self, force: bool = False) -> set[str]:
        return {sym for sym, atype in self.get_asset_type_map(force=force).items() if atype == "tradfi"}

    def _build_screener_silver_pl(self) -> pl.DataFrame:
        hours = max(4, self.cfg.fetch_hours if self.cfg.oi_mode == "snapshot" else 4)
        bronze_sql = self._build_bronze_candles_sql(None, hours)
        oi_sql = self._build_bronze_oi_sql(None, hours)

        lag15 = self.cfg.lag_15m
        lag30 = self.cfg.lag_30m
        lag1h = self.cfg.lag_1h
        oi_lag15 = self.cfg.oi_lag_15m if self.cfg.oi_mode == "snapshot" else lag15
        oi_lag1h = self.cfg.oi_lag_1h if self.cfg.oi_mode == "snapshot" else lag1h

        with duck_cursor() as con:
            if oi_sql:
                joined_cte = f"""
                    bronze_oi AS (
                        SELECT symbol, timestamp, snap_oi_value
                        FROM postgres_query('pg', {sql_lit(oi_sql)})
                        ORDER BY symbol, timestamp
                    ),
                    base AS (
                        SELECT
                            c.symbol,
                            c.timestamp,
                            c.close,
                            c.mark_price,
                            c.turnover_24h,
                            c.price_24h_raw,
                            c.spread_bps,
                            c.max_leverage,
                            c.funding,
                            c.market_type,
                            COALESCE(c.oi_value, s.snap_oi_value) AS oi_usdt
                        FROM dedup_c c
                        ASOF LEFT JOIN bronze_oi s
                            ON c.symbol = s.symbol AND c.timestamp >= s.timestamp
                    )
                """
            else:
                joined_cte = """
                    base AS (
                        SELECT
                            symbol,
                            timestamp,
                            close,
                            mark_price,
                            turnover_24h,
                            price_24h_raw,
                            spread_bps,
                            max_leverage,
                            funding,
                            market_type,
                            oi_value AS oi_usdt
                        FROM dedup_c
                    )
                """

            silver_sql = f"""
                WITH bronze_c AS (
                    SELECT * FROM postgres_query('pg', {sql_lit(bronze_sql)})
                ),
                dedup_c AS (
                    SELECT *
                    FROM bronze_c
                    QUALIFY ROW_NUMBER() OVER (
                        PARTITION BY symbol, timestamp ORDER BY timestamp DESC
                    ) = 1
                ),
                {joined_cte},
                windowed AS (
                    SELECT
                        symbol,
                        timestamp AS last_ts,
                        close AS price,
                        mark_price,
                        turnover_24h AS turnover24h,
                        price_24h_raw * 100.0 AS r24h,
                        spread_bps,
                        max_leverage,
                        funding,
                        market_type,
                        oi_usdt,
                        LAG(close, {lag15}) OVER w AS c15,
                        LAG(close, {lag30}) OVER w AS c30,
                        LAG(close, {lag1h}) OVER w AS c1h,
                        LAG(oi_usdt, {oi_lag15}) OVER w AS oi15,
                        LAG(oi_usdt, {oi_lag1h}) OVER w AS oi1h,
                        ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY timestamp DESC) AS rn
                    FROM base
                    WINDOW w AS (PARTITION BY symbol ORDER BY timestamp)
                )
                SELECT
                    symbol,
                    last_ts,
                    price,
                    mark_price,
                    turnover24h,
                    CASE WHEN c15 > 0 THEN (price / c15 - 1.0) * 100.0 END AS r15,
                    CASE WHEN c30 > 0 THEN (price / c30 - 1.0) * 100.0 END AS r30,
                    CASE WHEN c1h > 0 THEN (price / c1h - 1.0) * 100.0 END AS r1h,
                    r24h,
                    oi_usdt,
                    CASE WHEN oi15 > 0 THEN (oi_usdt / oi15 - 1.0) * 100.0 END AS oi_chg_15m,
                    CASE WHEN oi1h > 0 THEN (oi_usdt / oi1h - 1.0) * 100.0 END AS oi_chg_1h,
                    funding,
                    spread_bps,
                    max_leverage,
                    market_type
                FROM windowed
                WHERE rn = 1
                ORDER BY turnover24h DESC NULLS LAST
            """
            df = con.sql(silver_sql).pl()

        if df.height == 0:
            return df

        tradfi_syms = self.get_tradfi_symbols()
        asset_types = [
            "tradfi" if (
                str(mt or "").strip().lower() in _TRADFI_TYPES
                or self.cfg.is_tradfi_symbol(str(sym), tradfi_syms)
            ) else "crypto"
            for sym, mt in zip(df["symbol"].to_list(), df["market_type"].to_list())
        ]
        return df.with_columns(pl.Series("asset_type", asset_types, dtype=pl.Utf8))

    def fetch_screener_df(
        self,
        asset_type: str | None = None,
        sort_by: str = "turnover24h:desc",
        max_spread_bps: float | None = None,
        min_leverage: int = 0,
        force: bool = False,
    ) -> pl.DataFrame:
        now = time.monotonic()
        with self._lock:
            cache = self._screener_cache

        if not force and cache is not None and (now - cache[0]) < self._screener_ttl_sec:
            df = cache[1]
        else:
            df = self._build_screener_silver_pl()
            with self._lock:
                self._screener_cache = (now, df)

        if df.height == 0:
            return df

        out = df
        if asset_type in {"crypto", "tradfi"}:
            out = out.filter(pl.col("asset_type") == asset_type)

        if max_spread_bps is not None:
            out = out.filter(pl.col("spread_bps").is_null() | (pl.col("spread_bps") <= float(max_spread_bps)))

        if min_leverage > 0:
            out = out.filter(pl.col("max_leverage").fill_null(0.0) >= float(min_leverage))

        col, _, direction = str(sort_by or "turnover24h:desc").partition(":")
        if col not in _SORTABLE_COLS or col not in out.columns or out[col].null_count() == out.height:
            col, direction = "turnover24h", "desc"

        if out.height > 0 and col in out.columns:
            out = out.sort(col, descending=(direction.lower() != "asc"), nulls_last=True)
        return out

    def invalidate_cache(self) -> None:
        with self._lock:
            self._screener_cache = None
            self._asset_cache = None
