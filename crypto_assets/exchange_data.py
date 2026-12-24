# 2026.12.24  12.00 - Egységes adatmotor (DuckDB -> Postgres) és formázás (indikátorok: exchange_strategy.py)
from __future__ import annotations

from dataclasses import dataclass
import math
import os
import re
import threading
import time
from zoneinfo import ZoneInfo
import duckdb
import polars as pl

from crypto_assets.exchange_strategy import (CHART_IND_COLS, SHA_ATR_LEN, SHA_ATR_MULT, SHA_LEN, add_chart_indicators, add_smoothed_ha, normalize_ohlcv)

DB_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
DB_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
DB_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
DB_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))

TZ_BUDAPEST          = ZoneInfo("Europe/Budapest")
MAX_CANDLES          = 150
WARMUP_CANDLES       = 150
MAX_SPREAD_BPS       = 10.0
SYMBOLS_CACHE_TTL    = float(os.getenv("SYMBOLS_CACHE_TTL", "60.0"))
SYMBOLS_LOOKBACK_HRS = int(os.getenv("SYMBOLS_LOOKBACK_HRS", "24"))

_IND_COLS = CHART_IND_COLS
_SYMBOL_RE = re.compile(r"^[A-Za-z0-9_.:/\-]+$")

_DB_LOCK = threading.Lock()
_duck_conn: duckdb.DuckDBPyConnection | None = None

__all__ = [
    "BYBIT_DATA", "MEXC_DATA", "ExchangeDataClient", "ExchangeDataConfig",
    "SHA_LEN", "SHA_ATR_LEN", "SHA_ATR_MULT", "TZ_BUDAPEST",
    "MAX_CANDLES", "WARMUP_CANDLES", "MAX_SPREAD_BPS",
    "_get_duck_conn", "_pg_pl", "_safe_symbols", "_sql_lit",
    "add_smoothed_ha", "calc_active_tpsl_pct", "calc_pos_margin",
    "fmt_price", "fmt_spread", "fmt_usdt", "fmt_vol",
    "is_valid_num", "is_valid_symbol", "process_symbol_candles_polars",
]


def _sql_lit(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _pg_conn_val(value: str) -> str:
    s = str(value)
    if not s or any(ch.isspace() or ch in "'\\" for ch in s):
        return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return s


def _get_duck_conn() -> duckdb.DuckDBPyConnection:
    global _duck_conn
    if _duck_conn is not None:
        return _duck_conn
    with _DB_LOCK:
        if _duck_conn is None:
            conn = duckdb.connect()
            try:
                conn.execute("LOAD postgres;")
            except Exception:
                conn.execute("INSTALL postgres; LOAD postgres;")
            dsn = (
                f"dbname={_pg_conn_val(DB_NAME)} "
                f"user={_pg_conn_val(DB_USER)} "
                f"password={_pg_conn_val(DB_PASS)} "
                f"host={_pg_conn_val(DB_HOST)} "
                f"port={_pg_conn_val(DB_PORT)}"
            )
            conn.execute(f"ATTACH {_sql_lit(dsn)} AS pg (TYPE POSTGRES);")
            _duck_conn = conn
    return _duck_conn


def _pg_pl(sql: str) -> pl.DataFrame:
    with _get_duck_conn().cursor() as local_conn:
        return local_conn.sql(f"SELECT * FROM postgres_query('pg', {_sql_lit(sql)})").pl()


def is_valid_symbol(symbol: str | None) -> bool:
    return bool(symbol and _SYMBOL_RE.match(symbol))


def _safe_symbols(symbols) -> list[str]:
    return [s for s in dict.fromkeys(symbols or []) if is_valid_symbol(s)]


def is_valid_num(val) -> bool:
    return val is not None and not (isinstance(val, float) and math.isnan(val))


def fmt_price(val: float | None) -> str:
    if not is_valid_num(val):
        return "—"
    v = float(val)
    if v >= 1000:
        return f"{v:,.2f}"
    if v >= 1:
        return f"{v:.4f}"
    if v >= 0.01:
        return f"{v:.6f}"
    return f"{v:.8f}".rstrip("0").rstrip(".")


def fmt_vol(val: float | None) -> str:
    if not is_valid_num(val) or float(val) <= 0:
        return "—"
    v = float(val)
    if v >= 1_000_000_000:
        return f"${v / 1_000_000_000:.2f}B"
    if v >= 1_000_000:
        return f"${v / 1_000_000:.1f}M"
    return f"${v / 1_000:.0f}K"


def fmt_usdt(val: float, signed: bool = False) -> str:
    if signed:
        sign = "+" if val > 0 else ""
        return f"{sign}{val:,.2f} $"
    return f"{val:,.2f} $"


def fmt_spread(val) -> str:
    if not is_valid_num(val):
        return "—"
    return f"{val:.1f} bps"


def calc_pos_margin(p: dict) -> float:
    for key in ("initial_margin", "margin", "used_margin"):
        val = p.get(key)
        if is_valid_num(val) and float(val) > 0:
            return float(val)
    notional = float(p.get("notional") or 0.0)
    leverage = float(p.get("leverage") or 0.0)
    return (notional / leverage) if (notional > 0 and leverage > 0) else 0.0


def calc_active_tpsl_pct(pos: dict | None) -> tuple[float | None, int | None]:
    """Aktív SL% (0.5 step; <= 0 = BE/profit) és TP% (1 step) visszaszámolása entry árból."""
    if not isinstance(pos, dict):
        return None, None
    entry = float(pos.get("entry") or 0.0)
    side = str(pos.get("side") or "").upper()
    if entry <= 0 or side not in {"LONG", "SHORT"}:
        return None, None

    sl_pct = None
    sl = pos.get("sl")
    if is_valid_num(sl) and float(sl) > 0:
        sl_f = float(sl)
        raw_sl = ((entry - sl_f) / entry * 100.0) if side == "LONG" else ((sl_f - entry) / entry * 100.0)
        sl_pct = round(raw_sl * 2.0) / 2.0
        if sl_pct == 0:
            sl_pct = 0.0

    tp_pct = None
    tp = pos.get("tp")
    if is_valid_num(tp) and float(tp) > 0:
        tp_f = float(tp)
        raw_tp = ((tp_f - entry) / entry * 100.0) if side == "LONG" else ((entry - tp_f) / entry * 100.0)
        if raw_tp > 0:
            tp_pct = max(1, int(round(raw_tp)))

    return sl_pct, tp_pct


def _empty_candles_payload() -> dict:
    return {"candles": [], "indicators": [], "sha50": [], "oi": []}


def process_symbol_candles_polars(df_symbol_pl: pl.DataFrame) -> dict:
    if df_symbol_pl.height == 0:
        return _empty_candles_payload()

    has_oi = "oi" in df_symbol_pl.columns and "oi_value" in df_symbol_pl.columns
    base = normalize_ohlcv(df_symbol_pl)
    if base.height == 0:
        return _empty_candles_payload()

    processed = (
        add_chart_indicators(base)
        .with_columns(pl.col(_IND_COLS).fill_nan(None))
        .tail(MAX_CANDLES)
    )

    candles = processed.select(["time", "open", "high", "low", "close"]).to_dicts()
    indicators = processed.select(["time", *_IND_COLS]).to_dicts()
    sha50 = (
        processed.drop_nulls(subset=["sha_open", "sha_high", "sha_low", "sha_close"])
        .select([
            "time",
            pl.col("sha_open").alias("open"),
            pl.col("sha_high").alias("high"),
            pl.col("sha_low").alias("low"),
            pl.col("sha_close").alias("close"),
        ])
        .to_dicts()
    )
    oi_series = processed.select(["time", "oi", "oi_value"]).to_dicts() if has_oi else []

    return {"candles": candles, "indicators": indicators, "sha50": sha50, "oi": oi_series}


@dataclass(frozen=True)
class ExchangeDataConfig:
    candles_table: str
    candle_minutes: int
    price_24h_col: str
    symbols_cache_ttl: float = SYMBOLS_CACHE_TTL
    symbols_lookback_hours: int = SYMBOLS_LOOKBACK_HRS
    price_24h_mult: float = 100.0

    @property
    def timeframe(self) -> str:
        return f"{self.candle_minutes}m"

    @property
    def fetch_hours(self) -> int:
        return max(1, -(-((MAX_CANDLES + WARMUP_CANDLES) * self.candle_minutes) // 60))


class ExchangeDataClient:
    def __init__(self, cfg: ExchangeDataConfig):
        self.cfg = cfg
        self._symbols_lock = threading.Lock()
        self._symbols_cache: dict[str, tuple[float, set[str]]] = {}

    def fetch_candles(self, symbols) -> dict[str, dict]:
        syms = _safe_symbols(symbols)
        if not syms:
            return {}

        in_list = ", ".join(_sql_lit(s) for s in syms)
        candles_pl = _pg_pl(f"""
            SELECT symbol, timestamp, open, high, low, close, volume, oi, oi_value
            FROM {self.cfg.candles_table}
            WHERE symbol IN ({in_list})
              AND timestamp >= LEAST(
                  (date_trunc('day', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'),
                  NOW() - INTERVAL '{self.cfg.fetch_hours} hours'
              )
            ORDER BY symbol, timestamp
        """)

        parts = candles_pl.partition_by("symbol", as_dict=True) if candles_pl.height > 0 else {}
        return {
            sym: (
                process_symbol_candles_polars(parts[(sym,)])
                if (sym,) in parts
                else _empty_candles_payload()
            )
            for sym in syms
        }

    def fetch_screener_df(
        self,
        asset_type: str | None = "crypto",
        max_spread_bps: float | None = MAX_SPREAD_BPS,
        symbols: list[str] | tuple[str, ...] | None = None,
        include_symbols: list[str] | tuple[str, ...] | None = None,
    ) -> pl.DataFrame:
        explicit_syms = _safe_symbols(symbols) if symbols is not None else None
        if explicit_syms is not None:
            if not explicit_syms:
                return pl.DataFrame()
            in_list = ", ".join(_sql_lit(s) for s in explicit_syms)
            base_filter = f"AND symbol IN ({in_list})"
            where_clause = f"WHERE symbol IN ({in_list})"
        else:
            base_filter = f"AND asset_type = {_sql_lit(asset_type)}" if asset_type else ""
            extra_syms = _safe_symbols(include_symbols)
            if max_spread_bps is not None:
                spread_cond = f"(spread_bps IS NOT NULL AND spread_bps < {float(max_spread_bps)})"
                if extra_syms:
                    extra_list = ", ".join(_sql_lit(s) for s in extra_syms)
                    where_clause = f"WHERE {spread_cond} OR symbol IN ({extra_list})"
                else:
                    where_clause = f"WHERE {spread_cond}"
            else:
                where_clause = ""

        lag_15m = max(1, 15 // self.cfg.candle_minutes)
        lag_30m = max(1, 30 // self.cfg.candle_minutes)
        lag_1h = max(1, 60 // self.cfg.candle_minutes)
        p24 = self.cfg.price_24h_col
        p24_expr = f"({p24} * {float(self.cfg.price_24h_mult)})" if self.cfg.price_24h_mult != 1.0 else p24

        sql = f"""
            WITH base AS (
                SELECT symbol, asset_type, timestamp, close, volume, bid, ask,
                       turnover24h, {p24}, max_leverage,
                       COALESCE(oi_value, oi * COALESCE(mark_price, close)) AS oi_usdt
                FROM {self.cfg.candles_table}
                WHERE timestamp >= NOW() - INTERVAL '90 minutes'
                  {base_filter}
            ),
            recent AS (
                SELECT *,
                    LAG(close, {lag_15m})  OVER (PARTITION BY symbol ORDER BY timestamp) AS close_15m,
                    LAG(close, {lag_30m})  OVER (PARTITION BY symbol ORDER BY timestamp) AS close_30m,
                    LAG(close, {lag_1h})   OVER (PARTITION BY symbol ORDER BY timestamp) AS close_1h,
                    LAG(oi_usdt, {lag_15m}) OVER (PARTITION BY symbol ORDER BY timestamp) AS oi_15m,
                    LAG(oi_usdt, {lag_1h})  OVER (PARTITION BY symbol ORDER BY timestamp) AS oi_1h,
                    volume / NULLIF(AVG(volume) OVER (
                        PARTITION BY symbol ORDER BY timestamp
                        ROWS BETWEEN {lag_1h} PRECEDING AND 1 PRECEDING
                    ), 0) AS vol_ratio
                FROM base
            ),
            latest AS (
                SELECT DISTINCT ON (symbol)
                    symbol, timestamp, asset_type, max_leverage, close,
                    CASE WHEN close_15m > 0 THEN ((close - close_15m) / close_15m) * 100.0 ELSE NULL END AS r15,
                    CASE WHEN close_30m > 0 THEN ((close - close_30m) / close_30m) * 100.0 ELSE NULL END AS r30,
                    CASE WHEN close_1h  > 0 THEN ((close - close_1h)  / close_1h)  * 100.0 ELSE NULL END AS r1h,
                    {p24_expr} AS r24h, vol_ratio,
                    CASE WHEN (ask + bid) > 0 THEN ((ask - bid) / ((ask + bid) / 2.0)) * 10000.0 ELSE NULL END AS spread_bps,
                    turnover24h, oi_usdt,
                    CASE WHEN oi_15m > 0 THEN ((oi_usdt - oi_15m) / oi_15m) * 100.0 ELSE NULL END AS oi_chg_15m,
                    CASE WHEN oi_1h  > 0 THEN ((oi_usdt - oi_1h)  / oi_1h)  * 100.0 ELSE NULL END AS oi_chg_1h
                FROM recent
                WHERE timestamp >= NOW() - INTERVAL '30 minutes'
                ORDER BY symbol, timestamp DESC
            )
            SELECT * FROM latest {where_clause}
        """
        return _pg_pl(sql)

    def fetch_symbols_by_asset_type(self, asset_type: str = "crypto") -> set[str]:
        now = time.monotonic()
        with self._symbols_lock:
            cached = self._symbols_cache.get(asset_type)
            if cached and (now - cached[0]) < self.cfg.symbols_cache_ttl:
                return cached[1]

        df = _pg_pl(f"""
            SELECT DISTINCT symbol
            FROM {self.cfg.candles_table}
            WHERE asset_type = {_sql_lit(asset_type)}
              AND timestamp >= NOW() - INTERVAL '{self.cfg.symbols_lookback_hours} hours'
        """)
        if df.height == 0:
            return set()

        syms = set(df["symbol"].to_list())
        with self._symbols_lock:
            self._symbols_cache[asset_type] = (now, syms)
        return syms


BYBIT_DATA = ExchangeDataClient(ExchangeDataConfig(
    candles_table="bronze.bybit_candles",
    candle_minutes=3,
    price_24h_col="price_24h_pcnt",
))

MEXC_DATA = ExchangeDataClient(ExchangeDataConfig(
    candles_table="bronze.mexc_candles",
    candle_minutes=5,
    price_24h_col="price24hpcnt",
    price_24h_mult=1.0,
))



