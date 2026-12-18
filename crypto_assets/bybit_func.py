# 2026.12.18 18.00 — Bybit Core Data Engine, Formatting & Polars Indicators
import math
import os
import re
import time
from zoneinfo import ZoneInfo

import duckdb
import polars as pl

# =========================================================
# 1. CONFIGURATION & DB CONNECTION (DUCKDB -> POSTGRES)
# =========================================================
DB_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
DB_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
DB_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
DB_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))

TZ_BUDAPEST    = ZoneInfo("Europe/Budapest")
TIMEFRAME      = "3m"
CANDLE_MINUTES = 3        # bronze.bybit_candles timeframe (3m)
MAX_CANDLES    = 150      # Number of 3m candles displayed per chart
WARMUP_CANDLES = 150      # Warmup bars for SMA/BB/DC50 and EMA50
FETCH_HOURS    = max(1, -(-((MAX_CANDLES + WARMUP_CANDLES) * CANDLE_MINUTES) // 60))
MAX_SPREAD_BPS = 10.0     # Max bid-ask spread filter in bps (0.10%)
SHA_LEN        = 50       # Smoothed Heikin Ashi EMA length
SHA_ATR_LEN    = 50       # Wilder ATR length for SHA50 breakout band
SHA_ATR_MULT   = 0.7      # Fixed ATR multiplier (k)

_SYMBOLS_CACHE_TTL = 3600.0
_SYMBOLS_CACHE: dict[str, tuple[float, set[str]]] = {}

_IND_COLS = ["sma50", "ema50", "bb_upper", "bb_middle", "bb_lower", "dc_upper", "dc_middle", "dc_lower", "vwap", "sha_band_bull", "sha_band_bear"]
_SYMBOL_RE = re.compile(r"^[A-Za-z0-9_.:/\-]+$")

duck_conn = duckdb.connect()
duck_conn.execute("INSTALL postgres; LOAD postgres;")
duck_conn.execute(f"ATTACH 'dbname={DB_NAME} user={DB_USER} password={DB_PASS} host={DB_HOST} port={DB_PORT}' AS pg (TYPE POSTGRES);")


# =========================================================
# 2. GENERAL HELPERS, VALIDATION & FORMATTING
# =========================================================
def _sql_lit(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def is_valid_symbol(symbol: str | None) -> bool:
    return bool(symbol and _SYMBOL_RE.match(symbol))


def _safe_symbols(symbols) -> list[str]:
    return [s for s in dict.fromkeys(symbols or []) if is_valid_symbol(s)]


def _pg_pl(sql: str) -> pl.DataFrame:
    with duck_conn.cursor() as local_conn:
        return local_conn.sql(f"SELECT * FROM postgres_query('pg', {_sql_lit(sql)})").pl()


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
    if entry <= 0:
        return None, None

    side = str(pos.get("side") or "").upper()
    if side not in {"LONG", "SHORT"}:
        return None, None

    sl = pos.get("sl")
    tp = pos.get("tp")

    sl_pct = None
    if is_valid_num(sl) and float(sl) > 0:
        sl_f = float(sl)
        raw_sl = ((entry - sl_f) / entry * 100.0) if side == "LONG" else ((sl_f - entry) / entry * 100.0)
        sl_pct = round(raw_sl * 2.0) / 2.0
        if sl_pct == 0:
            sl_pct = 0.0

    tp_pct = None
    if is_valid_num(tp) and float(tp) > 0:
        tp_f = float(tp)
        raw_tp = ((tp_f - entry) / entry * 100.0) if side == "LONG" else ((entry - tp_f) / entry * 100.0)
        if raw_tp > 0:
            tp_pct = max(1, int(round(raw_tp)))

    return sl_pct, tp_pct


# =========================================================
# 3. TECHNICAL INDICATORS & POLARS PIPELINE
# =========================================================
def add_smoothed_ha(
    df: pl.DataFrame,
    length: int = SHA_LEN,
    atr_len: int = SHA_ATR_LEN,
    atr_mult: float = SHA_ATR_MULT,
) -> pl.DataFrame:
    """Smoothed Heikin Ashi (EMA OHLC -> HA) + egyoldali ATR breakout sáv."""
    sm = df.select(*[pl.col(c).ewm_mean(span=length, adjust=False).alias(c) for c in ("open", "high", "low", "close")])
    o, h, l, c = (sm[k].to_list() for k in ("open", "high", "low", "close"))
    raw_c = df["close"].to_list()

    prev_close = pl.col("close").shift(1)
    atr_list = (
        df.select(
            pl.max_horizontal(
                pl.col("high") - pl.col("low"),
                (pl.col("high") - prev_close).abs(),
                (pl.col("low") - prev_close).abs(),
            )
            .ewm_mean(alpha=1.0 / atr_len, adjust=False)
            .alias("atr")
        )["atr"]
        .to_list()
    )

    ha_o, ha_h, ha_l, ha_c = [], [], [], []
    band_bull, band_bear = [], []
    trend = 0  # 1 = bull (alsó zöld vonal), -1 = bear (felső piros vonal)

    for i in range(len(c)):
        hc = (o[i] + h[i] + l[i] + c[i]) / 4.0
        ho = (o[i] + c[i]) / 2.0 if i == 0 else (ha_o[-1] + ha_c[-1]) / 2.0
        hh = max(h[i], ho, hc)
        hl = min(l[i], ho, hc)
        ha_o.append(ho)
        ha_h.append(hh)
        ha_l.append(hl)
        ha_c.append(hc)

        atr_i = atr_list[i]
        px = raw_c[i]
        if atr_i is None or px is None or math.isnan(atr_i) or math.isnan(px):
            band_bull.append(None)
            band_bear.append(None)
            continue

        upper = hh + atr_mult * atr_i
        lower = hl - atr_mult * atr_i

        if trend == 0:
            trend = 1 if px >= hc else -1
        elif trend == -1 and px > upper:
            trend = 1
        elif trend == 1 and px < lower:
            trend = -1

        band_bull.append(lower if trend == 1 else None)
        band_bear.append(upper if trend == -1 else None)

    return df.with_columns(
        pl.Series("sha_open", ha_o, dtype=pl.Float64),
        pl.Series("sha_high", ha_h, dtype=pl.Float64),
        pl.Series("sha_low", ha_l, dtype=pl.Float64),
        pl.Series("sha_close", ha_c, dtype=pl.Float64),
        pl.Series("sha_band_bull", band_bull, dtype=pl.Float64),
        pl.Series("sha_band_bear", band_bear, dtype=pl.Float64),
    )

_add_smoothed_ha = add_smoothed_ha

def process_symbol_candles_polars(df_symbol_pl: pl.DataFrame) -> dict:
    if df_symbol_pl.height == 0:
        return {"candles": [], "indicators": [], "sha50": [], "oi": []}

    ts_utc = pl.col("timestamp")
    if df_symbol_pl.schema["timestamp"].time_zone is None:
        ts_utc = ts_utc.dt.replace_time_zone("UTC")
    else:
        ts_utc = ts_utc.dt.convert_time_zone("UTC")

    has_oi = "oi_value" in df_symbol_pl.columns and "funding" in df_symbol_pl.columns
    cast_cols = ["open", "high", "low", "close", "volume"]
    if has_oi:
        cast_cols.extend(["oi", "oi_value", "funding"])

    base = (
        df_symbol_pl.with_columns(
            ts_utc.dt.epoch("s").alias("time"),
            ts_utc.dt.date().alias("day"),
            *[pl.col(c).cast(pl.Float64) for c in cast_cols],
        )
        .sort("time")
        .unique(subset=["time"], keep="last", maintain_order=True)
    )
    base = add_smoothed_ha(base)

    typical_x_vol = ((pl.col("high") + pl.col("low") + pl.col("close")) / 3.0) * pl.col("volume")
    cum_vol_day = pl.col("volume").cum_sum().over("day")

    processed = (
        base.with_columns(
            pl.col("close").rolling_mean(window_size=50).alias("sma50"),
            pl.col("close").ewm_mean(span=50, adjust=False).alias("ema50"),
            pl.col("close").rolling_std(window_size=50, ddof=0).alias("bb_std"),
            pl.col("high").rolling_max(window_size=50).alias("dc_upper"),
            pl.col("low").rolling_min(window_size=50).alias("dc_lower"),
            pl.when(cum_vol_day > 0)
            .then(typical_x_vol.cum_sum().over("day") / cum_vol_day)
            .otherwise(None)
            .alias("vwap"),
        )
        .with_columns(
            pl.col("sma50").alias("bb_middle"),
            (pl.col("sma50") + 2 * pl.col("bb_std")).alias("bb_upper"),
            (pl.col("sma50") - 2 * pl.col("bb_std")).alias("bb_lower"),
            ((pl.col("dc_upper") + pl.col("dc_lower")) / 2.0).alias("dc_middle"),
        )
        .with_columns(pl.col(_IND_COLS).fill_nan(None))
        .tail(MAX_CANDLES)
    )

    candles = (processed.drop_nulls(subset=["time", "open", "high", "low", "close"]).select(["time", "open", "high", "low", "close"]).to_dicts())
    indicators = processed.select(["time", *_IND_COLS]).to_dicts()
    sha50 = (
        processed.drop_nulls(subset=["sha_open", "sha_high", "sha_low", "sha_close"])
        .select([
            "time",
            pl.col("sha_open").alias("open"),
            pl.col("sha_high").alias("high"),
            pl.col("sha_low").alias("low"),
            pl.col("sha_close").alias("close"),
        ]).to_dicts()
    )
    oi_series = processed.select(["time", "oi", "oi_value"]).to_dicts() if has_oi else []

    return {"candles": candles, "indicators": indicators, "sha50": sha50, "oi": oi_series}


def fetch_candles(symbols) -> dict[str, dict]:
    """Fetch 3m candles, technical indicators, SHA50, and OI/funding series from bronze.bybit_candles."""
    syms = _safe_symbols(symbols)
    if not syms:
        return {}

    in_list = ", ".join(_sql_lit(s) for s in syms)
    candles_pl = _pg_pl(f"""
        SELECT symbol, timestamp, open, high, low, close, volume, oi, oi_value
        FROM bronze.bybit_candles
        WHERE symbol IN ({in_list})
          AND timestamp >= LEAST((date_trunc('day', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'), NOW() - INTERVAL '{FETCH_HOURS} hours')
        ORDER BY symbol, timestamp
    """)

    parts = candles_pl.partition_by("symbol", as_dict=True) if candles_pl.height > 0 else {}
    out = {}
    for sym in syms:
        df_c = parts.get((sym,))
        out[sym] = (
            process_symbol_candles_polars(df_c)
            if df_c is not None
            else {"candles": [], "indicators": [], "sha50": [], "oi": []}
        )
    return out


def fetch_screener_df(asset_type: str | None = "crypto", max_spread_bps: float | None = MAX_SPREAD_BPS,
    symbols: list[str] | tuple[str, ...] | None = None, include_symbols: list[str] | tuple[str, ...] | None = None) -> pl.DataFrame:
    """Compute screener returns, volume ratio, orderbook, and OI metrics from bronze.bybit_candles (3m bars)."""
    explicit_syms = _safe_symbols(symbols) if symbols is not None else None
    if explicit_syms is not None:
        if not explicit_syms:
            return pl.DataFrame()
        in_list = ", ".join(_sql_lit(s) for s in explicit_syms)
        asset_filter = ""
        where_clause = f"WHERE symbol IN ({in_list})"
    else:
        asset_filter = f"AND asset_type = {_sql_lit(asset_type)}" if asset_type else ""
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

    return _pg_pl(f"""
        WITH base AS (
            SELECT symbol, asset_type, timestamp, close, volume, bid, ask, turnover24h, price_24h_pcnt, max_leverage,
                COALESCE(oi_value, oi * COALESCE(mark_price, close)) AS oi_usdt
            FROM bronze.bybit_candles
            WHERE timestamp >= NOW() - INTERVAL '90 minutes'
              {asset_filter}
        ),
        recent AS (
            SELECT *,
                LAG(close, 5)     OVER (PARTITION BY symbol ORDER BY timestamp) AS close_15m,
                LAG(close, 10)    OVER (PARTITION BY symbol ORDER BY timestamp) AS close_30m,
                LAG(close, 20)    OVER (PARTITION BY symbol ORDER BY timestamp) AS close_1h,
                LAG(oi_usdt, 5)   OVER (PARTITION BY symbol ORDER BY timestamp) AS oi_15m,
                LAG(oi_usdt, 20)  OVER (PARTITION BY symbol ORDER BY timestamp) AS oi_1h,
                volume / NULLIF(AVG(volume) OVER (PARTITION BY symbol ORDER BY timestamp ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING), 0) AS vol_ratio
            FROM base
        ),
        latest AS (
            SELECT DISTINCT ON (symbol)
                symbol, timestamp, asset_type, max_leverage, close,
                CASE WHEN close_15m > 0 THEN ((close - close_15m) / close_15m) * 100.0 ELSE NULL END AS r15,
                CASE WHEN close_30m > 0 THEN ((close - close_30m) / close_30m) * 100.0 ELSE NULL END AS r30,
                CASE WHEN close_1h  > 0 THEN ((close - close_1h)  / close_1h)  * 100.0 ELSE NULL END AS r1h,
                (price_24h_pcnt * 100.0) AS r24h, vol_ratio,
                CASE WHEN (ask + bid) > 0 THEN ((ask - bid) / ((ask + bid) / 2.0)) * 10000.0 ELSE NULL END AS spread_bps,
                turnover24h, oi_usdt,
                CASE WHEN oi_15m > 0 THEN ((oi_usdt - oi_15m) / oi_15m) * 100.0 ELSE NULL END AS oi_chg_15m,
                CASE WHEN oi_1h  > 0 THEN ((oi_usdt - oi_1h)  / oi_1h)  * 100.0 ELSE NULL END AS oi_chg_1h
            FROM recent
            WHERE timestamp >= NOW() - INTERVAL '30 minutes'
            ORDER BY symbol, timestamp DESC
        )
        SELECT * FROM latest {where_clause}
    """)


def fetch_symbols_by_asset_type(asset_type: str) -> set[str]:
    """Visszaadja az adott asset_type ('crypto' vagy 'tradfi') összes ismert szimbólumát (1h cache)."""
    now = time.monotonic()
    cached = _SYMBOLS_CACHE.get(asset_type)
    if cached and (now - cached[0]) < _SYMBOLS_CACHE_TTL:
        return cached[1]

    df = _pg_pl(f"SELECT DISTINCT symbol FROM bronze.bybit_candles WHERE asset_type = {_sql_lit(asset_type)}")
    if df.height == 0:
        return set()

    syms = set(df["symbol"].to_list())
    _SYMBOLS_CACHE[asset_type] = (now, syms)
    return syms

