# 2026.12.24  18.00 - Egységes bázis: adatmotor (DuckDB -> Postgres), formázás, segédek és Polars indikátorok
from __future__ import annotations

from dataclasses import dataclass
import math
import os
import re
import threading
import time
from typing import Any
from zoneinfo import ZoneInfo
import duckdb
import polars as pl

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

SHA_LEN              = 50
SHA_ATR_LEN          = 50
SHA_ATR_MULT         = 0.7
SHA_MIN_BUFFER_PCT   = 0.0

EMA_LEN              = 50
SMA_LEN              = 50
BB_LEN               = 50
BB_STD               = 2.0
DC_LEN               = 50

CHART_IND_COLS = ["sma50", "ema50", "bb_upper", "bb_middle", "bb_lower", "dc_upper", "dc_middle", "dc_lower", "vwap", "sha_band_bull", "sha_band_bear"]
_IND_COLS = CHART_IND_COLS
_SYMBOL_RE = re.compile(r"^[A-Za-z0-9_.:/\-]+$")
_DB_LOCK = threading.Lock()
_duck_conn: duckdb.DuckDBPyConnection | None = None

__all__ = [
    "BYBIT_DATA", "MEXC_DATA", "ExchangeDataClient", "ExchangeDataConfig",
    "SHA_LEN", "SHA_ATR_LEN", "SHA_ATR_MULT", "SHA_MIN_BUFFER_PCT",
    "EMA_LEN", "SMA_LEN", "BB_LEN", "BB_STD", "DC_LEN", "CHART_IND_COLS",
    "TZ_BUDAPEST", "MAX_CANDLES", "WARMUP_CANDLES", "MAX_SPREAD_BPS",
    "_get_duck_conn", "_pg_pl", "_safe_symbols", "_sql_lit",
    "normalize_ohlcv", "no_recent_expr", "opt_float", "fmt_opt", "fmt_pct_ratio",
    "add_atr", "add_sma", "add_ema", "add_bollinger", "add_donchian",
    "add_vwap", "add_smoothed_ha", "add_bar_metrics", "add_chart_indicators",
    "calc_active_tpsl_pct", "calc_pos_margin",
    "fmt_price", "fmt_spread", "fmt_usdt", "fmt_vol",
    "is_valid_num", "is_valid_symbol", "process_symbol_candles_polars",
]


# --- DB / SQL ---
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
                f"port={_pg_conn_val(DB_PORT)}")
            conn.execute(f"ATTACH {_sql_lit(dsn)} AS pg (TYPE POSTGRES);")
            _duck_conn = conn
    return _duck_conn

def _pg_pl(sql: str) -> pl.DataFrame:
    with _get_duck_conn().cursor() as local_conn:
        return local_conn.sql(f"SELECT * FROM postgres_query('pg', {_sql_lit(sql)})").pl()


# ----- Validáció és formázás -----
def is_valid_symbol(symbol: str | None) -> bool:
    return bool(symbol and _SYMBOL_RE.match(symbol))

def _safe_symbols(symbols) -> list[str]:
    return [s for s in dict.fromkeys(symbols or []) if is_valid_symbol(s)]

def is_valid_num(val) -> bool:
    return val is not None and not (isinstance(val, float) and math.isnan(val))

def opt_float(val: Any) -> float | None:
    if val is None:
        return None
    f = float(val)
    return f if math.isfinite(f) else None

def fmt_opt(val: float | None, spec: str = ".2f", suffix: str = "") -> str:
    if val is None or not math.isfinite(val):
        return "—"
    return f"{val:{spec}}{suffix}"

def fmt_pct_ratio(val: float | None) -> str:
    if val is None or not math.isfinite(val):
        return "—"
    return f"{val * 100:.0f}%"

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

# ------------------------------------------------------------------------
# ----------------- Normalizálás és Polars segédek -----------------------
def no_recent_expr(flag_bool: pl.Expr, lookback: int) -> pl.Expr:
    """True, ha az előző `lookback` gyertya egyikén sem volt True (Polars-verziófüggetlen)."""
    if lookback <= 0:
        return pl.lit(True)
    flag_i = flag_bool.fill_null(False).cast(pl.Int64)
    cs = flag_i.cum_sum()
    return (cs.shift(1).fill_null(0) - cs.shift(lookback + 1).fill_null(0)) == 0


def normalize_ohlcv(df: pl.DataFrame, extra_float_cols: tuple[str, ...] = ()) -> pl.DataFrame:
    """UTC időbélyeg, Float64 cast, NaN->null, rendezés és dedup."""
    if df.height == 0:
        return df

    exprs: list[pl.Expr] = []
    if "timestamp" in df.columns:
        ts_dtype = df.schema["timestamp"]
        ts_utc = (
            pl.col("timestamp").dt.replace_time_zone("UTC")
            if getattr(ts_dtype, "time_zone", None) is None
            else pl.col("timestamp").dt.convert_time_zone("UTC")
        )
        exprs.extend([
            ts_utc.dt.epoch("s").alias("time"),
            ts_utc.dt.date().alias("day"),
        ])
    elif "time" in df.columns:
        exprs.extend([
            pl.col("time").cast(pl.Int64).alias("time"),
            pl.from_epoch(pl.col("time").cast(pl.Int64), time_unit="s").dt.date().alias("day"),
        ])
    else:
        raise ValueError("DataFrame must contain 'timestamp' or 'time' column")

    float_cols = ["open", "high", "low", "close"]
    for col in ("volume", "bid", "ask", "turnover24h", "oi", "oi_value", *extra_float_cols):
        if col in df.columns and col not in float_cols:
            float_cols.append(col)

    exprs.extend(pl.col(c).cast(pl.Float64).fill_nan(None) for c in float_cols)

    return (
        df.with_columns(exprs)
        .drop_nulls(subset=["time", "open", "high", "low", "close"])
        .sort("time")
        .unique(subset=["time"], keep="last", maintain_order=True))


# --- Indikátorok ---
def add_atr(df: pl.DataFrame, length: int = SHA_ATR_LEN, out_col: str = "atr") -> pl.DataFrame:
    prev_close = pl.col("close").shift(1)
    tr = pl.max_horizontal(
        pl.col("high") - pl.col("low"),
        (pl.col("high") - prev_close).abs(),
        (pl.col("low") - prev_close).abs())
    return df.with_columns(tr.ewm_mean(alpha=1.0 / length, adjust=False).alias(out_col))

def add_sma(df: pl.DataFrame, length: int = SMA_LEN, source_col: str = "close", out_col: str | None = None) -> pl.DataFrame:
    return df.with_columns(
        pl.col(source_col).rolling_mean(window_size=length).alias(out_col or f"sma{length}"))

def add_ema(df: pl.DataFrame, length: int = EMA_LEN, source_col: str = "close", out_col: str | None = None) -> pl.DataFrame:
    return df.with_columns(
        pl.col(source_col).ewm_mean(span=length, adjust=False).alias(out_col or f"ema{length}"))

def add_bollinger(df: pl.DataFrame, length: int = BB_LEN, std_mult: float = BB_STD, source_col: str = "close") -> pl.DataFrame:
    mid = pl.col(source_col).rolling_mean(window_size=length)
    std = pl.col(source_col).rolling_std(window_size=length, ddof=0)
    return (
        df.with_columns(
            mid.alias("bb_middle"),
            (mid + std_mult * std).alias("bb_upper"),
            (mid - std_mult * std).alias("bb_lower"),
            std.alias("bb_std"))
        .with_columns(
            pl.when(pl.col("bb_middle") > 0).then((pl.col("bb_upper") - pl.col("bb_lower")) / pl.col("bb_middle")).otherwise(None).alias("bb_width"),
            pl.when((pl.col("bb_upper") - pl.col("bb_lower")) > 0).then((pl.col(source_col) - pl.col("bb_lower")) / (pl.col("bb_upper") - pl.col("bb_lower"))).otherwise(None).alias("bb_pct_b"))
    )


def add_donchian(df: pl.DataFrame, length: int = DC_LEN, shift_bars: int = 0, prefix: str = "dc") -> pl.DataFrame:
    """shift_bars=0 chart megjelenítéshez, shift_bars=1 breakout stratégiához."""
    high_src = pl.col("high").shift(shift_bars) if shift_bars > 0 else pl.col("high")
    low_src = pl.col("low").shift(shift_bars) if shift_bars > 0 else pl.col("low")
    return (
        df.with_columns(
            high_src.rolling_max(window_size=length).alias(f"{prefix}_upper"),
            low_src.rolling_min(window_size=length).alias(f"{prefix}_lower"),
        )
        .with_columns(
            ((pl.col(f"{prefix}_upper") + pl.col(f"{prefix}_lower")) / 2.0).alias(f"{prefix}_middle")
        )
    )


def add_vwap(df: pl.DataFrame) -> pl.DataFrame:
    typical_x_vol = ((pl.col("high") + pl.col("low") + pl.col("close")) / 3.0) * pl.col("volume")
    cum_vol_day = pl.col("volume").cum_sum().over("day")
    return df.with_columns(
        pl.when(cum_vol_day > 0)
        .then(typical_x_vol.cum_sum().over("day") / cum_vol_day)
        .otherwise(None)
        .alias("vwap")
    )


def add_smoothed_ha(
    df: pl.DataFrame,
    length: int = SHA_LEN,
    atr_len: int = SHA_ATR_LEN,
    atr_mult: float = SHA_ATR_MULT,
    min_buffer_pct: float = SHA_MIN_BUFFER_PCT,
) -> pl.DataFrame:
    """Smoothed Heikin Ashi (EMA OHLC -> HA) + egyoldali ATR breakout sáv."""
    clean = df.with_columns(
        [pl.col(c).cast(pl.Float64).fill_nan(None) for c in ("open", "high", "low", "close")]
    ).drop_nulls(subset=["open", "high", "low", "close"])

    if clean.height == 0:
        return clean.with_columns(
            *[
                pl.Series(name, [], dtype=pl.Float64)
                for name in (
                    "sha_open", "sha_high", "sha_low", "sha_close",
                    "sha_atr", "sha_buffer", "sha_band_bull", "sha_band_bear",
                )
            ]
        )

    sm = clean.select(
        *[pl.col(c).ewm_mean(span=length, adjust=False).alias(c) for c in ("open", "high", "low", "close")]
    )
    o, h, l, c = (sm[k].to_list() for k in ("open", "high", "low", "close"))
    raw_c = clean["close"].to_list()
    atr_list = add_atr(clean, length=atr_len, out_col="_sha_atr")["_sha_atr"].to_list()

    ha_o, ha_h, ha_l, ha_c = [], [], [], []
    buf_list, band_bull, band_bear = [], [], []
    trend = 0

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
        if atr_i is None or px is None or not (math.isfinite(atr_i) and math.isfinite(px)):
            buf_list.append(None)
            band_bull.append(None)
            band_bear.append(None)
            continue

        buf = max(px * min_buffer_pct, atr_mult * atr_i) if min_buffer_pct > 0.0 else atr_mult * atr_i
        buf_list.append(buf)
        upper = hh + buf
        lower = hl - buf

        if trend == 0:
            trend = 1 if px >= hc else -1
        elif trend == -1 and px > upper:
            trend = 1
        elif trend == 1 and px < lower:
            trend = -1

        band_bull.append(lower if trend == 1 else None)
        band_bear.append(upper if trend == -1 else None)

    return clean.with_columns(
        pl.Series("sha_open", ha_o, dtype=pl.Float64),
        pl.Series("sha_high", ha_h, dtype=pl.Float64),
        pl.Series("sha_low", ha_l, dtype=pl.Float64),
        pl.Series("sha_close", ha_c, dtype=pl.Float64),
        pl.Series("sha_atr", atr_list, dtype=pl.Float64),
        pl.Series("sha_buffer", buf_list, dtype=pl.Float64),
        pl.Series("sha_band_bull", band_bull, dtype=pl.Float64),
        pl.Series("sha_band_bear", band_bear, dtype=pl.Float64),
    )


def add_bar_metrics(
    df: pl.DataFrame,
    candle_minutes: int,
    atr_col: str = "sha_atr",
    atr_len: int = SHA_ATR_LEN,
) -> pl.DataFrame:
    """Gyertya-, volumen- és likviditási mutatók; hiányzó opcionális oszlopokat None-ként pótol."""
    vol_win_1h = max(1, 60 // candle_minutes)
    vol_win_4h = max(1, 240 // candle_minutes)

    out = df if atr_col in df.columns else add_atr(df, length=atr_len, out_col=atr_col)
    bar_range = pl.col("high") - pl.col("low")
    bar_body = (pl.col("close") - pl.col("open")).abs()
    atr_expr = pl.col(atr_col)

    exprs: list[pl.Expr] = [
        pl.when((atr_expr > 0) & atr_expr.is_finite())
        .then(bar_body / atr_expr)
        .otherwise(None)
        .alias("body_atr"),
        pl.when((bar_range > 0) & bar_range.is_finite())
        .then(bar_body / bar_range)
        .otherwise(None)
        .alias("body_ratio"),
        pl.when((bar_range > 0) & bar_range.is_finite())
        .then((pl.col("close") - pl.col("low")) / bar_range)
        .otherwise(None)
        .alias("clv"),
    ]

    if "volume" in out.columns:
        avg_1h = pl.col("volume").shift(1).rolling_mean(window_size=vol_win_1h)
        avg_4h = pl.col("volume").shift(1).rolling_mean(window_size=vol_win_4h)
        exprs.extend([
            pl.when((avg_1h > 0) & avg_1h.is_finite())
            .then(pl.col("volume") / avg_1h)
            .otherwise(None)
            .alias("vol_ratio"),
            pl.when((avg_4h > 0) & avg_4h.is_finite())
            .then(pl.col("volume") / avg_4h)
            .otherwise(None)
            .alias("vol_ratio_4h"),
        ])
    else:
        exprs.extend([
            pl.lit(None, dtype=pl.Float64).alias("vol_ratio"),
            pl.lit(None, dtype=pl.Float64).alias("vol_ratio_4h"),
        ])

    if "bid" in out.columns and "ask" in out.columns:
        mid = (pl.col("ask") + pl.col("bid")) / 2.0
        exprs.append(
            pl.when((mid > 0) & mid.is_finite())
            .then(((pl.col("ask") - pl.col("bid")) / mid) * 10000.0)
            .otherwise(None)
            .alias("spread_bps")
        )
    else:
        exprs.append(pl.lit(None, dtype=pl.Float64).alias("spread_bps"))

    if "turnover24h" not in out.columns:
        exprs.append(pl.lit(None, dtype=pl.Float64).alias("turnover24h"))

    return out.with_columns(exprs)


def add_chart_indicators(df: pl.DataFrame) -> pl.DataFrame:
    """Egységes indikátor-készlet a Dash chartokhoz (drift-mentes paraméterekkel)."""
    out = add_smoothed_ha(
        df,
        length=SHA_LEN,
        atr_len=SHA_ATR_LEN,
        atr_mult=SHA_ATR_MULT,
        min_buffer_pct=SHA_MIN_BUFFER_PCT,
    )
    out = add_sma(out, length=SMA_LEN, out_col="sma50")
    out = add_ema(out, length=EMA_LEN, out_col="ema50")
    out = add_bollinger(out, length=BB_LEN, std_mult=BB_STD)
    out = add_donchian(out, length=DC_LEN, shift_bars=0, prefix="dc")
    out = add_vwap(out)
    return out


# --- Chart payload és adatlekérő kliens ---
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

