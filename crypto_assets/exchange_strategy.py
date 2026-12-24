# 2026.12.24  12.00 — Tiszta Polars indikátorok, szűrők és vektorizált stratégia-registry
from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any, Callable

import polars as pl

SHA_LEN = 50
SHA_ATR_LEN = 50
SHA_ATR_MULT = 0.7
SHA_MIN_BUFFER_PCT = 0.0

EMA_LEN = 50
SMA_LEN = 50
BB_LEN = 50
BB_STD = 2.0
DC_LEN = 50

CHART_IND_COLS = [
    "sma50",
    "ema50",
    "bb_upper",
    "bb_middle",
    "bb_lower",
    "dc_upper",
    "dc_middle",
    "dc_lower",
    "vwap",
    "sha_band_bull",
    "sha_band_bear",
]

DEFAULT_ACTIVE_STRATEGIES: tuple[str, ...] = ("sha50_band_flip",)


def _opt_float(val: Any) -> float | None:
    if val is None:
        return None
    f = float(val)
    return f if math.isfinite(f) else None


def _fmt_opt(val: float | None, spec: str = ".2f", suffix: str = "") -> str:
    if val is None or not math.isfinite(val):
        return "—"
    return f"{val:{spec}}{suffix}"


def _fmt_pct_ratio(val: float | None) -> str:
    if val is None or not math.isfinite(val):
        return "—"
    return f"{val * 100:.0f}%"


def _no_recent_expr(flag_bool: pl.Expr, lookback: int) -> pl.Expr:
    """True, ha az előző `lookback` gyertya egyikén sem volt True (Polars-verziófüggetlen)."""
    if lookback <= 0:
        return pl.lit(True)
    flag_i = flag_bool.fill_null(False).cast(pl.Int64)
    cs = flag_i.cum_sum()
    return (cs.shift(1).fill_null(0) - cs.shift(lookback + 1).fill_null(0)) == 0


# --- Konfigok és szerződések ---
@dataclass(frozen=True)
class FilterConfig:
    min_turnover_24h: float | None = 1_500_000.0
    max_spread_bps: float | None = 10.0
    max_stale_minutes: int | None = 15

    min_vol_ratio_1h: float | None = None
    min_vol_ratio_4h: float | None = None
    min_body_atr: float | None = None
    min_body_ratio: float | None = None
    min_clv: float | None = None
    require_ema50: bool = False
    clean_lookback: int = 0


EvaluatorFn = Callable[[pl.DataFrame, "StrategySpec", int, bool], list[dict[str, Any]]]
MetaFmtFn = Callable[[float, dict[str, Any], Callable[[float | None], str]], str]


@dataclass(frozen=True)
class StrategySpec:
    id: str
    label: str
    params: dict[str, Any]
    filters: FilterConfig
    min_bars_fn: Callable[["StrategySpec", int], int]
    evaluator: EvaluatorFn
    cooldown_sec: int = 1800
    opposite_cooldown_sec: int = 900
    format_extra: MetaFmtFn | None = None

    def min_bars(self, candle_minutes: int) -> int:
        return int(self.min_bars_fn(self, candle_minutes))


# --- Normalizálás és indikátorok ---
def normalize_ohlcv(
    df: pl.DataFrame,
    extra_float_cols: tuple[str, ...] = (),
) -> pl.DataFrame:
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
        .unique(subset=["time"], keep="last", maintain_order=True)
    )


def add_atr(df: pl.DataFrame, length: int = SHA_ATR_LEN, out_col: str = "atr") -> pl.DataFrame:
    prev_close = pl.col("close").shift(1)
    tr = pl.max_horizontal(
        pl.col("high") - pl.col("low"),
        (pl.col("high") - prev_close).abs(),
        (pl.col("low") - prev_close).abs(),
    )
    return df.with_columns(tr.ewm_mean(alpha=1.0 / length, adjust=False).alias(out_col))


def add_sma(
    df: pl.DataFrame,
    length: int = SMA_LEN,
    source_col: str = "close",
    out_col: str | None = None,
) -> pl.DataFrame:
    return df.with_columns(
        pl.col(source_col).rolling_mean(window_size=length).alias(out_col or f"sma{length}")
    )


def add_ema(
    df: pl.DataFrame,
    length: int = EMA_LEN,
    source_col: str = "close",
    out_col: str | None = None,
) -> pl.DataFrame:
    return df.with_columns(
        pl.col(source_col).ewm_mean(span=length, adjust=False).alias(out_col or f"ema{length}")
    )


def add_bollinger(
    df: pl.DataFrame,
    length: int = BB_LEN,
    std_mult: float = BB_STD,
    source_col: str = "close",
) -> pl.DataFrame:
    mid = pl.col(source_col).rolling_mean(window_size=length)
    std = pl.col(source_col).rolling_std(window_size=length, ddof=0)
    return (
        df.with_columns(
            mid.alias("bb_middle"),
            (mid + std_mult * std).alias("bb_upper"),
            (mid - std_mult * std).alias("bb_lower"),
            std.alias("bb_std"),
        )
        .with_columns(
            pl.when(pl.col("bb_middle") > 0)
            .then((pl.col("bb_upper") - pl.col("bb_lower")) / pl.col("bb_middle"))
            .otherwise(None)
            .alias("bb_width"),
            pl.when((pl.col("bb_upper") - pl.col("bb_lower")) > 0)
            .then((pl.col(source_col) - pl.col("bb_lower")) / (pl.col("bb_upper") - pl.col("bb_lower")))
            .otherwise(None)
            .alias("bb_pct_b"),
        )
    )


def add_donchian(
    df: pl.DataFrame,
    length: int = DC_LEN,
    shift_bars: int = 0,
    prefix: str = "dc",
) -> pl.DataFrame:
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


# --- Szűrő-építő ---
def build_filter_expr(filters: FilterConfig, side: str) -> pl.Expr:
    cond = pl.lit(True)

    def _and(expr: pl.Expr) -> None:
        nonlocal cond
        cond = cond & expr.fill_null(False)

    if filters.min_turnover_24h is not None:
        _and(pl.col("turnover24h").is_finite() & (pl.col("turnover24h") >= float(filters.min_turnover_24h)))
    if filters.max_spread_bps is not None:
        _and(
            pl.col("spread_bps").is_finite()
            & (pl.col("spread_bps") >= 0.0)
            & (pl.col("spread_bps") <= float(filters.max_spread_bps))
        )
    if filters.min_vol_ratio_1h is not None:
        _and(pl.col("vol_ratio").is_finite() & (pl.col("vol_ratio") >= float(filters.min_vol_ratio_1h)))
    if filters.min_vol_ratio_4h is not None:
        _and(pl.col("vol_ratio_4h").is_finite() & (pl.col("vol_ratio_4h") >= float(filters.min_vol_ratio_4h)))
    if filters.min_body_atr is not None:
        _and(pl.col("body_atr").is_finite() & (pl.col("body_atr") >= float(filters.min_body_atr)))
    if filters.min_body_ratio is not None:
        _and(pl.col("body_ratio").is_finite() & (pl.col("body_ratio") >= float(filters.min_body_ratio)))
    if filters.min_clv is not None:
        clv_expr = pl.col("clv") if side == "LONG" else (1.0 - pl.col("clv"))
        _and(pl.col("clv").is_finite() & (clv_expr >= float(filters.min_clv)))
    if filters.require_ema50:
        ema_cmp = (pl.col("close") > pl.col("ema50")) if side == "LONG" else (pl.col("close") < pl.col("ema50"))
        _and(pl.col("ema50").is_finite() & ema_cmp)

    return cond


def _collect_signals(
    sig_df: pl.DataFrame,
    spec: StrategySpec,
    meta_fn: Callable[[dict[str, Any]], dict[str, Any]],
) -> list[dict[str, Any]]:
    if sig_df.height == 0:
        return []

    out: list[dict[str, Any]] = []
    for r in sig_df.to_dicts():
        out.append({
            "strategy_id": spec.id,
            "side": r["side"],
            "bar_time": int(r["time"]),
            "close": float(r["close"]),
            "trigger_level": float(r["trigger_level"]),
            "vol_ratio": _opt_float(r.get("vol_ratio")),
            "vol_ratio_4h": _opt_float(r.get("vol_ratio_4h")),
            "body_atr": _opt_float(r.get("body_atr")),
            "body_ratio": _opt_float(r.get("body_ratio")),
            "clv": _opt_float(r.get("clv")),
            "spread_bps": _opt_float(r.get("spread_bps")),
            "turnover24h": _opt_float(r.get("turnover24h")),
            "meta": meta_fn(r),
        })
    return out


# --- Stratégiák ---
def _sha50_min_bars(spec: StrategySpec, candle_minutes: int) -> int:
    atr_len = int(spec.params.get("atr_len", SHA_ATR_LEN))
    vol_win_4h = max(1, 240 // candle_minutes)
    return max(atr_len * 2, vol_win_4h + 2)


def eval_sha50_band_flip(
    df: pl.DataFrame,
    spec: StrategySpec,
    candle_minutes: int,
    last_only: bool = True,
) -> list[dict[str, Any]]:
    sha_len = int(spec.params.get("sha_len", SHA_LEN))
    atr_len = int(spec.params.get("atr_len", SHA_ATR_LEN))
    atr_mult = float(spec.params.get("atr_mult", SHA_ATR_MULT))
    min_buffer_pct = float(spec.params.get("min_buffer_pct", SHA_MIN_BUFFER_PCT))
    ema_len = int(spec.params.get("ema_len", EMA_LEN))
    lookback = max(0, int(spec.filters.clean_lookback))

    # Olcsó vektorizált előfeltétel: éles módban átugorja a Python HA ciklust, ha az utolsó sor kiesik
    base = add_atr(df, length=atr_len, out_col="sha_atr")
    base = add_ema(base, length=ema_len, out_col="ema50")
    base = add_bar_metrics(base, candle_minutes=candle_minutes, atr_col="sha_atr", atr_len=atr_len)

    if last_only:
        pre_ok = base.tail(1).filter(
            (build_filter_expr(spec.filters, "LONG") & (pl.col("close") > pl.col("open")))
            | (build_filter_expr(spec.filters, "SHORT") & (pl.col("close") < pl.col("open")))
        )
        if pre_ok.height == 0:
            return []

    calc = add_smoothed_ha(
        base,
        length=sha_len,
        atr_len=atr_len,
        atr_mult=atr_mult,
        min_buffer_pct=min_buffer_pct,
    )

    bull_now = pl.col("sha_band_bull").is_finite()
    bear_now = pl.col("sha_band_bear").is_finite()
    bands_ok = (
        pl.col("sha_high").is_finite()
        & pl.col("sha_low").is_finite()
        & pl.col("sha_buffer").is_finite()
    )

    long_cond = (
        pl.col("sha_band_bear").shift(1).is_finite()
        & bull_now
        & bands_ok
        & (pl.col("close") > pl.col("open"))
        & _no_recent_expr(bull_now, lookback)
        & build_filter_expr(spec.filters, "LONG")
    )
    short_cond = (
        pl.col("sha_band_bull").shift(1).is_finite()
        & bear_now
        & bands_ok
        & (pl.col("close") < pl.col("open"))
        & _no_recent_expr(bear_now, lookback)
        & build_filter_expr(spec.filters, "SHORT")
    )

    annotated = calc.with_columns(
        pl.when(long_cond)
        .then(pl.lit("LONG"))
        .when(short_cond)
        .then(pl.lit("SHORT"))
        .otherwise(None)
        .alias("side")
    ).with_columns(
        pl.when(pl.col("side") == "LONG")
        .then(pl.col("sha_high"))
        .otherwise(pl.col("sha_low"))
        .alias("trigger_level")
    )

    target = annotated.tail(1) if last_only else annotated
    sig_df = target.filter(pl.col("side").is_not_null())
    return _collect_signals(
        sig_df,
        spec,
        lambda r: {
            "sha_len": sha_len,
            "atr_len": atr_len,
            "atr": _opt_float(r.get("sha_atr")),
            "buffer": _opt_float(r.get("sha_buffer")),
        },
    )


def _format_sha50_extra(trigger_level: float, meta: dict[str, Any], price_fmt: Callable[[float | None], str]) -> str:
    sha_len = meta.get("sha_len", SHA_LEN)
    return f"SHA{sha_len}: {price_fmt(trigger_level)} | Buf: {price_fmt(meta.get('buffer'))}"


def _donchian_min_bars(spec: StrategySpec, candle_minutes: int) -> int:
    dc_len = int(spec.params.get("dc_len", DC_LEN))
    atr_len = int(spec.params.get("atr_len", SHA_ATR_LEN))
    vol_win_4h = max(1, 240 // candle_minutes)
    return max(dc_len + 2, atr_len * 2, vol_win_4h + 2)


def eval_donchian_breakout(
    df: pl.DataFrame,
    spec: StrategySpec,
    candle_minutes: int,
    last_only: bool = True,
) -> list[dict[str, Any]]:
    dc_len = int(spec.params.get("dc_len", DC_LEN))
    atr_len = int(spec.params.get("atr_len", SHA_ATR_LEN))
    ema_len = int(spec.params.get("ema_len", EMA_LEN))
    lookback = max(0, int(spec.filters.clean_lookback))

    calc = add_donchian(df, length=dc_len, shift_bars=1, prefix="dc_brk")
    calc = add_atr(calc, length=atr_len, out_col="atr")
    calc = add_ema(calc, length=ema_len, out_col="ema50")
    calc = add_bar_metrics(calc, candle_minutes=candle_minutes, atr_col="atr", atr_len=atr_len)

    above = pl.col("close") > pl.col("dc_brk_upper")
    below = pl.col("close") < pl.col("dc_brk_lower")
    prev_upper = pl.col("dc_brk_upper").shift(1)
    prev_lower = pl.col("dc_brk_lower").shift(1)
    prev_close = pl.col("close").shift(1)

    long_cond = (
        pl.col("dc_brk_upper").is_finite()
        & prev_upper.is_finite()
        & above
        & (prev_close <= prev_upper)
        & (pl.col("close") > pl.col("open"))
        & _no_recent_expr(above, lookback)
        & build_filter_expr(spec.filters, "LONG")
    )
    short_cond = (
        pl.col("dc_brk_lower").is_finite()
        & prev_lower.is_finite()
        & below
        & (prev_close >= prev_lower)
        & (pl.col("close") < pl.col("open"))
        & _no_recent_expr(below, lookback)
        & build_filter_expr(spec.filters, "SHORT")
    )

    annotated = calc.with_columns(
        pl.when(long_cond)
        .then(pl.lit("LONG"))
        .when(short_cond)
        .then(pl.lit("SHORT"))
        .otherwise(None)
        .alias("side")
    ).with_columns(
        pl.when(pl.col("side") == "LONG")
        .then(pl.col("dc_brk_upper"))
        .otherwise(pl.col("dc_brk_lower"))
        .alias("trigger_level")
    )

    target = annotated.tail(1) if last_only else annotated
    sig_df = target.filter(pl.col("side").is_not_null())
    return _collect_signals(
        sig_df,
        spec,
        lambda r: {
            "dc_len": dc_len,
            "atr_len": atr_len,
            "atr": _opt_float(r.get("atr")),
            "dc_upper": _opt_float(r.get("dc_brk_upper")),
            "dc_lower": _opt_float(r.get("dc_brk_lower")),
        },
    )


def _format_donchian_extra(trigger_level: float, meta: dict[str, Any], price_fmt: Callable[[float | None], str]) -> str:
    return f"DC{meta.get('dc_len', DC_LEN)}: {price_fmt(trigger_level)}"


def _bb_min_bars(spec: StrategySpec, candle_minutes: int) -> int:
    bb_len = int(spec.params.get("bb_len", BB_LEN))
    atr_len = int(spec.params.get("atr_len", SHA_ATR_LEN))
    vol_win_4h = max(1, 240 // candle_minutes)
    return max(bb_len + 2, atr_len, vol_win_4h + 2)


def eval_bb_reversion(
    df: pl.DataFrame,
    spec: StrategySpec,
    candle_minutes: int,
    last_only: bool = True,
) -> list[dict[str, Any]]:
    bb_len = int(spec.params.get("bb_len", BB_LEN))
    bb_std = float(spec.params.get("bb_std", BB_STD))
    atr_len = int(spec.params.get("atr_len", SHA_ATR_LEN))
    min_bb_width = float(spec.params.get("min_bb_width", 0.01))
    lookback = max(0, int(spec.filters.clean_lookback))

    calc = add_bollinger(df, length=bb_len, std_mult=bb_std)
    calc = add_atr(calc, length=atr_len, out_col="atr")
    calc = add_bar_metrics(calc, candle_minutes=candle_minutes, atr_col="atr", atr_len=atr_len)

    prev_close = pl.col("close").shift(1)
    prev_lower = pl.col("bb_lower").shift(1)
    prev_upper = pl.col("bb_upper").shift(1)
    width_ok = pl.col("bb_width").is_finite() & (pl.col("bb_width") >= min_bb_width)

    reclaim_long = prev_lower.is_finite() & (prev_close < prev_lower) & (pl.col("close") >= pl.col("bb_lower"))
    reclaim_short = prev_upper.is_finite() & (prev_close > prev_upper) & (pl.col("close") <= pl.col("bb_upper"))

    long_cond = (
        pl.col("bb_lower").is_finite()
        & width_ok
        & reclaim_long
        & (pl.col("close") > pl.col("open"))
        & _no_recent_expr(reclaim_long, lookback)
        & build_filter_expr(spec.filters, "LONG")
    )
    short_cond = (
        pl.col("bb_upper").is_finite()
        & width_ok
        & reclaim_short
        & (pl.col("close") < pl.col("open"))
        & _no_recent_expr(reclaim_short, lookback)
        & build_filter_expr(spec.filters, "SHORT")
    )

    annotated = calc.with_columns(
        pl.when(long_cond)
        .then(pl.lit("LONG"))
        .when(short_cond)
        .then(pl.lit("SHORT"))
        .otherwise(None)
        .alias("side")
    ).with_columns(
        pl.when(pl.col("side") == "LONG")
        .then(pl.col("bb_lower"))
        .otherwise(pl.col("bb_upper"))
        .alias("trigger_level")
    )

    target = annotated.tail(1) if last_only else annotated
    sig_df = target.filter(pl.col("side").is_not_null())
    return _collect_signals(
        sig_df,
        spec,
        lambda r: {
            "bb_len": bb_len,
            "bb_std": bb_std,
            "atr_len": atr_len,
            "atr": _opt_float(r.get("atr")),
            "bb_middle": _opt_float(r.get("bb_middle")),
            "bb_width": _opt_float(r.get("bb_width")),
            "bb_pct_b": _opt_float(r.get("bb_pct_b")),
        },
    )


def _format_bb_extra(trigger_level: float, meta: dict[str, Any], price_fmt: Callable[[float | None], str]) -> str:
    width_pct = meta.get("bb_width")
    w_str = f"{width_pct * 100:.2f}%" if width_pct is not None else "—"
    return f"BB{meta.get('bb_len', BB_LEN)}: {price_fmt(trigger_level)} | W: {w_str}"


# --- Registry, kiértékelő és üzenetformázó ---
STRATEGIES: dict[str, StrategySpec] = {
    "sha50_band_flip": StrategySpec(
        id="sha50_band_flip",
        label="IMPULSE",
        params={
            "sha_len": SHA_LEN,
            "atr_len": SHA_ATR_LEN,
            "atr_mult": SHA_ATR_MULT,
            "min_buffer_pct": SHA_MIN_BUFFER_PCT,
            "ema_len": EMA_LEN,
        },
        filters=FilterConfig(
            min_turnover_24h=1_500_000.0,
            max_spread_bps=10.0,
            max_stale_minutes=15,
            min_vol_ratio_1h=2.5,
            min_vol_ratio_4h=2.0,
            min_body_atr=0.85,
            min_body_ratio=0.55,
            min_clv=0.70,
            require_ema50=True,
            clean_lookback=4,
        ),
        min_bars_fn=_sha50_min_bars,
        evaluator=eval_sha50_band_flip,
        cooldown_sec=1800,
        opposite_cooldown_sec=900,
        format_extra=_format_sha50_extra,
    ),
    "donchian_breakout": StrategySpec(
        id="donchian_breakout",
        label="DONCHIAN",
        params={
            "dc_len": DC_LEN,
            "atr_len": SHA_ATR_LEN,
            "ema_len": EMA_LEN,
        },
        filters=FilterConfig(
            min_turnover_24h=1_500_000.0,
            max_spread_bps=10.0,
            max_stale_minutes=15,
            min_vol_ratio_1h=1.8,
            min_vol_ratio_4h=1.5,
            min_body_atr=0.60,
            min_body_ratio=0.50,
            min_clv=0.65,
            require_ema50=True,
            clean_lookback=4,
        ),
        min_bars_fn=_donchian_min_bars,
        evaluator=eval_donchian_breakout,
        cooldown_sec=1800,
        opposite_cooldown_sec=900,
        format_extra=_format_donchian_extra,
    ),
    "bb_reversion": StrategySpec(
        id="bb_reversion",
        label="BB REV",
        params={
            "bb_len": BB_LEN,
            "bb_std": BB_STD,
            "atr_len": SHA_ATR_LEN,
            "min_bb_width": 0.01,
        },
        filters=FilterConfig(
            min_turnover_24h=1_500_000.0,
            max_spread_bps=10.0,
            max_stale_minutes=15,
            min_vol_ratio_1h=None,
            min_vol_ratio_4h=None,
            min_body_atr=None,
            min_body_ratio=0.40,
            min_clv=None,
            require_ema50=False,
            clean_lookback=0,
        ),
        min_bars_fn=_bb_min_bars,
        evaluator=eval_bb_reversion,
        cooldown_sec=1800,
        opposite_cooldown_sec=900,
        format_extra=_format_bb_extra,
    ),
}


def resolve_strategies(strategy_ids: tuple[str, ...] | list[str]) -> list[StrategySpec]:
    resolved: list[StrategySpec] = []
    for sid in dict.fromkeys(strategy_ids):
        if sid not in STRATEGIES:
            raise ValueError(f"Unknown strategy id: {sid!r}. Available: {sorted(STRATEGIES)}")
        resolved.append(STRATEGIES[sid])
    return resolved


def evaluate_strategies(
    df_norm: pl.DataFrame,
    specs: list[StrategySpec],
    candle_minutes: int,
    last_only: bool = True,
) -> list[dict[str, Any]]:
    """Normalizált OHLCV DataFrame-en lefuttatja a megadott stratégiákat (live + offline paritás)."""
    signals: list[dict[str, Any]] = []
    for spec in specs:
        if df_norm.height < spec.min_bars(candle_minutes):
            continue
        signals.extend(spec.evaluator(df_norm, spec, candle_minutes, last_only))
    return signals


def format_signal_message(
    sig: dict[str, Any],
    spec: StrategySpec,
    exchange_label: str,
    symbol: str,
    timeframe: str,
    time_cet: str,
    price_fmt: Callable[[float | None], str] = lambda v: _fmt_opt(v, ".4f"),
    vol_fmt: Callable[[float | None], str] = lambda v: _fmt_opt(v, ".0f"),
) -> str:
    side = sig["side"]
    icon = "🟢" if side == "LONG" else "🔴"
    meta = sig.get("meta") or {}
    atr_len = meta.get("atr_len", SHA_ATR_LEN)

    extra = (
        spec.format_extra(sig["trigger_level"], meta, price_fmt)
        if spec.format_extra
        else f"Ref: {price_fmt(sig['trigger_level'])}"
    )

    return (
        f"{icon} {exchange_label} {timeframe} {side} {spec.label} | {symbol}\n"
        f"Price: {price_fmt(sig['close'])} ({extra})\n"
        f"Body: {_fmt_opt(sig.get('body_atr'), '.2f', 'x')} ATR{atr_len} "
        f"({_fmt_pct_ratio(sig.get('body_ratio'))} | CLV {_fmt_pct_ratio(sig.get('clv'))})\n"
        f"Vol: {_fmt_opt(sig.get('vol_ratio'), '.2f', 'x')} (1h) / {_fmt_opt(sig.get('vol_ratio_4h'), '.2f', 'x')} (4h) "
        f"| Spread: {_fmt_opt(sig.get('spread_bps'), '.1f', ' bps')} | 24h: {vol_fmt(sig.get('turnover24h'))}\n"
        f"Time (CET): {time_cet}"
    )
