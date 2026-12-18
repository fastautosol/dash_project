# 2026.12.18 — Shared Polars Technical Indicators & SHA50 ATR Bands
from __future__ import annotations

import math

import polars as pl

SHA_LEN = 50       # Smoothed Heikin Ashi EMA length
SHA_ATR_LEN = 50   # Wilder ATR length for SHA50 breakout band
SHA_ATR_MULT = 0.7 # Fixed ATR multiplier (k)

IND_COLS = [
    "sma50", "ema50",
    "bb_upper", "bb_middle", "bb_lower",
    "dc_upper", "dc_middle", "dc_lower",
    "vwap", "sha_band_bull", "sha_band_bear",
]


def empty_chart_payload() -> dict:
    return {"candles": [], "indicators": [], "sha50": [], "oi": []}


def to_utc_ts_expr(df: pl.DataFrame) -> pl.Expr:
    ts_dtype = df.schema["timestamp"]
    col = pl.col("timestamp")
    if getattr(ts_dtype, "time_zone", None) is None:
        return col.dt.replace_time_zone("UTC")
    return col.dt.convert_time_zone("UTC")


def add_smoothed_ha(
    df: pl.DataFrame,
    length: int = SHA_LEN,
    atr_len: int = SHA_ATR_LEN,
    atr_mult: float = SHA_ATR_MULT,
) -> pl.DataFrame:
    """Smoothed Heikin Ashi (EMA OHLC -> HA) + egyoldali ATR breakout sáv."""
    sm = df.select(
        *[pl.col(c).ewm_mean(span=length, adjust=False).alias(c) for c in ("open", "high", "low", "close")]
    )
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

    ha_o: list[float] = []
    ha_h: list[float] = []
    ha_l: list[float] = []
    ha_c: list[float] = []
    band_bull: list[float | None] = []
    band_bear: list[float | None] = []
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


def process_symbol_candles_polars(df_symbol_pl: pl.DataFrame, max_candles: int = 150) -> dict:
    if df_symbol_pl.height == 0:
        return empty_chart_payload()

    ts_utc = to_utc_ts_expr(df_symbol_pl)
    cols = set(df_symbol_pl.columns)
    has_oi = "oi" in cols and "oi_value" in cols
    cast_cols = [c for c in ("open", "high", "low", "close", "volume", "oi", "oi_value", "funding") if c in cols]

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
        .with_columns(pl.col(IND_COLS).fill_nan(None))
        .tail(max_candles)
    )

    candles = (
        processed.drop_nulls(subset=["time", "open", "high", "low", "close"])
        .select(["time", "open", "high", "low", "close"])
        .to_dicts()
    )
    indicators = processed.select(["time", *IND_COLS]).to_dicts()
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
