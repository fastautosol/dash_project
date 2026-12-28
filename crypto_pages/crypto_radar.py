from __future__ import annotations

import os
import re
from functools import lru_cache
from typing import Any
import dash
import plotly.graph_objects as go
import polars as pl
from dash import Input, Output, dcc, html
from plotly.subplots import make_subplots
from sqlalchemy import create_engine, text

dash.register_page(__name__, path="/radar", order=0, name="Crypto Radar", title="Crypto Radar")

# ---------------------------------------------------------------------------
# Konfiguráció (igazítsd a saját DDL-hez / útvonalakhoz, ha eltér)
# ---------------------------------------------------------------------------
DB_URL = os.getenv("DB_URL", "postgresql://postgres:postgres@localhost:5432/postgres")
LOOKBACK_HOURS = 18  # 36h retention alatt marad, elég az EMA50/ATR14/BB20 warmuphoz
REFRESH_INTERVAL_MS = 30_000

EXCHANGE_CFG: dict[str, dict[str, Any]] = {
    "BYB": {
        "schema": "bronze",
        "table": "bybit_candles",
        "tf_min": 3,
    },
    "MEX": {
        "schema": "bronze",
        "table": "mexc_candles",
        "tf_min": 5,
    },
}

# Logikai név -> lehetséges SQL oszlopnevek (az első létezőt választja ki automatikusan)
COL_ALIASES: dict[str, list[str]] = {
    "ts": ["ts", "timestamp", "open_time", "candle_ts"],
    "symbol": ["symbol"],
    "open": ["open"],
    "high": ["high"],
        "low": ["low"],
    "close": ["close"],
    "volume": ["volume"],
    "oi": ["oi", "open_interest"],
    "funding": ["funding", "funding_rate"],
    "mark_price": ["mark_price"],
    "index_price": ["index_price"],
    "bid": ["bid", "bid_price"],
    "ask": ["ask", "ask_price"],
    "high_24h": ["high_24h"],
    "low_24h": ["low_24h"],
    "vwap": ["vwap"],
}

REQUIRED_COLS = ("ts", "symbol", "open", "high", "low", "close", "volume")

# Kattintáskori ugrás a meglévő chart oldalaidra
CHART_LINKS: dict[str, str] = {
    "BYB": "/bybit?symbol={symbol}",
    "MEX": "/mexc?symbol={symbol}",
}

# TradFi/stock szimbólumok kizárása a MEXC crypto radarból
MEXC_EXCLUDE_BASES: set[str] = {
    "XAU", "SILVER", "USOIL", "UKOIL", "SKHYNIXSTOCK", "SNDKSTOCK", "MUSTOCK",
    "MSTRSTOCK", "US30", "CRWVSTOCK", "SAMSUNGSTOCK", "SPCXSTOCK", "NBISSTOCK",
    "DELLSTOCK", "COSTSTOCK", "ASMLSTOCK", "LLYSTOCK", "SPX500", "NAS100",
    "ANTHROPIC", "MRVLSTOCK", "TSMSTOCK", "GESTOCK", "QQQSTOCK",
}

# Dark palette
BG_PAGE = "#0b0f17"
BG_CARD = "#111827"
BORDER = "#1f2937"
TEXT_MAIN = "#e5e7eb"
TEXT_MUTED = "#94a3b8"
COLOR_LONG = "#22c55e"
COLOR_SHORT = "#ef4444"
COLOR_BYB = "#38bdf8"
COLOR_MEX = "#c084fc"

HIGHLIGHT_PALETTE = [
    "#22d3ee", "#facc15", "#4ade80", "#fb7185",
    "#60a5fa", "#fb923c", "#a78bfa", "#34d399",
]

ENGINE = create_engine(DB_URL, pool_pre_ping=True, pool_size=2, max_overflow=2)


# ---------------------------------------------------------------------------
# Segédfüggvények és adatbetöltés
# ---------------------------------------------------------------------------
def canonical_coin(symbol: str) -> str:
    """Egységes bázisnév deduphoz: 'BTC/USDT:USDT' -> 'BTC', '1000PEPE/USDT' -> 'PEPE'."""
    s = symbol.upper().split(":")[0]
    base = s.split("/")[0] if "/" in s else re.sub(r"USDT$", "", s)
    return re.sub(r"^10{2,6}(?=[A-Z]{2,})", "", base)


def short_label(symbol: str, ex: str) -> str:
    base = symbol.upper().split(":")[0].split("/")[0]
    base = re.sub(r"USDT$", "", base)
    return f"{base} · {'B' if ex == 'BYB' else 'M'}"


@lru_cache(maxsize=8)
def _resolve_columns(schema: str, table: str) -> dict[str, str]:
    sql = text(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = :schema AND table_name = :table
        """
    )
    with ENGINE.connect() as conn:
        available = {row[0] for row in conn.execute(sql, {"schema": schema, "table": table})}

    resolved: dict[str, str] = {}
    for logical, candidates in COL_ALIASES.items():
        for col in candidates:
            if col in available:
                resolved[logical] = col
                break
    missing = [c for c in REQUIRED_COLS if c not in resolved]
    if missing:
        raise ValueError(f"{schema}.{table} hiányzó kötelező oszlopok: {missing}")
    return resolved


def _load_exchange_raw(ex: str, hours: int = LOOKBACK_HOURS) -> pl.DataFrame:
    cfg = EXCHANGE_CFG[ex]
    schema, table = cfg["schema"], cfg["table"]
    col_map = _resolve_columns(schema, table)

    select_parts = [f'"{phys}" AS "{logical}"' for logical, phys in col_map.items()]
    ts_phys = col_map["ts"]
    sql = (
        f'SELECT {", ".join(select_parts)} '
        f'FROM "{schema}"."{table}" '
        f'WHERE "{ts_phys}" >= NOW() - make_interval(hours => {int(hours)})'
    )

    with ENGINE.connect() as conn:
        df = pl.read_database(query=text(sql), connection=conn)

    if df.is_empty():
        return df

    # Optional oszlopok pótlása null Float64-gyel az egységes sémához
    for opt in ("oi", "funding", "mark_price", "index_price", "bid", "ask", "high_24h", "low_24h", "vwap"):
        if opt not in df.columns:
            df = df.with_columns(pl.lit(None, dtype=pl.Float64).alias(opt))
        else:
            df = df.with_columns(pl.col(opt).cast(pl.Float64, strict=False))

    # Időbélyeg egységesítése UTC ms-re
    ts_dtype = df.schema["ts"]
    if isinstance(ts_dtype, pl.Datetime):
        if ts_dtype.time_zone is not None:
            df = df.with_columns(pl.col("ts").dt.convert_time_zone("UTC").cast(pl.Datetime("ms", "UTC")))
        else:
            df = df.with_columns(pl.col("ts").dt.replace_time_zone("UTC").cast(pl.Datetime("ms", "UTC")))
    elif ts_dtype.is_numeric():
        df = df.with_columns(pl.from_epoch(pl.col("ts"), time_unit="ms").dt.replace_time_zone("UTC"))

    num_cols = ["open", "high", "low", "close", "volume"]
    df = df.with_columns(
        [pl.col(c).cast(pl.Float64, strict=False) for c in num_cols]
        + [
            pl.lit(ex).alias("ex"),
            pl.col("symbol").cast(pl.String),
        ]
    )
    # MEXC TradFi / Stock kizárása
    if ex == "MEX":
        df = df.filter(
            ~pl.col("symbol").str.to_uppercase().str.contains("STOCK")
            & ~pl.col("symbol").map_elements(canonical_coin, return_dtype=pl.String).is_in(list(MEXC_EXCLUDE_BASES))
        )

    df = df.with_columns(
        pl.col("symbol").map_elements(canonical_coin, return_dtype=pl.String).alias("coin")
    )
    return df.unique(subset=["symbol", "ts"], keep="last").sort(["symbol", "ts"])


def _safe_div(num: pl.Expr, den: pl.Expr, mult: float = 1.0) -> pl.Expr:
    return pl.when(den.is_not_null() & (den > 0) & den.is_finite()).then((num / den) * mult).otherwise(None)


def _compute_indicators(df: pl.DataFrame, tf_min: int) -> pl.DataFrame:
    if df.is_empty():
        return df

    bars_15m = max(1, round(15 / tf_min))
    bars_60m = max(1, round(60 / tf_min))

    df = df.sort(["symbol", "ts"]).with_columns(
        pl.col("close").shift(1).over("symbol").alias("_prev_close"),
        pl.col("close").ewm_mean(span=50, adjust=False).over("symbol").alias("ema50"),
        pl.col("volume").shift(1).rolling_mean(window_size=20).over("symbol").alias("_vol_ma20"),
        pl.col("close").rolling_mean(window_size=20).over("symbol").alias("_bb_mid"),
        pl.col("close").rolling_std(window_size=20).over("symbol").alias("_bb_std"),
        pl.col("close").shift(bars_15m).over("symbol").alias("_close_15m"),
        pl.col("close").shift(bars_60m).over("symbol").alias("_close_60m"),
        pl.col("oi").shift(bars_15m).over("symbol").alias("_oi_15m"),
    )

    df = df.with_columns(
        pl.max_horizontal(
            pl.col("high") - pl.col("low"),
            (pl.col("high") - pl.col("_prev_close")).abs(),
            (pl.col("low") - pl.col("_prev_close")).abs(),
        ).alias("_tr"),
    ).with_columns(
        pl.col("_tr").ewm_mean(alpha=1.0 / 14.0, adjust=False).over("symbol").alias("atr14"),
    )

    mid_quote = (pl.col("bid") + pl.col("ask")) / 2.0
    df = df.with_columns(
        _safe_div(pl.col("close") - pl.col("ema50"), pl.col("atr14")).alias("dist_ema50_atr"),
        _safe_div(pl.col("close") - pl.col("ema50"), pl.col("ema50"), 100.0).alias("dist_ema50_pct"),
        _safe_div(pl.col("close") - pl.col("_prev_close"), pl.col("_prev_close"), 100.0).alias("bar_ret"),
        _safe_div(pl.col("close") - pl.col("_close_15m"), pl.col("_close_15m"), 100.0).alias("r15"),
        _safe_div(pl.col("close") - pl.col("_close_60m"), pl.col("_close_60m"), 100.0).alias("r60"),
        _safe_div(pl.col("volume"), pl.col("_vol_ma20")).alias("vol_ratio"),
        _safe_div(4.0 * pl.col("_bb_std"), pl.col("_bb_mid"), 100.0).alias("bb_width"),
        _safe_div(pl.col("oi") - pl.col("_oi_15m"), pl.col("_oi_15m"), 100.0).alias("oi_chg_15m"),
        _safe_div(pl.col("ask") - pl.col("bid"), mid_quote, 10_000.0).alias("spread_bps"),
        _safe_div(pl.col("mark_price") - pl.col("index_price"), pl.col("index_price"), 10_000.0).alias("basis_bps"),
        _safe_div(pl.col("close") - pl.col("low_24h"), pl.col("high_24h") - pl.col("low_24h"), 100.0).alias("range_24h_pct"),
        pl.lit(tf_min, dtype=pl.Int32).alias("tf_min"),
    )

    df = df.with_columns(
        (pl.col("dist_ema50_atr") - pl.col("dist_ema50_atr").shift(bars_15m).over("symbol")).alias("accel_atr_15m"),
        (pl.col("r15") - (pl.col("r60") - pl.col("r15")) / 3.0).alias("mom_accel"),
    )

    return df.select(
        [
            "ex", "coin", "symbol", "ts", "tf_min", "close", "ema50", "atr14",
            "dist_ema50_atr", "dist_ema50_pct", "accel_atr_15m", "bar_ret",
            "r15", "r60", "mom_accel", "vol_ratio", "bb_width",
            "oi_chg_15m", "funding", "spread_bps", "basis_bps", "range_24h_pct",
        ]
    )


def load_radar_universe(max_spread_bps: float | None) -> tuple[pl.DataFrame, dict[str, Any]]:
    frames: list[pl.DataFrame] = []
    bybit_coins: set[str] = set()
    dedup_count = 0

    # 1) Bybit (elsődleges forrás)
    try:
        byb_raw = _load_exchange_raw("BYB")
        if not byb_raw.is_empty():
            bybit_coins = set(byb_raw["coin"].unique().to_list())
            frames.append(_compute_indicators(byb_raw, EXCHANGE_CFG["BYB"]["tf_min"]))
    except Exception as exc:
        print(f"[RADAR] Bybit load error: {exc}")

    # 2) MEXC (csak ami nincs meg Bybiten)
    try:
        mex_raw = _load_exchange_raw("MEX")
        if not mex_raw.is_empty():
            mex_coins_before = set(mex_raw["coin"].unique().to_list())
            overlap = mex_coins_before & bybit_coins
            dedup_count = len(overlap)
            if overlap:
                mex_raw = mex_raw.filter(~pl.col("coin").is_in(list(overlap)))
            if not mex_raw.is_empty():
                frames.append(_compute_indicators(mex_raw, EXCHANGE_CFG["MEX"]["tf_min"]))
    except Exception as exc:
        print(f"[RADAR] MEXC load error: {exc}")

    if not frames:
        return pl.DataFrame(), {"dedup": 0, "btc_r15": None, "btc_r60": None}

    full = pl.concat(frames, how="vertical")

    # Relatív BTC viszonyítás (lehetőleg Bybit BTC)
    latest_all = full.group_by(["ex", "symbol"]).last()
    btc_rows = latest_all.filter((pl.col("coin") == "BTC") & (pl.col("ex") == "BYB"))
    if btc_rows.is_empty():
        btc_rows = latest_all.filter(pl.col("coin") == "BTC")
    btc_r15 = float(btc_rows["r15"][0]) if (not btc_rows.is_empty() and btc_rows["r15"][0] is not None) else None
    btc_r60 = float(btc_rows["r60"][0]) if (not btc_rows.is_empty() and btc_rows["r60"][0] is not None) else None

    if btc_r15 is not None:
        full = full.with_columns((pl.col("r15") - btc_r15).alias("rel_btc_15m"))
    else:
        full = full.with_columns(pl.lit(None, dtype=pl.Float64).alias("rel_btc_15m"))

    # Spread szűrés (ahol van spread_bps adat)
    if max_spread_bps is not None:
        keep_syms = (
            latest_all.filter(pl.col("spread_bps").is_null() | (pl.col("spread_bps") <= max_spread_bps))
            .select(["ex", "symbol"])
        )
        full = full.join(keep_syms, on=["ex", "symbol"], how="inner")

    return full, {"dedup": dedup_count, "btc_r15": btc_r15, "btc_r60": btc_r60}


def build_snapshot(full: pl.DataFrame) -> pl.DataFrame:
    if full.is_empty():
        return pl.DataFrame()

    snap = (
        full.sort(["ex", "symbol", "ts"])
        .group_by(["ex", "symbol"])
        .agg(
            pl.col("coin").last(),
            pl.col("ts").last(),
            pl.col("tf_min").last(),
            pl.col("close").last(),
            pl.col("dist_ema50_atr").last(),
            pl.col("dist_ema50_pct").last(),
            pl.col("accel_atr_15m").last(),
            pl.col("r15").last(),
            pl.col("r60").last(),
            pl.col("rel_btc_15m").last(),
            pl.col("vol_ratio").last(),
            pl.col("bb_width").last(),
            pl.col("oi_chg_15m").last(),
            pl.col("funding").last(),
            pl.col("spread_bps").last(),
            pl.col("basis_bps").last(),
            pl.col("range_24h_pct").last(),
            pl.col("bar_ret").tail(6).alias("recent_rets"),
        )
    )

    # Korai mozgás pontszám + iránybesorolás
    prox = (1.0 - (pl.col("dist_ema50_atr").abs() / 2.5)).clip(0.0, 1.0) * 40.0
    accel = (pl.col("accel_atr_15m").abs() / 1.5).clip(0.0, 1.0) * 30.0
    vol_sc = ((pl.col("vol_ratio").fill_null(0.0) - 0.8) / 2.5).clip(0.0, 1.0) * 20.0
    oi_bonus = pl.when(pl.col("oi_chg_15m").fill_null(0.0) > 0.2).then(10.0).otherwise(0.0)

    snap = snap.with_columns(
        (prox.fill_null(0.0) + accel.fill_null(0.0) + vol_sc + oi_bonus).alias("early_score"),
        pl.when(pl.col("accel_atr_15m").fill_null(0.0) >= 0.0).then(pl.lit("long")).otherwise(pl.lit("short")).alias("side"),
        (
            (pl.col("r15").fill_null(0.0) > 0.2)
            & (pl.col("oi_chg_15m").fill_null(0.0) > 0.1)
        ).alias("price_oi_up"),
    ).sort("early_score", descending=True)

    return snap


# ---------------------------------------------------------------------------
# Formázás és ábrák
# ---------------------------------------------------------------------------
def _fmt(val: float | None, fmt: str = ".2f", suffix: str = "") -> str:
    if val is None or val != val:
        return "—"
    return f"{val:{fmt}}{suffix}"


def _ret_cell_color(ret: float | None) -> str:
    if ret is None or ret != ret:
        return "#334155"
    if ret >= 1.0:
        return "#16a34a"
    if ret >= 0.25:
        return "#15803d"
    if ret <= -1.0:
        return "#dc2626"
    if ret <= -0.25:
        return "#991b1b"
    return "#475569"


def _build_scatter_fig(
    full: pl.DataFrame,
    snap: pl.DataFrame,
    horizon_min: int,
    y_mode: str,
) -> go.Figure:
    fig = go.Figure()
    y_col = "r15" if y_mode == "r15" else "accel_atr_15m"
    y_title = "15m hozam (%)" if y_mode == "r15" else "EMA50 gyorsulás 15m (ΔATR)"

    top_keys = set(zip(snap.head(18)["ex"].to_list(), snap.head(18)["symbol"].to_list()))

    # Relatív idő alapján vágott csóva-adat
    latest_ts = full.group_by(["ex", "symbol"]).agg(pl.col("ts").max().alias("_max_ts"))
    hist = (
        full.join(latest_ts, on=["ex", "symbol"], how="inner")
        .with_columns(((pl.col("ts") - pl.col("_max_ts")).dt.total_seconds() / 60.0).alias("min_ago"))
        .filter(pl.col("min_ago") >= -horizon_min)
        .sort(["ex", "symbol", "ts"])
    )

    bg_x: list[float | None] = []
    bg_y: list[float | None] = []
    hi_x: list[float | None] = []
    hi_y: list[float | None] = []

    for (ex, sym), g in hist.group_by(["ex", "symbol"], maintain_order=True):
        xs = g["dist_ema50_atr"].to_list()
        ys = g[y_col].to_list()
        pts = [(x, y) for x, y in zip(xs, ys) if x is not None and y is not None]
        if len(pts) < 2:
            continue
        tx, ty = zip(*pts)
        if (ex, sym) in top_keys:
            hi_x.extend([*tx, None])
            hi_y.extend([*ty, None])
        else:
            bg_x.extend([*tx, None])
            bg_y.extend([*ty, None])

    if bg_x:
        fig.add_trace(
            go.Scatter(
                x=bg_x, y=bg_y, mode="lines",
                line=dict(color="rgba(148, 163, 184, 0.16)", width=1),
                hoverinfo="skip", showlegend=False,
            )
        )
    if hi_x:
        fig.add_trace(
            go.Scatter(
                x=hi_x, y=hi_y, mode="lines",
                line=dict(color="rgba(226, 232, 240, 0.55)", width=1.6),
                hoverinfo="skip", showlegend=False,
            )
        )

    # Aktuális pontok két trace-ben: ● Bybit, ◆ MEXC
    for ex, marker_sym, legend_name in (("BYB", "circle", "BYB (●)"), ("MEX", "diamond", "MEX (◆)")):
        sub = snap.filter(pl.col("ex") == ex)
        if sub.is_empty():
            continue
        rows = list(sub.iter_rows(named=True))
        xs, ys, sizes, colors, texts, cdata = [], [], [], [], [], []
        for r in rows:
            x, y = r["dist_ema50_atr"], r[y_col]
            if x is None or y is None:
                continue
            vr = r["vol_ratio"] if r["vol_ratio"] is not None else 1.0
            vr_c = max(0.4, min(4.0, vr))
            oi = r["oi_chg_15m"]
            lbl = short_label(r["symbol"], ex)
            xs.append(x)
            ys.append(y)
            sizes.append(7.5 + (vr_c - 0.4) * 5.0)
            colors.append(oi if oi is not None else 0.0)
            texts.append(lbl if (ex, r["symbol"]) in top_keys else "")
            cdata.append((
                lbl,
                ex,
                _fmt(r["r15"], "+.2f", "%"),
                _fmt(r["oi_chg_15m"], "+.2f", "%"),
                _fmt(r["vol_ratio"], ".2f", "x"),
                _fmt(r["funding"] * 100 if r["funding"] is not None else None, "+.4f", "%"),
                _fmt(r["rel_btc_15m"], "+.2f", "%"),
                _fmt(r["early_score"], ".1f"),
            ))

        fig.add_trace(
            go.Scatter(
                x=xs,
                y=ys,
                mode="markers+text",
                name=legend_name,
                text=texts,
                textposition="top center",
                textfont=dict(size=10, color=TEXT_MAIN),
                customdata=cdata,
                marker=dict(
                    symbol=marker_sym,
                    size=sizes,
                    color=colors,
                    coloraxis="coloraxis",
                    line=dict(width=0.9, color="rgba(15, 23, 42, 0.9)"),
                    opacity=0.92,
                ),
                hovertemplate=(
                    "<b>%{customdata[0]}</b> (%{customdata[1]})<br>"
                    "EMA50 táv: %{x:+.2f} ATR<br>"
                    "15m hozam: %{customdata[2]} | Rel.BTC: %{customdata[6]}<br>"
                    "OI 15m: %{customdata[3]} | VolR: %{customdata[4]}<br>"
                    "Funding: %{customdata[5]} | Score: %{customdata[7]}"
                    "<extra></extra>"
                ),
            )
        )

    fig.add_vline(x=0, line_dash="dash", line_color="rgba(250, 204, 21, 0.55)", line_width=1)
    fig.add_hline(y=0, line_dash="dot", line_color="rgba(148, 163, 184, 0.35)", line_width=1)

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor=BG_CARD,
        plot_bgcolor=BG_PAGE,
        height=560,
        margin=dict(l=52, r=24, t=34, b=46),
        xaxis=dict(title="EMA50 távolság (ATR) — 0 = EMA50", zeroline=False, gridcolor=BORDER),
        yaxis=dict(title=y_title, zeroline=False, gridcolor=BORDER),
        coloraxis=dict(
            colorscale="RdYlGn",
            cmin=-2.5,
            cmax=2.5,
            cmid=0.0,
            colorbar=dict(title="OI Δ15m %", thickness=12, len=0.75),
        ),
        legend=dict(orientation="h", yanchor="bottom", y=1.01, xanchor="left", x=0),
    )
    return fig


def _build_lines_fig(full: pl.DataFrame, snap: pl.DataFrame, horizon_min: int) -> go.Figure:
    fig = make_subplots(
        rows=1,
        cols=2,
        shared_yaxes=True,
        horizontal_spacing=0.04,
        subplot_titles=(
            "Long jelöltek (EMA50 felé / frissen felette)",
            "Short jelöltek (EMA50 alá / alatta gyorsul)",
        ),
    )

    latest_ts = full.group_by(["ex", "symbol"]).agg(pl.col("ts").max().alias("_max_ts"))
    hist = (
        full.join(latest_ts, on=["ex", "symbol"], how="inner")
        .with_columns(((pl.col("ts") - pl.col("_max_ts")).dt.total_seconds() / 60.0).alias("min_ago"))
        .filter(pl.col("min_ago") >= -horizon_min)
        .sort(["ex", "symbol", "ts"])
    )

    side_map = {(r["ex"], r["symbol"]): r["side"] for r in snap.iter_rows(named=True)}

    for col_idx, side in ((1, "long"), (2, "short")):
        top_df = snap.filter(pl.col("side") == side).head(8)
        top_order = list(zip(top_df["ex"].to_list(), top_df["symbol"].to_list()))
        top_set = set(top_order)

        bg_x: list[float | None] = []
        bg_y: list[float | None] = []
        grouped: dict[tuple[str, str], tuple[list[float], list[float]]] = {}

        for (ex, sym), g in hist.group_by(["ex", "symbol"], maintain_order=True):
            if side_map.get((ex, sym)) != side:
                continue
            xs = g["min_ago"].to_list()
            ys = g["dist_ema50_atr"].to_list()
            pts = [(x, y) for x, y in zip(xs, ys) if x is not None and y is not None]
            if len(pts) < 2:
                continue
            tx, ty = zip(*pts)
            if (ex, sym) in top_set:
                grouped[(ex, sym)] = (list(tx), list(ty))
            else:
                bg_x.extend([*tx, None])
                bg_y.extend([*ty, None])

        if bg_x:
            fig.add_trace(
                go.Scatter(
                    x=bg_x, y=bg_y, mode="lines",
                    line=dict(color="rgba(148, 163, 184, 0.17)", width=1),
                    hoverinfo="skip", showlegend=False,
                ),
                row=1, col=col_idx,
            )

        lbl_x, lbl_y, lbl_txt, lbl_col = [], [], [], []
        for idx, (ex, sym) in enumerate(top_order):
            if (ex, sym) not in grouped:
                continue
            tx, ty = grouped[(ex, sym)]
            color = HIGHLIGHT_PALETTE[idx % len(HIGHLIGHT_PALETTE)]
            name = short_label(sym, ex)
            fig.add_trace(
                go.Scatter(
                    x=tx, y=ty, mode="lines",
                    name=name,
                    line=dict(color=color, width=2.2),
                    hovertemplate=f"<b>{name}</b><br>%{{x:.0f}} perc | %{{y:+.2f}} ATR<extra></extra>",
                    showlegend=False,
                ),
                row=1, col=col_idx,
            )
            lbl_x.append(tx[-1] + horizon_min * 0.02)
            lbl_y.append(ty[-1])
            lbl_txt.append(name)
            lbl_col.append(color)

        if lbl_x:
            fig.add_trace(
                go.Scatter(
                    x=lbl_x, y=lbl_y, mode="text",
                    text=lbl_txt,
                    textposition="middle right",
                    textfont=dict(size=10, color=lbl_col),
                    hoverinfo="skip", showlegend=False,
                ),
                row=1, col=col_idx,
            )

        fig.add_hline(y=0, line_dash="dash", line_color="rgba(250, 204, 21, 0.55)", line_width=1, row=1, col=col_idx)

    fig.update_xaxes(range=[-horizon_min, horizon_min * 0.28], title_text="Perc (0 = most)", gridcolor=BORDER)
    fig.update_yaxes(title_text="EMA50 távolság (ATR)", gridcolor=BORDER, row=1, col=1)
    fig.update_yaxes(gridcolor=BORDER, row=1, col=2)
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor=BG_CARD,
        plot_bgcolor=BG_PAGE,
        height=520,
        margin=dict(l=52, r=20, t=44, b=46),
    )
    return fig


def _build_movers_table(snap: pl.DataFrame) -> html.Table:
    headers = [
        "Coin", "Tőzsde", "Utolsó 6 gyertya", "EMA50 (ATR)", "ΔATR 15m",
        "15m %", "Rel.BTC", "VolR", "OI Δ15m", "BB W%", "Funding", "24h Pos%", "Score",
    ]
    th_style = {
        "padding": "6px 8px", "textAlign": "right", "fontSize": "11px",
        "color": TEXT_MUTED, "borderBottom": f"1px solid {BORDER}", "whiteSpace": "nowrap",
    }
    header_row = html.Tr([
        html.Th(h, style={**th_style, "textAlign": "left" if i < 3 else "right"})
        for i, h in enumerate(headers)
    ])

    body_rows: list[html.Tr] = []
    for r in snap.head(30).iter_rows(named=True):
        ex = r["ex"]
        sym = r["symbol"]
        link = CHART_LINKS[ex].format(symbol=sym)
        badge_color = COLOR_BYB if ex == "BYB" else COLOR_MEX
        rets = r["recent_rets"] or []
        blocks = [
            html.Span(
                style={
                    "display": "inline-block", "width": "10px", "height": "14px",
                    "marginRight": "2px", "borderRadius": "2px",
                    "backgroundColor": _ret_cell_color(val),
                },
                title=_fmt(val, "+.2f", "%"),
            )
            for val in rets[-6:]
        ]
        td_r = {
            "padding": "5px 8px", "textAlign": "right", "fontSize": "12px",
            "borderBottom": f"1px solid {BORDER}", "fontVariantNumeric": "tabular-nums",
            "whiteSpace": "nowrap",
        }
        body_rows.append(
            html.Tr([
                html.Td(
                    dcc.Link(
                        r["coin"], href=link,
                        style={"color": TEXT_MAIN, "textDecoration": "none", "fontWeight": "600"},
                    ),
                    style={**td_r, "textAlign": "left"},
                ),
                html.Td(
                    html.Span(
                        ex,
                        style={
                            "fontSize": "10px", "fontWeight": "700", "padding": "2px 6px",
                            "borderRadius": "4px", "color": "#0b0f17", "backgroundColor": badge_color,
                        },
                    ),
                    style={**td_r, "textAlign": "left"},
                ),
                html.Td(html.Div(blocks), style={**td_r, "textAlign": "left"}),
                html.Td(_fmt(r["dist_ema50_atr"], "+.2f"), style=td_r),
                html.Td(
                    _fmt(r["accel_atr_15m"], "+.2f"),
                    style={**td_r, "color": COLOR_LONG if (r["accel_atr_15m"] or 0) >= 0 else COLOR_SHORT},
                ),
                html.Td(_fmt(r["r15"], "+.2f", "%"), style=td_r),
                html.Td(_fmt(r["rel_btc_15m"], "+.2f", "%"), style=td_r),
                html.Td(_fmt(r["vol_ratio"], ".2f", "x"), style=td_r),
                html.Td(_fmt(r["oi_chg_15m"], "+.2f", "%"), style=td_r),
                html.Td(_fmt(r["bb_width"], ".2f", "%"), style=td_r),
                html.Td(_fmt(r["funding"] * 100 if r["funding"] is not None else None, "+.4f", "%"), style=td_r),
                html.Td(_fmt(r["range_24h_pct"], ".0f", "%"), style=td_r),
                html.Td(_fmt(r["early_score"], ".1f"), style={**td_r, "fontWeight": "700"}),
            ])
        )

    return html.Table(
        [html.Thead(header_row), html.Tbody(body_rows)],
        style={"width": "100%", "borderCollapse": "collapse"},
    )


def _kpi_card(label: str, value: str, sub: str = "", accent: str = TEXT_MAIN) -> html.Div:
    return html.Div(
        [
            html.Div(label, style={"fontSize": "11px", "color": TEXT_MUTED}),
            html.Div(value, style={"fontSize": "18px", "fontWeight": "700", "color": accent}),
            html.Div(sub, style={"fontSize": "10px", "color": TEXT_MUTED}) if sub else None,
        ],
        style={
            "backgroundColor": BG_CARD, "border": f"1px solid {BORDER}",
            "borderRadius": "8px", "padding": "8px 14px", "minWidth": "135px",
        },
    )


# ---------------------------------------------------------------------------
# Layout & Callback
# ---------------------------------------------------------------------------
layout = html.Div(
    [
        dcc.Interval(id="radar-interval", interval=REFRESH_INTERVAL_MS, n_intervals=0),
        html.Div(
            [
                html.H3("Crypto Radar (Bybit + MEXC)", style={"margin": "0", "color": TEXT_MAIN}),
                html.Div(
                    [
                        dcc.RadioItems(
                            id="radar-view-mode",
                            options=[
                                {"label": "Scatter csóvával", "value": "scatter"},
                                {"label": "2-paneles EMA50 vonalak", "value": "lines"},
                            ],
                            value="scatter",
                            inline=True,
                            labelStyle={"marginRight": "14px", "cursor": "pointer", "color": TEXT_MAIN},
                        ),
                        dcc.Dropdown(
                            id="radar-horizon",
                            options=[
                                {"label": "15 perc", "value": 15},
                                {"label": "30 perc", "value": 30},
                                {"label": "60 perc", "value": 60},
                            ],
                            value=30,
                            clearable=False,
                            style={"width": "110px", "color": "#111"},
                        ),
                        dcc.Dropdown(
                            id="radar-y-mode",
                            options=[
                                {"label": "Y: EMA50 gyorsulás (ΔATR)", "value": "accel"},
                                {"label": "Y: 15m hozam (%)", "value": "r15"},
                            ],
                            value="accel",
                            clearable=False,
                            style={"width": "225px", "color": "#111"},
                        ),
                        dcc.Dropdown(
                            id="radar-zone",
                            options=[
                                {"label": "Zóna: Összes", "value": "all"},
                                {"label": "Zóna: EMA50 közelében (±2 ATR)", "value": "ema50"},
                            ],
                            value="all",
                            clearable=False,
                            style={"width": "225px", "color": "#111"},
                        ),
                        dcc.Dropdown(
                            id="radar-ex-filter",
                            options=[
                                {"label": "Tőzsde: BYB + MEX", "value": "ALL"},
                                {"label": "Csak Bybit", "value": "BYB"},
                                {"label": "Csak MEXC (egyedi)", "value": "MEX"},
                            ],
                            value="ALL",
                            clearable=False,
                            style={"width": "170px", "color": "#111"},
                        ),
                        dcc.Dropdown(
                            id="radar-spread",
                            options=[
                                {"label": "Spread ≤ 10 bps", "value": 10},
                                {"label": "Spread ≤ 20 bps", "value": 20},
                                {"label": "Spread: Nincs limit", "value": 0},
                            ],
                            value=10,
                            clearable=False,
                            style={"width": "155px", "color": "#111"},
                        ),
                    ],
                    style={"display": "flex", "gap": "10px", "alignItems": "center", "flexWrap": "wrap"},
                ),
            ],
            style={
                "display": "flex", "justifyContent": "space-between", "alignItems": "center",
                "flexWrap": "wrap", "gap": "12px", "marginBottom": "12px",
            },
        ),
        html.Div(
            id="radar-breadth",
            style={"display": "flex", "gap": "10px", "flexWrap": "wrap", "marginBottom": "12px"},
        ),
        html.Div(
            dcc.Graph(id="radar-main-graph", config={"displayModeBar": False}),
            style={"backgroundColor": BG_CARD, "border": f"1px solid {BORDER}", "borderRadius": "8px", "padding": "6px"},
        ),
        html.Div(
            [
                html.Div(
                    "Early Movers (Top 30 — EMA50 közelség + gyorsulás + VolR + OI)",
                    style={"fontSize": "13px", "fontWeight": "600", "color": TEXT_MAIN, "marginBottom": "8px"},
                ),
                html.Div(id="radar-table-wrap", style={"overflowX": "auto"}),
            ],
            style={
                "backgroundColor": BG_CARD, "border": f"1px solid {BORDER}",
                "borderRadius": "8px", "padding": "12px", "marginTop": "12px",
            },
        ),
    ],
    style={"backgroundColor": BG_PAGE, "minHeight": "100vh", "padding": "14px", "fontFamily": "Inter, sans-serif"},
)


@dash.callback(
    Output("radar-breadth", "children"),
    Output("radar-main-graph", "figure"),
    Output("radar-table-wrap", "children"),
    Input("radar-interval", "n_intervals"),
    Input("radar-view-mode", "value"),
    Input("radar-horizon", "value"),
    Input("radar-y-mode", "value"),
    Input("radar-zone", "value"),
    Input("radar-ex-filter", "value"),
    Input("radar-spread", "value"),
)
def update_radar(
    _n: int,
    view_mode: str,
    horizon_min: int,
    y_mode: str,
    zone: str,
    ex_filter: str,
    max_spread: int,
):
    spread_limit = float(max_spread) if max_spread and max_spread > 0 else None
    full, meta = load_radar_universe(spread_limit)

    if full.is_empty():
        empty_fig = go.Figure()
        empty_fig.update_layout(template="plotly_dark", paper_bgcolor=BG_CARD, plot_bgcolor=BG_PAGE, height=400)
        return (
            [_kpi_card("Állapot", "Nincs adat", accent=COLOR_SHORT)],
            empty_fig,
            html.Div("Nem érkezett adat a táblákból.", style={"color": TEXT_MUTED}),
        )

    snap_all = build_snapshot(full)
    total_all = snap_all.height
    byb_n = snap_all.filter(pl.col("ex") == "BYB").height
    mex_n = snap_all.filter(pl.col("ex") == "MEX").height
    above_ema = snap_all.filter(pl.col("dist_ema50_atr").fill_null(-999) > 0).height
    pct_above = (above_ema / total_all * 100.0) if total_all else 0.0
    oi_up_n = snap_all.filter(pl.col("price_oi_up")).height

    kpis = [
        _kpi_card("Univerzum", f"{total_all}", f"BYB: {byb_n} · MEX: {mex_n} (dedup: {meta['dedup']})"),
        _kpi_card("EMA50 felett", f"{pct_above:.0f}%", f"{above_ema} / {total_all} coin", COLOR_LONG if pct_above >= 50 else COLOR_SHORT),
        _kpi_card("BTC (BYB)", _fmt(meta["btc_r15"], "+.2f", "%"), f"1h: {_fmt(meta['btc_r60'], '+.2f', '%')}"),
        _kpi_card("↑ Ár + ↑ OI (15m)", f"{oi_up_n}", "valódi long aktiválódás"),
    ]

    # UI szűrők alkalmazása az ábrára és táblára
    snap_view = snap_all
    if ex_filter in ("BYB", "MEX"):
        snap_view = snap_view.filter(pl.col("ex") == ex_filter)
    if zone == "ema50":
        snap_view = snap_view.filter(pl.col("dist_ema50_atr").abs() <= 2.0)

    keep_pairs = snap_view.select(["ex", "symbol"])
    full_view = full.join(keep_pairs, on=["ex", "symbol"], how="inner")

    fig = (
        _build_scatter_fig(full_view, snap_view, horizon_min, y_mode)
        if view_mode == "scatter"
        else _build_lines_fig(full_view, snap_view, horizon_min)
    )
    table = _build_movers_table(snap_view)
    return kpis, fig, table
