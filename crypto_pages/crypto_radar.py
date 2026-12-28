# 2026.12.28  21.00
from __future__ import annotations
import os
import re
from functools import lru_cache
from typing import Any

import dash
import plotly.graph_objects as go
import polars as pl
from dash import Input, Output, dcc, html
from sqlalchemy import create_engine, text

dash.register_page(__name__, path="/radar", order=0, name="Crypto Radar", title="Crypto Radar")

# ---------------------------------------------------------------------------
# Konfiguráció
# ---------------------------------------------------------------------------
DB_URL = os.getenv("DB_URL", "postgresql://sql_admin:sql_pass@postgresql:5432/n8n")
LOOKBACK_HOURS = 18  # 36h retention alatt marad, elég az EMA50 / ATR14 / BB percentilishez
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

# Logikai név -> lehetséges SQL oszlopnevek (csak a radarhoz szükséges mezők)
COL_ALIASES: dict[str, list[str]] = {
    "ts": ["ts", "timestamp", "open_time", "candle_ts"],
    "symbol": ["symbol"],
    "open": ["open"],
    "high": ["high"],
    "low": ["low"],
    "close": ["close"],
    "volume": ["volume"],
    "oi": ["oi", "open_interest"],
    "bid": ["bid", "bid_price"],
    "ask": ["ask", "ask_price"],
    "high_24h": ["high_24h"],
    "low_24h": ["low_24h"],
}

REQUIRED_COLS = ("ts", "symbol", "open", "high", "low", "close", "volume")

CHART_LINKS: dict[str, str] = {
    "BYB": "/bybit?symbol={symbol}",
    "MEX": "/mexc?symbol={symbol}",
}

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
COLOR_WARN = "#facc15"
COLOR_BYB = "#38bdf8"
COLOR_MEX = "#c084fc"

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

    for opt in ("oi", "bid", "ask", "high_24h", "low_24h"):
        if opt not in df.columns:
            df = df.with_columns(pl.lit(None, dtype=pl.Float64).alias(opt))
        else:
            df = df.with_columns(pl.col(opt).cast(pl.Float64, strict=False))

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
        + [pl.lit(ex).alias("ex"), pl.col("symbol").cast(pl.String)]
    )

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
    bars_30m = max(1, round(30 / tf_min))
    bars_60m = max(1, round(60 / tf_min))
    vol_base_bars = max(12, round(120 / tf_min))  # 2h baseline (BYB: 40, MEX: 24)

    df = df.sort(["symbol", "ts"]).with_columns(
        pl.col("close").shift(1).over("symbol").alias("_prev_close"),
        pl.col("close").ewm_mean(span=50, adjust=False).over("symbol").alias("ema50"),
        pl.col("volume").rolling_mean(window_size=bars_15m).over("symbol").alias("_vol_15m"),
        pl.col("volume").shift(bars_15m).rolling_mean(window_size=vol_base_bars).over("symbol").alias("_vol_base"),
        pl.col("close").rolling_mean(window_size=20).over("symbol").alias("_bb_mid"),
        pl.col("close").rolling_std(window_size=20).over("symbol").alias("_bb_std"),
        pl.col("close").shift(bars_15m).over("symbol").alias("_close_15m"),
        pl.col("close").shift(bars_60m).over("symbol").alias("_close_60m"),
        pl.col("oi").shift(bars_15m).over("symbol").alias("_oi_15m"),
        pl.col("oi").shift(bars_30m).over("symbol").alias("_oi_30m"),
    )

    df = df.with_columns(
        pl.max_horizontal(
            pl.col("high") - pl.col("low"),
            (pl.col("high") - pl.col("_prev_close")).abs(),
            (pl.col("low") - pl.col("_prev_close")).abs(),
        ).alias("_tr"),
    ).with_columns(
        pl.col("_tr").ewm_mean(alpha=1.0 / 14.0, adjust=False).over("symbol").alias("atr14"),
        _safe_div(4.0 * pl.col("_bb_std"), pl.col("_bb_mid"), 100.0).alias("bb_width"),
    )

    mid_quote = (pl.col("bid") + pl.col("ask")) / 2.0
    bb_cnt = pl.col("bb_width").count().over("symbol").cast(pl.Float64)

    df = df.with_columns(
        _safe_div(pl.col("close") - pl.col("ema50"), pl.col("atr14")).alias("dist_ema50_atr"),
        _safe_div(pl.col("close") - pl.col("ema50"), pl.col("ema50"), 100.0).alias("dist_ema50_pct"),
        _safe_div(pl.col("close") - pl.col("_prev_close"), pl.col("_prev_close"), 100.0).alias("bar_ret"),
        _safe_div(pl.col("close") - pl.col("_close_15m"), pl.col("_close_15m"), 100.0).alias("r15"),
        _safe_div(pl.col("close") - pl.col("_close_60m"), pl.col("_close_60m"), 100.0).alias("r60"),
        _safe_div(pl.col("_vol_15m"), pl.col("_vol_base")).alias("vol_r_15m"),
        pl.when(bb_cnt >= 20.0)
        .then(_safe_div(pl.col("bb_width").rank(method="average").over("symbol"), bb_cnt, 100.0))
        .otherwise(None)
        .alias("bb_pct"),
        _safe_div(pl.col("oi") - pl.col("_oi_15m"), pl.col("_oi_15m"), 100.0).alias("oi_chg_15m"),
        _safe_div(pl.col("oi") - pl.col("_oi_30m"), pl.col("_oi_30m"), 100.0).alias("oi_chg_30m"),
        _safe_div(pl.col("ask") - pl.col("bid"), mid_quote, 10_000.0).alias("spread_bps"),
        _safe_div(pl.col("close") - pl.col("low_24h"), pl.col("high_24h") - pl.col("low_24h"), 100.0).alias("range_24h_pct"),
    )

    df = df.with_columns(
        (pl.col("dist_ema50_atr") - pl.col("dist_ema50_atr").shift(bars_15m).over("symbol")).alias("accel_atr_15m"),
    )

    return df.select(
        [
            "ex", "coin", "symbol", "ts", "dist_ema50_atr", "dist_ema50_pct",
            "accel_atr_15m", "bar_ret", "r15", "r60", "vol_r_15m",
            "bb_width", "bb_pct", "oi_chg_15m", "oi_chg_30m", "spread_bps", "range_24h_pct",
        ]
    )


def load_radar_snapshot(max_spread_bps: float | None) -> tuple[pl.DataFrame, int]:
    frames: list[pl.DataFrame] = []
    bybit_coins: set[str] = set()
    dedup_count = 0

    try:
        byb_raw = _load_exchange_raw("BYB")
        if not byb_raw.is_empty():
            bybit_coins = set(byb_raw["coin"].unique().to_list())
            frames.append(_compute_indicators(byb_raw, EXCHANGE_CFG["BYB"]["tf_min"]))
    except Exception as exc:
        print(f"[RADAR] Bybit load error: {exc}")

    try:
        mex_raw = _load_exchange_raw("MEX")
        if not mex_raw.is_empty():
            overlap = set(mex_raw["coin"].unique().to_list()) & bybit_coins
            dedup_count = len(overlap)
            if overlap:
                mex_raw = mex_raw.filter(~pl.col("coin").is_in(list(overlap)))
            if not mex_raw.is_empty():
                frames.append(_compute_indicators(mex_raw, EXCHANGE_CFG["MEX"]["tf_min"]))
    except Exception as exc:
        print(f"[RADAR] MEXC load error: {exc}")

    if not frames:
        return pl.DataFrame(), 0

    full = pl.concat(frames, how="vertical")

    snap = (
        full.sort(["ex", "symbol", "ts"])
        .group_by(["ex", "symbol"])
        .agg(
            pl.col("coin").last(),
            pl.col("dist_ema50_atr").last(),
            pl.col("dist_ema50_pct").last(),
            pl.col("accel_atr_15m").last(),
            pl.col("r15").last(),
            pl.col("r60").last(),
            pl.col("vol_r_15m").last(),
            pl.col("bb_width").last(),
            pl.col("bb_pct").last(),
            pl.col("oi_chg_15m").last(),
            pl.col("oi_chg_30m").last(),
            pl.col("spread_bps").last(),
            pl.col("range_24h_pct").last(),
            pl.col("bar_ret").tail(6).alias("recent_rets"),
        )
    )

    if max_spread_bps is not None:
        snap = snap.filter(pl.col("spread_bps").is_null() | (pl.col("spread_bps") <= max_spread_bps))

    # Pozícióépülés pontszám (0-100): EMA50 közelség + VolR 15m + |OI Δ15m| + BB szűkülés
    ema_sc = (1.0 - (pl.col("dist_ema50_atr").abs() / 2.0)).clip(0.0, 1.0).fill_null(0.0) * 30.0
    vol_sc = ((pl.col("vol_r_15m").fill_null(0.0) - 0.8) / 2.2).clip(0.0, 1.0) * 30.0
    oi_sc = (pl.col("oi_chg_15m").abs().fill_null(0.0) / 2.5).clip(0.0, 1.0) * 25.0
    sqz_sc = (1.0 - (pl.col("bb_pct").fill_null(50.0) / 100.0)).clip(0.0, 1.0) * 15.0

    snap = snap.with_columns(
        (ema_sc + vol_sc + oi_sc + sqz_sc).alias("prep_score"),
    ).sort("prep_score", descending=True)

    return snap, dedup_count


# ---------------------------------------------------------------------------
# Formázás és ábra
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


def _build_setup_scatter_fig(snap: pl.DataFrame, ema_max: float) -> go.Figure:
    fig = go.Figure()
    all_y: list[float] = []
    plotted = 0

    top_keys = set(zip(snap.head(30)["ex"].to_list(), snap.head(30)["symbol"].to_list()))

    for ex, marker_sym, legend_name in (("BYB", "circle", "BYB (●)"), ("MEX", "diamond", "MEX (◆)")):
        sub = snap.filter(pl.col("ex") == ex)
        if sub.is_empty():
            continue

        xs, ys, sizes, colors, texts, cdata = [], [], [], [], [], []
        for r in sub.iter_rows(named=True):
            x, y = r["dist_ema50_atr"], r["vol_r_15m"]
            if x is None or y is None:
                continue
            oi = r["oi_chg_15m"]
            oi_abs = abs(oi) if oi is not None else 0.0
            lbl = short_label(r["symbol"], ex)
            xs.append(x)
            ys.append(y)
            all_y.append(y)
            sizes.append(11.0 + min(oi_abs, 4.0) * 7.25)
            colors.append(oi if oi is not None else 0.0)
            texts.append(lbl if (ex, r["symbol"]) in top_keys else "")
            cdata.append((
                lbl,                                     # 0
                ex,                                      # 1
                _fmt(r["dist_ema50_pct"], "+.2f", "%"),  # 2
                _fmt(r["vol_r_15m"], ".2f", "x"),        # 3
                _fmt(r["oi_chg_15m"], "+.2f", "%"),      # 4
                _fmt(r["oi_chg_30m"], "+.2f", "%"),      # 5
                _fmt(r["r15"], "+.2f", "%"),             # 6
                _fmt(r["r60"], "+.2f", "%"),             # 7
                _fmt(r["bb_width"], ".2f", "%"),         # 8
                _fmt(r["bb_pct"], ".0f", "%"),           # 9
                _fmt(r["range_24h_pct"], ".0f", "%"),    # 10
                _fmt(r["prep_score"], ".1f"),            # 11
            ))

        if not xs:
            continue
        plotted += len(xs)
        fig.add_trace(
            go.Scatter(
                x=xs,
                y=ys,
                mode="markers+text",
                name=legend_name,
                text=texts,
                textposition="top center",
                textfont=dict(size=11, color=TEXT_MAIN),
                customdata=cdata,
                marker=dict(
                    symbol=marker_sym,
                    size=sizes,
                    color=colors,
                    coloraxis="coloraxis",
                    line=dict(width=1.0, color="rgba(15, 23, 42, 0.9)"),
                    opacity=0.92,
                ),
                hovertemplate=(
                    "<b>%{customdata[0]}</b> (%{customdata[1]})<br>"
                    "EMA50 táv: %{x:+.2f} ATR (%{customdata[2]})<br>"
                    "VolR 15m: %{customdata[3]}<br>"
                    "OI Δ15m: %{customdata[4]} | OI Δ30m: %{customdata[5]}<br>"
                    "Hozam 15m: %{customdata[6]} | 60m: %{customdata[7]}<br>"
                    "BB W%: %{customdata[8]} (18h pct: %{customdata[9]})<br>"
                    "24h Pos: %{customdata[10]} | Score: %{customdata[11]}"
                    "<extra></extra>"
                ),
            )
        )

    fig.add_vrect(x0=-0.5, x1=0.5, fillcolor="rgba(250, 204, 21, 0.06)", line_width=0)
    fig.add_vline(x=0, line_dash="dash", line_color="rgba(250, 204, 21, 0.65)", line_width=1.2)
    fig.add_hline(y=1.0, line_dash="dot", line_color="rgba(148, 163, 184, 0.45)", line_width=1.0)

    xaxis_cfg: dict[str, Any] = dict(title="EMA50 távolság (ATR) — 0 = EMA50", zeroline=False, gridcolor=BORDER)
    if ema_max > 0:
        xaxis_cfg["range"] = [-ema_max * 1.15, ema_max * 1.15]

    yaxis_cfg: dict[str, Any] = dict(title="VolR 15m (utolsó 15p / előző 2h átlag)", zeroline=False, gridcolor=BORDER)
    if all_y:
        yaxis_cfg["range"] = [max(0.0, min(all_y) * 0.85), max(all_y) * 1.18]

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor=BG_CARD,
        plot_bgcolor=BG_PAGE,
        height=560,
        margin=dict(l=56, r=24, t=34, b=46),
        xaxis=xaxis_cfg,
        yaxis=yaxis_cfg,
        coloraxis=dict(
            colorscale="RdYlGn",
            cmin=-2.5,
            cmax=2.5,
            cmid=0.0,
            colorbar=dict(title="OI Δ15m %", thickness=12, len=0.78),
        ),
        legend=dict(orientation="h", yanchor="bottom", y=1.01, xanchor="left", x=0),
    )

    if plotted == 0:
        fig.add_annotation(
            text="Nincs találat a jelenlegi szűrőkkel — lazítsd a VolR / OI / EMA50 küszöböt.",
            xref="paper", yref="paper", x=0.5, y=0.5,
            showarrow=False, font=dict(size=14, color=TEXT_MUTED),
        )
    return fig


def _build_movers_table(snap: pl.DataFrame) -> Any:
    if snap.is_empty():
        return html.Div("Nincs a szűrőknek megfelelő coin.", style={"color": TEXT_MUTED, "fontSize": "12px"})

    headers = [
        "Coin", "Tőzsde", "Utolsó 6 gyertya", "EMA50 (ATR)", "ΔATR 15m",
        "15m %", "60m %", "VolR 15m", "OI Δ15m", "OI Δ30m", "BB Pct", "BB W%", "24h Pos%", "Score",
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
        ex, sym = r["ex"], r["symbol"]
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
        oi15 = r["oi_chg_15m"]
        oi_color = COLOR_LONG if (oi15 is not None and oi15 > 0.2) else (COLOR_SHORT if (oi15 is not None and oi15 < -0.2) else TEXT_MAIN)
        bb_pct = r["bb_pct"]
        bb_color = COLOR_WARN if (bb_pct is not None and bb_pct <= 30.0) else TEXT_MAIN
        vol_r = r["vol_r_15m"]
        vol_weight = "700" if (vol_r is not None and vol_r >= 1.5) else "400"

        td_r = {
            "padding": "5px 8px", "textAlign": "right", "fontSize": "12px",
            "borderBottom": f"1px solid {BORDER}", "fontVariantNumeric": "tabular-nums",
            "whiteSpace": "nowrap",
        }
        body_rows.append(
            html.Tr([
                html.Td(
                    dcc.Link(r["coin"], href=link, style={"color": TEXT_MAIN, "textDecoration": "none", "fontWeight": "600"}),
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
                html.Td(_fmt(r["accel_atr_15m"], "+.2f"), style=td_r),
                html.Td(_fmt(r["r15"], "+.2f", "%"), style=td_r),
                html.Td(_fmt(r["r60"], "+.2f", "%"), style=td_r),
                html.Td(_fmt(vol_r, ".2f", "x"), style={**td_r, "fontWeight": vol_weight}),
                html.Td(_fmt(oi15, "+.2f", "%"), style={**td_r, "color": oi_color}),
                html.Td(_fmt(r["oi_chg_30m"], "+.2f", "%"), style=td_r),
                html.Td(_fmt(bb_pct, ".0f", "%"), style={**td_r, "color": bb_color}),
                html.Td(_fmt(r["bb_width"], ".2f", "%"), style=td_r),
                html.Td(_fmt(r["range_24h_pct"], ".0f", "%"), style=td_r),
                html.Td(_fmt(r["prep_score"], ".1f"), style={**td_r, "fontWeight": "700"}),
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
            "borderRadius": "8px", "padding": "8px 14px", "minWidth": "145px",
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
                html.H3("Crypto Radar — EMA50 + Pozícióépülés", style={"margin": "0", "color": TEXT_MAIN}),
                html.Div(
                    [
                        dcc.Dropdown(
                            id="radar-ema-max",
                            options=[
                                {"label": "EMA50: ±1.0 ATR", "value": 1.0},
                                {"label": "EMA50: ±1.25 ATR", "value": 1.25},
                                {"label": "EMA50: ±1.5 ATR", "value": 1.5},
                                {"label": "EMA50: ±2.0 ATR", "value": 2.0},
                                {"label": "EMA50: Nincs limit", "value": 0.0},
                            ],
                            value=1.25,
                            clearable=False,
                            style={"width": "165px", "color": "#111"},
                        ),
                        dcc.Dropdown(
                            id="radar-min-vol",
                            options=[
                                {"label": "VolR 15m ≥ 1.0x", "value": 1.0},
                                {"label": "VolR 15m ≥ 1.2x", "value": 1.2},
                                {"label": "VolR 15m ≥ 1.5x", "value": 1.5},
                                {"label": "VolR 15m ≥ 2.0x", "value": 2.0},
                                {"label": "VolR 15m: Mind", "value": 0.0},
                            ],
                            value=1.2,
                            clearable=False,
                            style={"width": "155px", "color": "#111"},
                        ),
                        dcc.Dropdown(
                            id="radar-oi-filter",
                            options=[
                                {"label": "|OI Δ15m| ≥ 0.3%", "value": "abs_0.3"},
                                {"label": "OI Δ15m ≥ +0.3%", "value": "pos_0.3"},
                                {"label": "OI Δ15m ≥ +0.8%", "value": "pos_0.8"},
                                {"label": "OI Δ15m ≤ -0.5%", "value": "neg_0.5"},
                                {"label": "OI Δ15m: Mind", "value": "all"},
                            ],
                            value="abs_0.3",
                            clearable=False,
                            style={"width": "165px", "color": "#111"},
                        ),
                        dcc.Dropdown(
                            id="radar-max-r15",
                            options=[
                                {"label": "|15m| ≤ 1.5%", "value": 1.5},
                                {"label": "|15m| ≤ 2.5%", "value": 2.5},
                                {"label": "|15m|: Mind", "value": 0.0},
                            ],
                            value=1.5,
                            clearable=False,
                            style={"width": "135px", "color": "#111"},
                        ),
                        dcc.Dropdown(
                            id="radar-ex-filter",
                            options=[
                                {"label": "BYB + MEX", "value": "ALL"},
                                {"label": "Csak Bybit", "value": "BYB"},
                                {"label": "Csak MEXC", "value": "MEX"},
                            ],
                            value="ALL",
                            clearable=False,
                            style={"width": "130px", "color": "#111"},
                        ),
                        dcc.Dropdown(
                            id="radar-spread",
                            options=[
                                {"label": "Spread ≤ 10 bps", "value": 10},
                                {"label": "Spread ≤ 20 bps", "value": 20},
                                {"label": "Spread: Mind", "value": 0},
                            ],
                            value=10,
                            clearable=False,
                            style={"width": "145px", "color": "#111"},
                        ),
                    ],
                    style={"display": "flex", "gap": "8px", "alignItems": "center", "flexWrap": "wrap"},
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
                    "EMA50 Pozícióépülés (Top 30 — buborék méret = |OI Δ15m|, szín = OI irány, sárga BB Pct ≤ 30%)",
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
    Input("radar-ema-max", "value"),
    Input("radar-min-vol", "value"),
    Input("radar-oi-filter", "value"),
    Input("radar-max-r15", "value"),
    Input("radar-ex-filter", "value"),
    Input("radar-spread", "value"),
)
def update_radar(
    _n: int,
    ema_max: float,
    min_vol: float,
    oi_filter: str,
    max_r15: float,
    ex_filter: str,
    max_spread: int,
):
    spread_limit = float(max_spread) if max_spread and max_spread > 0 else None
    snap_all, dedup_count = load_radar_snapshot(spread_limit)

    if snap_all.is_empty():
        empty_fig = go.Figure()
        empty_fig.update_layout(template="plotly_dark", paper_bgcolor=BG_CARD, plot_bgcolor=BG_PAGE, height=400)
        return (
            [_kpi_card("Állapot", "Nincs adat", accent=COLOR_SHORT)],
            empty_fig,
            html.Div("Nem érkezett adat a táblákból.", style={"color": TEXT_MUTED}),
        )

    # Kemény szűrők (csak a mozgás előtti EMA50-közeli jelöltek kerülnek az ábrára)
    snap_view = snap_all
    if ex_filter in ("BYB", "MEX"):
        snap_view = snap_view.filter(pl.col("ex") == ex_filter)
    if ema_max and ema_max > 0:
        snap_view = snap_view.filter(pl.col("dist_ema50_atr").abs() <= ema_max)
    if min_vol and min_vol > 0:
        snap_view = snap_view.filter(pl.col("vol_r_15m") >= min_vol)
    if max_r15 and max_r15 > 0:
        snap_view = snap_view.filter(pl.col("r15").abs() <= max_r15)

    if oi_filter == "abs_0.3":
        snap_view = snap_view.filter(pl.col("oi_chg_15m").abs() >= 0.3)
    elif oi_filter == "pos_0.3":
        snap_view = snap_view.filter(pl.col("oi_chg_15m") >= 0.3)
    elif oi_filter == "pos_0.8":
        snap_view = snap_view.filter(pl.col("oi_chg_15m") >= 0.8)
    elif oi_filter == "neg_0.5":
        snap_view = snap_view.filter(pl.col("oi_chg_15m") <= -0.5)

    total_all = snap_all.height
    byb_n = snap_all.filter(pl.col("ex") == "BYB").height
    mex_n = snap_all.filter(pl.col("ex") == "MEX").height
    above_ema = snap_all.filter(pl.col("dist_ema50_atr").fill_null(-999) > 0).height
    pct_above = (above_ema / total_all * 100.0) if total_all else 0.0
    oi_build_n = snap_all.filter(pl.col("oi_chg_15m").fill_null(0.0) >= 0.3).height
    oi_drop_n = snap_all.filter(pl.col("oi_chg_15m").fill_null(0.0) <= -0.3).height

    kpis = [
        _kpi_card("Univerzum", f"{total_all}", f"BYB: {byb_n} · MEX: {mex_n} (dedup: {dedup_count})"),
        _kpi_card("Szűrt jelöltek", f"{snap_view.height}", f"{total_all} coinból", COLOR_BYB),
        _kpi_card("EMA50 felett", f"{pct_above:.0f}%", f"{above_ema} / {total_all} coin", COLOR_LONG if pct_above >= 50 else COLOR_SHORT),
        _kpi_card("OI épülés (15m)", f"{oi_build_n}", f"leépülés (≤-0.3%): {oi_drop_n}", COLOR_LONG),
    ]

    fig = _build_setup_scatter_fig(snap_view, float(ema_max or 0.0))
    table = _build_movers_table(snap_view)
    return kpis, fig, table
