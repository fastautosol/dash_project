# 2026.12.03 v2 — Lightweight Charts v5 (Crypto + Market Trade & Live Position Panel)
import os
import re
import time
import threading
from datetime import datetime
from zoneinfo import ZoneInfo

import polars as pl
import duckdb
import dash
from dash import html, dcc, Input, Output, State, callback, clientside_callback, ALL, ctx, no_update
import dash_bootstrap_components as dbc

from demo_pages.bybit_func import send_market_order, close_linear_position, fetch_live_trading_state

# =========================================================
# 1. DB CONNECTION (DUCKDB -> POSTGRES)
# =========================================================
DB_HOST = os.getenv("DB_HOST", "postgresql")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "n8n")
DB_USER = os.getenv("DB_USER", "sql_admin")
DB_PASS = os.getenv("DB_PASSWORD", "sql_pass")

duck_conn = duckdb.connect()
duck_conn.execute("INSTALL postgres; LOAD postgres;")
duck_conn.execute(f"ATTACH 'dbname={DB_NAME} user={DB_USER} password={DB_PASS} host={DB_HOST} port={DB_PORT}' AS pg (TYPE POSTGRES);")

# ---------------------------------------------------------
# Lekérdezések a Postgres oldalán futnak (postgres_query),
# így a DISTINCT ON / időszűrés / LIMIT nem DuckDB-ben történik.
# ---------------------------------------------------------
_SYMBOL_RE = re.compile(r"^[A-Za-z0-9_.:/\-]+$")


def _sql_lit(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _safe_symbols(symbols) -> list[str]:
    return [s for s in dict.fromkeys(symbols or []) if s and _SYMBOL_RE.match(s)]


def _pg_pl(sql: str) -> pl.DataFrame:
    with duck_conn.cursor() as local_conn:
        return local_conn.sql(f"SELECT * FROM postgres_query('pg', {_sql_lit(sql)})").pl()


# ---------------------------------------------------------
# Chart paraméterek
# ---------------------------------------------------------
MAX_CANDLES      = 150      # ennyi gyertya jelenik meg a chartokon
WARMUP_CANDLES   = 250      # indikátor-bemelegítés (SMA/BB/DC50 + EMA50 ~3x span)
CANDLE_MINUTES   = 1        # a bronze.bybit_candles gyertya-felbontása percben (ha nem 1m, itt állítsd!)
FETCH_HOURS      = max(1, -(-((MAX_CANDLES + WARMUP_CANDLES) * CANDLE_MINUTES) // 60))  # felfelé kerekítve
MAX_LOG_ENTRIES  = 25
TZ_BUDAPEST      = ZoneInfo("Europe/Budapest")

STATE_TTL_SEC    = 4.0      # Bybit számla/pozíció szerveroldali cache
POS_REFRESH_MS   = 10_000
CHART_REFRESH_MS = 30_000

CARD_STYLE = {
    "backgroundColor": "#111317",
    "borderRadius": "10px",
    "padding": "10px",
    "height": "100%",
    "border": "1px solid #23272f",
}

PANEL_STYLE = {
    "backgroundColor": "#111317",
    "borderRadius": "10px",
    "padding": "14px",
    "border": "1px solid #23272f",
}

TRADE_INPUT_STYLE = {
    "backgroundColor": "#161920",
    "color": "#f8f9fa",
    "border": "1px solid #2c313c",
    "fontFamily": "monospace",
    "fontSize": "0.75rem",
    "height": "28px",
    "padding": "2px 6px",
}

LEVERAGE_VALUES = [5, 10, 15, 20, 25, 30, 40, 50, 75, 100]
LEVERAGE_OPTIONS = [{"label": f"{lev}x", "value": lev} for lev in LEVERAGE_VALUES]

SORT_OPTIONS = [
    {"label": "24h Forgalom (USDT)", "value": "turnover24h:desc"},
    {"label": "15m Long (%)", "value": "r15:desc"},
    {"label": "15m Short (%)", "value": "r15:asc"},
    {"label": "1h Long (%)", "value": "r1h:desc"},
    {"label": "1h Short (%)", "value": "r1h:asc"},
    {"label": "24h Long (%)", "value": "r24h:desc"},
    {"label": "24h Short (%)", "value": "r24h:asc"},
]
_SORT_COLUMNS = {opt["value"].split(":")[0] for opt in SORT_OPTIONS}

INDICATOR_OPTIONS = [
    {"label": " EMA50", "value": "ema50"},
    {"label": " SMA50", "value": "sma50"},
    {"label": " BB50", "value": "bb50"},
    {"label": " DC50", "value": "dc50"},
    {"label": " VWAP", "value": "vwap"},
]

_IND_COLS = ["sma50", "ema50", "bb_upper", "bb_middle", "bb_lower", "dc_upper", "dc_middle", "dc_lower", "vwap"]


# =========================================================
# 2. POLARS INDIKÁTOR SZÁMÍTÓ MOTOR
# =========================================================
def process_symbol_candles_polars(df_symbol_pl: pl.DataFrame) -> dict:
    """Az indikátorokat a TELJES lekért (bemelegítéssel együtt) adaton számolja,
    és csak a végén vág MAX_CANDLES-re. A `time` valódi UTC epoch (mp);
    a Budapest-idő megjelenítést a JS oldal végzi (Intl), így DST-biztos."""
    if df_symbol_pl.height == 0:
        return {"candles": [], "indicators": []}

    ts_utc = pl.col("timestamp")
    if df_symbol_pl.schema["timestamp"].time_zone is None:
        ts_utc = ts_utc.dt.replace_time_zone("UTC")
    else:
        ts_utc = ts_utc.dt.convert_time_zone("UTC")

    base = (
        df_symbol_pl.with_columns(
            ts_utc.dt.epoch("s").alias("time"),
            ts_utc.dt.date().alias("day"),
            *[pl.col(c).cast(pl.Float64) for c in ("open", "high", "low", "close", "volume")],
        )
        .sort("time")
        .unique(subset=["time"], keep="last", maintain_order=True)
    )

    typical_x_vol = ((pl.col("high") + pl.col("low") + pl.col("close")) / 3) * pl.col("volume")
    cum_vol_day = pl.col("volume").cum_sum().over("day")

    processed = (
        base.with_columns(
            pl.col("close").rolling_mean(window_size=50).alias("sma50"),
            pl.col("close").ewm_mean(span=50, adjust=False).alias("ema50"),
            pl.col("close").rolling_std(window_size=50, ddof=0).alias("bb_std"),   # populációs szórás (TradingView)
            pl.col("high").rolling_max(window_size=50).alias("dc_upper"),
            pl.col("low").rolling_min(window_size=50).alias("dc_lower"),
            pl.when(cum_vol_day > 0)
            .then(typical_x_vol.cum_sum().over("day") / cum_vol_day)               # napi (UTC) horgonyzású VWAP, typical price
            .otherwise(None)
            .alias("vwap"),
        )
        .with_columns(
            pl.col("sma50").alias("bb_middle"),
            (pl.col("sma50") + 2 * pl.col("bb_std")).alias("bb_upper"),
            (pl.col("sma50") - 2 * pl.col("bb_std")).alias("bb_lower"),
            ((pl.col("dc_upper") + pl.col("dc_lower")) / 2).alias("dc_middle"),
        )
        .with_columns(pl.col(_IND_COLS).fill_nan(None))   # NaN/inf ne kerüljön a JSON-ba
        .tail(MAX_CANDLES)
    )

    candles = (
        processed.drop_nulls(subset=["time", "open", "high", "low", "close"])
        .select(["time", "open", "high", "low", "close"])
        .to_dicts()
    )
    indicators = processed.select(["time", *_IND_COLS]).to_dicts()

    return {"candles": candles, "indicators": indicators}


def fetch_candles(symbols) -> dict[str, dict]:
    """Gyertyák + indikátorok a megadott szimbólumokra (1 lekérdezés)."""
    syms = _safe_symbols(symbols)
    if not syms:
        return {}

    in_list = ", ".join(_sql_lit(s) for s in syms)
    candles_pl = _pg_pl(f"""
        SELECT symbol, timestamp, open, high, low, close, volume
        FROM bronze.bybit_candles
        WHERE symbol IN ({in_list})
          AND timestamp >= LEAST(
                (date_trunc('day', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'),
                NOW() - INTERVAL '{FETCH_HOURS} hours'
              )
        ORDER BY symbol, timestamp
    """)

    parts = candles_pl.partition_by("symbol", as_dict=True) if candles_pl.height > 0 else {}
    out = {}
    for sym in syms:
        df_c = parts.get((sym,))
        out[sym] = process_symbol_candles_polars(df_c) if df_c is not None else {"candles": [], "indicators": []}
    return out


def fetch_screener_df() -> pl.DataFrame:
    return _pg_pl("""
        SELECT DISTINCT ON (symbol)
            symbol, timestamp, asset_type, market_type, max_leverage,
            close, smart_close, mark_price, r5, r15, r30, r1h, r24h,
            rsi14, vol_20, range_24h_pos, spread_bps, obi_l1,
            vwap_dev_pct, funding, turnover24h
        FROM silver.bybit_indicators
        WHERE asset_type = 'crypto' AND timestamp >= NOW() - INTERVAL '30 minutes'
        ORDER BY symbol, timestamp DESC
    """)


# =========================================================
# 2b. BYBIT ÁLLAPOT CACHE (több böngészőtab / gyors frissítés ellen)
# =========================================================
_STATE_CACHE = {"ts": 0.0, "val": None}
_STATE_LOCK = threading.Lock()


def get_trading_state(force: bool = False) -> dict:
    with _STATE_LOCK:
        now = time.monotonic()
        if force or _STATE_CACHE["val"] is None or (now - _STATE_CACHE["ts"]) > STATE_TTL_SEC:
            _STATE_CACHE["val"] = fetch_live_trading_state()
            _STATE_CACHE["ts"] = now
        return _STATE_CACHE["val"]


# =========================================================
# 3. KÁRTYA ÉS TÁBLÁZAT ÉPÍTŐ SEGÉDFÜGGVÉNYEK
# =========================================================
def _fmt_pct(val) -> tuple[str, str]:
    if val is None:
        return "—", "text-secondary"
    sign = "+" if val > 0 else ""
    color = "text-success" if val > 0 else ("text-danger" if val < 0 else "text-secondary")
    return f"{sign}{val:.1f}%", color


def _fmt_price(val) -> str:
    if val is None:
        return "—"
    if val >= 1000:
        return f"{val:,.2f}"
    if val >= 1:
        return f"{val:.4f}"
    return f"{val:.6f}"


def _fmt_vol(val) -> str:
    if val is None or val <= 0:
        return "—"
    if val >= 1_000_000_000:
        return f"${val / 1_000_000_000:.2f}B"
    if val >= 1_000_000:
        return f"${val / 1_000_000:.1f}M"
    return f"${val / 1_000:.0f}K"


def _fmt_usdt(val: float, signed: bool = False) -> str:
    if signed:
        sign = "+" if val > 0 else ""
        return f"{sign}{val:,.2f} USDT"
    return f"{val:,.2f} USDT"


def _pick_default_leverage(max_lev) -> int:
    if not max_lev:
        return 20
    cap = min(25, int(max_lev))
    valid = [v for v in LEVERAGE_VALUES if v <= cap]
    return valid[-1] if valid else LEVERAGE_VALUES[0]


def _stats_children(row: dict) -> list:
    """A kártya statisztika-sora (1h / 15m / 24h / forgalom) — 30 mp-enként frissül, a kártya újraépítése nélkül."""
    r1h_txt, r1h_cls = _fmt_pct(row.get("r1h"))
    r15_txt, r15_cls = _fmt_pct(row.get("r15"))
    r24h_txt, r24h_cls = _fmt_pct(row.get("r24h"))
    return [
        html.Span([html.Span("1h: ", className="text-secondary"), html.Span(r1h_txt, className=f"fw-semibold {r1h_cls}")]),
        html.Span([html.Span("15m: ", className="text-secondary"), html.Span(r15_txt, className=r15_cls)]),
        html.Span([html.Span("24h: ", className="text-secondary"), html.Span(r24h_txt, className=r24h_cls)]),
        html.Span(_fmt_vol(row.get("turnover24h")), className="text-secondary"),
    ]


def build_chart_card(row: dict) -> dbc.Col:
    sym = row["symbol"]
    safe_id = sym.replace("/", "-")

    is_spot = row.get("market_type") == "spot"
    lev = row.get("max_leverage")
    badge_txt = "SPOT" if is_spot else f"{int(lev)}x" if lev else "PERP"
    default_lev = _pick_default_leverage(lev)

    if is_spot:
        trade_footer = html.Div(
            "SPOT instrumentum (linear kereskedés nem elérhető)",
            className="text-secondary text-center mt-2 pt-2",
            style={"borderTop": "1px solid #23272f", "fontSize": "0.72rem", "fontFamily": "monospace", "height": "37px"},
        )
    else:
        trade_footer = html.Div(
            [
                dbc.Select(
                    id={"type": "lev-select", "symbol": sym},
                    options=LEVERAGE_OPTIONS,
                    value=default_lev,
                    size="sm",
                    style={**TRADE_INPUT_STYLE, "width": "68px", "flexShrink": "0"},
                ),
                dbc.Input(
                    id={"type": "qty-input", "symbol": sym},
                    type="number",
                    value=0.1,
                    min=0.0001,
                    step="any",
                    placeholder="Méret",
                    size="sm",
                    style={**TRADE_INPUT_STYLE, "minWidth": "64px", "flex": "1"},
                ),
                dbc.Button(
                    "LONG",
                    id={"type": "long-btn", "symbol": sym},
                    color="success",
                    size="sm",
                    n_clicks=0,
                    className="fw-bold",
                    style={"fontSize": "0.72rem", "height": "28px", "padding": "0 10px", "flexShrink": "0"},
                ),
                dbc.Button(
                    "SHORT",
                    id={"type": "short-btn", "symbol": sym},
                    color="danger",
                    size="sm",
                    n_clicks=0,
                    className="fw-bold",
                    style={"fontSize": "0.72rem", "height": "28px", "padding": "0 10px", "flexShrink": "0"},
                ),
            ],
            className="d-flex align-items-center gap-1 mt-2 pt-2",
            style={"borderTop": "1px solid #23272f"},
        )

    return dbc.Col(
        html.Div(
            [
                html.Div(
                    [
                        html.Div(
                            [
                                html.Span(sym, className="fw-bold text-light me-2", style={"fontFamily": "monospace", "fontSize": "0.95rem"}),
                                html.Span(badge_txt, className="badge bg-dark text-secondary border border-secondary", style={"fontSize": "0.65rem"}),
                            ],
                            className="d-flex align-items-center",
                        ),
                        html.Div(
                            [
                                html.Span(
                                    _fmt_price(row.get("close")),
                                    id={"type": "card-price", "symbol": sym},
                                    className="text-light me-2",
                                    style={"fontFamily": "monospace", "fontSize": "0.85rem"},
                                ),
                                html.Button(
                                    "⤢",
                                    id={"type": "expand-btn", "symbol": sym},
                                    n_clicks=0,
                                    title="Nagyítás",
                                    style={"background": "none", "border": "none", "color": "#adb5bd", "fontSize": "0.95rem", "padding": "0 2px", "cursor": "pointer"},
                                ),
                            ],
                            className="d-flex align-items-center",
                        ),
                    ],
                    className="d-flex justify-content-between align-items-center mb-1",
                ),
                html.Div(
                    _stats_children(row),
                    id={"type": "card-stats", "symbol": sym},
                    className="d-flex justify-content-between mb-2",
                    style={"fontSize": "0.72rem", "fontFamily": "monospace"},
                ),
                html.Div(id=f"chart-{safe_id}", style={"width": "100%", "height": "210px"}),
                trade_footer,
            ],
            style=CARD_STYLE,
        ),
        xs=12,
        sm=6,
        md=4,
        lg=4,
        xl=4,
    )


def _build_trade_toast(entry: dict) -> dbc.Toast:
    status = entry.get("status", "error")
    if status == "filled":
        header_txt = "Megbízás teljesült"
        icon = "success"
        border_col = "#198754"
        text_col = "#75b798"
    elif status == "slippage":
        header_txt = "Slippage határ túllépve"
        icon = "warning"
        border_col = "#fd7e14"
        text_col = "#fd7e14"
    else:
        header_txt = "Megbízási hiba"
        icon = "danger"
        border_col = "#dc3545"
        text_col = "#ea868f"

    return dbc.Toast(
        html.Div(entry.get("message", ""), style={"fontFamily": "monospace", "fontSize": "0.8rem", "color": text_col}),
        id=f"toast-{entry.get('uid', int(time.time() * 1000))}",
        header=f"{header_txt} ({entry.get('time', '')})",
        icon=icon,
        duration=5000,
        is_open=True,
        dismissable=True,
        style={
            "backgroundColor": "#161920",
            "color": "#f8f9fa",
            "border": f"1px solid {border_col}",
            "boxShadow": "0 6px 20px rgba(0, 0, 0, 0.65)",
            "pointerEvents": "auto",
        },
    )


# =========================================================
# 4. PAGE REGISTRATION & LAYOUT
# =========================================================
dash.register_page(__name__, path="/", name="Bybit Crypto Charts", order=0, assets_folder="demo_assets")

layout = dbc.Container(
    [
        html.Div(id="page-load-trigger", style={"display": "none"}),
        html.Div(id="lwc-render-trigger", style={"display": "none"}),
        html.Div(id="lwc-modal-render-trigger", style={"display": "none"}),
        dcc.Interval(id="lwc-timer", interval=CHART_REFRESH_MS, n_intervals=0),
        dcc.Interval(id="pos-timer", interval=POS_REFRESH_MS, n_intervals=0),
        dcc.Store(id="lwc-store"),
        dcc.Store(id="lwc-modal-store", data=None),
        dcc.Store(id="grid-symbols-store", data=[]),
        dcc.Store(id="modal-symbol-store", data=None),
        dcc.Store(id="active-levels-store", data={}),
        dcc.Store(id="trade-log-store", data=[]),

        # Lebegő Toast konténer (jobb felső sarok)
        html.Div(
            id="toast-container",
            style={
                "position": "fixed",
                "top": "16px",
                "right": "16px",
                "zIndex": 9999,
                "width": "400px",
                "maxWidth": "92vw",
                "pointerEvents": "none",
            },
        ),

        html.Div(
            [
                html.H3("Bybit Crypto Screener", className="text-light fw-bold mb-0 me-3"),
                html.Div(id="market-summary-badges", className="d-flex gap-2 flex-wrap"),
            ],
            className="d-flex align-items-center flex-wrap gap-2 mb-3",
        ),

        dbc.Row(
            [
                dbc.Col(
                    dbc.Checklist(
                        id="indicator-selector",
                        options=INDICATOR_OPTIONS,
                        value=["ema50", "vwap"],
                        inline=True,
                        switch=True,
                        className="text-light",
                        style={"fontSize": "0.85rem"},
                        input_checked_style={"backgroundColor": "#198754", "borderColor": "#198754"},
                    ),
                    xs=12,
                    lg=6,
                    className="mb-2 mb-lg-0",
                ),
                dbc.Col(
                    dcc.Dropdown(
                        id="sort-by-dropdown",
                        options=SORT_OPTIONS,
                        value="turnover24h:desc",
                        clearable=False,
                        searchable=False,
                        style={"backgroundColor": "#161920", "color": "#111", "fontSize": "0.85rem"},
                    ),
                    xs=6,
                    sm=5,
                    lg=3,
                ),
                dbc.Col(
                    dcc.Dropdown(
                        id="card-limit-dropdown",
                        options=[{"label": f"{n} chart", "value": n} for n in [6, 9, 12, 18, 24]],
                        value=12,
                        clearable=False,
                        searchable=False,
                        style={"backgroundColor": "#161920", "color": "#111", "fontSize": "0.85rem"},
                    ),
                    xs=4,
                    sm=4,
                    lg=2,
                ),
                dbc.Col(
                    dbc.Button(
                        "↻",
                        id="refresh-rank-btn",
                        color="secondary",
                        outline=True,
                        size="sm",
                        n_clicks=0,
                        title="Rangsor újraszámolása (a kártyák ilyenkor újraépülnek)",
                        style={"width": "100%"},
                    ),
                    xs=2,
                    sm=3,
                    lg=1,
                ),
            ],
            className="align-items-center g-2",
            style={"paddingBottom": "12px", "borderBottom": "1px solid #23272f", "marginBottom": "14px"},
        ),

        dbc.Row(id="charts-grid-container", className="g-3 mb-4"),

        # =========================================================
        # TRADING INFO PANEL (3 ELKÜLÖNÜLŐ BLOKK A CHARTOK ALATT)
        # =========================================================
        html.Div(
            [
                html.H5("Trading Info & Pozíciókezelés", className="text-light fw-bold mb-3"),

                # 1. BLOKK: Számla / Kockázat összegző
                html.Div(id="account-summary-panel", className="mb-3"),

                # 2. BLOKK: Aktív pozíciók és TP/SL szintek
                html.Div(
                    [
                        html.Div(
                            [
                                html.Span("Aktív Pozíciók & TP/SL Szintek", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                                html.Span(
                                    f"Élő Bybit V5 Linear ({POS_REFRESH_MS // 1000} mp frissítés)",
                                    className="text-secondary",
                                    style={"fontSize": "0.75rem", "fontFamily": "monospace"},
                                ),
                            ],
                            className="d-flex justify-content-between align-items-center mb-2",
                        ),
                        html.Div(id="positions-table-panel"),
                    ],
                    style=PANEL_STYLE,
                    className="mb-3",
                ),

                # 3. BLOKK: Execution Log (Megbízás napló)
                html.Div(
                    [
                        html.Div(
                            [
                                html.Span("Execution Log (Megbízás Napló)", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                                dbc.Button(
                                    "Napló ürítése",
                                    id="clear-log-btn",
                                    color="secondary",
                                    outline=True,
                                    size="sm",
                                    n_clicks=0,
                                    style={"fontSize": "0.72rem", "padding": "2px 8px"},
                                ),
                            ],
                            className="d-flex justify-content-between align-items-center mb-2",
                        ),
                        html.Div(id="execution-log-panel"),
                    ],
                    style=PANEL_STYLE,
                ),
            ],
            style={"paddingTop": "18px", "borderTop": "1px solid #23272f"},
        ),

        dbc.Modal(
            [
                dbc.ModalHeader(
                    dbc.ModalTitle(id="focus-modal-title", className="text-light fw-bold", style={"fontFamily": "monospace"}),
                    close_button=True,
                    className="bg-dark border-secondary",
                ),
                dbc.ModalBody(
                    [
                        html.Div(
                            id="focus-modal-metrics",
                            className="d-flex flex-wrap gap-3 mb-3 p-2 rounded",
                            style={"backgroundColor": "#161920", "fontFamily": "monospace", "fontSize": "0.85rem"},
                        ),
                        html.Div(id="modal-chart-container", style={"width": "100%", "height": "460px"}),
                    ],
                    className="bg-dark",
                ),
            ],
            id="focus-modal",
            size="xl",
            is_open=False,
            centered=True,
        ),
    ],
    fluid=True,
    style={
        "backgroundColor": "transparent",
        "--bs-table-bg": "transparent",
        "--bs-table-accent-bg": "transparent",
        "minHeight": "100vh",
        "paddingBottom": "32px",
    },
)


# =========================================================
# 5. CALLBACKS
# =========================================================

# --- 5a. Kártyarács: CSAK oldalbetöltésre / rendezésre / darabszám-váltásra / ↻ gombra épül újra.
#         Így a méret- és tőkeáttét-mezők, a fókusz és a chart zoom nem vesznek el 30 mp-enként.
@callback(
    Output("charts-grid-container", "children"),
    Output("grid-symbols-store", "data"),
    Input("page-load-trigger", "children"),
    Input("sort-by-dropdown", "value"),
    Input("card-limit-dropdown", "value"),
    Input("refresh-rank-btn", "n_clicks"),
    prevent_initial_call=False,
)
def build_chart_grid(_, sort_val, card_limit, __):
    crypto_df = fetch_screener_df()

    if crypto_df.height == 0:
        empty_msg = dbc.Alert("Várakozás a Bybit crypto piaci adatokra (silver tábla még üres)...", color="warning")
        return [empty_msg], []

    if sort_val and ":" in sort_val:
        sort_col, direction = sort_val.split(":", 1)
        is_desc = direction == "desc"
    else:
        sort_col, is_desc = (sort_val or "turnover24h"), True

    if sort_col not in _SORT_COLUMNS or sort_col not in crypto_df.columns:
        sort_col, is_desc = "turnover24h", True

    rows = crypto_df.sort(sort_col, descending=is_desc, nulls_last=True).head(int(card_limit or 12)).to_dicts()

    if not rows:
        return [dbc.Alert("Nincs megjeleníthető instrumentum.", color="secondary")], []

    return [build_chart_card(r) for r in rows], [r["symbol"] for r in rows]


# --- 5b. Kártya-statisztikák + fejléc badge-ek: 30 mp-enként frissülnek, a kártyák újraépítése nélkül.
@callback(
    Output({"type": "card-price", "symbol": ALL}, "children"),
    Output({"type": "card-stats", "symbol": ALL}, "children"),
    Output("market-summary-badges", "children"),
    Input("lwc-timer", "n_intervals"),
    Input("grid-symbols-store", "data"),
    prevent_initial_call=False,
)
def refresh_card_stats(_, __):
    price_ids = [o["id"]["symbol"] for o in ctx.outputs_list[0]]
    stats_ids = [o["id"]["symbol"] for o in ctx.outputs_list[1]]

    df = fetch_screener_df()
    if df.height == 0:
        return [no_update] * len(price_ids), [no_update] * len(stats_ids), []

    green_cnt = df.filter(pl.col("r1h") > 0).height
    red_cnt = df.filter(pl.col("r1h") < 0).height
    badges = [
        dbc.Badge(f"Crypto: {df.height}", color="secondary", className="px-2 py-1"),
        dbc.Badge(f"1h Long/Short: {green_cnt} / {red_cnt}", color="dark", className="border border-secondary px-2 py-1"),
    ]

    rows = {r["symbol"]: r for r in df.to_dicts()}
    prices = [_fmt_price(rows[s].get("close")) if s in rows else no_update for s in price_ids]
    stats = [_stats_children(rows[s]) if s in rows else no_update for s in stats_ids]
    return prices, stats, badges


# --- 5c. Chart adatok (gyertya + indikátor) a rácsban lévő szimbólumokra.
@callback(
    Output("lwc-store", "data"),
    Input("lwc-timer", "n_intervals"),
    Input("grid-symbols-store", "data"),
    prevent_initial_call=False,
)
def load_chart_data(_, symbols):
    if not symbols:
        return {}
    return {"charts": fetch_candles(symbols)}


# --- 5d. Modal chart adat: külön store, a modal nyitása nem tölti újra a rácsot.
@callback(
    Output("lwc-modal-store", "data"),
    Input("modal-symbol-store", "data"),
    Input("lwc-timer", "n_intervals"),
    prevent_initial_call=False,
)
def load_modal_chart_data(sym, _):
    if not sym:
        return no_update if ctx.triggered_id == "lwc-timer" else None
    data = fetch_candles([sym]).get(sym)
    if not data:
        return None
    return {"symbol": sym, "data": data}


@callback(
    Output("toast-container", "children"),
    Output("trade-log-store", "data"),
    Output("active-levels-store", "data"),
    Input({"type": "long-btn", "symbol": ALL}, "n_clicks"),
    Input({"type": "short-btn", "symbol": ALL}, "n_clicks"),
    State({"type": "lev-select", "symbol": ALL}, "value"),
    State({"type": "lev-select", "symbol": ALL}, "id"),
    State({"type": "qty-input", "symbol": ALL}, "value"),
    State({"type": "qty-input", "symbol": ALL}, "id"),
    State("trade-log-store", "data"),
    State("active-levels-store", "data"),
    prevent_initial_call=True,
)
def handle_trade_button_click(_, __, lev_vals, lev_ids, qty_vals, qty_ids, trade_log, active_levels):
    if not ctx.triggered or not isinstance(ctx.triggered_id, dict):
        return no_update, no_update, no_update

    clicks = ctx.triggered[0].get("value")
    if not clicks or clicks <= 0:
        return no_update, no_update, no_update

    btn_type = ctx.triggered_id.get("type")
    symbol = ctx.triggered_id.get("symbol")
    if btn_type not in {"long-btn", "short-btn"} or not symbol:
        return no_update, no_update, no_update

    side = "buy" if btn_type == "long-btn" else "sell"
    side_lbl = "LONG" if side == "buy" else "SHORT"

    lev_map = {item["symbol"]: val for item, val in zip(lev_ids, lev_vals)}
    qty_map = {item["symbol"]: val for item, val in zip(qty_ids, qty_vals)}

    leverage = int(lev_map.get(symbol) or 20)
    qty = float(qty_map.get(symbol) or 0.0)

    res = send_market_order(
        symbol=symbol,
        side=side,
        qty=qty,
        leverage=leverage,
        sl_pct=0.01,
        tp_pct=0.01,
    )

    now_str = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
    log_entry = {
        "uid": int(time.time() * 1000),
        "time": now_str,
        "symbol": symbol,
        "side": side_lbl,
        "leverage": leverage,
        "status": res.get("status", "error"),
        "message": res.get("message", "Ismeretlen hiba a megbízás során."),
    }

    updated_log = [log_entry] + list(trade_log or [])[: MAX_LOG_ENTRIES - 1]
    toast = _build_trade_toast(log_entry)

    if res.get("ok"):
        levels = dict(active_levels or {})
        levels[symbol] = {
            "side": res["side"],
            "entry": res["entry_price"],
            "tp": res["tp_price"],
            "sl": res["sl_price"],
            "updated_at": log_entry["uid"],
        }
        return toast, updated_log, levels

    return toast, updated_log, no_update


@callback(
    Output("toast-container", "children", allow_duplicate=True),
    Output("trade-log-store", "data", allow_duplicate=True),
    Output("active-levels-store", "data", allow_duplicate=True),
    Input({"type": "close-pos-btn", "symbol": ALL}, "n_clicks"),
    State("trade-log-store", "data"),
    State("active-levels-store", "data"),
    prevent_initial_call=True,
)
def handle_close_position_click(_, trade_log, active_levels):
    if not ctx.triggered or not isinstance(ctx.triggered_id, dict):
        return no_update, no_update, no_update

    clicks = ctx.triggered[0].get("value")
    if not clicks or clicks <= 0:
        return no_update, no_update, no_update

    if ctx.triggered_id.get("type") != "close-pos-btn":
        return no_update, no_update, no_update

    symbol = ctx.triggered_id.get("symbol")
    if not symbol:
        return no_update, no_update, no_update

    res = close_linear_position(symbol=symbol)

    now_str = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
    log_entry = {
        "uid": int(time.time() * 1000),
        "time": now_str,
        "symbol": symbol,
        "side": "CLOSE",
        "status": res.get("status", "error"),
        "message": res.get("message", f"{symbol}: Ismeretlen zárási hiba."),
    }

    updated_log = [log_entry] + list(trade_log or [])[: MAX_LOG_ENTRIES - 1]
    toast = _build_trade_toast(log_entry)

    levels = dict(active_levels or {})
    levels.pop(symbol, None)
    levels["_last_close_ts"] = log_entry["uid"]

    return toast, updated_log, levels


@callback(
    Output("trade-log-store", "data", allow_duplicate=True),
    Input("clear-log-btn", "n_clicks"),
    prevent_initial_call=True,
)
def clear_execution_log(n_clicks):
    if not n_clicks:
        return no_update
    return []


@callback(
    Output("execution-log-panel", "children"),
    Input("trade-log-store", "data"),
    prevent_initial_call=False,
)
def render_execution_log_table(trade_log):
    entries = trade_log or []
    if not entries:
        return html.Div(
            "Még nincs rögzített megbízási esemény ebben a munkamenetben.",
            className="text-secondary",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )

    rows = []
    for item in entries:
        st = item.get("status", "error")
        if st == "filled":
            badge = dbc.Badge("TELJESÜLT", color="success", className="px-2")
            msg_style = {"color": "#75b798"}
        elif st == "slippage":
            badge = dbc.Badge("SLIPPAGE", color=None, style={"backgroundColor": "#fd7e14", "color": "#111"}, className="px-2")
            msg_style = {"color": "#fd7e14"}
        else:
            badge = dbc.Badge("HIBA", color="danger", className="px-2")
            msg_style = {"color": "#ea868f"}

        side_txt = item.get("side", "—")
        if side_txt == "LONG":
            side_cls = "text-success fw-bold"
        elif side_txt == "SHORT":
            side_cls = "text-danger fw-bold"
        elif side_txt == "CLOSE":
            side_cls = "text-warning fw-bold"
        else:
            side_cls = "text-secondary"

        rows.append(
            html.Tr([
                html.Td(item.get("time", "—"), className="text-secondary"),
                html.Td(item.get("symbol", "—"), className="text-light fw-bold"),
                html.Td(side_txt, className=side_cls),
                html.Td(badge),
                html.Td(item.get("message", "—"), style=msg_style),
            ])
        )

    return dbc.Table(
        [
            html.Thead(
                html.Tr([
                    html.Th("Időpont"),
                    html.Th("Szimbólum"),
                    html.Th("Irány"),
                    html.Th("Státusz"),
                    html.Th("Részletek"),
                ]),
                className="text-secondary",
            ),
            html.Tbody(rows),
        ],
        color="dark",
        hover=True,
        responsive=True,
        size="sm",
        className="mb-0",
        style={"fontFamily": "monospace", "fontSize": "0.8rem"},
    )


@callback(
    Output("account-summary-panel", "children"),
    Output("positions-table-panel", "children"),
    Input("page-load-trigger", "children"),
    Input("pos-timer", "n_intervals"),
    Input("active-levels-store", "data"),
    prevent_initial_call=False,
)
def refresh_live_account_and_positions(_, n_intervals, active_levels):
    # Kereskedés / zárás után friss állapot kell, egyébként a rövid szerveroldali cache szolgál ki.
    force = ctx.triggered_id == "active-levels-store"
    state = get_trading_state(force=force)
    summary = state.get("summary", {})
    positions = state.get("positions", [])

    upnl_val = float(summary.get("total_upnl") or 0.0)
    upnl_cls = "text-success" if upnl_val > 0 else ("text-danger" if upnl_val < 0 else "text-light")

    kpi_items = [
        ("Elérhető USDT", _fmt_usdt(summary.get("free_usdt", 0.0)), "text-info"),
        ("Teljes Equity", _fmt_usdt(summary.get("total_usdt", 0.0)), "text-light"),
        ("Lekötött Margin", _fmt_usdt(summary.get("used_usdt", 0.0)), "text-warning"),
        ("Nyitott Kitettség", _fmt_usdt(summary.get("total_notional", 0.0)), "text-light"),
        ("Nem Realizált PnL", _fmt_usdt(upnl_val, signed=True), upnl_cls),
    ]

    kpi_cards = dbc.Row(
        [
            dbc.Col(
                html.Div(
                    [
                        html.Div(title, className="text-secondary mb-1", style={"fontSize": "0.75rem"}),
                        html.Div(val_str, className=f"fw-bold {val_cls}", style={"fontFamily": "monospace", "fontSize": "0.95rem"}),
                    ],
                    style=PANEL_STYLE,
                ),
                xs=6,
                sm=4,
                lg=True,
            )
            for title, val_str, val_cls in kpi_items
        ],
        className="g-2",
    )

    if not state.get("ok"):
        pos_view = html.Div(
            f"Bybit API kapcsolat nem elérhető: {state.get('error', 'ismeretlen hiba')}",
            className="text-warning",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )
        return kpi_cards, pos_view

    if not positions:
        pos_view = html.Div(
            "Nincs nyitott linear pozíció.",
            className="text-secondary",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )
        return kpi_cards, pos_view

    pos_rows = []
    for p in positions:
        is_long = p["side"] == "LONG"
        side_badge = dbc.Badge("LONG", color="success") if is_long else dbc.Badge("SHORT", color="danger")
        p_upnl = float(p.get("upnl") or 0.0)
        p_upnl_cls = "text-success fw-bold" if p_upnl > 0 else ("text-danger fw-bold" if p_upnl < 0 else "text-secondary")
        lev_txt = f"{p['leverage']}x" if p.get("leverage") else "—"

        pos_rows.append(
            html.Tr(
                [
                    html.Td(p["symbol"], className="text-light fw-bold"),
                    html.Td(side_badge),
                    html.Td(f"{p['contracts']:g}", className="text-light"),
                    html.Td(lev_txt, className="text-info"),
                    html.Td(_fmt_price(p.get("entry_price")), className="text-light"),
                    html.Td(_fmt_price(p.get("mark_price")), className="text-secondary"),
                    html.Td(_fmt_price(p.get("tp_price")), className="text-success"),
                    html.Td(_fmt_price(p.get("sl_price")), className="text-danger"),
                    html.Td(_fmt_usdt(p.get("notional", 0.0)), className="text-light"),
                    html.Td(_fmt_usdt(p_upnl, signed=True), className=p_upnl_cls),
                    html.Td(
                        dbc.Button(
                            "Close",
                            id={"type": "close-pos-btn", "symbol": p["symbol"]},
                            color="danger",
                            outline=True,
                            size="sm",
                            n_clicks=0,
                            className="fw-bold",
                            style={"fontSize": "0.72rem", "padding": "1px 8px"},
                        ),
                        className="text-end",
                    ),
                ],
                className="align-middle",
            )
        )

    pos_table = dbc.Table(
        [
            html.Thead(
                html.Tr([
                    html.Th("Szimbólum"),
                    html.Th("Irány"),
                    html.Th("Méret"),
                    html.Th("Tőkeáttét"),
                    html.Th("Belépőár"),
                    html.Th("Mark ár"),
                    html.Th("Take Profit"),
                    html.Th("Stop Loss"),
                    html.Th("Kitettség"),
                    html.Th("uPnL"),
                    html.Th("Művelet", className="text-end"),
                ]),
                className="text-secondary",
            ),
            html.Tbody(pos_rows),
        ],
        color="dark",
        hover=True,
        responsive=True,
        size="sm",
        className="mb-0",
        style={"fontFamily": "monospace", "fontSize": "0.8rem"},
    )

    return kpi_cards, pos_table


@callback(
    Output("focus-modal", "is_open"),
    Output("modal-symbol-store", "data"),
    Output("focus-modal-title", "children"),
    Output("focus-modal-metrics", "children"),
    Input({"type": "expand-btn", "symbol": ALL}, "n_clicks"),
    Input("focus-modal", "is_open"),
    State("modal-symbol-store", "data"),
    prevent_initial_call=True,
)
def handle_focus_modal(_, is_open, current_modal_sym):
    triggered = ctx.triggered_id

    if triggered == "focus-modal":
        if not is_open:
            return False, None, no_update, no_update
        return no_update, no_update, no_update, no_update

    if not triggered or not isinstance(triggered, dict):
        return no_update, no_update, no_update, no_update

    if not any(ctx.inputs_list[0][i]["value"] for i in range(len(ctx.inputs_list[0]))):
        return no_update, no_update, no_update, no_update

    sym = triggered.get("symbol")
    if not sym or not _SYMBOL_RE.match(sym):
        return no_update, no_update, no_update, no_update

    row_df = _pg_pl(
        f"SELECT * FROM silver.bybit_indicators WHERE symbol = {_sql_lit(sym)} "
        f"AND timestamp >= NOW() - INTERVAL '2 days' ORDER BY timestamp DESC LIMIT 1"
    )

    if row_df.height == 0:
        return True, sym, f"{sym} — Részletes nézet", [html.Span("Nincs elérhető metrika.")]

    r = row_df.to_dicts()[0]
    r15_t, r15_c = _fmt_pct(r.get("r15"))
    r1h_t, r1h_c = _fmt_pct(r.get("r1h"))
    r24_t, r24_c = _fmt_pct(r.get("r24h"))
    fund = r.get("funding")
    fund_t = f"{fund * 100:.4f}%" if fund is not None else "—"
    obi = r.get("obi_l1")
    obi_t = f"{obi:+.2f}" if obi is not None else "—"

    metrics = [
        html.Span([html.Span("Last: ", className="text-secondary"), html.Span(_fmt_price(r.get("close")), className="text-light fw-bold")]),
        html.Span([html.Span("15m: ", className="text-secondary"), html.Span(r15_t, className=r15_c)]),
        html.Span([html.Span("1h: ", className="text-secondary"), html.Span(r1h_t, className=r1h_c)]),
        html.Span([html.Span("24h: ", className="text-secondary"), html.Span(r24_t, className=r24_c)]),
        html.Span([html.Span("RSI14: ", className="text-secondary"), html.Span(f"{r['rsi14']:.1f}" if r.get("rsi14") is not None else "—", className="text-light")]),
        html.Span([html.Span("Funding: ", className="text-secondary"), html.Span(fund_t, className="text-warning")]),
        html.Span([html.Span("OBI L1: ", className="text-secondary"), html.Span(obi_t, className="text-info")]),
        html.Span([html.Span("24h Vol: ", className="text-secondary"), html.Span(_fmt_vol(r.get("turnover24h")), className="text-light")]),
    ]

    return True, sym, f"{sym} ({r.get('asset_type', '').upper()} / {r.get('market_type', '').upper()})", metrics


# --- Kliensoldali renderelés: rács és modal külön (a JS incremental update-et csinál)
clientside_callback(
    """
    function(payload, indicators) {
        if (!payload || !payload.charts) return window.dash_clientside.no_update;
        return window.LWCharts(payload, indicators);
    }
    """,
    Output("lwc-render-trigger", "children"),
    Input("lwc-store", "data"),
    Input("indicator-selector", "value"),
)

clientside_callback(
    """
    function(payload, indicators) {
        return window.LWModal(payload, indicators);
    }
    """,
    Output("lwc-modal-render-trigger", "children"),
    Input("lwc-modal-store", "data"),
    Input("indicator-selector", "value"),
)
