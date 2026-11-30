# 2026.11.30 — Polars + DuckDB Multi-Asset Screener & Lightweight Charts v5
import os
import polars as pl
import duckdb
import dash
from dash import html, dcc, Input, Output, State, callback, clientside_callback, ALL, ctx, no_update
import dash_bootstrap_components as dbc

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
duck_conn.execute(
    f"ATTACH 'dbname={DB_NAME} user={DB_USER} password={DB_PASS} host={DB_HOST} port={DB_PORT}' AS pg (TYPE POSTGRES);"
)

MAX_CANDLES = 300
DEFAULT_WATCHLIST = ["BTC/USDT", "ETH/USDT", "SOL/USDT", "NVDAX/USDT", "TSLAX/USDT"]

CARD_STYLE = {
    "backgroundColor": "#111317",
    "borderRadius": "10px",
    "padding": "10px",
    "height": "100%",
    "border": "1px solid #23272f",
}

PRESET_OPTIONS = [
    {"label": "📊 Összes (Aktív)", "value": "all"},
    {"label": "🚀 Top Longs", "value": "top_long"},
    {"label": "🩸 Top Shorts", "value": "top_short"},
    {"label": "⚡ Breakout / Vol", "value": "breakout"},
    {"label": "🔥 Extrém RSI", "value": "extreme_rsi"},
]

SORT_OPTIONS = [
    {"label": "1h Változás (%)", "value": "r1h"},
    {"label": "15m Változás (%)", "value": "r15"},
    {"label": "24h Változás (%)", "value": "r24h"},
    {"label": "OI Változás 1h (%)", "value": "oi_chg_1h"},
    {"label": "Volatilitás (20p)", "value": "vol_20"},
    {"label": "RSI (14)", "value": "rsi14"},
    {"label": "24h Forgalom (USDT)", "value": "turnover24h"},
]

INDICATOR_OPTIONS = [
    {"label": " EMA50", "value": "ema50"},
    {"label": " SMA50", "value": "sma50"},
    {"label": " BB50", "value": "bb50"},
    {"label": " DC50", "value": "dc50"},
    {"label": " VWAP", "value": "vwap"},
    {"label": " Volume Δ", "value": "volume_delta"},
    {"label": " RSI 14", "value": "rsi14"},
    {"label": " Open Interest", "value": "oi"},
]


# =========================================================
# 2. POLARS INDIKÁTOR SZÁMÍTÓ MOTOR
# =========================================================
def process_symbol_candles_polars(df_symbol_pl: pl.DataFrame, df_oi_pl: pl.DataFrame | None = None) -> dict:
    if df_symbol_pl.height == 0:
        return {"candles": [], "indicators": []}

    ts_expr = pl.col("timestamp")
    if df_symbol_pl.schema["timestamp"].time_zone is None:
        ts_expr = ts_expr.dt.replace_time_zone("UTC")

    base = (
        df_symbol_pl.with_columns([
            ts_expr.dt.convert_time_zone("Europe/Budapest").dt.epoch("s").alias("time"),
            pl.col("open").cast(pl.Float64),
            pl.col("high").cast(pl.Float64),
            pl.col("low").cast(pl.Float64),
            pl.col("close").cast(pl.Float64),
            pl.col("volume").cast(pl.Float64),
        ])
        .sort("time")
        .unique(subset=["time"], keep="last", maintain_order=True)
        .tail(MAX_CANDLES)
    )

    # Open Interest idősor hozzáillesztése (ha elérhető a silver táblából)
    if df_oi_pl is not None and df_oi_pl.height > 0:
        oi_ts = pl.col("timestamp")
        if df_oi_pl.schema["timestamp"].time_zone is None:
            oi_ts = oi_ts.dt.replace_time_zone("UTC")
        oi_clean = (
            df_oi_pl.with_columns([
                oi_ts.dt.convert_time_zone("Europe/Budapest").dt.epoch("s").alias("time"),
                pl.col("oi").cast(pl.Float64),
            ])
            .sort("time")
            .unique(subset=["time"], keep="last", maintain_order=True)
            .select(["time", "oi"])
        )
        base = base.join_asof(oi_clean, on="time", strategy="backward", tolerance=600)
    else:
        base = base.with_columns(pl.lit(None, dtype=pl.Float64).alias("oi"))

    processed = (
        base.with_columns([
            pl.col("close").rolling_mean(window_size=50).alias("sma50"),
            pl.col("close").ewm_mean(span=50, adjust=False).alias("ema50"),
            pl.col("close").rolling_mean(window_size=50).alias("bb_middle"),
            pl.col("close").rolling_std(window_size=50).alias("bb_std"),
            pl.col("high").rolling_max(window_size=50).alias("dc_upper"),
            pl.col("low").rolling_min(window_size=50).alias("dc_lower"),
            ((pl.col("close") * pl.col("volume")).cum_sum() / pl.col("volume").cum_sum()).alias("vwap"),
            pl.when(pl.col("close") >= pl.col("open")).then(pl.col("volume")).otherwise(0.0).alias("buy_vol"),
            pl.when(pl.col("close") < pl.col("open")).then(pl.col("volume")).otherwise(0.0).alias("sell_vol"),
            pl.col("close").diff().alias("_diff"),
        ])
        .with_columns([
            (pl.col("bb_middle") + (2 * pl.col("bb_std"))).alias("bb_upper"),
            (pl.col("bb_middle") - (2 * pl.col("bb_std"))).alias("bb_lower"),
            ((pl.col("dc_upper") + pl.col("dc_lower")) / 2).alias("dc_middle"),
            pl.when(pl.col("_diff") > 0).then(pl.col("_diff")).otherwise(0.0).ewm_mean(alpha=1 / 14, adjust=False).alias("_avg_gain"),
            pl.when(pl.col("_diff") < 0).then(-pl.col("_diff")).otherwise(0.0).ewm_mean(alpha=1 / 14, adjust=False).alias("_avg_loss"),
        ])
        .with_columns([
            pl.when(pl.col("_avg_loss") == 0)
            .then(pl.when(pl.col("_avg_gain") > 0).then(100.0).otherwise(50.0))
            .otherwise(100.0 - (100.0 / (1.0 + pl.col("_avg_gain") / pl.col("_avg_loss"))))
            .alias("rsi14")
        ])
    )

    candles = (
        processed.drop_nulls(subset=["time", "open", "high", "low", "close"])
        .select(["time", "open", "high", "low", "close"])
        .to_dicts()
    )

    ind_cols = [
        "time", "sma50", "ema50", "bb_upper", "bb_middle", "bb_lower",
        "dc_upper", "dc_middle", "dc_lower", "vwap", "buy_vol", "sell_vol", "rsi14", "oi",
    ]
    indicators = processed.select(ind_cols).to_dicts()

    return {"candles": candles, "indicators": indicators}


# =========================================================
# 3. SCREENER SZŰRÉS & KÁRTYA ÉPÍTŐ SEGÉDFÜGGVÉNYEK
# =========================================================
def _fmt_pct(val) -> tuple[str, str]:
    if val is None:
        return "—", "text-secondary"
    sign = "+" if val > 0 else ""
    color = "text-success" if val > 0 else ("text-danger" if val < 0 else "text-secondary")
    return f"{sign}{val:.2f}%", color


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


def filter_and_sort_universe(
    df_silver: pl.DataFrame,
    active_tab: str,
    watchlist: list[str],
    preset: str,
    selected_symbols: list[str] | None,
    sort_col: str,
    limit: int,
) -> pl.DataFrame:
    if df_silver.height == 0:
        return df_silver

    # 1. Tab szűrés
    if active_tab == "watchlist":
        wl = watchlist or []
        df = df_silver.filter(pl.col("symbol").is_in(wl))
    else:
        df = df_silver.filter(pl.col("asset_type") == active_tab)

    # 2. Kereshető legördülő szűrés (ha a user konkrét párokat választott)
    if selected_symbols:
        df = df.filter(pl.col("symbol").is_in(selected_symbols))
        return df.sort(sort_col, descending=True, nulls_last=True).head(limit)

    # 3. Gyors screener presetek
    if preset == "top_long":
        longs = df.filter((pl.col("r1h") > 0) & (pl.col("vwap_dev_pct").fill_null(0) >= -0.2))
        if longs.height > 0:
            df = longs
        return df.sort("r1h", descending=True, nulls_last=True).head(limit)

    if preset == "top_short":
        shorts = df.filter((pl.col("r1h") < 0) & (pl.col("vwap_dev_pct").fill_null(0) <= 0.2))
        if shorts.height > 0:
            df = shorts
        return df.sort("r1h", descending=False, nulls_last=True).head(limit)

    if preset == "breakout":
        return (
            df.with_columns(
                (pl.col("vol_20").fill_null(0) + (pl.col("range_24h_pos").fill_null(0.5) - 0.5).abs() * 2).alias("_brk_score")
            )
            .sort("_brk_score", descending=True, nulls_last=True)
            .head(limit)
        )

    if preset == "extreme_rsi":
        return (
            df.with_columns((pl.col("rsi14").fill_null(50.0) - 50.0).abs().alias("_rsi_dist"))
            .sort("_rsi_dist", descending=True, nulls_last=True)
            .head(limit)
        )

    # Alapértelmezett: választott rendezés szerint
    return df.sort(sort_col, descending=True, nulls_last=True).head(limit)


def build_chart_card(row: dict, is_starred: bool) -> dbc.Col:
    sym = row["symbol"]
    safe_id = sym.replace("/", "-")
    r1h_txt, r1h_cls = _fmt_pct(row.get("r1h"))
    r15_txt, r15_cls = _fmt_pct(row.get("r15"))
    oi_txt, oi_cls = _fmt_pct(row.get("oi_chg_1h"))
    rsi_val = row.get("rsi14")
    rsi_txt = f"{rsi_val:.0f}" if rsi_val is not None else "—"
    rsi_cls = "text-danger" if (rsi_val and rsi_val >= 70) else ("text-info" if (rsi_val and rsi_val <= 30) else "text-light")

    lev = row.get("max_leverage")
    badge_txt = "SPOT" if row.get("market_type") == "spot" else f"{int(lev)}x" if lev else "PERP"

    return dbc.Col(
        html.Div(
            [
                # Kártya fejléc: Szimbólum + Ár + Watchlist & Nagyítás gombok
                html.Div(
                    [
                        html.Div(
                            [
                                html.Span(sym, className="fw-bold text-light me-2", style={"fontFamily": "monospace", "fontSize": "0.95rem"}),
                                html.Span(
                                    badge_txt,
                                    className="badge bg-dark text-secondary border border-secondary",
                                    style={"fontSize": "0.65rem"},
                                ),
                            ],
                            className="d-flex align-items-center",
                        ),
                        html.Div(
                            [
                                html.Span(
                                    _fmt_price(row.get("close")),
                                    className="text-light me-2",
                                    style={"fontFamily": "monospace", "fontSize": "0.85rem"},
                                ),
                                html.Button(
                                    "★" if is_starred else "☆",
                                    id={"type": "fav-btn", "symbol": sym},
                                    n_clicks=0,
                                    title="Watchlist",
                                    style={
                                        "background": "none",
                                        "border": "none",
                                        "color": "#f5a623" if is_starred else "#6c757d",
                                        "fontSize": "1rem",
                                        "padding": "0 4px",
                                        "cursor": "pointer",
                                    },
                                ),
                                html.Button(
                                    "⤢",
                                    id={"type": "expand-btn", "symbol": sym},
                                    n_clicks=0,
                                    title="Nagyítás",
                                    style={
                                        "background": "none",
                                        "border": "none",
                                        "color": "#adb5bd",
                                        "fontSize": "0.95rem",
                                        "padding": "0 2px",
                                        "cursor": "pointer",
                                    },
                                ),
                            ],
                            className="d-flex align-items-center",
                        ),
                    ],
                    className="d-flex justify-content-between align-items-center mb-1",
                ),
                # Metrika sor: 1h% | 15m% | RSI | OI 1h% | Vol
                html.Div(
                    [
                        html.Span([html.Span("1h: ", className="text-secondary"), html.Span(r1h_txt, className=f"fw-semibold {r1h_cls}")]),
                        html.Span([html.Span("15m: ", className="text-secondary"), html.Span(r15_txt, className=r15_cls)]),
                        html.Span([html.Span("RSI: ", className="text-secondary"), html.Span(rsi_txt, className=rsi_cls)]),
                        html.Span([html.Span("OI: ", className="text-secondary"), html.Span(oi_txt, className=oi_cls)]),
                        html.Span(_fmt_vol(row.get("turnover24h")), className="text-secondary"),
                    ],
                    className="d-flex justify-content-between mb-2",
                    style={"fontSize": "0.72rem", "fontFamily": "monospace"},
                ),
                # Lightweight Charts konténer
                html.Div(id=f"chart-{safe_id}", style={"width": "100%", "height": "210px"}),
            ],
            style=CARD_STYLE,
        ),
        xs=12,
        sm=6,
        md=4,
        lg=4,
        xl=4,
    )


# =========================================================
# 4. PAGE REGISTRATION & LAYOUT
# =========================================================
dash.register_page(__name__, path="/", name="Bybit Charts", order=0, assets_folder="app_assets")

layout = dbc.Container(
    [
        html.Div(id="page-load-trigger", style={"display": "none"}),
        html.Div(id="lwc-render-trigger", style={"display": "none"}),
        dcc.Interval(id="lwc-timer", interval=30_000, n_intervals=0),
        dcc.Store(id="lwc-store"),
        dcc.Store(id="watchlist-store", storage_type="local", data=DEFAULT_WATCHLIST),
        dcc.Store(id="modal-symbol-store", data=None),

        # Fejléc + Piaci összefoglaló jelvények
        html.Div(
            [
                html.Div(
                    [
                        html.H3("Bybit Pro Multi-Screener", className="text-light fw-bold mb-0 me-3"),
                        html.Div(id="market-summary-badges", className="d-flex gap-2 flex-wrap"),
                    ],
                    className="d-flex align-items-center flex-wrap gap-2",
                ),
                dbc.Tabs(
                    id="asset-tab-selector",
                    active_tab="crypto",
                    children=[
                        dbc.Tab(label="🔥 Crypto Perps", tab_id="crypto"),
                        dbc.Tab(label="📈 TradFi / xStocks", tab_id="tradfi"),
                        dbc.Tab(label="⭐ Watchlist", tab_id="watchlist"),
                    ],
                    className="mt-2",
                ),
            ],
            className="mb-3",
        ),

        # Vezérlőpult: Screener presetek + Kereshető legördülő + Rendezés + Darabszám
        dbc.Row(
            [
                dbc.Col(
                    dbc.RadioItems(
                        id="screener-preset",
                        options=PRESET_OPTIONS,
                        value="all",
                        inline=True,
                        className="btn-group",
                        inputClassName="btn-check",
                        labelClassName="btn btn-outline-secondary btn-sm",
                        labelCheckedClassName="active btn-success text-white",
                    ),
                    xs=12, lg=6, className="mb-2 mb-lg-0",
                ),
                dbc.Col(
                    dcc.Dropdown(
                        id="symbol-filter-dropdown",
                        options=[],
                        value=[],
                        multi=True,
                        placeholder="🔍 Szűrés szimbólumra (pl. BTC, SOL, NVDAX)...",
                        style={"backgroundColor": "#161920", "color": "#111", "fontSize": "0.85rem"},
                    ),
                    xs=12, md=5, lg=3, className="mb-2 mb-md-0",
                ),
                dbc.Col(
                    dcc.Dropdown(
                        id="sort-by-dropdown",
                        options=SORT_OPTIONS,
                        value="turnover24h",
                        clearable=False,
                        style={"backgroundColor": "#161920", "color": "#111", "fontSize": "0.85rem"},
                    ),
                    xs=8, md=4, lg=2,
                ),
                dbc.Col(
                    dcc.Dropdown(
                        id="card-limit-dropdown",
                        options=[{"label": f"{n} chart", "value": n} for n in [6, 9, 12, 18, 24]],
                        value=12,
                        clearable=False,
                        style={"backgroundColor": "#161920", "color": "#111", "fontSize": "0.85rem"},
                    ),
                    xs=4, md=3, lg=1,
                ),
            ],
            className="align-items-center mb-2 g-2",
        ),

        # Indikátor kapcsolók (tisztán kliensoldalon kapcsolódnak, DB lekérdezés nélkül)
        html.Div(
            [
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
            ],
            style={"padding": "8px 0 12px 0", "borderBottom": "1px solid #23272f", "marginBottom": "14px"},
        ),

        # Dinamikus Chart Grid
        dbc.Row(id="charts-grid-container", className="g-3 mb-4"),

        # Nagyított Fókusz Modal
        dbc.Modal(
            [
                dbc.ModalHeader(
                    dbc.ModalTitle(id="focus-modal-title", className="text-light fw-bold", style={"fontFamily": "monospace"}),
                    close_button=True,
                    className="bg-dark border-secondary",
                ),
                dbc.ModalBody(
                    [
                        html.Div(id="focus-modal-metrics", className="d-flex flex-wrap gap-3 mb-3 p-2 rounded", style={"backgroundColor": "#161920", "fontFamily": "monospace", "fontSize": "0.85rem"}),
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
    style={"backgroundColor": "#0b0d10", "minHeight": "100vh", "paddingBottom": "20px"},
)


# =========================================================
# 5. CALLBACKS
# =========================================================

# 5/A. Watchlist csillagozás (kliensoldali localStorage tárolással)
@callback(
    Output("watchlist-store", "data"),
    Input({"type": "fav-btn", "symbol": ALL}, "n_clicks"),
    State("watchlist-store", "data"),
    prevent_initial_call=True,
)
def toggle_watchlist(_, current_wl):
    triggered = ctx.triggered_id
    if not triggered or not isinstance(triggered, dict):
        return no_update
    if not any(ctx.inputs_list[0][i]["value"] for i in range(len(ctx.inputs_list[0]))):
        return no_update

    sym = triggered.get("symbol")
    wl = list(current_wl or [])
    if sym in wl:
        wl.remove(sym)
    else:
        wl.append(sym)
    return wl


# 5/B. Tab váltáskor a szimbólum-szűrő ürítése
@callback(
    Output("symbol-filter-dropdown", "value"),
    Input("asset-tab-selector", "active_tab"),
    prevent_initial_call=True,
)
def clear_symbol_filter_on_tab_change(_):
    return []


# 5/C. Fő adatbetöltő & Screener Grid építő (NEM fut újra indikátor pipáláskor!)
@callback(
    Output("charts-grid-container", "children"),
    Output("lwc-store", "data"),
    Output("symbol-filter-dropdown", "options"),
    Output("market-summary-badges", "children"),
    Input("page-load-trigger", "children"),
    Input("lwc-timer", "n_intervals"),
    Input("asset-tab-selector", "active_tab"),
    Input("screener-preset", "value"),
    Input("symbol-filter-dropdown", "value"),
    Input("sort-by-dropdown", "value"),
    Input("card-limit-dropdown", "value"),
    Input("watchlist-store", "data"),
    Input("modal-symbol-store", "data"),
    prevent_initial_call=False,
)
def load_screener_and_charts(
    _, n_intervals, active_tab, preset, selected_symbols, sort_col, card_limit, watchlist, modal_symbol
):
    with duck_conn.cursor() as local_conn:
        silver_pl = local_conn.sql("""
            SELECT DISTINCT ON (symbol)
                symbol, timestamp, asset_type, market_type, max_leverage,
                close, smart_close, mark_price, r5, r15, r30, r1h, r24h,
                rsi14, vol_20, range_24h_pos, spread_bps, obi_l1,
                vwap_dev_pct, funding, oi, oi_chg_15m, oi_chg_1h, turnover24h
            FROM pg.silver.bybit_indicators
            WHERE timestamp >= NOW() - INTERVAL '30 minutes'
            ORDER BY symbol, timestamp DESC
        """).pl()

    if silver_pl.height == 0:
        empty_msg = dbc.Alert("Várakozás a Bybit piaci adatokra (silver tábla még üres)...", color="warning")
        return [empty_msg], {}, [], []

    # Piaci összesítő jelvények a fejlécbe
    crypto_df = silver_pl.filter(pl.col("asset_type") == "crypto")
    tradfi_df = silver_pl.filter(pl.col("asset_type") == "tradfi")
    green_cnt = crypto_df.filter(pl.col("r1h") > 0).height
    red_cnt = crypto_df.filter(pl.col("r1h") < 0).height

    badges = [
        dbc.Badge(f"Crypto: {crypto_df.height}", color="secondary", className="px-2 py-1"),
        dbc.Badge(f"TradFi/xStocks: {tradfi_df.height}", color="info", text_color="dark", className="px-2 py-1"),
        dbc.Badge(f"1h Long/Short: {green_cnt} / {red_cnt}", color="dark", className="border border-secondary px-2 py-1"),
    ]

    # Kereshető legördülő opciók az aktív tabhoz
    if active_tab == "watchlist":
        tab_universe = silver_pl.filter(pl.col("symbol").is_in(watchlist or []))
    else:
        tab_universe = silver_pl.filter(pl.col("asset_type") == active_tab)

    dropdown_opts = []
    for r in tab_universe.sort("turnover24h", descending=True, nulls_last=True).iter_rows(named=True):
        r1h = r.get("r1h")
        pct_str = f" ({r1h:+.2f}%)" if r1h is not None else ""
        dropdown_opts.append({"label": f"{r['symbol']}{pct_str}", "value": r["symbol"]})

    # Szűrés & rendezés
    filtered_pl = filter_and_sort_universe(
        df_silver=silver_pl,
        active_tab=active_tab,
        watchlist=watchlist or [],
        preset=preset,
        selected_symbols=selected_symbols,
        sort_col=sort_col,
        limit=int(card_limit or 12),
    )

    display_rows = filtered_pl.to_dicts()
    target_symbols = [r["symbol"] for r in display_rows]

    # Ha a Fókusz Modal nyitva van egy adott párra, annak is biztosítjuk az adatait
    fetch_symbols = list(dict.fromkeys(target_symbols + ([modal_symbol] if modal_symbol else [])))

    if not fetch_symbols:
        empty_tab = dbc.Alert("Nincs megjeleníthető instrumentum a választott szűrőkkel.", color="secondary")
        return [empty_tab], {}, dropdown_opts, badges

    placeholders = ", ".join(["?"] * len(fetch_symbols))
    with duck_conn.cursor() as local_conn:
        candles_pl = local_conn.execute(
            f"""
            SELECT symbol, timestamp, open, high, low, close, volume
            FROM pg.bronze.bybit_candles
            WHERE symbol IN ({placeholders})
              AND timestamp >= NOW() - INTERVAL '26 hours'
            ORDER BY symbol, timestamp
            """,
            fetch_symbols,
        ).pl()

        oi_pl = local_conn.execute(
            f"""
            SELECT symbol, timestamp, oi
            FROM pg.silver.bybit_indicators
            WHERE symbol IN ({placeholders})
              AND timestamp >= NOW() - INTERVAL '26 hours'
              AND oi IS NOT NULL
            ORDER BY symbol, timestamp
            """,
            fetch_symbols,
        ).pl()

    candle_parts = candles_pl.partition_by("symbol", as_dict=True) if candles_pl.height > 0 else {}
    oi_parts = oi_pl.partition_by("symbol", as_dict=True) if oi_pl.height > 0 else {}

    chart_payload = {"charts": {}, "modalSymbol": modal_symbol}
    for sym in fetch_symbols:
        df_c = candle_parts.get((sym,), candles_pl.clear())
        df_o = oi_parts.get((sym,), oi_pl.clear())
        chart_payload["charts"][sym] = process_symbol_candles_polars(df_c, df_o)

    wl_set = set(watchlist or [])
    cards = [build_chart_card(row, row["symbol"] in wl_set) for row in display_rows]

    return cards, chart_payload, dropdown_opts, badges


# 5/D. Fókusz Modal megnyitása / bezárása és részletes metrikák megjelenítése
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

    # Modal bezárása (X vagy ESC)
    if triggered == "focus-modal":
        if not is_open:
            return False, None, no_update, no_update
        return no_update, no_update, no_update, no_update

    if not triggered or not isinstance(triggered, dict):
        return no_update, no_update, no_update, no_update

    if not any(ctx.inputs_list[0][i]["value"] for i in range(len(ctx.inputs_list[0]))):
        return no_update, no_update, no_update, no_update

    sym = triggered.get("symbol")
    with duck_conn.cursor() as local_conn:
        row_df = local_conn.execute(
            """
            SELECT * FROM pg.silver.bybit_indicators
            WHERE symbol = ?
            ORDER BY timestamp DESC
            LIMIT 1
            """,
            [sym],
        ).pl()

    if row_df.height == 0:
        return True, sym, f"{sym} — Részletes nézet", [html.Span("Nincs elérhető metrika.")]

    r = row_df.to_dicts()[0]
    r15_t, r15_c = _fmt_pct(r.get("r15"))
    r1h_t, r1h_c = _fmt_pct(r.get("r1h"))
    r24_t, r24_c = _fmt_pct(r.get("r24h"))
    oi1h_t, oi1h_c = _fmt_pct(r.get("oi_chg_1h"))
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
        html.Span([html.Span("OI 1h: ", className="text-secondary"), html.Span(oi1h_t, className=oi1h_c)]),
        html.Span([html.Span("Funding: ", className="text-secondary"), html.Span(fund_t, className="text-warning")]),
        html.Span([html.Span("OBI L1: ", className="text-secondary"), html.Span(obi_t, className="text-info")]),
        html.Span([html.Span("24h Vol: ", className="text-secondary"), html.Span(_fmt_vol(r.get("turnover24h")), className="text-light")]),
    ]

    return True, sym, f"{sym} ({r.get('asset_type', '').upper()} / {r.get('market_type', '').upper()})", metrics


# 5/E. Kliensoldali chart renderelés (indikátor váltáskor is azonnal fut)
clientside_callback(
    """
    function(payload, indicators) {
        if (!payload || !payload.charts) return "";
        return window.LWCharts(payload, indicators);
    }
    """,
    Output("lwc-render-trigger", "children"),
    Input("lwc-store", "data"),
    Input("indicator-selector", "value"),
)
