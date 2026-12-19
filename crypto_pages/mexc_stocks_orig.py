# 2026.12.17 21.00  — MEXC Stocks / TradFi Screener & Lightweight Charts Dash Page
import inspect
import math
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import polars as pl
import dash
from dash import html, dcc, Input, Output, State, callback, clientside_callback, ALL, ctx, no_update
import dash_bootstrap_components as dbc

try:
    from crypto_assets.mexc_func import (CANDLE_MINUTES, calc_active_tpsl_pct, calc_pos_margin, fetch_candles, fetch_screener_df, fetch_symbols_by_asset_type, fmt_price, fmt_spread, fmt_usdt, fmt_vol, is_valid_num)
    from crypto_assets.mexc_trading import (send_market_order, close_linear_position, get_trading_state, update_linear_tpsl)
except ImportError:
    from mexc_func import (CANDLE_MINUTES, calc_active_tpsl_pct, calc_pos_margin, fetch_candles, fetch_screener_df, fetch_symbols_by_asset_type, fmt_price, fmt_spread, fmt_usdt, fmt_vol, is_valid_num)
    from mexc_trading import (send_market_order, close_linear_position, get_trading_state, update_linear_tpsl)

try:
    from crypto_assets.mexc_func import fetch_symbols_by_asset_type
except ImportError:
    try:
        from mexc_func import fetch_symbols_by_asset_type
    except ImportError:
        fetch_symbols_by_asset_type = None


# =========================================================
# 1. UI CONSTANTS & FILTERING CONFIG
# =========================================================
MIN_STOCK_LEVERAGE = 5
MAX_STOCKS         = 40
MAX_LOG_ENTRIES    = 15
TZ_BUDAPEST        = ZoneInfo("Europe/Budapest")

POS_REFRESH_MS     = 15_000
CHART_REFRESH_MS   = 60_000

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
    "fontSize": "0.73rem",
    "height": "28px",
    "padding": "2px 5px",
}

LEVERAGE_VALUES = [5, 10, 15, 20, 25, 50, 75, 100]
LEVERAGE_OPTIONS = [{"label": f"{lev}x", "value": lev} for lev in LEVERAGE_VALUES]

INDICATOR_OPTIONS = [
    {"label": " EMA50", "value": "ema50"},
    {"label": " SHA50", "value": "sha50"},
    {"label": " SMA50", "value": "sma50"},
    {"label": " BB50", "value": "bb50"},
    {"label": " DC50", "value": "dc50"},
    {"label": " VWAP", "value": "vwap"},
]

def _get_filtered_stocks_df() -> pl.DataFrame:
    """Lekéri a MEXC TradFi/Stock instrumentumokat 24h forgalom szerint csökkenő sorrendben."""
    df = fetch_screener_df(asset_type="tradfi", max_spread_bps=None)
    if df.height == 0:
        return df
    df = df.filter(pl.col("max_leverage").fill_null(0) >= MIN_STOCK_LEVERAGE)
    if df.height == 0:
        return df
    return df.sort("turnover24h", descending=True, nulls_last=True).head(MAX_STOCKS)


def _call_mexc_screener_df(**kwargs) -> pl.DataFrame:
    filtered_kwargs = {k: v for k, v in kwargs.items() if k in _SCREENER_PARAMS}
    return fetch_screener_df(**filtered_kwargs)


def _get_filtered_stocks_df() -> pl.DataFrame:
    """Lekéri a MEXC TradFi/Stock instrumentumokat 24h forgalom szerint csökkenő sorrendben."""
    df = fetch_screener_df(asset_type="tradfi", max_spread_bps=None)
    if df.height == 0:
        return df

    df = df.filter(pl.col("max_leverage").fill_null(0) >= MIN_STOCK_LEVERAGE)
    if df.height == 0:
        return df

    return df.sort("turnover24h", descending=True, nulls_last=True).head(MAX_STOCKS)


# =========================================================
# 3. FORMATTING & CARD BUILDERS
# =========================================================
def _fmt_pct(val) -> tuple[str, str]:
    if not is_valid_num(val):
        return "—", "text-secondary"
    sign = "+" if val > 0 else ""
    color = "text-success" if val > 0 else ("text-danger" if val < 0 else "text-secondary")
    return f"{sign}{val:.1f}%", color


def _pick_default_leverage(max_lev) -> int:
    if not is_valid_num(max_lev) or max_lev <= 0:
        return 20
    cap = min(50, int(max_lev))
    valid = [v for v in LEVERAGE_VALUES if v <= cap]
    return valid[-1] if valid else LEVERAGE_VALUES[0]


def _stats_children(row: dict) -> list:
    r1h_txt, r1h_cls = _fmt_pct(row.get("r1h"))
    r24h_txt, r24h_cls = _fmt_pct(row.get("r24h"))
    spread_txt = fmt_spread(row.get("spread_bps"))
    return [
        html.Span([html.Span("1h:", className="text-secondary"), html.Span(r1h_txt, className=f"fw-semibold {r1h_cls}")]),
        html.Span([html.Span("24h:", className="text-secondary"), html.Span(r24h_txt, className=r24h_cls)]),
        html.Span([html.Span("Spread: ", className="text-secondary"), html.Span(spread_txt, className="text-light")]),
        html.Span(fmt_vol(row.get("turnover24h")), className="text-secondary"),
    ]


def build_chart_card(row: dict, active_pos: dict | None = None) -> dbc.Col:
    sym = row["symbol"]
    safe_id = sym.replace("/", "-")

    lev = row.get("max_leverage")
    badge_txt = f"{int(lev)}x" if is_valid_num(lev) and lev > 0 else "PERP"
    default_lev = _pick_default_leverage(lev)

    if isinstance(active_pos, dict):
        sl_val, tp_val = calc_active_tpsl_pct(active_pos)
    else:
        sl_val, tp_val = 2.5, 3.0

    trade_footer = html.Div(
        [
            dbc.Select(
                id={"type": "ms-lev-select", "symbol": sym},
                options=LEVERAGE_OPTIONS,
                value=default_lev,
                size="sm",
                style={**TRADE_INPUT_STYLE, "width": "65px", "flexShrink": "0"},
            ),
            dbc.Input(
                id={"type": "ms-qty-input", "symbol": sym},
                type="text",
                inputMode="decimal",
                value=1,
                placeholder="Size",
                size="sm",
                style={**TRADE_INPUT_STYLE, "minWidth": "45px", "flex": "1"},
            ),
            dbc.Input(
                id={"type": "ms-sl-pct-input", "symbol": sym},
                type="number",
                value=sl_val,
                min=-10.0,
                max=7.0,
                step=0.5,
                debounce=True,
                placeholder="SL%",
                size="sm",
                style={**TRADE_INPUT_STYLE, "width": "55px", "flexShrink": "0", "borderColor": "#5c2b2e"},
            ),
            dbc.Input(
                id={"type": "ms-tp-pct-input", "symbol": sym},
                type="number",
                value=tp_val,
                min=1.0,
                max=15.0,
                step=1,
                debounce=True,
                placeholder="TP%",
                size="sm",
                style={**TRADE_INPUT_STYLE, "width": "50px", "flexShrink": "0", "borderColor": "#1f4e38"},
            ),
            dbc.Button(
                "LONG",
                id={"type": "ms-long-btn", "symbol": sym},
                color="success",
                size="sm",
                n_clicks=0,
                className="fw-bold",
                style={"fontSize": "0.70rem", "height": "25px", "padding": "0 5px", "flexShrink": "0"},
            ),
            dbc.Button(
                "SHORT",
                id={"type": "ms-short-btn", "symbol": sym},
                color="danger",
                size="sm",
                n_clicks=0,
                className="fw-bold",
                style={"fontSize": "0.70rem", "height": "25px", "padding": "0 5px", "flexShrink": "0"},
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
                                html.Span(badge_txt, className="badge bg-dark text-info border border-secondary", style={"fontSize": "0.65rem"}),
                            ],
                            className="d-flex align-items-center",
                        ),
                        html.Div(
                            [
                                html.Span(
                                    fmt_price(row.get("close")),
                                    id={"type": "ms-card-price", "symbol": sym},
                                    className="text-light me-2",
                                    style={"fontFamily": "monospace", "fontSize": "0.85rem"},
                                ),
                            ],
                            className="d-flex align-items-center",
                        ),
                    ],
                    className="d-flex justify-content-between align-items-center mb-1",
                ),
                html.Div(
                    _stats_children(row),
                    id={"type": "ms-card-stats", "symbol": sym},
                    className="d-flex justify-content-between mb-1",
                    style={"fontSize": "0.68rem", "fontFamily": "monospace"},
                ),
                html.Div(id=f"chart-{safe_id}", style={"width": "100%", "height": "170px"}),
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
        header_txt = "Order Filled"
        icon = "success"
        border_col = "#198754"
        text_col = "#75b798"
    elif status == "slippage":
        header_txt = "Slippage Limit Exceeded"
        icon = "warning"
        border_col = "#fd7e14"
        text_col = "#fd7e14"
    else:
        header_txt = "Order Error"
        icon = "danger"
        border_col = "#dc3545"
        text_col = "#ea868f"

    return dbc.Toast(
        html.Div(entry.get("message", ""), style={"fontFamily": "monospace", "fontSize": "0.8rem", "color": text_col}),
        id=f"ms-toast-{entry.get('uid', int(time.time() * 1000))}",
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
dash.register_page(__name__, path="/mexc-stocks", name="Mexc Stocks", order=3, assets_folder="crypto_assets")

layout = dbc.Container(
    [
        html.Div(id="ms-page-load-trigger", style={"display": "none"}),
        html.Div(id="ms-lwc-render-trigger", style={"display": "none"}),
        dcc.Interval(id="ms-lwc-timer", interval=CHART_REFRESH_MS, n_intervals=0),
        dcc.Interval(id="ms-pos-timer", interval=POS_REFRESH_MS, n_intervals=0),
        dcc.Store(id="ms-lwc-store"),
        dcc.Store(id="ms-grid-symbols-store", data=[]),
        dcc.Store(id="ms-active-levels-store", data={}),
        dcc.Store(id="ms-open-symbols-store", data=[]),
        dcc.Store(id="ms-trade-log-store", data=[]),

        # Floating Toast container (top-right)
        html.Div(
            id="ms-toast-container",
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
                html.H3("MEXC Stocks Screener", className="text-light fw-bold mb-0 me-3"),
                html.Div(id="ms-market-summary-badges", className="d-flex gap-2 flex-wrap"),
            ],
            className="d-flex align-items-center flex-wrap gap-2 mb-3",
        ),

        dbc.Row(
            [
                dbc.Col(
                    dbc.Checklist(
                        id="ms-indicator-selector",
                        options=INDICATOR_OPTIONS,
                        value=["ema50", "vwap"],
                        inline=True,
                        switch=True,
                        className="text-light",
                        style={"fontSize": "0.85rem"},
                        input_checked_style={"backgroundColor": "#198754", "borderColor": "#198754"},
                    ),
                    xs=12,
                    lg=10,
                    className="mb-2 mb-lg-0",
                ),
                dbc.Col(
                    dcc.Dropdown(
                        id="ms-card-limit-dropdown",
                        options=[{"label": "Active Trades", "value": "active_trades"}]+ [{"label": f"{n} charts", "value": n} for n in [9, 12, 15, 21, 24]],
                        value=12, clearable=False, searchable=False,
                        style={"backgroundColor": "#161920", "color": "#111", "fontSize": "0.85rem"},
                    ), xs=6, sm=4, lg=2),

            ],
            className="align-items-center justify-content-between g-2",
            style={"paddingBottom": "12px", "borderBottom": "1px solid #23272f", "marginBottom": "14px"},
        ),

        dbc.Row(id="ms-charts-grid-container", className="g-3 mb-4"),

        # =========================================================
        # TRADING INFO PANEL (3 BLOCKS BELOW CHARTS)
        # =========================================================
        html.Div(
            [
                html.H5("MEXC STOCKS Trading Info & Position Management", className="text-light fw-bold mb-3"),

                # 1. Account / Risk Summary
                html.Div(id="ms-account-summary-panel", className="mb-3"),

                # 2. Active Positions & TP/SL Levels
                html.Div(
                    [
                        html.Div(
                            [
                                html.Span("MEXC STOCKS Active Positions & TP/SL Levels", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                                html.Span(
                                    f"Live MEXC USDT-M Swap ({POS_REFRESH_MS // 1000}s refresh)",
                                    className="text-secondary",
                                    style={"fontSize": "0.75rem", "fontFamily": "monospace"},
                                ),
                            ],
                            className="d-flex justify-content-between align-items-center mb-2",
                        ),
                        html.Div(id="ms-positions-table-panel"),
                    ],
                    style=PANEL_STYLE,
                    className="mb-3",
                ),

                # 3. Execution Log
                html.Div(
                    [
                        html.Div(
                            [
                                html.Span("MEXC STOCKS Execution Log", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                                dbc.Button(
                                    "Clear Log",
                                    id="ms-clear-log-btn",
                                    color="secondary",
                                    outline=True,
                                    size="sm",
                                    n_clicks=0,
                                    style={"fontSize": "0.72rem", "padding": "2px 8px"},
                                ),
                            ],
                            className="d-flex justify-content-between align-items-center mb-2",
                        ),
                        html.Div(id="ms-execution-log-panel"),
                    ],
                    style=PANEL_STYLE,
                ),
            ],
            style={"paddingTop": "18px", "borderTop": "1px solid #23272f"},
        ),
    ],
    fluid=True,
    className="px-1",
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
def _extract_open_symbols(active_levels: dict | None) -> list[str]:
    if not isinstance(active_levels, dict):
        return []
    return sorted(sym for sym, val in active_levels.items() if not str(sym).startswith("_") and isinstance(val, dict))


@callback(
    Output("ms-open-symbols-store", "data"),
    Input("ms-active-levels-store", "data"),
    State("ms-open-symbols-store", "data"),
    prevent_initial_call=False,
)
def sync_mexc_stocks_open_symbols(active_levels, current_open_syms):
    new_syms = _extract_open_symbols(active_levels)
    if new_syms == (current_open_syms or []):
        return no_update
    return new_syms


@callback(
    Output("ms-charts-grid-container", "children"),
    Output("ms-grid-symbols-store", "data"),
    Input("ms-page-load-trigger", "children"),
    Input("ms-card-limit-dropdown", "value"),
    Input("ms-open-symbols-store", "data"),
    State("ms-trade-log-store", "data"),
    State("ms-active-levels-store", "data"),
    prevent_initial_call=False,
)
def build_mexc_stocks_chart_grid(_, limit_val, open_symbols, trade_log, active_levels):
    open_syms = list(open_symbols or [])
    is_active_view = limit_val == "active_trades"

    # Normál nézetben ne ugorjon szét a rács közvetlenül egy gombnyomás után
    if ctx.triggered_id == "ms-open-symbols-store":
        if not is_active_view and bool(trade_log):
            return no_update, no_update

    levels_map = active_levels or {}

    if is_active_view:
        if not open_syms:
            return [dbc.Alert("No active TradFi/Stocks trades open.", color="secondary")], []

        active_df = fetch_screener_df(symbols=open_syms)
        if active_df.height == 0:
            return [dbc.Alert("No candle data available for active positions.", color="warning")], []

        rows_by_sym = {r["symbol"]: r for r in active_df.to_dicts()}
        rows = [rows_by_sym[s] for s in open_syms if s in rows_by_sym]
        return [build_chart_card(r, active_pos=levels_map.get(r["symbol"])) for r in rows], [r["symbol"] for r in rows]

    stock_df = _get_filtered_stocks_df()
    if open_syms and stock_df.height > 0:
        stock_df = stock_df.filter(~pl.col("symbol").is_in(open_syms))

    if stock_df.height == 0:
        empty_msg = dbc.Alert(
            "Waiting for MEXC TradFi/Stocks market data (bronze.mexc_candles has no tradfi rows)...",
            color="warning",
        )
        return [empty_msg], []

    rows = stock_df.head(int(limit_val or 12)).to_dicts()
    if not rows:
        return [dbc.Alert("No MEXC Stocks instruments available to display.", color="secondary")], []

    return [build_chart_card(r, active_pos=levels_map.get(r["symbol"])) for r in rows], [r["symbol"] for r in rows]



@callback(
    Output({"type": "ms-card-price", "symbol": ALL}, "children"),
    Output({"type": "ms-card-stats", "symbol": ALL}, "children"),
    Output("ms-market-summary-badges", "children"),
    Input("ms-lwc-timer", "n_intervals"),
    Input("ms-grid-symbols-store", "data"),
    State("ms-open-symbols-store", "data"),
    prevent_initial_call=False,
)
def refresh_mexc_stocks_card_stats(_, __, open_symbols):
    price_ids = [o["id"]["symbol"] for o in ctx.outputs_list[0]]
    stats_ids = [o["id"]["symbol"] for o in ctx.outputs_list[1]]
    open_syms = list(open_symbols or [])

    df = _get_filtered_stocks_df()
    rows = {r["symbol"]: r for r in df.to_dicts()} if df.height > 0 else {}

    missing_syms = [s for s in price_ids if s not in rows]
    if missing_syms:
        extra_df = fetch_screener_df(symbols=missing_syms)
        if extra_df.height > 0:
            rows.update({r["symbol"]: r for r in extra_df.to_dicts()})

    if df.height == 0 and not rows:
        return ([no_update] * len(price_ids), [no_update] * len(stats_ids), [])

    green_cnt = df.filter(pl.col("r1h") > 0).height if df.height > 0 else 0
    red_cnt = df.filter(pl.col("r1h") < 0).height if df.height > 0 else 0
    badges = [
        dbc.Badge(f"Stocks / TradFi: {df.height}", color="info", text_color="dark", className="px-2 py-1"),
        dbc.Badge(f"Active: {len(open_syms)}", color="secondary", className="px-2 py-1"),
        dbc.Badge(f"1h Long/Short: {green_cnt} / {red_cnt}", color="dark", className="border border-secondary px-2 py-1"),
        dbc.Badge(f"Timeframe: {CANDLE_MINUTES}m", color="dark", className="border border-secondary px-2 py-1"),
    ]

    prices = [fmt_price(rows[s].get("close")) if s in rows else no_update for s in price_ids]
    stats  = [_stats_children(rows[s]) if s in rows else no_update for s in stats_ids]
    return prices, stats, badges



@callback(
    Output("ms-lwc-store", "data"),
    Input("ms-lwc-timer", "n_intervals"),
    Input("ms-grid-symbols-store", "data"),
    prevent_initial_call=False,
)
def load_mexc_stocks_chart_data(_, symbols):
    if not symbols:
        return {}
    return {"charts": fetch_candles(symbols)}


def _parse_pct_input(raw_val, default_pct: float = 0.01, allow_negative: bool = False) -> float:
    if raw_val in (None, ""):
        return 0.0
    try:
        val = float(raw_val)
    except (TypeError, ValueError):
        return default_pct
    if not math.isfinite(val):
        return default_pct
    return (val if allow_negative else max(0.0, val)) / 100.0



@callback(
    Output("ms-toast-container", "children"),
    Output("ms-trade-log-store", "data"),
    Output("ms-active-levels-store", "data"),
    Input({"type": "ms-long-btn", "symbol": ALL}, "n_clicks"),
    Input({"type": "ms-short-btn", "symbol": ALL}, "n_clicks"),
    State({"type": "ms-lev-select", "symbol": ALL}, "value"),
    State({"type": "ms-lev-select", "symbol": ALL}, "id"),
    State({"type": "ms-qty-input", "symbol": ALL}, "value"),
    State({"type": "ms-qty-input", "symbol": ALL}, "id"),
    State({"type": "ms-sl-pct-input", "symbol": ALL}, "value"),
    State({"type": "ms-sl-pct-input", "symbol": ALL}, "id"),
    State({"type": "ms-tp-pct-input", "symbol": ALL}, "value"),
    State({"type": "ms-tp-pct-input", "symbol": ALL}, "id"),
    State("ms-trade-log-store", "data"),
    State("ms-active-levels-store", "data"),
    prevent_initial_call=True,
)
def handle_mexc_stocks_trade_button_click(
    _,
    __,
    lev_vals,
    lev_ids,
    qty_vals,
    qty_ids,
    sl_vals,
    sl_ids,
    tp_vals,
    tp_ids,
    trade_log,
    active_levels,
):
    if not ctx.triggered or not isinstance(ctx.triggered_id, dict):
        return no_update, no_update, no_update

    clicks = ctx.triggered[0].get("value")
    if not clicks or clicks <= 0:
        return no_update, no_update, no_update

    btn_type = ctx.triggered_id.get("type")
    symbol = ctx.triggered_id.get("symbol")
    if btn_type not in {"ms-long-btn", "ms-short-btn"} or not symbol:
        return no_update, no_update, no_update

    side = "buy" if btn_type == "ms-long-btn" else "sell"
    side_lbl = "LONG" if side == "buy" else "SHORT"

    lev_map = {item["symbol"]: val for item, val in zip(lev_ids, lev_vals)}
    qty_map = {item["symbol"]: val for item, val in zip(qty_ids, qty_vals)}
    sl_map  = {item["symbol"]: val for item, val in zip(sl_ids, sl_vals)}
    tp_map  = {item["symbol"]: val for item, val in zip(tp_ids, tp_vals)}

    leverage = int(lev_map.get(symbol) or 20)
    raw_qty = str(qty_map.get(symbol) or "").replace(",", ".").strip()
    try:
        qty = float(raw_qty)
    except ValueError:
        qty = 0.0

    now_str = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
    if not math.isfinite(qty) or qty <= 0:
        log_entry = {
            "uid": int(time.time() * 1000),
            "time": now_str,
            "symbol": symbol,
            "side": side_lbl,
            "leverage": leverage,
            "status": "error",
            "message": f"{symbol}: Invalid order size ({raw_qty or 'empty'}).",
        }
        updated_log = [log_entry] + list(trade_log or [])[: MAX_LOG_ENTRIES - 1]
        return _build_trade_toast(log_entry), updated_log, no_update

    sl_pct = _parse_pct_input(sl_map.get(symbol), default_pct=0.01, allow_negative=True)
    tp_pct = _parse_pct_input(tp_map.get(symbol), default_pct=0.01, allow_negative=False)


    res = send_market_order(
        symbol=symbol,
        side=side,
        qty=qty,
        leverage=leverage,
        sl_pct=sl_pct,
        tp_pct=tp_pct,
    )

    log_entry = {
        "uid": int(time.time() * 1000),
        "time": now_str,
        "symbol": symbol,
        "side": side_lbl,
        "leverage": leverage,
        "status": res.get("status", "error"),
        "message": res.get("message", "Unknown error during order execution."),
    }

    updated_log = [log_entry] + list(trade_log or [])[: MAX_LOG_ENTRIES - 1]
    toast = _build_trade_toast(log_entry)

    if res.get("ok"):
        levels = dict(active_levels or {})
        levels[symbol] = {
            "side": side_lbl,
            "entry": res["entry_price"],
            "tp": res["tp_price"],
            "sl": res["sl_price"],
            "updated_at": log_entry["uid"],
        }
        levels["_action_ts"] = log_entry["uid"]
        return toast, updated_log, levels

    return toast, updated_log, no_update


@callback(
    Output("ms-toast-container", "children", allow_duplicate=True),
    Output("ms-trade-log-store", "data", allow_duplicate=True),
    Output("ms-active-levels-store", "data", allow_duplicate=True),
    Input({"type": "ms-close-pos-btn", "symbol": ALL}, "n_clicks"),
    Input({"type": "ms-close-half-btn", "symbol": ALL}, "n_clicks"),
    State("ms-trade-log-store", "data"),
    State("ms-active-levels-store", "data"),
    prevent_initial_call=True,
)
def handle_mexc_stocks_close_position_click(_, __, trade_log, active_levels):
    if not ctx.triggered or not isinstance(ctx.triggered_id, dict):
        return no_update, no_update, no_update

    clicks = ctx.triggered[0].get("value")
    if not clicks or clicks <= 0:
        return no_update, no_update, no_update

    btn_type = ctx.triggered_id.get("type")
    if btn_type not in {"ms-close-pos-btn", "ms-close-half-btn"}:
        return no_update, no_update, no_update

    symbol = ctx.triggered_id.get("symbol")
    if not symbol:
        return no_update, no_update, no_update

    is_half = btn_type == "ms-close-half-btn"
    res = close_linear_position(symbol=symbol, fraction=0.5 if is_half else 1.0)

    now_str = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
    log_entry = {
        "uid": int(time.time() * 1000),
        "time": now_str,
        "symbol": symbol,
        "side": res.get("side", "CLOSE 50%" if is_half else "CLOSE"),
        "status": res.get("status", "error"),
        "message": res.get("message", f"{symbol}: Unknown close error."),
    }

    updated_log = [log_entry] + list(trade_log or [])[: MAX_LOG_ENTRIES - 1]
    toast = _build_trade_toast(log_entry)

    levels = dict(active_levels or {})
    if res.get("ok") and res.get("closed_full", not is_half):
        levels.pop(symbol, None)
    levels["_last_close_ts"] = log_entry["uid"]
    levels["_action_ts"] = log_entry["uid"]

    return toast, updated_log, levels


@callback(
    Output("ms-toast-container", "children", allow_duplicate=True),
    Output("ms-trade-log-store", "data", allow_duplicate=True),
    Output("ms-active-levels-store", "data", allow_duplicate=True),
    Input({"type": "ms-sl-pct-input", "symbol": ALL}, "value"),
    Input({"type": "ms-tp-pct-input", "symbol": ALL}, "value"),
    State("ms-trade-log-store", "data"),
    State("ms-active-levels-store", "data"),
    prevent_initial_call=True,
)
def handle_mexc_stocks_tpsl_input_change(_, __, trade_log, active_levels):
    if not ctx.triggered or len(ctx.triggered) != 1 or not isinstance(ctx.triggered_id, dict):
        return no_update, no_update, no_update

    input_type = ctx.triggered_id.get("type")
    symbol = ctx.triggered_id.get("symbol")
    if input_type not in {"ms-sl-pct-input", "ms-tp-pct-input"} or not symbol:
        return no_update, no_update, no_update

    levels = dict(active_levels or {})
    pos_lvl = levels.get(symbol)
    if not isinstance(pos_lvl, dict) or not pos_lvl.get("entry"):
        return no_update, no_update, no_update

    raw_val = ctx.triggered[0].get("value")
    if raw_val in (None, ""):
        return no_update, no_update, no_update
    try:
        raw_f = float(raw_val)
    except (TypeError, ValueError):
        return no_update, no_update, no_update
    if not math.isfinite(raw_f):
        return no_update, no_update, no_update

    cur_sl_pct, cur_tp_pct = calc_active_tpsl_pct(pos_lvl)
    if input_type == "sl-pct-input" and cur_sl_pct is not None and abs(raw_f - cur_sl_pct) < 1e-6:
        return no_update, no_update, no_update
    if input_type == "tp-pct-input" and cur_tp_pct is not None and abs(raw_f - cur_tp_pct) < 1e-6:
        return no_update, no_update, no_update

    pct = _parse_pct_input(raw_f, default_pct=0.01, allow_negative=(input_type == "ms-sl-pct-input"))

    res = update_linear_tpsl(
        symbol=symbol,
        sl_pct=pct if input_type == "ms-sl-pct-input" else None,
        tp_pct=pct if input_type == "ms-tp-pct-input" else None,
        fallback_sl=pos_lvl.get("sl"),
        fallback_tp=pos_lvl.get("tp"),
    )

    now_str = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
    log_entry = {
        "uid": int(time.time() * 1000),
        "time": now_str,
        "symbol": symbol,
        "side": "TP/SL",
        "status": res.get("status", "error"),
        "message": res.get("message", f"{symbol}: TP/SL update error."),
    }

    updated_log = [log_entry] + list(trade_log or [])[: MAX_LOG_ENTRIES - 1]
    toast = _build_trade_toast(log_entry)

    if res.get("ok"):
        levels[symbol] = {
            "side": res["side"],
            "entry": res["entry_price"],
            "tp": res["tp_price"],
            "sl": res["sl_price"],
            "updated_at": log_entry["uid"],
        }
        levels["_action_ts"] = log_entry["uid"]
        return toast, updated_log, levels

    return toast, updated_log, no_update


@callback(
    Output("ms-trade-log-store", "data", allow_duplicate=True),
    Input("ms-clear-log-btn", "n_clicks"),
    prevent_initial_call=True,
)
def clear_mexc_stocks_execution_log(n_clicks):
    if not n_clicks:
        return no_update
    return []


@callback(
    Output("ms-execution-log-panel", "children"),
    Input("ms-trade-log-store", "data"),
    prevent_initial_call=False,
)
def render_mexc_stocks_execution_log_table(trade_log):
    entries = trade_log or []
    if not entries:
        return html.Div(
            "No order events recorded in this session yet.",
            className="text-secondary",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )

    rows = []
    for item in entries:
        st = item.get("status", "error")
        if st == "filled":
            badge = dbc.Badge("FILLED", color="success", className="px-2")
            msg_style = {"color": "#75b798"}
        elif st == "slippage":
            badge = dbc.Badge("SLIPPAGE", color=None, style={"backgroundColor": "#fd7e14", "color": "#111"}, className="px-2")
            msg_style = {"color": "#fd7e14"}
        else:
            badge = dbc.Badge("ERROR", color="danger", className="px-2")
            msg_style = {"color": "#ea868f"}

        side_txt = item.get("side", "—")
        if side_txt == "LONG":
            side_cls = "text-success fw-bold"
        elif side_txt == "SHORT":
            side_cls = "text-danger fw-bold"
        elif side_txt in {"CLOSE", "CLOSE 50%", "TP/SL"}:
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
                    html.Th("Time"),
                    html.Th("Symbol"),
                    html.Th("Side"),
                    html.Th("Status"),
                    html.Th("Details"),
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
    Output("ms-account-summary-panel", "children"),
    Output("ms-positions-table-panel", "children"),
    Output("ms-active-levels-store", "data", allow_duplicate=True),
    Input("ms-page-load-trigger", "children"),
    Input("ms-pos-timer", "n_intervals"),
    Input("ms-active-levels-store", "data"),
    prevent_initial_call="initial_duplicate",
)
def refresh_mexc_stocks_live_account_and_positions(_, n_intervals, active_levels):
    triggered = ctx.triggered_id
    levels_map = active_levels or {}
    force = triggered == "ms-active-levels-store" and bool(levels_map.get("_action_ts"))
    state = get_trading_state(force=force)
    summary = state.get("summary", {})
    all_positions = state.get("positions", [])

    tradfi_syms = fetch_symbols_by_asset_type("tradfi")
    positions = [
        p for p in all_positions
        if p.get("symbol") in tradfi_syms
        or p.get("symbol", "").split("/", 1)[0].upper().endswith("STOCK")
    ]


    if state.get("ok") and triggered != "ms-active-levels-store":
        live_levels = {}
        for p in positions:
            sym = p.get("symbol")
            if not sym:
                continue
            saved = levels_map.get(sym) if isinstance(levels_map.get(sym), dict) else {}
            live_levels[sym] = {
                "side": p.get("side"),
                "entry": p.get("entry_price"),
                "tp": p.get("tp_price") if p.get("tp_price") is not None else saved.get("tp"),
                "sl": p.get("sl_price") if p.get("sl_price") is not None else saved.get("sl"),
            }

        clean_current = {
            k: {fld: v.get(fld) for fld in ("side", "entry", "tp", "sl")}
            for k, v in levels_map.items()
            if not k.startswith("_") and isinstance(v, dict)
        }
        levels_out = live_levels if live_levels != clean_current else no_update
    else:
        levels_out = no_update

    pos_margins = [calc_pos_margin(p) for p in positions]
    total_used_margin = sum(pos_margins)
    total_notional = sum(float(p.get("notional") or 0.0) for p in positions)
    upnl_val = sum(float(p.get("upnl") or 0.0) for p in positions)
    upnl_cls = "text-success" if upnl_val > 0 else ("text-danger" if upnl_val < 0 else "text-light")

    kpi_items = [
        ("Available USDT", fmt_usdt(summary.get("free_usdt", 0.0)), "text-info"),
        ("Total Equity", fmt_usdt(summary.get("total_usdt", 0.0)), "text-light"),
        ("Stocks Margin", fmt_usdt(total_used_margin), "text-warning"),
        ("Stocks Notional", fmt_usdt(total_notional), "text-light"),
        ("Stocks uPnL", fmt_usdt(upnl_val, signed=True), upnl_cls),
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
            f"MEXC API unavailable: {state.get('error', 'unknown error')}",
            className="text-warning",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )
        return kpi_cards, pos_view, levels_out

    if not positions:
        pos_view = html.Div(
            "No open TradFi/Stocks swap positions.",
            className="text-secondary",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )
        return kpi_cards, pos_view, levels_out

    pos_rows = []
    for p, p_margin in zip(positions, pos_margins):
        is_long = p["side"] == "LONG"
        side_badge = dbc.Badge("LONG", color="success") if is_long else dbc.Badge("SHORT", color="danger")
        p_upnl = float(p.get("upnl") or 0.0)
        p_upnl_cls = "text-success fw-bold" if p_upnl > 0 else ("text-danger fw-bold" if p_upnl < 0 else "text-secondary")
        p_upnl_pct_txt, p_upnl_pct_cls = _fmt_pct(p.get("upnl_pct"))
        lev_txt = f"{p['leverage']}x" if p.get("leverage") else "—"

        saved = levels_map.get(p["symbol"]) if isinstance(levels_map.get(p["symbol"]), dict) else {}
        tp_val = p.get("tp_price") if p.get("tp_price") is not None else saved.get("tp")
        sl_val = p.get("sl_price") if p.get("sl_price") is not None else saved.get("sl")

        coins = float(p.get("coins") or p.get("contracts") or 0.0)
        size_txt = f"{coins:g}"

        entry_px = float(p.get("entry_price") or 0.0)
        if is_valid_num(sl_val) and float(sl_val) > 0 and entry_px > 0:
            sl_f = float(sl_val)
            in_profit = (sl_f > entry_px) if is_long else (sl_f < entry_px)
            is_be = abs(sl_f - entry_px) / entry_px < 1e-6
            sl_cls = "text-info" if is_be else ("text-success" if in_profit else "text-danger")
        else:
            sl_cls = "text-danger"

        pos_rows.append(
            html.Tr(
                [
                    html.Td(p["symbol"], className="text-light fw-bold"),
                    html.Td(side_badge),
                    html.Td(size_txt, className="text-light"),
                    html.Td(lev_txt, className="text-info"),
                    html.Td(fmt_price(p.get("entry_price")), className="text-light"),
                    html.Td(fmt_price(p.get("mark_price")), className="text-secondary"),
                    html.Td(fmt_price(tp_val), className="text-success"),
                    html.Td(fmt_price(sl_val), className=sl_cls),
                    html.Td(fmt_usdt(p.get("notional", 0.0)), className="text-light"),
                    html.Td(fmt_usdt(p_margin), className="text-warning"),
                    html.Td(fmt_usdt(p_upnl, signed=True), className=p_upnl_cls),
                    html.Td(p_upnl_pct_txt, className=f"fw-bold {p_upnl_pct_cls}"),
                    html.Td(
                        html.Div(
                            [
                                dbc.Button(
                                    "Close Half",
                                    id={"type": "ms-close-half-btn", "symbol": p["symbol"]},
                                    color="warning",
                                    outline=True,
                                    size="sm",
                                    n_clicks=0,
                                    className="fw-bold",
                                    style={"fontSize": "0.72rem", "padding": "1px 8px", "whiteSpace": "nowrap"},
                                ),
                                dbc.Button(
                                    "Close",
                                    id={"type": "ms-close-pos-btn", "symbol": p["symbol"]},
                                    color="danger",
                                    outline=True,
                                    size="sm",
                                    n_clicks=0,
                                    className="fw-bold",
                                    style={"fontSize": "0.72rem", "padding": "1px 8px", "whiteSpace": "nowrap"},
                                ),
                            ],
                            className="d-flex justify-content-end gap-1",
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
                    html.Th("Symbol"),
                    html.Th("Side"),
                    html.Th("Size"),
                    html.Th("Leverage"),
                    html.Th("Entry Price"),
                    html.Th("Mark Price"),
                    html.Th("Take Profit"),
                    html.Th("Stop Loss"),
                    html.Th("Notional"),
                    html.Th("Margin"),
                    html.Th("uPnL"),
                    html.Th("uPnL %"),
                    html.Th("Action", className="text-end"),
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

    return kpi_cards, pos_table, levels_out


# =========================================================
# 6. CLIENTSIDE RENDERING (lwc_charts.js)
# =========================================================
clientside_callback(
    """
    function(payload, indicators, levels) {
        if (!payload || !payload.charts) return window.dash_clientside.no_update;
        return window.MEXC_Charts(payload, indicators, levels || {});
    }
    """,
    Output("ms-lwc-render-trigger", "children"),
    Input("ms-lwc-store", "data"),
    Input("ms-indicator-selector", "value"),
    Input("ms-active-levels-store", "data"),
)
