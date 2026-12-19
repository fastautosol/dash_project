# 2026.12.19 20.00  — Unified Crypto & Stocks Screener Template (based on bybit_crypto)
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
import math
import time
from zoneinfo import ZoneInfo

import dash
from dash import ALL, Input, Output, State, callback, clientside_callback, ctx, dcc, html, no_update
import dash_bootstrap_components as dbc
import polars as pl

from crypto_assets.exchange_data import (ExchangeDataClient, MAX_CANDLES, TZ_BUDAPEST, calc_active_tpsl_pct, calc_pos_margin, fmt_price, fmt_spread, fmt_usdt, fmt_vol, is_valid_num, is_valid_symbol)
from crypto_assets.exchange_trading import CLOSED_TTL_SEC, STATE_TTL_SEC, TradingEngine

TZ_BUDAPEST = ZoneInfo("Europe/Budapest")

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
    "fontSize": "0.84rem",
    "height": "28px",
    "padding": "2px 5px",
}

SCROLL_PANEL_STYLE = {
    "height": "200px",
    "overflowY": "auto",
    "overflowX": "auto",
}

STICKY_TH_STYLE = {
    "position": "sticky",
    "top": 0,
    "zIndex": 2,
    "backgroundColor": "#111317",
    "boxShadow": "inset 0 -1px 0 #2c313c",
}

INDICATOR_OPTIONS = [
    {"label": " EMA50", "value": "ema50"},
    {"label": " SHA50", "value": "sha50"},
    {"label": " SMA50", "value": "sma50"},
    {"label": " BB50", "value": "bb50"},
    {"label": " DC50", "value": "dc50"},
    {"label": " VWAP", "value": "vwap"},
]

BASE_SORT_OPTIONS = [
    {"label": "Active Trades", "value": "active_trades"},
    {"label": "24h Volume (USDT)", "value": "turnover24h:desc"},
    {"label": "15m Long (%)", "value": "r15:desc"},
    {"label": "1h Long (%)", "value": "r1h:desc"},
    {"label": "15m Short (%)", "value": "r15:asc"},
    {"label": "1h Short (%)", "value": "r1h:asc"},
    {"label": "OI 15m (%)", "value": "oi_chg_15m:desc"},
    {"label": "OI 1h (%)", "value": "oi_chg_1h:desc"},
]

CARD_LIMIT_OPTIONS = [{"label": f"{n} charts", "value": n} for n in [6, 9, 12, 15, 18, 21]]


@dataclass(frozen=True)
class ExchangeAdapter:
    candle_minutes: int
    calc_active_tpsl_pct: Callable
    calc_pos_margin: Callable
    fetch_candles: Callable
    fetch_screener_df: Callable
    fmt_price: Callable
    fmt_spread: Callable
    fmt_usdt: Callable
    fmt_vol: Callable
    is_valid_num: Callable
    send_market_order: Callable
    close_linear_position: Callable
    get_trading_state: Callable
    update_linear_tpsl: Callable
    get_closed_positions: Callable | None = None
    get_recent_alerts: Callable | None = None
    get_recent_alert_symbols: Callable | None = None


@dataclass(frozen=True)
class ScreenerConfig:
    prefix: str
    page_name: str
    order: int
    page_title: str
    section_title: str
    asset_label: str
    exchange_name: str
    positions_subtitle: str
    closed_subtitle: str
    empty_grid_msg: str
    adapter: ExchangeAdapter
    fetch_grid_df: Callable[[], pl.DataFrame]
    make_position_filter: Callable[[], Callable[[dict], bool]]
    path: str | None = None
    assets_folder: str = "crypto_assets"
    badge_label: str | None = None
    max_spread_bps: float | None = None
    pos_refresh_ms: int = 15_000
    chart_refresh_ms: int = 15_000
    max_log_entries: int = 15
    max_closed_positions: int = 50
    default_indicators: list[str] = field(default_factory=lambda: ["ema50", "sma50"])
    default_card_limit: int = 12
    leverage_values: tuple[int, ...] = (5, 10, 15, 20, 25, 50, 75, 100)
    default_qty: str = "1"
    default_sl: float = 3.0
    default_tp: float = 5.0
    sl_min: float = -15.0
    sl_max: float = 5.0
    tp_min: float = 1.0
    tp_max: float = 25.0


def _extract_open_symbols(active_levels: dict | None) -> list[str]:
    if not isinstance(active_levels, dict):
        return []
    return sorted(
        sym for sym, val in active_levels.items()
        if not str(sym).startswith("_") and isinstance(val, dict)
    )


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


def _parse_positive_qty(raw_val) -> tuple[float, str]:
    txt = str(raw_val if raw_val is not None else "").replace(",", ".").strip()
    if not txt:
        return 0.0, "empty"
    try:
        val = float(txt)
    except ValueError:
        return 0.0, txt
    if not math.isfinite(val) or val <= 0:
        return 0.0, txt
    return val, txt


def _is_sl_be_or_profit(sl_val, entry_px: float, is_long: bool, is_valid_num: Callable) -> bool:
    if not is_valid_num(sl_val) or float(sl_val) <= 0 or entry_px <= 0:
        return False
    sl_f = float(sl_val)
    return (sl_f >= entry_px * (1.0 - 1e-4)) if is_long else (sl_f <= entry_px * (1.0 + 1e-4))


def build_screener_page(cfg: ScreenerConfig):
    ad = cfg.adapter
    prefix = cfg.prefix
    badge_label = cfg.badge_label or cfg.asset_label
    has_alerts = ad.get_recent_alerts is not None and ad.get_recent_alert_symbols is not None

    cid = lambda name: f"{prefix}-{name}"
    pid = lambda name, sym: {"type": f"{prefix}-{name}", "symbol": sym}

    leverage_values = list(cfg.leverage_values)
    leverage_options = [{"label": f"{lev}x", "value": lev} for lev in leverage_values]

    sort_options = (
        [{"label": "Recent Trading Alerts", "value": "recent_alerts"}] + BASE_SORT_OPTIONS
        if has_alerts
        else list(BASE_SORT_OPTIONS)
    )
    sort_columns = {opt["value"].split(":")[0] for opt in sort_options}

    # --- Formatters ---
    def _fmt_pct(val) -> tuple[str, str]:
        if not ad.is_valid_num(val):
            return "—", "text-secondary"
        sign = "+" if val > 0 else ""
        color = "text-success" if val > 0 else ("text-danger" if val < 0 else "text-secondary")
        return f"{sign}{val:.1f}%", color

    def _fmt_fee(val: float | None) -> str:
        if not ad.is_valid_num(val):
            return "—"
        v = float(val)
        if abs(v) < 1e-6:
            return "0.00 $"
        sign = "+" if v > 0 else ""
        return f"{sign}{v:.3f} $"

    def _fmt_oi_parts(oi_usdt, oi_chg_15m) -> list:
        if not ad.is_valid_num(oi_usdt) or oi_usdt <= 0:
            return [html.Span("—", className="text-secondary")]
        parts = [html.Span(ad.fmt_vol(oi_usdt), className="text-light")]
        if ad.is_valid_num(oi_chg_15m):
            chg_txt, chg_cls = _fmt_pct(oi_chg_15m)
            parts.append(html.Span(f" ({chg_txt})", className=chg_cls))
        return parts

    def _pick_default_leverage(max_lev) -> int:
        if not ad.is_valid_num(max_lev) or max_lev <= 0:
            return 20 if 20 in leverage_values else leverage_values[0]
        cap = min(50, int(max_lev))
        valid = [v for v in leverage_values if v <= cap]
        return valid[-1] if valid else leverage_values[0]

    def _stats_children(row: dict) -> list:
        r15_txt, r15_cls = _fmt_pct(row.get("r15"))
        r1h_txt, r1h_cls = _fmt_pct(row.get("r1h"))
        spread_txt = ad.fmt_spread(row.get("spread_bps"))
        return [
            html.Span([html.Span("15m:", className="text-secondary"), html.Span(r15_txt, className=r15_cls)]),
            html.Span([html.Span("1h:", className="text-secondary"), html.Span(r1h_txt, className=f"fw-semibold {r1h_cls}")]),
            html.Span([html.Span("OI:", className="text-secondary"), *_fmt_oi_parts(row.get("oi_usdt"), row.get("oi_chg_15m"))]),
            html.Span([html.Span("Sp:", className="text-secondary"), html.Span(spread_txt, className="text-light")]),
            html.Span(ad.fmt_vol(row.get("turnover24h")), className="text-secondary"),
        ]

    # --- UI builders ---
    def _build_chart_card(row: dict, active_pos: dict | None = None) -> dbc.Col:
        sym = row["symbol"]
        safe_id = sym.replace("/", "-")

        is_spot = row.get("market_type") == "spot"
        lev = row.get("max_leverage")
        badge_txt = "SPOT" if is_spot else (f"{int(lev)}x" if ad.is_valid_num(lev) and lev > 0 else "PERP")
        default_lev = _pick_default_leverage(lev)

        if isinstance(active_pos, dict):
            sl_val, tp_val = ad.calc_active_tpsl_pct(active_pos)
        else:
            sl_val, tp_val = cfg.default_sl, cfg.default_tp

        if is_spot:
            trade_footer = html.Div(
                "SPOT instrument (linear trading unavailable)",
                className="text-secondary text-center mt-2 pt-2",
                style={"borderTop": "1px solid #23272f", "fontSize": "0.72rem", "fontFamily": "monospace", "height": "35px"},
            )
        else:
            trade_footer = html.Div(
                [
                    dbc.Select(
                        id=pid("lev-select", sym),
                        options=leverage_options,
                        value=default_lev,
                        size="sm",
                        style={**TRADE_INPUT_STYLE, "width": "55px", "height": "30px", "padding": "0 10px 0 5px", "flexShrink": "0"},
                    ),
                    dbc.Input(
                        id=pid("qty-input", sym),
                        type="text",
                        inputMode="decimal",
                        value=cfg.default_qty,
                        placeholder="Size",
                        size="sm",
                        style={**TRADE_INPUT_STYLE, "minWidth": "55px", "height": "30px", "padding": "0 5px", "flex": "1"},
                    ),
                    dbc.Input(
                        id=pid("sl-pct-input", sym),
                        type="number",
                        value=sl_val,
                        min=cfg.sl_min,
                        max=cfg.sl_max,
                        step=0.5,
                        debounce=True,
                        placeholder="SL%",
                        className="tpsl-input",
                        style={
                            **TRADE_INPUT_STYLE,
                            "fontSize": "0.70rem",
                            "width": "55px",
                            "height": "25px",
                            "padding": "0 5px",
                            "zoom": "1.2",
                            "flexShrink": "0",
                            "borderColor": "#5c2b2e",
                        },
                    ),
                    dbc.Input(
                        id=pid("tp-pct-input", sym),
                        type="number",
                        value=tp_val,
                        min=cfg.tp_min,
                        max=cfg.tp_max,
                        step=1,
                        debounce=True,
                        placeholder="TP%",
                        style={
                            **TRADE_INPUT_STYLE,
                            "fontSize": "0.70rem",
                            "width": "45px",
                            "height": "25px",
                            "padding": "0 2px 0 5px",
                            "zoom": "1.2",
                            "flexShrink": "0",
                            "borderColor": "#1f4e38",
                        },
                    ),
                    dbc.Button(
                        "LONG",
                        id=pid("long-btn", sym),
                        color="success",
                        size="sm",
                        n_clicks=0,
                        className="fw-bold",
                        style={"fontSize": "0.70rem", "height": "30px", "padding": "0 5px", "flexShrink": "0"},
                    ),
                    dbc.Button(
                        "SHORT",
                        id=pid("short-btn", sym),
                        color="danger",
                        size="sm",
                        n_clicks=0,
                        className="fw-bold",
                        style={"fontSize": "0.70rem", "height": "30px", "padding": "0 5px", "flexShrink": "0"},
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
                                        ad.fmt_price(row.get("close")),
                                        id=pid("card-price", sym),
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
                        id=pid("card-stats", sym),
                        className="d-flex justify-content-between mb-1",
                        style={"fontSize": "0.68rem", "fontFamily": "monospace"},
                    ),
                    html.Div(id=f"chart-{prefix}-{safe_id}", style={"width": "100%", "height": "170px"}),
                    trade_footer,
                ],
                style=CARD_STYLE,
            ),
            xs=12, sm=6, md=4, lg=4, xl=4,
        )

    def _build_trade_toast(entry: dict) -> dbc.Toast:
        status = entry.get("status", "error")
        if status == "filled":
            header_txt, icon, border_col, text_col = "Order Filled", "success", "#198754", "#75b798"
        elif status == "slippage":
            header_txt, icon, border_col, text_col = "Slippage Limit Exceeded", "warning", "#fd7e14", "#fd7e14"
        else:
            header_txt, icon, border_col, text_col = "Order Error", "danger", "#dc3545", "#ea868f"

        return dbc.Toast(
            html.Div(entry.get("message", ""), style={"fontFamily": "monospace", "fontSize": "0.8rem", "color": text_col}),
            id=f"{prefix}-toast-{entry.get('uid', int(time.time() * 1000))}",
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

    def _build_signal_toast(alert: dict) -> dbc.Toast:
        is_long = alert.get("side") == "LONG"
        border_col = "#0dcaf0" if is_long else "#f59e0b"
        text_col = "#6edff6" if is_long else "#ffda6a"
        header = f"SHA50 {alert.get('side')} Signal ({alert.get('time_cet', '')[-5:]})"
        body = f"{alert.get('symbol')} @ {ad.fmt_price(alert.get('close'))} | Vol: {alert.get('vol_ratio')}x | Spread: {alert.get('spread_bps')} bps"

        return dbc.Toast(
            html.Div(body, style={"fontFamily": "monospace", "fontSize": "0.8rem", "color": text_col}),
            id=f"{prefix}-alert-toast-{alert.get('uid')}",
            header=header,
            icon="info" if is_long else "warning",
            duration=8000,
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

    def _build_closed_positions_view(closed_state: dict, is_target_pos: Callable[[dict], bool]):
        if not closed_state.get("ok"):
            return html.Div(
                f"{cfg.exchange_name} closed PnL unavailable: {closed_state.get('error', 'unknown error')}",
                className="text-warning",
                style={"fontFamily": "monospace", "fontSize": "0.8rem"},
            )

        closed_list = [p for p in closed_state.get("positions", []) if is_target_pos(p)]
        if not closed_list:
            return html.Div(
                f"No recently closed {cfg.asset_label.lower()} positions (last 7d).",
                className="text-secondary",
                style={"fontFamily": "monospace", "fontSize": "0.8rem"},
            )

        rows = []
        for p in closed_list:
            side = p.get("side", "—")
            if side == "LONG":
                side_badge = dbc.Badge("LONG", color="success")
            elif side == "SHORT":
                side_badge = dbc.Badge("SHORT", color="danger")
            else:
                side_badge = html.Span("—", className="text-secondary")

            closed_at = (
                datetime.fromtimestamp(p["updated_ms"] / 1000.0, tz=TZ_BUDAPEST).strftime("%m.%d %H:%M:%S")
                if p.get("updated_ms")
                else "—"
            )
            lev_txt = f"{p['leverage']}x" if p.get("leverage") else "—"
            pnl_val = float(p.get("closed_pnl") or 0.0)
            pnl_cls = "text-success fw-bold" if pnl_val > 0 else ("text-danger fw-bold" if pnl_val < 0 else "text-secondary")
            pnl_pct_txt, pnl_pct_cls = _fmt_pct(p.get("pnl_pct"))
            fee_val = float(p.get("total_fee_pnl") or 0.0)
            fee_cls = "text-warning" if fee_val < 0 else ("text-success" if fee_val > 0 else "text-secondary")

            rows.append(
                html.Tr(
                    [
                        html.Td(closed_at, className="text-secondary", style={"whiteSpace": "nowrap"}),
                        html.Td(p["symbol"], className="text-light fw-bold"),
                        html.Td(side_badge),
                        html.Td(f"{float(p.get('size') or 0.0):g}", className="text-light"),
                        html.Td(lev_txt, className="text-info"),
                        html.Td(ad.fmt_price(p.get("entry_price")), className="text-light"),
                        html.Td(ad.fmt_price(p.get("exit_price")), className="text-secondary"),
                        html.Td(ad.fmt_usdt(float(p.get("entry_value") or 0.0)), className="text-light"),
                        html.Td(_fmt_fee(fee_val), className=fee_cls),
                        html.Td(ad.fmt_usdt(pnl_val, signed=True), className=pnl_cls),
                        html.Td(pnl_pct_txt, className=f"fw-bold {pnl_pct_cls}"),
                    ],
                    className="align-middle",
                )
            )

        headers = ["Closed At", "Symbol", "Side", "Size", "LevX", "Entry Price", "Exit Price", "Value", "Fees", "PnL", "PnL %"]
        return dbc.Table(
            [
                html.Thead(html.Tr([html.Th(h, style=STICKY_TH_STYLE) for h in headers]), className="text-secondary"),
                html.Tbody(rows),
            ],
            color="dark", hover=True, responsive=False, size="sm", className="mb-0",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )

    # --- Layout ---
    def _make_layout():
        return dbc.Container(
            [
                html.Div(id=cid("page-load-trigger"), style={"display": "none"}),
                html.Div(id=cid("lwc-render-trigger"), style={"display": "none"}),
                dcc.Interval(id=cid("lwc-timer"), interval=cfg.chart_refresh_ms, n_intervals=0),
                dcc.Interval(id=cid("pos-timer"), interval=cfg.pos_refresh_ms, n_intervals=0),
                dcc.Store(id=cid("lwc-store")),
                dcc.Store(id=cid("grid-symbols-store"), data=[]),
                dcc.Store(id=cid("active-levels-store"), data={}),
                dcc.Store(id=cid("trade-log-store"), storage_type="session"),
                dcc.Store(id=cid("open-symbols-store"), data=[]),
                dcc.Store(id=cid("alert-cursor-store"), data=0),
                dcc.Store(id=cid("alert-refresh-store"), data=0),

                html.Div(
                    id=cid("toast-container"),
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
                        html.H3(cfg.page_title, className="text-light fw-bold mb-0 me-3"),
                        html.Div(id=cid("market-summary-badges"), className="d-flex gap-2 flex-wrap"),
                    ],
                    className="d-flex align-items-center flex-wrap gap-2 mb-3",
                ),

                dbc.Row(
                    [
                        dbc.Col(
                            dbc.Checklist(
                                id=cid("indicator-selector"),
                                options=INDICATOR_OPTIONS,
                                value=cfg.default_indicators,
                                inline=True,
                                switch=True,
                                className="text-light",
                                style={"fontSize": "0.85rem"},
                                input_checked_style={"backgroundColor": "#198754", "borderColor": "#198754"},
                            ),
                            xs=12, lg=8, className="mb-2 mb-lg-0",
                        ),
                        dbc.Col(
                            dcc.Dropdown(
                                id=cid("sort-by-dropdown"),
                                options=sort_options,
                                value="turnover24h:desc",
                                clearable=False,
                                searchable=False,
                                style={"backgroundColor": "#161920", "color": "#111", "fontSize": "0.85rem"},
                            ),
                            xs=6, sm=4, lg=2,
                        ),
                        dbc.Col(
                            dcc.Dropdown(
                                id=cid("card-limit-dropdown"),
                                options=CARD_LIMIT_OPTIONS,
                                value=cfg.default_card_limit,
                                clearable=False,
                                searchable=False,
                                style={"backgroundColor": "#161920", "color": "#111", "fontSize": "0.85rem"},
                            ),
                            xs=6, sm=4, lg=2,
                        ),
                    ],
                    className="align-items-center g-2",
                    style={"paddingBottom": "12px", "borderBottom": "1px solid #23272f", "marginBottom": "14px"},
                ),

                dbc.Row(id=cid("charts-grid-container"), className="g-3 mb-4"),

                # Trading Info Panel (4 blocks)
                html.Div(
                    [
                        html.H5(cfg.section_title, className="text-light fw-bold mb-3"),
                        html.Div(id=cid("account-summary-panel"), className="mb-3"),
                        html.Div(
                            [
                                html.Div(
                                    [
                                        html.Span(f"{cfg.asset_label} Active Positions & TP/SL Levels", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                                        html.Span(
                                            f"{cfg.positions_subtitle} ({cfg.pos_refresh_ms // 1000}s refresh)",
                                            className="text-secondary",
                                            style={"fontSize": "0.75rem", "fontFamily": "monospace"},
                                        ),
                                    ],
                                    className="d-flex justify-content-between align-items-center mb-2",
                                ),
                                html.Div(id=cid("positions-table-panel")),
                            ],
                            style=PANEL_STYLE,
                            className="mb-3",
                        ),
                        html.Div(
                            [
                                html.Div(
                                    [
                                        html.Span(f"{cfg.asset_label} Closed Positions", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                                        html.Span(cfg.closed_subtitle, className="text-secondary", style={"fontSize": "0.75rem", "fontFamily": "monospace"}),
                                    ],
                                    className="d-flex justify-content-between align-items-center mb-2",
                                ),
                                html.Div(id=cid("closed-positions-panel"), style=SCROLL_PANEL_STYLE),
                            ],
                            style=PANEL_STYLE,
                            className="mb-3",
                        ),
                        html.Div(
                            [
                                html.Div(
                                    [
                                        html.Span(f"{cfg.asset_label} Execution Log", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                                        dbc.Button(
                                            "Clear Log",
                                            id=cid("clear-log-btn"),
                                            color="secondary",
                                            outline=True,
                                            size="sm",
                                            n_clicks=0,
                                            style={"fontSize": "0.72rem", "padding": "2px 8px"},
                                        ),
                                    ],
                                    className="d-flex justify-content-between align-items-center mb-2",
                                ),
                                html.Div(id=cid("execution-log-panel"), style=SCROLL_PANEL_STYLE),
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

    # --- Callbacks ---
    def _register_callbacks():
        @callback(
            Output(cid("open-symbols-store"), "data"),
            Input(cid("active-levels-store"), "data"),
            State(cid("open-symbols-store"), "data"),
            prevent_initial_call=False,
        )
        def _sync_open_symbols(active_levels, current_open_syms):
            new_syms = _extract_open_symbols(active_levels)
            return no_update if new_syms == (current_open_syms or []) else new_syms

        @callback(
            Output(cid("charts-grid-container"), "children"),
            Output(cid("grid-symbols-store"), "data"),
            Input(cid("page-load-trigger"), "children"),
            Input(cid("sort-by-dropdown"), "value"),
            Input(cid("card-limit-dropdown"), "value"),
            Input(cid("open-symbols-store"), "data"),
            Input(cid("alert-refresh-store"), "data"),
            State(cid("trade-log-store"), "data"),
            State(cid("active-levels-store"), "data"),
            prevent_initial_call=False,
        )
        def _build_chart_grid(_, sort_val, card_limit, open_symbols, __, trade_log, active_levels):
            open_syms = list(open_symbols or [])
            is_active_view = sort_val == "active_trades"
            is_alerts_view = sort_val == "recent_alerts"

            if ctx.triggered_id == cid("alert-refresh-store") and not is_alerts_view:
                return no_update, no_update

            if ctx.triggered_id == cid("open-symbols-store"):
                if is_alerts_view:
                    return no_update, no_update
                if not is_active_view and bool(trade_log):
                    return no_update, no_update

            levels_map = active_levels or {}
            limit_n = int(card_limit or cfg.default_card_limit)

            if is_alerts_view:
                if not has_alerts:
                    return [dbc.Alert("Alerts are not enabled on this page.", color="secondary")], []
                alert_syms = ad.get_recent_alert_symbols(limit=limit_n)
                if not alert_syms:
                    return [dbc.Alert("No recent trading alerts recorded yet.", color="secondary")], []
                alerts_df = ad.fetch_screener_df(symbols=alert_syms)
                if alerts_df.height == 0:
                    return [dbc.Alert("No candle data available for recent alerts.", color="warning")], []
                rows_by_sym = {r["symbol"]: r for r in alerts_df.to_dicts()}
                rows = [rows_by_sym[s] for s in alert_syms if s in rows_by_sym]
                return [_build_chart_card(r, active_pos=levels_map.get(r["symbol"])) for r in rows], [r["symbol"] for r in rows]

            if is_active_view:
                if not open_syms:
                    return [dbc.Alert(f"No active {cfg.asset_label.lower()} trades open.", color="secondary")], []
                active_df = ad.fetch_screener_df(symbols=open_syms)
                if active_df.height == 0:
                    return [dbc.Alert("No candle data available for active positions.", color="warning")], []
                rows_by_sym = {r["symbol"]: r for r in active_df.to_dicts()}
                rows = [rows_by_sym[s] for s in open_syms if s in rows_by_sym]
                return [_build_chart_card(r, active_pos=levels_map.get(r["symbol"])) for r in rows], [r["symbol"] for r in rows]

            grid_df = cfg.fetch_grid_df()
            if open_syms and grid_df.height > 0:
                grid_df = grid_df.filter(~pl.col("symbol").is_in(open_syms))

            if grid_df.height == 0:
                return [dbc.Alert(cfg.empty_grid_msg, color="warning")], []

            if sort_val and ":" in sort_val:
                sort_col, direction = sort_val.split(":", 1)
                is_desc = direction == "desc"
            else:
                sort_col, is_desc = (sort_val or "turnover24h"), True

            if sort_col not in sort_columns or sort_col not in grid_df.columns:
                sort_col, is_desc = "turnover24h", True

            if sort_col in grid_df.columns:
                grid_df = grid_df.sort(sort_col, descending=is_desc, nulls_last=True)

            rows = grid_df.head(limit_n).to_dicts()
            if not rows:
                return [dbc.Alert("No instruments available to display.", color="secondary")], []

            return [_build_chart_card(r, active_pos=levels_map.get(r["symbol"])) for r in rows], [r["symbol"] for r in rows]

        @callback(
            Output(pid("card-price", ALL), "children"),
            Output(pid("card-stats", ALL), "children"),
            Output(cid("market-summary-badges"), "children"),
            Input(cid("lwc-timer"), "n_intervals"),
            Input(cid("grid-symbols-store"), "data"),
            State(cid("open-symbols-store"), "data"),
            prevent_initial_call=False,
        )
        def _refresh_card_stats(_, __, open_symbols):
            price_ids = [o["id"]["symbol"] for o in ctx.outputs_list[0]]
            stats_ids = [o["id"]["symbol"] for o in ctx.outputs_list[1]]
            open_syms = list(open_symbols or [])

            df = cfg.fetch_grid_df()
            rows = {r["symbol"]: r for r in df.to_dicts()} if df.height > 0 else {}

            missing_syms = [s for s in dict.fromkeys(price_ids + open_syms) if s not in rows]
            if missing_syms:
                extra_df = ad.fetch_screener_df(symbols=missing_syms)
                if extra_df.height > 0:
                    rows.update({r["symbol"]: r for r in extra_df.to_dicts()})

            if df.height == 0 and not rows:
                return [no_update] * len(price_ids), [no_update] * len(stats_ids), []

            if df.height > 0 and cfg.max_spread_bps is not None:
                market_df = df.filter(pl.col("spread_bps").is_not_null() & (pl.col("spread_bps") < cfg.max_spread_bps))
            else:
                market_df = df

            green_cnt = market_df.filter(pl.col("r1h") > 0).height if market_df.height > 0 else 0
            red_cnt = market_df.filter(pl.col("r1h") < 0).height if market_df.height > 0 else 0
            badges = [
                dbc.Badge(f"{badge_label}: {market_df.height}", color="secondary", className="px-2 py-1"),
                dbc.Badge(f"Active: {len(open_syms)}", color="info", className="px-2 py-1"),
                dbc.Badge(f"1h Long/Short: {green_cnt} / {red_cnt}", color="dark", className="border border-secondary px-2 py-1"),
                dbc.Badge(f"Timeframe: {ad.candle_minutes}m", color="dark", className="border border-secondary px-2 py-1"),
            ]

            prices = [ad.fmt_price(rows[s].get("close")) if s in rows else no_update for s in price_ids]
            stats = [_stats_children(rows[s]) if s in rows else no_update for s in stats_ids]
            return prices, stats, badges

        @callback(
            Output(cid("lwc-store"), "data"),
            Input(cid("lwc-timer"), "n_intervals"),
            Input(cid("grid-symbols-store"), "data"),
            prevent_initial_call=False,
        )
        def _load_chart_data(_, symbols):
            return {"charts": ad.fetch_candles(symbols)} if symbols else {}

        @callback(
            Output(cid("toast-container"), "children"),
            Output(cid("trade-log-store"), "data"),
            Output(cid("active-levels-store"), "data"),
            Input(pid("long-btn", ALL), "n_clicks"),
            Input(pid("short-btn", ALL), "n_clicks"),
            State(pid("lev-select", ALL), "value"),
            State(pid("lev-select", ALL), "id"),
            State(pid("qty-input", ALL), "value"),
            State(pid("qty-input", ALL), "id"),
            State(pid("sl-pct-input", ALL), "value"),
            State(pid("sl-pct-input", ALL), "id"),
            State(pid("tp-pct-input", ALL), "value"),
            State(pid("tp-pct-input", ALL), "id"),
            State(cid("trade-log-store"), "data"),
            State(cid("active-levels-store"), "data"),
            prevent_initial_call=True,
        )
        def _handle_trade_click(_, __, lev_vals, lev_ids, qty_vals, qty_ids, sl_vals, sl_ids, tp_vals, tp_ids, trade_log, active_levels):
            if not ctx.triggered or not isinstance(ctx.triggered_id, dict):
                return no_update, no_update, no_update

            clicks = ctx.triggered[0].get("value")
            if not clicks or clicks <= 0:
                return no_update, no_update, no_update

            long_type, short_type = f"{prefix}-long-btn", f"{prefix}-short-btn"
            btn_type = ctx.triggered_id.get("type")
            symbol = ctx.triggered_id.get("symbol")
            if btn_type not in {long_type, short_type} or not symbol:
                return no_update, no_update, no_update

            side = "buy" if btn_type == long_type else "sell"
            side_lbl = "LONG" if side == "buy" else "SHORT"

            lev_map = {item["symbol"]: val for item, val in zip(lev_ids, lev_vals)}
            qty_map = {item["symbol"]: val for item, val in zip(qty_ids, qty_vals)}
            sl_map = {item["symbol"]: val for item, val in zip(sl_ids, sl_vals)}
            tp_map = {item["symbol"]: val for item, val in zip(tp_ids, tp_vals)}

            try:
                leverage = int(lev_map.get(symbol) or 20)
            except (TypeError, ValueError):
                leverage = 20

            qty, raw_qty_txt = _parse_positive_qty(qty_map.get(symbol))
            now_str = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
            uid = int(time.time() * 1000)

            if qty <= 0:
                log_entry = {
                    "uid": uid,
                    "time": now_str,
                    "symbol": symbol,
                    "side": side_lbl,
                    "leverage": leverage,
                    "status": "error",
                    "message": f"{symbol}: Invalid order size ({raw_qty_txt}).",
                }
                updated_log = [log_entry] + list(trade_log or [])[: cfg.max_log_entries - 1]
                return _build_trade_toast(log_entry), updated_log, no_update

            sl_pct = _parse_pct_input(sl_map.get(symbol), default_pct=0.01, allow_negative=True)
            tp_pct = _parse_pct_input(tp_map.get(symbol), default_pct=0.01, allow_negative=False)

            res = ad.send_market_order(
                symbol=symbol,
                side=side,
                qty=qty,
                leverage=leverage,
                sl_pct=sl_pct,
                tp_pct=tp_pct,
            )

            log_entry = {
                "uid": uid,
                "time": now_str,
                "symbol": symbol,
                "side": side_lbl,
                "leverage": leverage,
                "status": res.get("status", "error"),
                "message": res.get("message", "Unknown error during order execution."),
            }
            updated_log = [log_entry] + list(trade_log or [])[: cfg.max_log_entries - 1]
            toast = _build_trade_toast(log_entry)

            if res.get("ok"):
                levels = dict(active_levels or {})
                levels[symbol] = {
                    "side": side_lbl,
                    "entry": res["entry_price"],
                    "tp": res["tp_price"],
                    "sl": res["sl_price"],
                    "updated_at": uid,
                }
                levels["_action_ts"] = uid
                return toast, updated_log, levels

            return toast, updated_log, no_update

        @callback(
            Output(cid("toast-container"), "children", allow_duplicate=True),
            Output(cid("trade-log-store"), "data", allow_duplicate=True),
            Output(cid("active-levels-store"), "data", allow_duplicate=True),
            Input(pid("close-pos-btn", ALL), "n_clicks"),
            Input(pid("close-half-btn", ALL), "n_clicks"),
            State(cid("trade-log-store"), "data"),
            State(cid("active-levels-store"), "data"),
            prevent_initial_call=True,
        )
        def _handle_close_click(_, __, trade_log, active_levels):
            if not ctx.triggered or not isinstance(ctx.triggered_id, dict):
                return no_update, no_update, no_update

            clicks = ctx.triggered[0].get("value")
            if not clicks or clicks <= 0:
                return no_update, no_update, no_update

            full_type, half_type = f"{prefix}-close-pos-btn", f"{prefix}-close-half-btn"
            btn_type = ctx.triggered_id.get("type")
            symbol = ctx.triggered_id.get("symbol")
            if btn_type not in {full_type, half_type} or not symbol:
                return no_update, no_update, no_update

            is_half = btn_type == half_type
            res = ad.close_linear_position(symbol=symbol, fraction=0.5 if is_half else 1.0)

            now_str = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
            uid = int(time.time() * 1000)
            log_entry = {
                "uid": uid,
                "time": now_str,
                "symbol": symbol,
                "side": res.get("side", "CLOSE 50%" if is_half else "CLOSE"),
                "status": res.get("status", "error"),
                "message": res.get("message", f"{symbol}: Unknown close error."),
            }
            updated_log = [log_entry] + list(trade_log or [])[: cfg.max_log_entries - 1]
            toast = _build_trade_toast(log_entry)

            levels = dict(active_levels or {})
            if res.get("ok") and res.get("closed_full", not is_half):
                levels.pop(symbol, None)
            levels["_last_close_ts"] = uid
            levels["_action_ts"] = uid
            return toast, updated_log, levels

        @callback(
            Output(cid("toast-container"), "children", allow_duplicate=True),
            Output(cid("trade-log-store"), "data", allow_duplicate=True),
            Output(cid("active-levels-store"), "data", allow_duplicate=True),
            Input(pid("sl-pct-input", ALL), "value"),
            Input(pid("tp-pct-input", ALL), "value"),
            State(cid("trade-log-store"), "data"),
            State(cid("active-levels-store"), "data"),
            prevent_initial_call=True,
        )
        def _handle_tpsl_change(_, __, trade_log, active_levels):
            if not ctx.triggered or len(ctx.triggered) != 1 or not isinstance(ctx.triggered_id, dict):
                return no_update, no_update, no_update

            sl_type, tp_type = f"{prefix}-sl-pct-input", f"{prefix}-tp-pct-input"
            input_type = ctx.triggered_id.get("type")
            symbol = ctx.triggered_id.get("symbol")
            if input_type not in {sl_type, tp_type} or not symbol:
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

            cur_sl_pct, cur_tp_pct = ad.calc_active_tpsl_pct(pos_lvl)
            if input_type == sl_type and cur_sl_pct is not None and abs(raw_f - cur_sl_pct) < 1e-6:
                return no_update, no_update, no_update
            if input_type == tp_type and cur_tp_pct is not None and abs(raw_f - cur_tp_pct) < 1e-6:
                return no_update, no_update, no_update

            pct = _parse_pct_input(raw_f, default_pct=0.01, allow_negative=(input_type == sl_type))
            res = ad.update_linear_tpsl(
                symbol=symbol,
                sl_pct=pct if input_type == sl_type else None,
                tp_pct=pct if input_type == tp_type else None,
                fallback_sl=pos_lvl.get("sl"),
                fallback_tp=pos_lvl.get("tp"),
            )

            now_str = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
            uid = int(time.time() * 1000)
            log_entry = {
                "uid": uid,
                "time": now_str,
                "symbol": symbol,
                "side": "TP/SL",
                "status": res.get("status", "error"),
                "message": res.get("message", f"{symbol}: TP/SL update error."),
            }
            updated_log = [log_entry] + list(trade_log or [])[: cfg.max_log_entries - 1]
            toast = _build_trade_toast(log_entry)

            if res.get("ok"):
                levels[symbol] = {
                    "side": res["side"],
                    "entry": res["entry_price"],
                    "tp": res["tp_price"],
                    "sl": res["sl_price"],
                    "updated_at": uid,
                }
                levels["_action_ts"] = uid
                return toast, updated_log, levels

            return toast, updated_log, no_update

        @callback(
            Output(cid("trade-log-store"), "data", allow_duplicate=True),
            Input(cid("clear-log-btn"), "n_clicks"),
            prevent_initial_call=True,
        )
        def _clear_log(n_clicks):
            return [] if n_clicks else no_update

        @callback(
            Output(cid("execution-log-panel"), "children"),
            Input(cid("trade-log-store"), "data"),
            prevent_initial_call=False,
        )
        def _render_execution_log(trade_log):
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

            headers = ["Time", "Symbol", "Side", "Status", "Details"]
            return dbc.Table(
                [
                    html.Thead(html.Tr([html.Th(h, style=STICKY_TH_STYLE) for h in headers]), className="text-secondary"),
                    html.Tbody(rows),
                ],
                color="dark", hover=True, responsive=True, size="sm", className="mb-0",
                style={"fontFamily": "monospace", "fontSize": "0.8rem"},
            )

        @callback(
            Output(cid("account-summary-panel"), "children"),
            Output(cid("positions-table-panel"), "children"),
            Output(cid("closed-positions-panel"), "children"),
            Output(cid("active-levels-store"), "data", allow_duplicate=True),
            Input(cid("page-load-trigger"), "children"),
            Input(cid("pos-timer"), "n_intervals"),
            Input(cid("active-levels-store"), "data"),
            prevent_initial_call="initial_duplicate",
        )
        def _refresh_account_and_positions(_, __, active_levels):
            triggered = ctx.triggered_id
            levels_map = active_levels or {}
            force = triggered == cid("active-levels-store") and bool(levels_map.get("_action_ts"))

            state = ad.get_trading_state(force=force)
            summary = state.get("summary", {})
            all_positions = state.get("positions", [])
            is_target_pos = cfg.make_position_filter()
            positions = [p for p in all_positions if is_target_pos(p)]

            if state.get("ok") and triggered != cid("active-levels-store"):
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

            pos_margins = [ad.calc_pos_margin(p) for p in positions]
            total_used_margin = sum(pos_margins)
            total_notional = sum(float(p.get("notional") or 0.0) for p in positions)
            upnl_val = sum(float(p.get("upnl") or 0.0) for p in positions)
            total_fee_val = sum(float(p.get("total_fee_pnl") or 0.0) for p in positions)
            net_upnl_val = upnl_val + total_fee_val

            upnl_cls = "text-success" if upnl_val > 0 else ("text-danger" if upnl_val < 0 else "text-light")
            net_cls = "text-success" if net_upnl_val > 0 else ("text-danger" if net_upnl_val < 0 else "text-secondary")
            fee_cls = "text-warning" if total_fee_val < 0 else ("text-success" if total_fee_val > 0 else "text-secondary")

            upnl_sub = html.Div(
                [
                    html.Span("Net: ", className="text-secondary"),
                    html.Span(ad.fmt_usdt(net_upnl_val, signed=True), className=f"fw-semibold {net_cls}"),
                    html.Span(" | Fee: ", className="text-secondary"),
                    html.Span(ad.fmt_usdt(total_fee_val, signed=True), className=fee_cls),
                ],
                className="mt-1",
                style={"fontFamily": "monospace", "fontSize": "0.72rem"},
            )

            kpi_items = [
                ("Available USDT", ad.fmt_usdt(summary.get("free_usdt", 0.0)), "text-info", None),
                ("Total Equity", ad.fmt_usdt(summary.get("total_usdt", 0.0)), "text-light", None),
                (f"{cfg.asset_label} Margin", ad.fmt_usdt(total_used_margin), "text-warning", None),
                (f"{cfg.asset_label} Notional", ad.fmt_usdt(total_notional), "text-light", None),
                (f"{cfg.asset_label} uPnL", ad.fmt_usdt(upnl_val, signed=True), upnl_cls, upnl_sub),
            ]

            kpi_cards = dbc.Row(
                [
                    dbc.Col(
                        html.Div(
                            [
                                html.Div(title, className="text-secondary mb-1", style={"fontSize": "0.75rem"}),
                                html.Div(val_str, className=f"fw-bold {val_cls}", style={"fontFamily": "monospace", "fontSize": "0.95rem"}),
                                *([sub_el] if sub_el is not None else []),
                            ],
                            style={**PANEL_STYLE, "height": "100%"},
                        ),
                        xs=6, sm=4, lg=True,
                    )
                    for title, val_str, val_cls, sub_el in kpi_items
                ],
                className="g-2",
            )

            if not state.get("ok"):
                err_msg = f"{cfg.exchange_name} API unavailable: {state.get('error', 'unknown error')}"
                err_div = html.Div(err_msg, className="text-warning", style={"fontFamily": "monospace", "fontSize": "0.8rem"})
                return kpi_cards, err_div, err_div, levels_out

            if ad.get_closed_positions is not None:
                closed_view = _build_closed_positions_view(
                    ad.get_closed_positions(limit=cfg.max_closed_positions),
                    is_target_pos,
                )
            else:
                closed_view = html.Div(
                    f"Closed positions history not enabled for {cfg.exchange_name} yet.",
                    className="text-secondary",
                    style={"fontFamily": "monospace", "fontSize": "0.8rem"},
                )

            if not positions:
                pos_view = html.Div(
                    f"No open {cfg.asset_label.lower()} positions.",
                    className="text-secondary",
                    style={"fontFamily": "monospace", "fontSize": "0.8rem"},
                )
                return kpi_cards, pos_view, closed_view, levels_out

            pos_rows = []
            for p, p_margin in zip(positions, pos_margins):
                is_long = p["side"] == "LONG"
                side_badge = dbc.Badge("LONG", color="success") if is_long else dbc.Badge("SHORT", color="danger")
                p_upnl = float(p.get("upnl") or 0.0)
                p_upnl_cls = "text-success fw-bold" if p_upnl > 0 else ("text-danger fw-bold" if p_upnl < 0 else "text-secondary")
                p_upnl_pct_txt, p_upnl_pct_cls = _fmt_pct(p.get("upnl_pct"))
                p_fee = float(p.get("total_fee_pnl") or 0.0)
                p_fee_cls = "text-warning" if p_fee < 0 else ("text-success" if p_fee > 0 else "text-secondary")
                lev_txt = f"{p['leverage']}x" if p.get("leverage") else "—"

                saved = levels_map.get(p["symbol"]) if isinstance(levels_map.get(p["symbol"]), dict) else {}
                tp_val = p.get("tp_price") if p.get("tp_price") is not None else saved.get("tp")
                sl_val = p.get("sl_price") if p.get("sl_price") is not None else saved.get("sl")

                coins = float(p.get("coins") or p.get("contracts") or 0.0)
                size_txt = f"{coins:g}"

                entry_px = float(p.get("entry_price") or 0.0)
                sl_cls = "text-info" if _is_sl_be_or_profit(sl_val, entry_px, is_long, ad.is_valid_num) else "text-danger"

                pos_rows.append(
                    html.Tr(
                        [
                            html.Td(p["symbol"], className="text-light fw-bold"),
                            html.Td(side_badge),
                            html.Td(size_txt, className="text-light"),
                            html.Td(lev_txt, className="text-info"),
                            html.Td(ad.fmt_price(p.get("entry_price")), className="text-light"),
                            html.Td(ad.fmt_price(p.get("mark_price")), className="text-secondary"),
                            html.Td(ad.fmt_price(tp_val), className="text-success"),
                            html.Td(ad.fmt_price(sl_val), className=sl_cls),
                            html.Td(ad.fmt_usdt(p.get("notional", 0.0)), className="text-light"),
                            html.Td(ad.fmt_usdt(p_margin), className="text-warning"),
                            html.Td(_fmt_fee(p_fee), className=p_fee_cls),
                            html.Td(ad.fmt_usdt(p_upnl, signed=True), className=p_upnl_cls),
                            html.Td(p_upnl_pct_txt, className=f"fw-bold {p_upnl_pct_cls}"),
                            html.Td(
                                html.Div(
                                    [
                                        dbc.Button(
                                            "Close Half",
                                            id=pid("close-half-btn", p["symbol"]),
                                            color="warning",
                                            outline=True,
                                            size="sm",
                                            n_clicks=0,
                                            className="fw-bold",
                                            style={"fontSize": "0.72rem", "padding": "1px 8px", "whiteSpace": "nowrap"},
                                        ),
                                        dbc.Button(
                                            "Close",
                                            id=pid("close-pos-btn", p["symbol"]),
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
                            html.Th("LevX"),
                            html.Th("Entry Price"),
                            html.Th("Mark Price"),
                            html.Th("TP"),
                            html.Th("SL"),
                            html.Th("Notional"),
                            html.Th("Margin"),
                            html.Th("Fees"),
                            html.Th("uPnL"),
                            html.Th("uPnL %"),
                            html.Th("Action", className="text-end"),
                        ]),
                        className="text-secondary",
                    ),
                    html.Tbody(pos_rows),
                ],
                color="dark", hover=True, responsive=True, size="sm", className="mb-0",
                style={"fontFamily": "monospace", "fontSize": "0.8rem"},
            )

            return kpi_cards, pos_table, closed_view, levels_out

        if has_alerts:
            @callback(
                Output(cid("toast-container"), "children", allow_duplicate=True),
                Output(cid("alert-cursor-store"), "data"),
                Output(cid("alert-refresh-store"), "data"),
                Input(cid("lwc-timer"), "n_intervals"),
                State(cid("alert-cursor-store"), "data"),
                State(cid("sort-by-dropdown"), "value"),
                prevent_initial_call="initial_duplicate",
            )
            def _poll_alert_toasts(_, cursor, sort_val):
                cur = int(cursor or 0)
                alerts = ad.get_recent_alerts(since_uid=cur)
                if not alerts:
                    return no_update, no_update, no_update

                latest_uid = max(int(a["uid"]) for a in alerts)
                refresh = latest_uid if sort_val == "recent_alerts" else no_update

                if cur == 0:
                    cutoff_ms = int((time.time() - 300) * 1000)
                    alerts = [a for a in alerts if int(a["uid"]) >= cutoff_ms]
                    if not alerts:
                        return no_update, latest_uid, refresh

                return [_build_signal_toast(a) for a in alerts[:3]], latest_uid, refresh

        clientside_callback(
            f"""
            function(payload, indicators, levels) {{
                if (!payload || !payload.charts) return window.dash_clientside.no_update;
                return window.Crypto_Charts("{prefix}", payload, indicators, levels || {{}});
            }}
            """,
            Output(cid("lwc-render-trigger"), "children"),
            Input(cid("lwc-store"), "data"),
            Input(cid("indicator-selector"), "value"),
            Input(cid("active-levels-store"), "data"),
        )

    # --- Assemble ---
    _register_callbacks()
    return _make_layout()
