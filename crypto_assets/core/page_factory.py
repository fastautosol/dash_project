# 2026.12.19 — Unified Dash Screener & Trading Page Factory (bybit_crypto compact layout)
from __future__ import annotations

import json
import logging
import time
from datetime import datetime
from typing import Any

import dash_bootstrap_components as dbc
from dash import (
    ALL,
    MATCH,
    Input,
    Output,
    State,
    callback,
    clientside_callback,
    ctx,
    dcc,
    html,
    no_update,
    register_page,
)
from dash.exceptions import PreventUpdate

from .alert_engine import AlertEngine
from .config import ScreenerPageConfig
from .data_engine import ExchangeDataEngine
from .formatting import (
    TZ_BUDAPEST,
    calc_active_tpsl_pct,
    calc_pos_margin,
    fmt_exec_fee,
    fmt_fee,
    fmt_funding,
    fmt_pct,
    fmt_price,
    fmt_spread,
    fmt_usdt,
    fmt_vol,
    is_sl_be,
    is_valid_num,
    parse_pct_input,
    parse_qty_input,
    pick_default_leverage,
)
from .trading_base import BaseTradingEngine

log = logging.getLogger(__name__)

_BE_COLOR = "#38bdf8"

_STICKY_TH_STYLE = {
    "position": "sticky",
    "top": 0,
    "zIndex": 2,
    "backgroundColor": "#16191f",
    "borderBottom": "1px solid #2b313c",
    "fontSize": "0.72rem",
    "whiteSpace": "nowrap",
}

_CARD_BASE_STYLE = {
    "backgroundColor": "#111317",
    "borderRadius": "8px",
    "padding": "8px",
    "height": "100%",
}

_DARK_SELECT_STYLE = {
    "backgroundColor": "#1c2028",
    "color": "#e5e7eb",
    "border": "1px solid #2b313c",
    "fontSize": "0.84rem",
    "height": "36px",
}

_CTRL_LABEL_STYLE = {
    "fontSize": "0.60rem",
    "lineHeight": "1.1",
    "marginBottom": "2px",
    "color": "#9ca3af",
    "whiteSpace": "nowrap",
}

_CTRL_INPUT_BASE_STYLE = {
    "backgroundColor": "#1c2028",
    "color": "#e5e7eb",
    "border": "1px solid #2b313c",
    "borderRadius": "4px",
    "fontSize": "0.72rem",
    "padding": "0 5px",
    "height": "28px",
    "lineHeight": "26px",
}

_CTRL_SELECT_STYLE = {
    "backgroundColor": "#1c2028",
    "color": "#e5e7eb",
    "border": "1px solid #2b313c",
    "borderRadius": "4px",
    "fontSize": "0.72rem",
    "padding": "0 18px 0 6px",
    "backgroundPosition": "right 4px center",
    "backgroundSize": "10px 10px",
    "height": "28px",
}


def _fmt_ts_bp(epoch_or_iso: Any, fmt: str = "%m-%d %H:%M:%S") -> str:
    if epoch_or_iso is None:
        return "—"
    try:
        if isinstance(epoch_or_iso, (int, float)):
            dt = datetime.fromtimestamp(float(epoch_or_iso), tz=TZ_BUDAPEST)
        else:
            dt = datetime.fromisoformat(str(epoch_or_iso).replace("Z", "+00:00")).astimezone(TZ_BUDAPEST)
        return dt.strftime(fmt)
    except Exception:
        return "—"


def _display_symbol(symbol: str, cfg: ScreenerPageConfig) -> str:
    base, sep, quote = symbol.partition("/")
    if cfg.strip_trailing_x and base.upper().endswith("X") and len(base) > 2:
        base = base[:-1]
    return f"{base}{sep}{quote}" if sep else base


def _map_pattern_values(ids: list[dict] | None, values: list[Any] | None) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for item_id, val in zip(ids or [], values or []):
        if isinstance(item_id, dict) and item_id.get("symbol"):
            out[str(item_id["symbol"])] = val
    return out


def _pos_map(account_state: dict | None) -> dict[str, dict]:
    positions = (account_state or {}).get("positions") or []
    return {str(p["symbol"]): p for p in positions if p.get("symbol")}


def _sl_style_and_label(val: Any) -> tuple[dict[str, Any], str, dict[str, Any]]:
    if val not in (None, "") and is_valid_num(val) and float(val) <= 0:
        fval = float(val)
        label_txt = "SL (BE)" if fval == 0 else "SL (BE+)"
        input_style = {
            **_CTRL_INPUT_BASE_STYLE,
            "color": _BE_COLOR,
            "border": f"1px solid {_BE_COLOR}",
            "fontWeight": "600",
        }
        label_style = {**_CTRL_LABEL_STYLE, "color": _BE_COLOR, "fontWeight": "700"}
        return input_style, label_txt, label_style
    return {**_CTRL_INPUT_BASE_STYLE, "color": "#f87171"}, "SL %", _CTRL_LABEL_STYLE


def _card_border_style(pos: dict | None) -> dict:
    style = dict(_CARD_BASE_STYLE)
    if not pos:
        style["border"] = "1px solid #23272f"
        return style
    side = str(pos.get("side") or "").upper()
    if is_sl_be(pos.get("sl"), pos.get("entry"), side):
        style["border"] = f"1px solid {_BE_COLOR}"
    elif side == "LONG":
        style["border"] = "1px solid #198754"
    elif side == "SHORT":
        style["border"] = "1px solid #dc3545"
    else:
        style["border"] = "1px solid #23272f"
    return style


def _render_pos_badges(pos: dict | None, alert: dict | None) -> list[Any]:
    badges: list[Any] = []
    if alert:
        direction = str(alert.get("direction") or "").upper()
        vr = alert.get("vol_ratio_1h")
        vr_txt = f" {float(vr):.1f}x" if is_valid_num(vr) else ""
        color = "success" if direction == "LONG" else "danger"
        arrow = "▲" if direction == "LONG" else "▼"
        badges.append(
            dbc.Badge(
                f"{arrow} SHA50{vr_txt}",
                color=color,
                className="me-1",
                style={"fontSize": "0.64rem"},
            )
        )
    if pos:
        side = str(pos.get("side") or "").upper()
        lev = int(round(float(pos.get("leverage") or 0)))
        badges.append(
            dbc.Badge(
                f"{side} {lev}x" if lev > 0 else side,
                color="success" if side == "LONG" else "danger",
                className="me-1",
                style={"fontSize": "0.64rem"},
            )
        )
        if is_sl_be(pos.get("sl"), pos.get("entry"), side):
            badges.append(
                dbc.Badge(
                    "BE",
                    style={
                        "backgroundColor": _BE_COLOR,
                        "color": "#0b1220",
                        "fontSize": "0.64rem",
                        "fontWeight": "700",
                    },
                )
            )
    return badges


def _metric_chip(label: str, value: str, val_cls: str = "text-light") -> html.Span:
    return html.Span(
        [
            html.Span(f"{label} ", className="text-secondary"),
            html.Span(value, className=val_cls),
        ],
        style={"whiteSpace": "nowrap"},
    )


def _render_card_metrics(row: dict) -> list[Any]:
    r15_txt, r15_cls = fmt_pct(row.get("r15"))
    r1h_txt, r1h_cls = fmt_pct(row.get("r1h"))
    r24_txt, r24_cls = fmt_pct(row.get("r24h"))
    f_txt, f_cls = fmt_funding(row.get("funding"))

    items: list[Any] = [
        html.Span(
            fmt_price(row.get("price")),
            className="text-light fw-bold",
            style={"whiteSpace": "nowrap", "fontSize": "0.75rem"},
        ),
        _metric_chip("15m", r15_txt, r15_cls),
        _metric_chip("1h", r1h_txt, r1h_cls),
        _metric_chip("24h", r24_txt, r24_cls),
        _metric_chip("V", fmt_vol(row.get("turnover24h")), "text-light"),
    ]
    if is_valid_num(row.get("oi_usdt")):
        items.append(_metric_chip("OI", fmt_vol(row.get("oi_usdt")), "text-info"))
    if is_valid_num(row.get("funding")):
        items.append(_metric_chip("F", f_txt, f_cls))
    if is_valid_num(row.get("spread_bps")):
        items.append(
            html.Span(fmt_spread(row.get("spread_bps")), className="text-secondary", style={"whiteSpace": "nowrap"})
        )
    return items


def _render_card_pos_line(pos: dict | None, unit: str) -> Any:
    if not pos:
        return html.Span("No open position", className="text-secondary")

    side = str(pos.get("side") or "").upper()
    upnl = float(pos.get("unrealized_pnl") or 0.0)
    pnl_cls = "text-success" if upnl > 0 else ("text-danger" if upnl < 0 else "text-secondary")
    be_active = is_sl_be(pos.get("sl"), pos.get("entry"), side)

    sl_txt = f"BE ({fmt_price(pos.get('sl'))})" if be_active else fmt_price(pos.get("sl"))
    sl_style = {"color": _BE_COLOR, "fontWeight": "600"} if be_active else {}

    return html.Span(
        [
            html.Span(f"uPnL {fmt_usdt(upnl, signed=True, unit=unit)}", className=f"{pnl_cls} fw-bold me-2"),
            html.Span(f"E {fmt_price(pos.get('entry'))}", className="text-secondary me-2"),
            html.Span(f"TP {fmt_price(pos.get('tp'))}", className="text-success me-2"),
            html.Span(f"SL {sl_txt}", className="text-danger" if not be_active else "", style=sl_style),
        ]
    )


def _render_account_summary(account_state: dict | None, unit: str) -> Any:
    st = account_state or {}
    bal = st.get("balance") or {}
    positions = st.get("positions") or []
    ok = st.get("ok", True)
    err = st.get("error")

    total = float(bal.get("total") or 0.0)
    free = float(bal.get("free") or 0.0)
    used = float(bal.get("used") or 0.0)
    upnl = float(bal.get("unrealized_pnl") or 0.0)
    est_fee = float(bal.get("est_fee") or 0.0)
    net_upnl = float(bal.get("net_upnl") if is_valid_num(bal.get("net_upnl")) else (upnl + est_fee))

    upnl_cls = "text-success" if upnl > 0 else ("text-danger" if upnl < 0 else "text-light")
    net_cls = "text-success" if net_upnl > 0 else ("text-danger" if net_upnl < 0 else "text-secondary")

    def _stat_box(label: str, main_val: str, main_cls: str = "text-light", sub: Any = None) -> dbc.Col:
        return dbc.Col(
            html.Div(
                [
                    html.Div(label, className="text-secondary", style={"fontSize": "0.68rem", "textTransform": "uppercase"}),
                    html.Div(main_val, className=f"{main_cls} fw-bold font-monospace", style={"fontSize": "0.92rem"}),
                    html.Div(sub, className="font-monospace", style={"fontSize": "0.68rem"}) if sub is not None else None,
                ],
                style={
                    "backgroundColor": "#16191f",
                    "border": "1px solid #23272f",
                    "borderRadius": "6px",
                    "padding": "6px 10px",
                    "height": "100%",
                },
            ),
            xs=6, sm=4, md=2,
            className="mb-2",
        )

    sub_upnl = html.Span(
        [
            html.Span(f"Net: {fmt_usdt(net_upnl, signed=True, unit=unit)}", className=f"{net_cls} me-2"),
            html.Span(f"Fee: {fmt_fee(est_fee, unit=unit)}", className="text-secondary"),
        ]
    )

    items = [
        _stat_box("Equity", fmt_usdt(total, unit=unit)),
        _stat_box("Available", fmt_usdt(free, unit=unit)),
        _stat_box("Used Margin", fmt_usdt(used, unit=unit)),
        _stat_box("uPnL", fmt_usdt(upnl, signed=True, unit=unit), upnl_cls, sub=sub_upnl),
        _stat_box("Open Pos", str(len(positions)), "text-info" if positions else "text-secondary"),
        _stat_box(
            "API",
            "OK" if ok else "ERR",
            "text-success" if ok else "text-danger",
            sub=html.Span(_fmt_ts_bp(st.get("ts"), "%H:%M:%S") if ok else str(err or "")[:40], className="text-secondary"),
        ),
    ]
    return dbc.Row(items, className="g-2")


def _render_alerts_banner(alerts: list[dict], cfg: ScreenerPageConfig) -> Any:
    if not cfg.enable_alerts or not alerts:
        return None
    pills = []
    for a in alerts[:10]:
        direction = str(a.get("direction") or "").upper()
        sym = _display_symbol(str(a.get("symbol") or ""), cfg)
        vr = a.get("vol_ratio_1h")
        vr_txt = f" {float(vr):.1f}x" if is_valid_num(vr) else ""
        t_txt = _fmt_ts_bp(a.get("candle_ts"), "%H:%M")
        color = "success" if direction == "LONG" else "danger"
        arrow = "▲" if direction == "LONG" else "▼"
        pills.append(
            dbc.Badge(
                f"{arrow} {sym}{vr_txt} ({t_txt})",
                color=color,
                className="me-1 mb-1 font-monospace",
                style={"fontSize": "0.69rem"},
            )
        )
    return html.Div(
        [
            html.Span("SHA50 Alerts:", className="text-warning fw-bold me-2", style={"fontSize": "0.74rem"}),
            *pills,
        ],
        className="mb-2 px-2 py-1",
        style={"backgroundColor": "#16191f", "border": "1px solid #2b313c", "borderRadius": "6px"},
    )


def _render_open_positions_table(account_state: dict | None, cfg: ScreenerPageConfig, unit: str) -> Any:
    positions = (account_state or {}).get("positions") or []
    if not positions:
        return html.Div("No open positions.", className="text-secondary small p-2 font-monospace")

    rows = []
    for p in positions:
        sym = str(p.get("symbol") or "")
        side = str(p.get("side") or "").upper()
        upnl = float(p.get("unrealized_pnl") or 0.0)
        est_fee = float(p.get("est_fee") or 0.0)
        be_active = is_sl_be(p.get("sl"), p.get("entry"), side)
        pnl_cls = "text-success" if upnl > 0 else ("text-danger" if upnl < 0 else "text-secondary")
        sl_cell = (
            dbc.Badge(
                f"BE {fmt_price(p.get('sl'))}",
                style={"backgroundColor": _BE_COLOR, "color": "#0b1220", "fontSize": "0.68rem"},
            )
            if be_active
            else html.Span(fmt_price(p.get("sl")), className="text-danger")
        )
        rows.append(
            html.Tr(
                [
                    html.Td(_display_symbol(sym, cfg), className="fw-bold text-light"),
                    html.Td(
                        dbc.Badge(side, color="success" if side == "LONG" else "danger", style={"fontSize": "0.66rem"})
                    ),
                    html.Td(f"{float(p.get('leverage') or 0):g}x", className="text-secondary"),
                    html.Td(f"{float(p.get('qty') or 0):g}"),
                    html.Td(fmt_usdt(calc_pos_margin(p), unit=unit)),
                    html.Td(fmt_price(p.get("entry"))),
                    html.Td(fmt_price(p.get("mark"))),
                    html.Td(fmt_price(p.get("tp")), className="text-success"),
                    html.Td(sl_cell),
                    html.Td(fmt_usdt(upnl, signed=True, unit=unit), className=f"{pnl_cls} fw-bold"),
                    html.Td(fmt_fee(est_fee, unit=unit), className="text-secondary"),
                    html.Td(
                        html.Div(
                            [
                                dbc.Button(
                                    "BE",
                                    id={"type": cfg.id("pos-btn-be"), "symbol": sym, "side": side},
                                    size="sm",
                                    className="me-1 py-0 px-2",
                                    style={
                                        "backgroundColor": _BE_COLOR,
                                        "borderColor": _BE_COLOR,
                                        "color": "#0b1220",
                                        "fontSize": "0.68rem",
                                        "fontWeight": "700",
                                    },
                                ),
                                dbc.Button(
                                    "CLOSE",
                                    id={"type": cfg.id("pos-btn-close"), "symbol": sym, "side": side},
                                    color="warning",
                                    size="sm",
                                    className="py-0 px-2",
                                    style={"fontSize": "0.68rem", "fontWeight": "700"},
                                ),
                            ],
                            className="d-flex flex-nowrap",
                        )
                    ),
                ],
                style={"fontSize": "0.74rem", "whiteSpace": "nowrap"},
            )
        )

    headers = ["Symbol", "Side", "Lev", "Qty", "Margin", "Entry", "Mark", "TP", "SL", "uPnL", "Est. Fee", "Actions"]
    return dbc.Table(
        [
            html.Thead(html.Tr([html.Th(h, style=_STICKY_TH_STYLE) for h in headers])),
            html.Tbody(rows),
        ],
        dark=True,
        hover=True,
        bordered=False,
        size="sm",
        className="mb-0 font-monospace align-middle",
    )


def _render_closed_positions_table(closed_state: dict | None, cfg: ScreenerPageConfig, unit: str) -> Any:
    st = closed_state or {}
    if not st.get("ok", True):
        return html.Div(f"Closed PnL hiba: {st.get('error')}", className="text-danger small p-2 font-monospace")

    items = st.get("rows") or []
    if not items:
        return html.Div("No closed positions.", className="text-secondary small p-2 font-monospace")

    rows = []
    for r in items:
        sym = str(r.get("symbol") or "")
        side = str(r.get("side") or "").upper()
        gross = float(r.get("gross_pnl") or 0.0)
        fee = r.get("fee")
        net = float(r.get("net_pnl") or 0.0)
        gross_cls = "text-success" if gross > 0 else ("text-danger" if gross < 0 else "text-secondary")
        net_cls = "text-success" if net > 0 else ("text-danger" if net < 0 else "text-secondary")

        rows.append(
            html.Tr(
                [
                    html.Td(_fmt_ts_bp(r.get("closed_at")), className="text-secondary"),
                    html.Td(_display_symbol(sym, cfg), className="fw-bold text-light"),
                    html.Td(
                        dbc.Badge(side, color="success" if side == "LONG" else "danger", style={"fontSize": "0.66rem"})
                    ),
                    html.Td(f"{float(r.get('qty') or 0):g}"),
                    html.Td(fmt_price(r.get("entry"))),
                    html.Td(fmt_price(r.get("exit"))),
                    html.Td(fmt_usdt(gross, signed=True, unit=unit), className=gross_cls),
                    html.Td(fmt_fee(fee, unit=unit), className="text-secondary"),
                    html.Td(fmt_usdt(net, signed=True, unit=unit), className=f"{net_cls} fw-bold"),
                    html.Td(str(r.get("close_type") or "—"), className="text-secondary"),
                ],
                style={"fontSize": "0.74rem", "whiteSpace": "nowrap"},
            )
        )

    headers = ["Time", "Symbol", "Side", "Qty", "Entry", "Exit", "Gross", "Fees", "Net", "Type"]
    return dbc.Table(
        [
            html.Thead(html.Tr([html.Th(h, style=_STICKY_TH_STYLE) for h in headers])),
            html.Tbody(rows),
        ],
        dark=True,
        hover=True,
        bordered=False,
        size="sm",
        className="mb-0 font-monospace align-middle",
    )


def _render_trade_log(entries: list[dict] | None) -> Any:
    if not entries:
        return html.Div("No executions yet.", className="text-secondary small p-2 font-monospace")

    rows = []
    for e in entries:
        ok = bool(e.get("ok"))
        rows.append(
            html.Tr(
                [
                    html.Td(e.get("time_str", "—"), className="text-secondary"),
                    html.Td(e.get("action", "—"), className="text-light fw-bold"),
                    html.Td(e.get("symbol", "—"), className="text-info"),
                    html.Td(e.get("side", "—")),
                    html.Td(
                        dbc.Badge("OK" if ok else "ERR", color="success" if ok else "danger", style={"fontSize": "0.65rem"})
                    ),
                    html.Td(e.get("detail", ""), className="text-light" if ok else "text-danger"),
                ],
                style={"fontSize": "0.73rem"},
            )
        )

    headers = ["Time", "Action", "Symbol", "Side", "Status", "Detail"]
    return dbc.Table(
        [
            html.Thead(html.Tr([html.Th(h, style=_STICKY_TH_STYLE) for h in headers])),
            html.Tbody(rows),
        ],
        dark=True,
        hover=True,
        size="sm",
        className="mb-0 font-monospace align-middle",
    )


def _build_chart_card(
    row: dict,
    pos: dict | None,
    alert: dict | None,
    cfg: ScreenerPageConfig,
    unit: str,
) -> dbc.Col:
    sym = str(row["symbol"])
    disp_sym = _display_symbol(sym, cfg)
    max_lev = row.get("max_leverage")
    default_lev = pick_default_leverage(max_lev, cfg.leverage_values)
    lev_opts = [{"label": f"{v}x", "value": str(v)} for v in cfg.leverage_values]

    act_sl, act_tp = calc_active_tpsl_pct(pos)
    init_sl = act_sl if act_sl is not None else cfg.default_sl
    init_tp = act_tp if act_tp is not None else cfg.default_tp

    sl_min = min(float(getattr(cfg, "sl_min", -50.0)), -50.0)
    sl_max = max(float(getattr(cfg, "sl_max", 50.0)), 50.0)
    sl_input_style, sl_label_txt, sl_label_style = _sl_style_and_label(init_sl)

    max_lev_txt = f"max {int(float(max_lev))}x" if is_valid_num(max_lev) and float(max_lev) > 0 else ""

    return dbc.Col(
        html.Div(
            id={"type": cfg.id("card-wrapper"), "symbol": sym},
            style=_card_border_style(pos),
            children=[
                # 1. Fejléc: szimbólum + max lev | alert & pozíció badge-ek
                html.Div(
                    [
                        html.Div(
                            [
                                html.Span(disp_sym, className="fw-bold text-light font-monospace me-2", style={"fontSize": "0.85rem"}),
                                html.Span(max_lev_txt, className="text-secondary font-monospace", style={"fontSize": "0.66rem"}) if max_lev_txt else None,
                            ],
                            className="d-flex align-items-center",
                        ),
                        html.Div(
                            id={"type": cfg.id("card-pos-badge"), "symbol": sym},
                            children=_render_pos_badges(pos, alert),
                            className="d-flex align-items-center",
                        ),
                    ],
                    className="d-flex justify-content-between align-items-center mb-1",
                ),
                # 2. Kompakt mérőszám sáv (wrap-biztos chipekkel)
                html.Div(
                    id={"type": cfg.id("card-metrics"), "symbol": sym},
                    children=_render_card_metrics(row),
                    className="d-flex flex-wrap align-items-baseline font-monospace mb-1",
                    style={"fontSize": "0.67rem", "lineHeight": "1.25", "columnGap": "7px", "rowGap": "1px", "minHeight": "2.4em"},
                ),
                # 3. Chart
                html.Div(
                    id=cfg.chart_dom_id(sym),
                    style={"width": "100%", "height": "190px"},
                    className="mb-2",
                ),
                # 4. Egysoros vezérlősáv: Lev | Qty | SL % | TP % | LONG | SHORT
                html.Div(
                    [
                        html.Div(
                            [
                                html.Div("Lev", style=_CTRL_LABEL_STYLE),
                                dbc.Select(
                                    id={"type": cfg.id("lev-select"), "symbol": sym},
                                    options=lev_opts,
                                    value=str(default_lev),
                                    size="sm",
                                    style=_CTRL_SELECT_STYLE,
                                ),
                            ],
                            style={"flex": "0 0 58px", "minWidth": "52px"},
                        ),
                        html.Div(
                            [
                                html.Div("Qty", style=_CTRL_LABEL_STYLE),
                                dbc.Input(
                                    id={"type": cfg.id("qty-input"), "symbol": sym},
                                    type="text",
                                    size="sm",
                                    value=cfg.default_qty,
                                    placeholder="Qty",
                                    style=_CTRL_INPUT_BASE_STYLE,
                                ),
                            ],
                            style={"flex": "1 1 52px", "minWidth": "46px"},
                        ),
                        html.Div(
                            [
                                html.Div(
                                    sl_label_txt,
                                    id={"type": cfg.id("sl-pct-label"), "symbol": sym},
                                    style=sl_label_style,
                                ),
                                dbc.Input(
                                    id={"type": cfg.id("sl-pct-input"), "symbol": sym},
                                    type="number",
                                    size="sm",
                                    min=sl_min,
                                    max=sl_max,
                                    step=0.5,
                                    value=init_sl,
                                    debounce=True,
                                    style=sl_input_style,
                                ),
                            ],
                            style={"flex": "0 0 60px", "minWidth": "54px"},
                        ),
                        html.Div(
                            [
                                html.Div("TP %", style=_CTRL_LABEL_STYLE),
                                dbc.Input(
                                    id={"type": cfg.id("tp-pct-input"), "symbol": sym},
                                    type="number",
                                    size="sm",
                                    min=cfg.tp_min,
                                    max=cfg.tp_max,
                                    step=cfg.tp_step,
                                    value=init_tp,
                                    debounce=True,
                                    style={**_CTRL_INPUT_BASE_STYLE, "color": "#4ade80"},
                                ),
                            ],
                            style={"flex": "0 0 52px", "minWidth": "46px"},
                        ),
                        dbc.Button(
                            "LONG",
                            id={"type": cfg.id("btn-long"), "symbol": sym},
                            color="success",
                            size="sm",
                            style={"flex": "1 1 54px", "height": "28px", "fontSize": "0.69rem", "fontWeight": "700", "padding": "0 6px"},
                        ),
                        dbc.Button(
                            "SHORT",
                            id={"type": cfg.id("btn-short"), "symbol": sym},
                            color="danger",
                            size="sm",
                            style={"flex": "1 1 54px", "height": "28px", "fontSize": "0.69rem", "fontWeight": "700", "padding": "0 6px"},
                        ),
                    ],
                    className="d-flex align-items-end gap-1 flex-wrap mb-1",
                ),
                # 5. Pozíció sor + kompakt BE / CLOSE gombok (mindig DOM-ban)
                html.Div(
                    [
                        html.Div(
                            id={"type": cfg.id("card-pos-line"), "symbol": sym},
                            children=_render_card_pos_line(pos, unit),
                            className="font-monospace text-truncate",
                            style={"fontSize": "0.65rem", "minWidth": 0, "flex": "1 1 auto"},
                        ),
                        html.Div(
                            [
                                dbc.Button(
                                    "BE",
                                    id={"type": cfg.id("btn-be"), "symbol": sym},
                                    size="sm",
                                    className="me-1",
                                    style={
                                        "backgroundColor": _BE_COLOR,
                                        "borderColor": _BE_COLOR,
                                        "color": "#0b1220",
                                        "fontSize": "0.62rem",
                                        "fontWeight": "700",
                                        "height": "20px",
                                        "padding": "0 6px",
                                        "lineHeight": "18px",
                                    },
                                ),
                                dbc.Button(
                                    "CLOSE",
                                    id={"type": cfg.id("btn-close"), "symbol": sym},
                                    color="warning",
                                    size="sm",
                                    style={
                                        "fontSize": "0.62rem",
                                        "fontWeight": "700",
                                        "height": "20px",
                                        "padding": "0 6px",
                                        "lineHeight": "18px",
                                    },
                                ),
                            ],
                            className="d-flex flex-nowrap flex-shrink-0",
                        ),
                    ],
                    className="d-flex justify-content-between align-items-center gap-1 pt-1",
                ),
            ],
        ),
        xs=12, md=6, xl=4,
        className="mb-2",
    )


def _select_rows_for_grid(
    df_rows: list[dict],
    sort_by: str,
    limit: int,
    search_text: str | None,
    active_syms: list[str],
    alert_syms: list[str],
    cfg: ScreenerPageConfig,
) -> list[dict]:
    rows = df_rows
    if cfg.important_bases:
        by_sym = {str(r["symbol"]): r for r in rows}
        ordered_imp = []
        seen = set()
        for r in rows:
            base = str(r["symbol"]).split("/", 1)[0].upper()
            clean_base = base[:-1] if (cfg.strip_trailing_x and base.endswith("X") and len(base) > 2) else base
            if base in cfg.important_bases or clean_base in cfg.important_bases:
                ordered_imp.append(r)
                seen.add(r["symbol"])
        rest = [r for r in rows if r["symbol"] not in seen]
        if by_sym:
            rows = ordered_imp + rest

    if sort_by == "active_trades":
        active_set = set(active_syms)
        active_first = [r for r in rows if r["symbol"] in active_set]
        rows = active_first if active_first else rows
    elif sort_by == "recent_alerts":
        rank = {s: idx for idx, s in enumerate(alert_syms)}
        alerted = sorted([r for r in rows if r["symbol"] in rank], key=lambda r: rank[r["symbol"]])
        rows = alerted if alerted else rows

    q = (search_text or "").strip().upper()
    if q:
        rows = [
            r for r in rows
            if q in str(r["symbol"]).upper() or q in _display_symbol(str(r["symbol"]), cfg).upper()
        ]

    max_cap = min(limit, cfg.max_rows) if cfg.max_rows else limit
    return rows[:max_cap]


def _append_log_entry(prev_entries: list[dict] | None, res: dict, cfg: ScreenerPageConfig) -> list[dict]:
    entries = list(prev_entries or [])
    ts_str = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
    detail = str(res.get("message") or res.get("error") or "")
    if res.get("ok") and res.get("fee") is not None:
        detail += fmt_exec_fee(res.get("fee"))
    entries.insert(
        0,
        {
            "time_str": ts_str,
            "action": res.get("action", "—"),
            "symbol": _display_symbol(str(res.get("symbol") or ""), cfg),
            "side": res.get("side", "—"),
            "ok": bool(res.get("ok")),
            "detail": detail,
        },
    )
    return entries[: cfg.max_log_entries]


def register_screener_page(
    cfg: ScreenerPageConfig,
    data_engine: ExchangeDataEngine,
    trading_engine: BaseTradingEngine,
    alert_engine: AlertEngine | None = None,
    module_name: str | None = None,
) -> None:
    """Teljes Dash oldal regisztrálása és callback-bekötése a ScreenerPageConfig alapján."""
    unit = getattr(cfg, "unit", None) or trading_engine.cfg.unit

    def build_layout() -> html.Div:
        return html.Div(
            [
                dcc.Interval(id=cfg.id("chart-interval"), interval=cfg.chart_refresh_ms, n_intervals=0),
                dcc.Interval(id=cfg.id("pos-interval"), interval=cfg.pos_refresh_ms, n_intervals=0),
                dcc.Store(id=cfg.id("screener-store"), data={"rows": [], "alerts": []}),
                dcc.Store(id=cfg.id("chart-payload-store"), data=None),
                dcc.Store(id=cfg.id("grid-symbols-store"), data=[]),
                dcc.Store(id=cfg.id("account-state-store"), data=None),
                dcc.Store(id=cfg.id("active-levels-store"), data={}),
                dcc.Store(id=cfg.id("closed-positions-store"), data=None),
                dcc.Store(id=cfg.id("trade-action-store"), data=None),
                dcc.Store(id=cfg.id("last-action-ts-store"), data=0.0),
                dcc.Store(id=cfg.id("chart-render-ts"), data=0),
                dcc.Store(
                    id=cfg.id("trade-log-store"),
                    storage_type="session" if cfg.use_session_log else "memory",
                    data=[],
                ),
                # Fejléc
                html.Div(
                    [
                        html.Div(
                            [
                                html.H5(cfg.title, className="mb-0 text-light fw-bold me-2"),
                                dbc.Badge(cfg.asset_badge_label, color=cfg.asset_badge_color, className="me-2"),
                                html.Span(id=cfg.id("status-ts"), className="text-secondary font-monospace small"),
                            ],
                            className="d-flex align-items-center flex-wrap",
                        ),
                        dbc.Button(
                            "Refresh",
                            id=cfg.id("refresh-btn"),
                            color="secondary",
                            outline=True,
                            size="sm",
                            className="font-monospace",
                        ),
                    ],
                    className="d-flex justify-content-between align-items-center mb-2",
                ),
                # Számlaösszesítő
                html.Div(id=cfg.id("account-summary"), className="mb-1"),
                # Alert sáv
                html.Div(id=cfg.id("alerts-banner")),
                # Vezérlősáv (sötét dbc.Select dropdownokkal)
                dbc.Row(
                    [
                        dbc.Col(
                            dbc.Select(
                                id=cfg.id("sort-select"),
                                options=list(cfg.sort_options),
                                value=cfg.default_sort,
                                style=_DARK_SELECT_STYLE,
                            ),
                            xs=12, sm=6, md=3,
                            className="mb-2",
                        ),
                        dbc.Col(
                            dbc.Select(
                                id=cfg.id("limit-select"),
                                options=[{"label": f"Top {n}", "value": str(n)} for n in cfg.limit_options],
                                value=str(cfg.default_limit),
                                style=_DARK_SELECT_STYLE,
                            ),
                            xs=6, sm=3, md=2,
                            className="mb-2",
                        ),
                        dbc.Col(
                            dbc.Input(
                                id=cfg.id("search-input"),
                                type="text",
                                placeholder="Filter symbol...",
                                debounce=True,
                                style=_DARK_SELECT_STYLE,
                            ),
                            xs=6, sm=3, md=2,
                            className="mb-2",
                        ),
                        dbc.Col(
                            dbc.Checklist(
                                id=cfg.id("indicator-select"),
                                options=list(cfg.indicator_options),
                                value=list(cfg.default_indicators),
                                inline=True,
                                className="text-light small pt-1",
                            ),
                            xs=12, md=5,
                            className="mb-2",
                        ),
                    ],
                    className="g-2 align-items-center mb-1",
                ),
                # Chart rács
                dbc.Row(id=cfg.id("grid-container"), className="g-2 mb-3"),
                # Nyitott pozíciók
                html.Div(
                    [
                        html.Div(
                            f"{cfg.panel_prefix} Open Positions",
                            className="text-light fw-bold small mb-1 font-monospace",
                        ),
                        html.Div(
                            id=cfg.id("open-positions-body"),
                            style={"overflowX": "auto", "overflowY": "auto", "maxHeight": "260px"},
                        ),
                    ],
                    className="p-2 mb-2",
                    style={"backgroundColor": "#111317", "border": "1px solid #23272f", "borderRadius": "8px"},
                ),
                # Lezárt pozíciók + Execution Log
                dbc.Row(
                    [
                        dbc.Col(
                            html.Div(
                                [
                                    html.Div(
                                        f"{cfg.panel_prefix} Closed Positions",
                                        className="text-light fw-bold small mb-1 font-monospace",
                                    ),
                                    html.Div(
                                        id=cfg.id("closed-positions-body"),
                                        style={"overflowX": "auto", "overflowY": "auto", "maxHeight": "300px"},
                                    ),
                                ],
                                className="p-2 h-100",
                                style={"backgroundColor": "#111317", "border": "1px solid #23272f", "borderRadius": "8px"},
                            ),
                            xs=12, xl=7,
                            className="mb-2",
                        ),
                        dbc.Col(
                            html.Div(
                                [
                                    html.Div(
                                        f"{cfg.panel_prefix} Execution Log",
                                        className="text-light fw-bold small mb-1 font-monospace",
                                    ),
                                    html.Div(
                                        id=cfg.id("trade-log-body"),
                                        style={"overflowX": "auto", "overflowY": "auto", "maxHeight": "300px"},
                                    ),
                                ],
                                className="p-2 h-100",
                                style={"backgroundColor": "#111317", "border": "1px solid #23272f", "borderRadius": "8px"},
                            ),
                            xs=12, xl=5,
                            className="mb-2",
                        ),
                    ],
                    className="g-2",
                ),
            ],
            className="container-fluid py-2",
            style={"backgroundColor": "#0b0d11", "minHeight": "100vh"},
        )

    register_page(
        module_name or f"crypto_pages.{cfg.prefix.replace('-', '_')}",
        path=cfg.path,
        name=cfg.nav_name,
        order=cfg.order,
        layout=build_layout,
    )

    # 1. Screener + gyertya + alert frissítés
    @callback(
        Output(cfg.id("screener-store"), "data"),
        Output(cfg.id("chart-payload-store"), "data"),
        Output(cfg.id("status-ts"), "children"),
        Output(cfg.id("alerts-banner"), "children"),
        Input(cfg.id("chart-interval"), "n_intervals"),
        Input(cfg.id("refresh-btn"), "n_clicks"),
        Input(cfg.id("sort-select"), "value"),
        Input(cfg.id("limit-select"), "value"),
        Input(cfg.id("search-input"), "value"),
        State(cfg.id("account-state-store"), "data"),
    )
    def _refresh_screener(_n, _clicks, sort_by, limit, search_text, account_state):
        force = ctx.triggered_id == cfg.id("refresh-btn")
        sort_val = str(sort_by or cfg.default_sort)
        lim_val = int(limit or cfg.default_limit)

        df = data_engine.fetch_screener_df(
            asset_type=cfg.asset_type,
            sort_by="turnover24h:desc" if sort_val in {"active_trades", "recent_alerts"} else sort_val,
            max_spread_bps=cfg.max_spread_bps,
            min_leverage=cfg.min_leverage,
            force=force,
        )
        all_rows = df.to_dicts() if df.height > 0 else []
        for r in all_rows:
            if isinstance(r.get("last_ts"), datetime):
                r["last_ts"] = r["last_ts"].isoformat()

        alerts: list[dict] = []
        alert_syms: list[str] = []
        if cfg.enable_alerts and alert_engine is not None:
            alerts = alert_engine.get_recent_alerts(limit=50)
            alert_syms = list(dict.fromkeys(str(a["symbol"]) for a in alerts if a.get("symbol")))

        active_syms = list(_pos_map(account_state).keys())
        selected = _select_rows_for_grid(all_rows, sort_val, lim_val, search_text, active_syms, alert_syms, cfg)
        syms = [str(r["symbol"]) for r in selected]
        charts = data_engine.fetch_candles(syms) if syms else {}

        ts_label = f"Updated {datetime.now(TZ_BUDAPEST).strftime('%H:%M:%S')} ({len(selected)}/{len(all_rows)})"
        return (
            {"rows": selected, "alerts": alerts},
            {"charts": charts, "ts": time.time()},
            ts_label,
            _render_alerts_banner(alerts, cfg),
        )

    # 2. Grid rács (csak szimbólumlista/sorrend változáskor épül újra)
    @callback(
        Output(cfg.id("grid-container"), "children"),
        Output(cfg.id("grid-symbols-store"), "data"),
        Input(cfg.id("screener-store"), "data"),
        State(cfg.id("grid-symbols-store"), "data"),
        State(cfg.id("account-state-store"), "data"),
    )
    def _sync_grid(screener_data, current_symbols, account_state):
        rows = (screener_data or {}).get("rows") or []
        alerts = (screener_data or {}).get("alerts") or []
        new_symbols = [str(r["symbol"]) for r in rows]

        if new_symbols == (current_symbols or []):
            return no_update, no_update

        if not rows:
            msg = cfg.empty_msg or f"Nincs találat ({cfg.asset_badge_label})."
            return [dbc.Col(html.Div(msg, className="text-secondary p-3 font-monospace"), width=12)], []

        pmap = _pos_map(account_state)
        amap: dict[str, dict] = {}
        for a in alerts:
            sym = str(a.get("symbol") or "")
            if sym and sym not in amap:
                amap[sym] = a

        cards = [_build_chart_card(r, pmap.get(str(r["symbol"])), amap.get(str(r["symbol"])), cfg, unit) for r in rows]
        return cards, new_symbols

    # 3. Kártya adatok élő frissítése DOM újraépítés nélkül
    @callback(
        Output({"type": cfg.id("card-wrapper"), "symbol": ALL}, "style"),
        Output({"type": cfg.id("card-pos-badge"), "symbol": ALL}, "children"),
        Output({"type": cfg.id("card-metrics"), "symbol": ALL}, "children"),
        Output({"type": cfg.id("card-pos-line"), "symbol": ALL}, "children"),
        Input(cfg.id("screener-store"), "data"),
        Input(cfg.id("account-state-store"), "data"),
        State({"type": cfg.id("card-wrapper"), "symbol": ALL}, "id"),
    )
    def _update_card_live_stats(screener_data, account_state, card_ids):
        if not card_ids:
            raise PreventUpdate

        rows = (screener_data or {}).get("rows") or []
        alerts = (screener_data or {}).get("alerts") or []
        rmap = {str(r["symbol"]): r for r in rows}
        pmap = _pos_map(account_state)
        amap: dict[str, dict] = {}
        for a in alerts:
            sym = str(a.get("symbol") or "")
            if sym and sym not in amap:
                amap[sym] = a

        styles, badges, metrics, pos_lines = [], [], [], []
        for cid in card_ids:
            sym = str(cid.get("symbol") or "")
            pos = pmap.get(sym)
            alert = amap.get(sym)
            row = rmap.get(sym)

            styles.append(_card_border_style(pos))
            badges.append(_render_pos_badges(pos, alert))
            metrics.append(_render_card_metrics(row) if row is not None else no_update)
            pos_lines.append(_render_card_pos_line(pos, unit))

        return styles, badges, metrics, pos_lines

    # 4. SL% mező dinamikus kék BE / piros SL színezése kártyánként
    @callback(
        Output({"type": cfg.id("sl-pct-input"), "symbol": MATCH}, "style"),
        Output({"type": cfg.id("sl-pct-label"), "symbol": MATCH}, "children"),
        Output({"type": cfg.id("sl-pct-label"), "symbol": MATCH}, "style"),
        Input({"type": cfg.id("sl-pct-input"), "symbol": MATCH}, "value"),
        prevent_initial_call=True,
    )
    def _sync_sl_be_style(val):
        return _sl_style_and_label(val)

    # 5. Számla + nyitott + lezárt pozíciók
    @callback(
        Output(cfg.id("account-state-store"), "data"),
        Output(cfg.id("active-levels-store"), "data"),
        Output(cfg.id("closed-positions-store"), "data"),
        Output(cfg.id("last-action-ts-store"), "data"),
        Output(cfg.id("account-summary"), "children"),
        Output(cfg.id("open-positions-body"), "children"),
        Output(cfg.id("closed-positions-body"), "children"),
        Input(cfg.id("pos-interval"), "n_intervals"),
        Input(cfg.id("refresh-btn"), "n_clicks"),
        Input(cfg.id("trade-action-store"), "data"),
        State(cfg.id("last-action-ts-store"), "data"),
    )
    def _refresh_account(_n, _clicks, trade_res, last_action_ts):
        trig = ctx.triggered_id
        force = False
        new_action_ts = float(last_action_ts or 0.0)

        if trig == cfg.id("refresh-btn"):
            force = True
        elif trig == cfg.id("trade-action-store"):
            res_ts = float((trade_res or {}).get("action_ts") or 0.0)
            if not (trade_res or {}).get("ok") or res_ts <= new_action_ts:
                raise PreventUpdate
            force = True
            new_action_ts = res_ts

        acc_state = trading_engine.get_account_state(force=force)
        closed_state = trading_engine.get_closed_positions(limit=cfg.max_closed_positions, force=force)
        levels = acc_state.get("levels") or {}

        return (
            acc_state,
            levels,
            closed_state,
            new_action_ts,
            _render_account_summary(acc_state, unit),
            _render_open_positions_table(acc_state, cfg, unit),
            _render_closed_positions_table(closed_state, cfg, unit),
        )

    # 6. Kereskedési gombok + élő TP/SL szerkesztés
    @callback(
        Output(cfg.id("trade-action-store"), "data"),
        Output(cfg.id("trade-log-store"), "data"),
        Input({"type": cfg.id("btn-long"), "symbol": ALL}, "n_clicks"),
        Input({"type": cfg.id("btn-short"), "symbol": ALL}, "n_clicks"),
        Input({"type": cfg.id("btn-be"), "symbol": ALL}, "n_clicks"),
        Input({"type": cfg.id("btn-close"), "symbol": ALL}, "n_clicks"),
        Input({"type": cfg.id("pos-btn-be"), "symbol": ALL, "side": ALL}, "n_clicks"),
        Input({"type": cfg.id("pos-btn-close"), "symbol": ALL, "side": ALL}, "n_clicks"),
        Input({"type": cfg.id("sl-pct-input"), "symbol": ALL}, "value"),
        Input({"type": cfg.id("tp-pct-input"), "symbol": ALL}, "value"),
        State({"type": cfg.id("qty-input"), "symbol": ALL}, "id"),
        State({"type": cfg.id("qty-input"), "symbol": ALL}, "value"),
        State({"type": cfg.id("lev-select"), "symbol": ALL}, "id"),
        State({"type": cfg.id("lev-select"), "symbol": ALL}, "value"),
        State({"type": cfg.id("sl-pct-input"), "symbol": ALL}, "id"),
        State({"type": cfg.id("sl-pct-input"), "symbol": ALL}, "value"),
        State({"type": cfg.id("tp-pct-input"), "symbol": ALL}, "id"),
        State({"type": cfg.id("tp-pct-input"), "symbol": ALL}, "value"),
        State(cfg.id("account-state-store"), "data"),
        State(cfg.id("trade-log-store"), "data"),
        prevent_initial_call=True,
    )
    def _handle_trade_action(
        _long_c, _short_c, _be_c, _close_c, _pbe_c, _pclose_c,
        _sl_vals_in, _tp_vals_in,
        qty_ids, qty_vals,
        lev_ids, lev_vals,
        sl_ids, sl_vals,
        tp_ids, tp_vals,
        account_state,
        log_entries,
    ):
        trig = ctx.triggered_id
        if not isinstance(trig, dict) or not ctx.triggered:
            return no_update, no_update

        trig_val = ctx.triggered[0].get("value")
        ttype = str(trig.get("type") or "")
        sym = str(trig.get("symbol") or "")
        if not sym:
            return no_update, no_update

        qty_map = _map_pattern_values(qty_ids, qty_vals)
        lev_map = _map_pattern_values(lev_ids, lev_vals)
        sl_map = _map_pattern_values(sl_ids, sl_vals)
        tp_map = _map_pattern_values(tp_ids, tp_vals)
        pmap = _pos_map(account_state)

        res: dict | None = None

        if ttype in {cfg.id("btn-long"), cfg.id("btn-short")}:
            if not trig_val:
                return no_update, no_update
            side = "LONG" if ttype == cfg.id("btn-long") else "SHORT"
            qty = parse_qty_input(qty_map.get(sym))
            if qty <= 0:
                res = {
                    "ok": False,
                    "action": "OPEN",
                    "symbol": sym,
                    "side": side,
                    "error": f"Érvénytelen mennyiség: {qty_map.get(sym)!r}",
                    "action_ts": 0.0,
                }
            else:
                try:
                    lev = max(1, int(float(lev_map.get(sym) or 20)))
                except (TypeError, ValueError):
                    lev = 20
                raw_sl = sl_map.get(sym)
                raw_tp = tp_map.get(sym)
                sl_pct = None if raw_sl in (None, "") else parse_pct_input(raw_sl, allow_negative=True)
                tp_pct = None if raw_tp in (None, "") else parse_pct_input(raw_tp, allow_negative=False)
                if tp_pct is not None and tp_pct <= 0:
                    tp_pct = None
                res = trading_engine.open_market_order(sym, side, qty, lev, tp_pct=tp_pct, sl_pct=sl_pct)

        elif ttype in {cfg.id("btn-be"), cfg.id("pos-btn-be")}:
            if not trig_val:
                return no_update, no_update
            side_hint = trig.get("side") or (pmap.get(sym) or {}).get("side")
            res = trading_engine.set_breakeven(sym, side=side_hint)

        elif ttype in {cfg.id("btn-close"), cfg.id("pos-btn-close")}:
            if not trig_val:
                return no_update, no_update
            side_hint = trig.get("side") or (pmap.get(sym) or {}).get("side")
            res = trading_engine.close_position(sym, side=side_hint)

        elif ttype in {cfg.id("sl-pct-input"), cfg.id("tp-pct-input")}:
            pos = pmap.get(sym)
            if pos is None:
                return no_update, no_update

            act_sl, act_tp = calc_active_tpsl_pct(pos)
            is_sl = ttype == cfg.id("sl-pct-input")
            raw_val = sl_map.get(sym) if is_sl else tp_map.get(sym)
            if raw_val in (None, ""):
                return no_update, no_update

            if is_sl:
                new_sl_pct = parse_pct_input(raw_val, allow_negative=True)
                if act_sl is not None and abs(new_sl_pct * 100.0 - float(act_sl)) < 1e-4:
                    return no_update, no_update
                res = trading_engine.update_position_tpsl(sym, side=pos.get("side"), sl_pct=new_sl_pct)
            else:
                new_tp_pct = parse_pct_input(raw_val, allow_negative=False)
                if new_tp_pct <= 0:
                    return no_update, no_update
                if act_tp is not None and abs(new_tp_pct * 100.0 - float(act_tp)) < 1e-4:
                    return no_update, no_update
                res = trading_engine.update_position_tpsl(sym, side=pos.get("side"), tp_pct=new_tp_pct)

        if res is None:
            return no_update, no_update

        return res, _append_log_entry(log_entries, res, cfg)

    # 7. Execution Log render
    @callback(
        Output(cfg.id("trade-log-body"), "children"),
        Input(cfg.id("trade-log-store"), "data"),
    )
    def _update_log(entries):
        return _render_trade_log(entries)

    # 8. Közös JS chart renderer (lwc_charts.js)
    prefix_js = json.dumps(cfg.prefix)
    clientside_callback(
        f"""
        function(payload, indicators, levels) {{
            if (!window.Crypto_Charts || !payload || !payload.charts) {{
                return window.dash_clientside.no_update;
            }}
            requestAnimationFrame(function() {{
                window.Crypto_Charts({prefix_js}, payload, indicators, levels);
            }});
            return Date.now();
        }}
        """,
        Output(cfg.id("chart-render-ts"), "data"),
        Input(cfg.id("chart-payload-store"), "data"),
        Input(cfg.id("indicator-select"), "value"),
        Input(cfg.id("active-levels-store"), "data"),
    )
