# 2026.12.16 11.00 — MEXC Spot Portfolio Dash Komponens (Spot API + bronze.mexc_candles)
import os
import time
import threading
import logging
from datetime import datetime, UTC, timedelta
import dash

import ccxt
import pandas as pd
import plotly.graph_objects as go
from dash import Dash, html, dcc, dash_table, Input, Output, State, no_update

log = logging.getLogger("mexc_portfolio")

# =========================
# CONFIGURATION
# =========================
PG_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
PG_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
PG_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
PG_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))
DB_URL  = os.getenv("DB_URL") or os.getenv("DATABASE_URL") or f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

MEXC_API_KEY    = os.getenv("MEXC_API_KEY", "").strip()
MEXC_SECRET_KEY = os.getenv("MEXC_SECRET_KEY", "").strip()

BALANCE_CACHE_TTL   = 60      # Spot egyenleg cache (mp)
REFRESH_INTERVAL_MS = 300_000 # Automatikus UI frissítés (5 perc)
STALE_CANDLE_MIN    = 30      # Ennél régebbi utolsó gyertya -> "no data" aktuális árra
STABLE_ASSETS       = {"USDT", "USDC"}

# =========================
# SPOT BALANCE CACHE (CCXT)
# =========================
_balance_lock = threading.Lock()
_balance_cache: dict = {"ts": 0.0, "holdings": {}, "error": None}


def _fetch_spot_holdings(force: bool = False) -> tuple[dict[str, float], str | None]:
    """Visszaadja a Spot egyenlegeket {ASSET: total_amount} formában, 60 mp-es cache-sel."""
    if not (MEXC_API_KEY and MEXC_SECRET_KEY):
        return {}, "Hiányzó MEXC_API_KEY vagy MEXC_SECRET_KEY környezeti változó."

    now = time.time()
    with _balance_lock:
        if not force and (now - _balance_cache["ts"]) < BALANCE_CACHE_TTL and _balance_cache["holdings"]:
            return dict(_balance_cache["holdings"]), _balance_cache["error"]

    try:
        ex = ccxt.mexc({
            "apiKey": MEXC_API_KEY,
            "secret": MEXC_SECRET_KEY,
            "enableRateLimit": True,
            "timeout": 20_000,
            "options": {"defaultType": "spot"},
        })
        bal = ex.fetch_balance({"type": "spot"})
        totals = bal.get("total") or {}
        holdings: dict[str, float] = {}
        for asset, raw_amt in totals.items():
            try:
                amt = float(raw_amt or 0.0)
            except (TypeError, ValueError):
                amt = 0.0
            if amt > 0:
                holdings[str(asset).upper()] = amt

        with _balance_lock:
            _balance_cache["ts"] = time.time()
            _balance_cache["holdings"] = holdings
            _balance_cache["error"] = None
        return dict(holdings), None
    except Exception as e:
        err = f"MEXC Spot API hiba: {type(e).__name__}: {e}"
        log.warning(err)
        with _balance_lock:
            if _balance_cache["holdings"]:
                return dict(_balance_cache["holdings"]), err
        return {}, err


# =========================
# POSTGRESQL QUERY (bronze.mexc_candles)
# =========================
def _pg_connect():
    try:
        import psycopg2
        return psycopg2.connect(DB_URL)
    except ImportError:
        import psycopg
        return psycopg.connect(DB_URL)


def _load_candles_df(symbols: list[str], lookback_hours: int) -> pd.DataFrame:
    if not symbols:
        return pd.DataFrame(columns=["symbol", "timestamp", "close"])

    query_hours = max(int(lookback_hours), 26)
    sql = """
        SELECT symbol, timestamp, close
        FROM bronze.mexc_candles
        WHERE symbol = ANY(%s)
          AND timestamp >= NOW() - (%s * INTERVAL '1 hour')
          AND close IS NOT NULL
          AND close > 0
        ORDER BY timestamp ASC
    """
    with _pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (symbols, query_hours))
            rows = cur.fetchall()

    if not rows:
        return pd.DataFrame(columns=["symbol", "timestamp", "close"])

    df = pd.DataFrame(rows, columns=["symbol", "timestamp", "close"])
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    df["close"] = pd.to_numeric(df["close"], errors="coerce")
    return df.dropna(subset=["close"])


# =========================
# PORTFOLIO ANALYTICS & CHART BUILDER
# =========================
def _fmt_pct(val: float | None) -> str:
    return "no data" if val is None else f"{val:+.2f}%"


def _fmt_usd(val: float | None, signed: bool = False) -> str:
    if val is None:
        return "no data"
    return f"{val:+,.2f} $" if signed else f"{val:,.2f} $"


def _fmt_price(val: float | None) -> str:
    if val is None:
        return "no data"
    if val >= 100:
        return f"{val:,.2f}"
    if val >= 1:
        return f"{val:,.4f}"
    return f"{val:,.6f}"


def _price_at_or_before(series: pd.Series, target_ts: pd.Timestamp, max_gap_min: int = 30) -> float | None:
    """Megkeresi a target_ts előtti (vagy azzal egyező) legközelebbi érvényes árat."""
    if series.empty:
        return None
    sub = series[series.index <= target_ts]
    if sub.empty:
        return None
    last_ts = sub.index[-1]
    if (target_ts - last_ts) > pd.Timedelta(minutes=max_gap_min):
        return None
    val = float(sub.iloc[-1])
    return val if val > 0 else None


def _compute_portfolio_view(hours: int, force_api: bool = False) -> tuple[go.Figure, dict, list[dict], str]:
    holdings, api_err = _fetch_spot_holdings(force=force_api)
    now_utc = pd.Timestamp.now(tz="UTC")

    if not holdings:
        empty_fig = _build_empty_figure(api_err or "Nincs lekérdezhető Spot egyenleg.")
        kpis = {"total": 0.0, "coins": 0.0, "usdt": 0.0, "pnl_15m": 0.0, "pnl_60m": 0.0, "pnl_180m": 0.0, "pnl_24h": 0.0, "no_data_cnt": 0}
        return empty_fig, kpis, [], api_err or "Nincs aktív Spot pozíció."

    crypto_assets = sorted(a for a in holdings if a not in STABLE_ASSETS)
    symbols = [f"{a}/USDT" for a in crypto_assets]

    try:
        df = _load_candles_df(symbols, lookback_hours=hours)
    except Exception as db_err:
        err_msg = f"PostgreSQL lekérdezési hiba: {type(db_err).__name__}: {db_err}"
        log.error(err_msg)
        empty_fig = _build_empty_figure(err_msg)
        kpis = {"total": 0.0, "coins": 0.0, "usdt": 0.0, "pnl_15m": 0.0, "pnl_60m": 0.0, "pnl_180m": 0.0, "pnl_24h": 0.0, "no_data_cnt": len(crypto_assets)}
        return empty_fig, kpis, [], err_msg

    # Pivot 5 perces időrácsra (forward-fill a kisebb lyukak áthidalására, de csak az első valós adatpont után)
    pivot_5m = pd.DataFrame()
    if not df.empty:
        df["bucket"] = df["timestamp"].dt.floor("5min")
        piv = df.pivot_table(index="bucket", columns="symbol", values="close", aggfunc="last").sort_index()
        full_idx = pd.date_range(start=piv.index.min(), end=now_utc.floor("5min"), freq="5min", tz="UTC")
        pivot_5m = piv.reindex(full_idx).ffill(limit=6)

    table_rows: list[dict] = []
    valid_series_map: dict[str, pd.Series] = {}

    total_coins_usdt = 0.0
    total_stable_usdt = 0.0
    sum_pnl_15m = 0.0
    sum_pnl_60m = 0.0
    sum_pnl_180m = 0.0
    sum_pnl_24h = 0.0
    no_data_count = 0

    for asset, amt in holdings.items():
        if asset in STABLE_ASSETS:
            total_stable_usdt += amt
            table_rows.append({
                "symbol": asset,
                "amount": f"{amt:,.2f}",
                "price_str": "1.0000",
                "value_str": _fmt_usd(amt),
                "pct_15m": "0.00%",
                "pct_60m": "0.00%",
                "pct_180m": "0.00%",
                "pct_24h": "0.00%",
                "pnl_24h_str": "0.00 $",
                "_sort_val": amt,
                "_has_data": 1,
            })
            continue

        sym = f"{asset}/USDT"
        s = pivot_5m[sym].dropna() if (not pivot_5m.empty and sym in pivot_5m.columns) else pd.Series(dtype=float)

        px_now = _price_at_or_before(s, now_utc, max_gap_min=STALE_CANDLE_MIN)
        if px_now is None:
            no_data_count += 1
            table_rows.append({
                "symbol": sym,
                "amount": f"{amt:,.6g}",
                "price_str": "no data",
                "value_str": "no data",
                "pct_15m": "no data",
                "pct_60m": "no data",
                "pct_180m": "no data",
                "pct_24h": "no data",
                "pnl_24h_str": "no data",
                "_sort_val": -1.0,
                "_has_data": 0,
            })
            continue

        val_now = amt * px_now
        total_coins_usdt += val_now
        valid_series_map[sym] = s

        def _calc_horizon(mins: int) -> tuple[float | None, float | None]:
            px_prev = _price_at_or_before(s, now_utc - pd.Timedelta(minutes=mins), max_gap_min=30)
            if px_prev is None or px_prev <= 0:
                return None, None
            pct = ((px_now - px_prev) / px_prev) * 100.0
            pnl = amt * (px_now - px_prev)
            return pct, pnl

        pct_15m, pnl_15m = _calc_horizon(15)
        pct_60m, pnl_60m = _calc_horizon(60)
        pct_180m, pnl_180m = _calc_horizon(180)
        pct_24h, pnl_24h = _calc_horizon(1440)

        sum_pnl_15m += pnl_15m or 0.0
        sum_pnl_60m += pnl_60m or 0.0
        sum_pnl_180m += pnl_180m or 0.0
        sum_pnl_24h += pnl_24h or 0.0

        table_rows.append({
            "symbol": sym,
            "amount": f"{amt:,.6g}",
            "price_str": _fmt_price(px_now),
            "value_str": _fmt_usd(val_now),
            "pct_15m": _fmt_pct(pct_15m),
            "pct_60m": _fmt_pct(pct_60m),
            "pct_180m": _fmt_pct(pct_180m),
            "pct_24h": _fmt_pct(pct_24h),
            "pnl_24h_str": _fmt_usd(pnl_24h, signed=True),
            "_sort_val": val_now,
            "_has_data": 1,
        })

    table_rows.sort(key=lambda r: (r["_has_data"], r["_sort_val"]), reverse=True)
    for r in table_rows:
        r.pop("_sort_val", None)
        r.pop("_has_data", None)

    total_portfolio = total_coins_usdt + total_stable_usdt

    # Vonaldiagram idősor felépítése a kiválasztott időablakra
    chart_start = (now_utc - pd.Timedelta(hours=hours)).floor("5min")
    fig = _build_portfolio_line_chart(
        pivot_5m=pivot_5m,
        holdings=holdings,
        valid_symbols=set(valid_series_map.keys()),
        stable_usdt=total_stable_usdt,
        chart_start=chart_start,
        chart_end=now_utc.floor("5min"),
    )

    kpis = {
        "total": total_portfolio,
        "coins": total_coins_usdt,
        "usdt": total_stable_usdt,
        "pnl_15m": sum_pnl_15m,
        "pnl_60m": sum_pnl_60m,
        "pnl_180m": sum_pnl_180m,
        "pnl_24h": sum_pnl_24h,
        "no_data_cnt": no_data_count,
    }

    status_parts = [f"Frissítve: {datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S')} UTC"]
    if no_data_count > 0:
        status_parts.append(f"{no_data_count} coin 'no data' (0 $-ral számolva)")
    if api_err:
        status_parts.append(f"Figyelem: {api_err}")

    return fig, kpis, table_rows, " | ".join(status_parts)


def _build_empty_figure(message: str) -> go.Figure:
    fig = go.Figure()
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#161b22",
        plot_bgcolor="#0e1117",
        height=340,
        margin=dict(l=45, r=20, t=30, b=35),
        annotations=[dict(text=message, x=0.5, y=0.5, xref="paper", yref="paper", showarrow=False, font=dict(size=14, color="#8b949e"))],
    )
    return fig


def _build_portfolio_line_chart(
    pivot_5m: pd.DataFrame,
    holdings: dict[str, float],
    valid_symbols: set[str],
    stable_usdt: float,
    chart_start: pd.Timestamp,
    chart_end: pd.Timestamp,
) -> go.Figure:
    if pivot_5m.empty or not valid_symbols:
        if stable_usdt > 0:
            idx = pd.date_range(start=chart_start, end=chart_end, freq="5min", tz="UTC")
            total_series = pd.Series(stable_usdt, index=idx)
        else:
            return _build_empty_figure("Nincs megjeleníthető historikus gyertya adat a bronze.mexc_candles táblában.")
    else:
        sub = pivot_5m.loc[pivot_5m.index >= chart_start, list(valid_symbols)].copy()
        if sub.empty:
            return _build_empty_figure("A kiválasztott időablakban még nincs adat.")

        # Belső kisebb hiányok kitöltése, hiányzó coin 0-val szerepel
        sub = sub.ffill().bfill().fillna(0.0)
        total_series = pd.Series(stable_usdt, index=sub.index)
        for sym in valid_symbols:
            asset = sym.split("/", 1)[0]
            amt = holdings.get(asset, 0.0)
            total_series = total_series + (sub[sym] * amt)

    start_val = float(total_series.iloc[0])
    end_val = float(total_series.iloc[-1])
    diff_usd = end_val - start_val
    diff_pct = (diff_usd / start_val * 100.0) if start_val > 0 else 0.0
    line_color = "#2ea043" if diff_usd >= 0 else "#f85149"
    fill_color = "rgba(46, 160, 67, 0.14)" if diff_usd >= 0 else "rgba(248, 81, 73, 0.14)"

    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=total_series.index,
            y=total_series.values,
            mode="lines",
            name="Portfólió ($)",
            line=dict(color=line_color, width=2.2),
            fill="tozeroy",
            fillcolor=fill_color,
            hovertemplate="%{x|%Y-%m-%d %H:%M} UTC<br><b>%{y:,.2f} $</b><extra></extra>",
        )
    )
    fig.add_hline(
        y=start_val,
        line_dash="dot",
        line_color="#8b949e",
        annotation_text=f"Időszak eleje: {start_val:,.2f} $",
        annotation_position="top left",
        annotation_font=dict(color="#8b949e", size=11),
    )

    y_min = float(total_series.min())
    y_max = float(total_series.max())
    pad = max((y_max - y_min) * 0.12, 5.0)

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#161b22",
        plot_bgcolor="#0e1117",
        height=340,
        margin=dict(l=55, r=20, t=36, b=35),
        title=dict(
            text=f"MEXC Spot Portfólió Érték — Időszak változás: {diff_usd:+,.2f} $ ({diff_pct:+.2f}%)",
            font=dict(size=14, color="#e6edf3"),
            x=0.01,
        ),
        xaxis=dict(gridcolor="#21262d", showgrid=True),
        yaxis=dict(gridcolor="#21262d", showgrid=True, range=[max(0.0, y_min - pad), y_max + pad], tickformat=",.0f", ticksuffix=" $"),
        hovermode="x unified",
        showlegend=False,
    )
    return fig


# =========================
# DASH LAYOUT & CALLBACKS
# =========================
def _kpi_card(title: str, val_id: str, sub_id: str | None = None) -> html.Div:
    children = [
        html.Div(title, style={"fontSize": "12px", "color": "#8b949e", "marginBottom": "4px"}),
        html.Div("—", id=val_id, style={"fontSize": "20px", "fontWeight": "700", "color": "#e6edf3"}),
    ]
    if sub_id:
        children.append(html.Div("", id=sub_id, style={"fontSize": "12px", "color": "#8b949e", "marginTop": "2px"}))
    return html.Div(
        children,
        style={
            "backgroundColor": "#161b22",
            "border": "1px solid #30363d",
            "borderRadius": "8px",
            "padding": "12px 16px",
            "flex": "1 1 170px",
        },
    )


def get_portfolio_layout() -> html.Div:
    return html.Div(
        [
            dcc.Interval(id="mexc-port-interval", interval=REFRESH_INTERVAL_MS, n_intervals=0),
            # Fejléc + vezérlők
            html.Div(
                [
                    html.Div(
                        [
                            html.H4("MEXC Spot Portfólió", style={"margin": "0", "color": "#e6edf3"}),
                            html.Div(id="mexc-port-status", style={"fontSize": "12px", "color": "#8b949e", "marginTop": "3px"}),
                        ]
                    ),
                    html.Div(
                        [
                            dcc.RadioItems(
                                id="mexc-port-range",
                                options=[
                                    {"label": " 6h ", "value": 6},
                                    {"label": " 12h ", "value": 12},
                                    {"label": " 24h ", "value": 24},
                                    {"label": " 48h ", "value": 48},
                                    {"label": " 60h ", "value": 60},
                                ],
                                value=24,
                                inline=True,
                                inputStyle={"marginRight": "4px"},
                                labelStyle={"marginRight": "12px", "color": "#c9d1d9", "fontSize": "13px", "cursor": "pointer"},
                            ),
                            html.Button(
                                "Frissítés",
                                id="mexc-port-refresh-btn",
                                n_clicks=0,
                                style={
                                    "backgroundColor": "#21262d",
                                    "color": "#e6edf3",
                                    "border": "1px solid #30363d",
                                    "borderRadius": "6px",
                                    "padding": "5px 12px",
                                    "cursor": "pointer",
                                    "fontSize": "13px",
                                },
                            ),
                        ],
                        style={"display": "flex", "alignItems": "center", "gap": "10px"},
                    ),
                ],
                style={"display": "flex", "justifyContent": "space-between", "alignItems": "center", "flexWrap": "wrap", "marginBottom": "12px"},
            ),
            # KPI kártyák
            html.Div(
                [
                    _kpi_card("Összes érték ($)", "mexc-kpi-total", "mexc-kpi-breakdown"),
                    _kpi_card("15m változás", "mexc-kpi-15m"),
                    _kpi_card("60m változás", "mexc-kpi-60m"),
                    _kpi_card("180m változás", "mexc-kpi-180m"),
                    _kpi_card("24h változás", "mexc-kpi-24h"),
                ],
                style={"display": "flex", "gap": "10px", "flexWrap": "wrap", "marginBottom": "14px"},
            ),
            # Összesített vonaldiagram
            html.Div(
                dcc.Loading(dcc.Graph(id="mexc-port-chart", config={"displayModeBar": False})),
                style={"border": "1px solid #30363d", "borderRadius": "8px", "overflow": "hidden", "marginBottom": "16px"},
            ),
            # Pozíciós táblázat
            dash_table.DataTable(
                id="mexc-port-table",
                columns=[
                    {"name": "Coin", "id": "symbol"},
                    {"name": "Mennyiség", "id": "amount"},
                    {"name": "Aktuális ár ($)", "id": "price_str"},
                    {"name": "Érték ($)", "id": "value_str"},
                    {"name": "15m %", "id": "pct_15m"},
                    {"name": "60m %", "id": "pct_60m"},
                    {"name": "180m %", "id": "pct_180m"},
                    {"name": "24h %", "id": "pct_24h"},
                    {"name": "24h PnL ($)", "id": "pnl_24h_str"},
                ],
                data=[],
                sort_action="native",
                style_table={"overflowX": "auto", "border": "1px solid #30363d", "borderRadius": "8px"},
                style_header={
                    "backgroundColor": "#161b22",
                    "color": "#8b949e",
                    "fontWeight": "600",
                    "fontSize": "12px",
                    "borderBottom": "1px solid #30363d",
                },
                style_cell={
                    "backgroundColor": "#0e1117",
                    "color": "#e6edf3",
                    "fontSize": "13px",
                    "padding": "7px 10px",
                    "borderBottom": "1px solid #21262d",
                    "textAlign": "right",
                },
                style_cell_conditional=[
                    {"if": {"column_id": "symbol"}, "textAlign": "left", "fontWeight": "600"},
                ],
                style_data_conditional=[
                    {"if": {"filter_query": '{pct_15m} contains "+"', "column_id": "pct_15m"}, "color": "#3fb950"},
                    {"if": {"filter_query": '{pct_15m} contains "-"', "column_id": "pct_15m"}, "color": "#f85149"},
                    {"if": {"filter_query": '{pct_60m} contains "+"', "column_id": "pct_60m"}, "color": "#3fb950"},
                    {"if": {"filter_query": '{pct_60m} contains "-"', "column_id": "pct_60m"}, "color": "#f85149"},
                    {"if": {"filter_query": '{pct_180m} contains "+"', "column_id": "pct_180m"}, "color": "#3fb950"},
                    {"if": {"filter_query": '{pct_180m} contains "-"', "column_id": "pct_180m"}, "color": "#f85149"},
                    {"if": {"filter_query": '{pct_24h} contains "+"', "column_id": "pct_24h"}, "color": "#3fb950"},
                    {"if": {"filter_query": '{pct_24h} contains "-"', "column_id": "pct_24h"}, "color": "#f85149"},
                    {"if": {"filter_query": '{pnl_24h_str} contains "+"', "column_id": "pnl_24h_str"}, "color": "#3fb950"},
                    {"if": {"filter_query": '{pnl_24h_str} contains "-"', "column_id": "pnl_24h_str"}, "color": "#f85149"},
                    {"if": {"filter_query": '{value_str} = "no data"'}, "color": "#8b949e", "fontStyle": "italic"},
                ],
            ),
        ],
        style={"padding": "16px", "backgroundColor": "#0d1117", "color": "#e6edf3", "fontFamily": "Inter, system-ui, sans-serif"},
    )


def _styled_pnl(val: float, base_total: float) -> tuple[str, dict]:
    prev = base_total - val
    pct_str = f" ({(val / prev * 100.0):+.2f}%)" if prev > 0 else ""
    color = "#3fb950" if val > 0 else ("#f85149" if val < 0 else "#e6edf3")
    return f"{val:+,.2f} ${pct_str}", {"fontSize": "18px", "fontWeight": "700", "color": color}


def register_portfolio_callbacks(app: Dash) -> None:
    @app.callback(
        Output("mexc-port-chart", "figure"),
        Output("mexc-kpi-total", "children"),
        Output("mexc-kpi-breakdown", "children"),
        Output("mexc-kpi-15m", "children"),
        Output("mexc-kpi-15m", "style"),
        Output("mexc-kpi-60m", "children"),
        Output("mexc-kpi-60m", "style"),
        Output("mexc-kpi-180m", "children"),
        Output("mexc-kpi-180m", "style"),
        Output("mexc-kpi-24h", "children"),
        Output("mexc-kpi-24h", "style"),
        Output("mexc-port-table", "data"),
        Output("mexc-port-status", "children"),
        Input("mexc-port-interval", "n_intervals"),
        Input("mexc-port-range", "value"),
        Input("mexc-port-refresh-btn", "n_clicks"),
        State("mexc-port-refresh-btn", "n_clicks_timestamp"),
    )
    def _update_portfolio(_n_int, hours, n_clicks, _btn_ts):
        from dash import ctx
        force = ctx.triggered_id == "mexc-port-refresh-btn" and bool(n_clicks)
        fig, kpis, rows, status = _compute_portfolio_view(hours=int(hours or 24), force_api=force)

        total_val = kpis["total"]
        total_str = f"{total_val:,.2f} $"
        breakdown_str = f"Coinok: {kpis['coins']:,.2f} $ | USDT: {kpis['usdt']:,.2f} $"

        t15, s15 = _styled_pnl(kpis["pnl_15m"], total_val)
        t60, s60 = _styled_pnl(kpis["pnl_60m"], total_val)
        t180, s180 = _styled_pnl(kpis["pnl_180m"], total_val)
        t24, s24 = _styled_pnl(kpis["pnl_24h"], total_val)

        return fig, total_str, breakdown_str, t15, s15, t60, s60, t180, s180, t24, s24, rows, status


# =========================
# STANDALONE ENTRYPOINT
# =========================
def create_standalone_app() -> Dash:
    app = Dash(__name__)
    app.layout = get_portfolio_layout()
    register_portfolio_callbacks(app)
    return app


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    standalone = create_standalone_app()
    standalone.run(host="0.0.0.0", port=8055, debug=False)
