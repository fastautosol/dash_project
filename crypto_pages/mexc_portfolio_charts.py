# 2026.12.16 12.00 — MEXC Spot Portfolio Dash Subpage (Spot API + bronze.mexc_candles)
import os
import time
import threading
import logging
from datetime import datetime
from zoneinfo import ZoneInfo

import ccxt
import pandas as pd
import plotly.graph_objects as go
import dash
from dash import html, dcc, Input, Output, State, callback, ctx
import dash_bootstrap_components as dbc

try:
    from crypto_assets.mexc_func import fmt_price, fmt_usdt, is_valid_num
except ImportError:
    try:
        from mexc_func import fmt_price, fmt_usdt, is_valid_num
    except ImportError:
        def is_valid_num(val) -> bool:
            try:
                return val is not None and pd.notna(val) and float(val) == float(val)
            except (TypeError, ValueError):
                return False

        def fmt_price(val) -> str:
            if not is_valid_num(val):
                return "—"
            v = float(val)
            if v >= 100:
                return f"{v:,.2f}"
            if v >= 1:
                return f"{v:,.4f}"
            return f"{v:,.6f}"

        def fmt_usdt(val, signed: bool = False) -> str:
            if not is_valid_num(val):
                return "—"
            v = float(val)
            return f"{v:+,.2f} $" if signed else f"{v:,.2f} $"


log = logging.getLogger("mexc_portfolio")

# =========================================================
# 1. CONFIGURATION & UI CONSTANTS
# =========================================================
PG_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
PG_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
PG_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
PG_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))
DB_URL  = os.getenv("DB_URL") or os.getenv("DATABASE_URL") or f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

MEXC_API_KEY    = os.getenv("MEXC_API_KEY", "").strip()
MEXC_SECRET_KEY = os.getenv("MEXC_SECRET_KEY", "").strip()

TZ_BUDAPEST         = ZoneInfo("Europe/Budapest")
BALANCE_CACHE_TTL   = 60        # Spot egyenleg cache (mp)
REFRESH_INTERVAL_MS = 300_000   # Automatikus frissítés (5 perc)
STALE_CANDLE_MIN    = 30        # Ennél régebbi utolsó gyertya -> "no data"
STABLE_ASSETS       = {"USDT", "USDC"}

PANEL_STYLE = {
    "backgroundColor": "#111317",
    "borderRadius": "10px",
    "padding": "14px",
    "border": "1px solid #23272f",
}

RANGE_OPTIONS = [
    {"label": "6h", "value": 6},
    {"label": "12h", "value": 12},
    {"label": "24h", "value": 24},
    {"label": "48h", "value": 48},
    {"label": "60h", "value": 60},
]


# =========================================================
# 2. SERVER-SIDE SPOT BALANCE CACHE & POSTGRESQL QUERY
# =========================================================
_BALANCE_LOCK = threading.Lock()
_BALANCE_CACHE: dict = {"ts": 0.0, "holdings": {}, "error": None}


def _fetch_spot_holdings(force: bool = False) -> tuple[dict[str, float], str | None]:
    """Lekéri a MEXC Spot egyenlegeket {ASSET: total_amount} formában, 60 mp-es cache-sel."""
    if not (MEXC_API_KEY and MEXC_SECRET_KEY):
        return {}, "Hiányzó MEXC_API_KEY vagy MEXC_SECRET_KEY környezeti változó."

    now = time.monotonic()
    with _BALANCE_LOCK:
        if not force and (now - _BALANCE_CACHE["ts"]) < BALANCE_CACHE_TTL and _BALANCE_CACHE["holdings"]:
            return dict(_BALANCE_CACHE["holdings"]), _BALANCE_CACHE["error"]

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

        with _BALANCE_LOCK:
            _BALANCE_CACHE["ts"] = time.monotonic()
            _BALANCE_CACHE["holdings"] = holdings
            _BALANCE_CACHE["error"] = None
        return dict(holdings), None
    except Exception as e:
        err = f"MEXC Spot API hiba: {type(e).__name__}: {e}"
        log.warning(err)
        with _BALANCE_LOCK:
            if _BALANCE_CACHE["holdings"]:
                return dict(_BALANCE_CACHE["holdings"]), err
        return {}, err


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


# =========================================================
# 3. ANALYTICS & CHART BUILDERS
# =========================================================
def _fmt_pct_cell(val: float | None) -> tuple[str, str]:
    if val is None or not is_valid_num(val):
        return "no data", "text-secondary fst-italic"
    sign = "+" if val > 0 else ""
    cls = "text-success fw-semibold" if val > 0 else ("text-danger fw-semibold" if val < 0 else "text-secondary")
    return f"{sign}{val:.2f}%", cls


def _price_at_or_before(series: pd.Series, target_ts: pd.Timestamp, max_gap_min: int = 30) -> float | None:
    if series.empty:
        return None
    sub = series[series.index <= target_ts]
    if sub.empty:
        return None
    if (target_ts - sub.index[-1]) > pd.Timedelta(minutes=max_gap_min):
        return None
    val = float(sub.iloc[-1])
    return val if val > 0 else None


def _build_empty_figure(message: str) -> go.Figure:
    fig = go.Figure()
    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#111317",
        plot_bgcolor="#161920",
        height=330,
        margin=dict(l=50, r=20, t=34, b=32),
        annotations=[
            dict(
                text=message,
                x=0.5,
                y=0.5,
                xref="paper",
                yref="paper",
                showarrow=False,
                font=dict(size=13, color="#8b949e", family="monospace"),
            )
        ],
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
            return _build_empty_figure("Waiting for MEXC Spot candle data in bronze.mexc_candles...")
    else:
        sub = pivot_5m.loc[pivot_5m.index >= chart_start, list(valid_symbols)].copy()
        if sub.empty:
            return _build_empty_figure("No candle data available in the selected time range.")

        sub = sub.ffill().bfill().fillna(0.0)
        total_series = pd.Series(stable_usdt, index=sub.index)
        for sym in valid_symbols:
            asset = sym.split("/", 1)[0]
            amt = holdings.get(asset, 0.0)
            total_series = total_series + (sub[sym] * amt)

    local_idx = total_series.index.tz_convert(TZ_BUDAPEST)
    start_val = float(total_series.iloc[0])
    end_val = float(total_series.iloc[-1])
    diff_usd = end_val - start_val
    diff_pct = (diff_usd / start_val * 100.0) if start_val > 0 else 0.0

    line_color = "#198754" if diff_usd >= 0 else "#dc3545"
    fill_color = "rgba(25, 135, 84, 0.16)" if diff_usd >= 0 else "rgba(220, 53, 69, 0.16)"

    fig = go.Figure()
    fig.add_trace(
        go.Scatter(
            x=local_idx,
            y=total_series.values,
            mode="lines",
            name="Portfolio ($)",
            line=dict(color=line_color, width=2.2),
            fill="tozeroy",
            fillcolor=fill_color,
            hovertemplate="%{x|%Y-%m-%d %H:%M}<br><b>%{y:,.2f} $</b><extra></extra>",
        )
    )
    fig.add_hline(
        y=start_val,
        line_dash="dot",
        line_color="#6c757d",
        annotation_text=f"Period Start: {start_val:,.2f} $",
        annotation_position="top left",
        annotation_font=dict(color="#adb5bd", size=11, family="monospace"),
    )

    y_min = float(total_series.min())
    y_max = float(total_series.max())
    pad = max((y_max - y_min) * 0.12, 5.0)

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#111317",
        plot_bgcolor="#161920",
        height=330,
        margin=dict(l=55, r=20, t=38, b=32),
        title=dict(
            text=f"Total Portfolio Curve ({diff_usd:+,.2f} $ / {diff_pct:+.2f}%)",
            font=dict(size=13, color="#f8f9fa", family="monospace"),
            x=0.01,
        ),
        xaxis=dict(gridcolor="#23272f", showgrid=True, tickfont=dict(family="monospace", size=11)),
        yaxis=dict(
            gridcolor="#23272f",
            showgrid=True,
            range=[max(0.0, y_min - pad), y_max + pad],
            tickformat=",.0f",
            ticksuffix=" $",
            tickfont=dict(family="monospace", size=11),
        ),
        hovermode="x unified",
        showlegend=False,
    )
    return fig


def _compute_portfolio_view(hours: int, force_api: bool = False) -> tuple[go.Figure, dict, list[dict], str | None]:
    holdings, api_err = _fetch_spot_holdings(force=force_api)
    now_utc = pd.Timestamp.now(tz="UTC")

    empty_kpis = {
        "total": 0.0,
        "coins": 0.0,
        "usdt": 0.0,
        "pnl_15m": 0.0,
        "pnl_60m": 0.0,
        "pnl_180m": 0.0,
        "pnl_24h": 0.0,
        "coin_count": 0,
        "no_data_cnt": 0,
    }

    if not holdings:
        return _build_empty_figure(api_err or "No active MEXC Spot balances found."), empty_kpis, [], api_err

    crypto_assets = sorted(a for a in holdings if a not in STABLE_ASSETS)
    symbols = [f"{a}/USDT" for a in crypto_assets]

    try:
        df = _load_candles_df(symbols, lookback_hours=hours)
    except Exception as db_err:
        err_msg = f"PostgreSQL error: {type(db_err).__name__}: {db_err}"
        log.error(err_msg)
        empty_kpis["coin_count"] = len(crypto_assets)
        empty_kpis["no_data_cnt"] = len(crypto_assets)
        return _build_empty_figure(err_msg), empty_kpis, [], err_msg

    pivot_5m = pd.DataFrame()
    if not df.empty:
        df["bucket"] = df["timestamp"].dt.floor("5min")
        piv = df.pivot_table(index="bucket", columns="symbol", values="close", aggfunc="last").sort_index()
        full_idx = pd.date_range(start=piv.index.min(), end=now_utc.floor("5min"), freq="5min", tz="UTC")
        pivot_5m = piv.reindex(full_idx).ffill(limit=6)

    rows_data: list[dict] = []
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
            rows_data.append({
                "symbol": asset,
                "amount": amt,
                "price": 1.0,
                "value": amt,
                "pct_15m": 0.0,
                "pct_60m": 0.0,
                "pct_180m": 0.0,
                "pct_24h": 0.0,
                "pnl_24h": 0.0,
                "has_data": True,
            })
            continue

        sym = f"{asset}/USDT"
        s = pivot_5m[sym].dropna() if (not pivot_5m.empty and sym in pivot_5m.columns) else pd.Series(dtype=float)
        px_now = _price_at_or_before(s, now_utc, max_gap_min=STALE_CANDLE_MIN)

        if px_now is None:
            no_data_count += 1
            rows_data.append({
                "symbol": sym,
                "amount": amt,
                "price": None,
                "value": 0.0,
                "pct_15m": None,
                "pct_60m": None,
                "pct_180m": None,
                "pct_24h": None,
                "pnl_24h": None,
                "has_data": False,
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

        rows_data.append({
            "symbol": sym,
            "amount": amt,
            "price": px_now,
            "value": val_now,
            "pct_15m": pct_15m,
            "pct_60m": pct_60m,
            "pct_180m": pct_180m,
            "pct_24h": pct_24h,
            "pnl_24h": pnl_24h,
            "has_data": True,
        })

    rows_data.sort(key=lambda r: (1 if r["has_data"] else 0, r["value"], r["symbol"]), reverse=True)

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
        "total": total_coins_usdt + total_stable_usdt,
        "coins": total_coins_usdt,
        "usdt": total_stable_usdt,
        "pnl_15m": sum_pnl_15m,
        "pnl_60m": sum_pnl_60m,
        "pnl_180m": sum_pnl_180m,
        "pnl_24h": sum_pnl_24h,
        "coin_count": len(crypto_assets),
        "no_data_cnt": no_data_count,
    }
    return fig, kpis, rows_data, api_err


# =========================================================
# 4. PAGE REGISTRATION & LAYOUT
# =========================================================
dash.register_page(__name__, path="/mexc-portfolio", name="Mexc Portfolio", order=4, assets_folder="crypto_assets")

layout = dbc.Container(
    [
        html.Div(id="mp-page-load-trigger", style={"display": "none"}),
        dcc.Interval(id="mp-refresh-timer", interval=REFRESH_INTERVAL_MS, n_intervals=0),

        # Header + Badges
        html.Div(
            [
                html.H3("MEXC Spot Portfolio", className="text-light fw-bold mb-0 me-3"),
                html.Div(id="mp-summary-badges", className="d-flex gap-2 flex-wrap"),
            ],
            className="d-flex align-items-center flex-wrap gap-2 mb-3",
        ),

        # Controls Row (Range selector + Refresh)
        dbc.Row(
            [
                dbc.Col(
                    html.Div(
                        [
                            html.Span("Chart Window:", className="text-secondary me-2", style={"fontSize": "0.82rem", "fontFamily": "monospace"}),
                            dbc.RadioItems(
                                id="mp-range-selector",
                                options=RANGE_OPTIONS,
                                value=24,
                                inline=True,
                                className="text-light",
                                style={"fontSize": "0.82rem", "fontFamily": "monospace"},
                                input_checked_style={"backgroundColor": "#198754", "borderColor": "#198754"},
                            ),
                        ],
                        className="d-flex align-items-center flex-wrap",
                    ),
                    xs=12,
                    md=8,
                ),
                dbc.Col(
                    html.Div(
                        [
                            html.Span(id="mp-last-updated", className="text-secondary me-2", style={"fontSize": "0.75rem", "fontFamily": "monospace"}),
                            dbc.Button(
                                "Refresh",
                                id="mp-refresh-btn",
                                color="secondary",
                                outline=True,
                                size="sm",
                                n_clicks=0,
                                style={"fontSize": "0.75rem", "padding": "2px 10px"},
                            ),
                        ],
                        className="d-flex justify-content-md-end align-items-center gap-2",
                    ),
                    xs=12,
                    md=4,
                ),
            ],
            className="align-items-center justify-content-between g-2",
            style={"paddingBottom": "12px", "borderBottom": "1px solid #23272f", "marginBottom": "14px"},
        ),

        # KPI Cards Row
        html.Div(id="mp-kpi-panel", className="mb-3"),

        # Portfolio Line Chart
        html.Div(
            dcc.Loading(
                dcc.Graph(id="mp-portfolio-chart", config={"displayModeBar": False}),
                type="dot",
                color="#198754",
            ),
            style=PANEL_STYLE,
            className="mb-3",
        ),

        # Holdings Table Panel
        html.Div(
            [
                html.Div(
                    [
                        html.Span("MEXC Spot Holdings & Multi-Horizon Change", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                        html.Span(
                            f"Source: MEXC Spot API + bronze.mexc_candles ({REFRESH_INTERVAL_MS // 60000}m refresh)",
                            className="text-secondary",
                            style={"fontSize": "0.75rem", "fontFamily": "monospace"},
                        ),
                    ],
                    className="d-flex justify-content-between align-items-center flex-wrap gap-2 mb-2",
                ),
                html.Div(id="mp-holdings-table-panel"),
            ],
            style=PANEL_STYLE,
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
def _format_kpi_change(pnl_val: float, current_total: float) -> tuple[str, str]:
    prev_total = current_total - pnl_val
    pct_str = f" ({(pnl_val / prev_total * 100.0):+.2f}%)" if prev_total > 0 else ""
    cls = "text-success" if pnl_val > 0 else ("text-danger" if pnl_val < 0 else "text-light")
    return f"{pnl_val:+,.2f} ${pct_str}", cls


@callback(
    Output("mp-portfolio-chart", "figure"),
    Output("mp-kpi-panel", "children"),
    Output("mp-holdings-table-panel", "children"),
    Output("mp-summary-badges", "children"),
    Output("mp-last-updated", "children"),
    Input("mp-page-load-trigger", "children"),
    Input("mp-refresh-timer", "n_intervals"),
    Input("mp-range-selector", "value"),
    Input("mp-refresh-btn", "n_clicks"),
    prevent_initial_call=False,
)
def refresh_mexc_portfolio_page(_, __, range_hours, n_clicks):
    force = ctx.triggered_id == "mp-refresh-btn" and bool(n_clicks)
    hours = int(range_hours or 24)
    fig, kpis, rows_data, err_msg = _compute_portfolio_view(hours=hours, force_api=force)

    total_val = kpis["total"]
    kpi_items = [
        ("Total Portfolio", fmt_usdt(total_val), "text-light"),
        ("Coins Value", fmt_usdt(kpis["coins"]), "text-info"),
        ("Stable / USDT", fmt_usdt(kpis["usdt"]), "text-secondary"),
        ("15m Change", *_format_kpi_change(kpis["pnl_15m"], total_val)),
        ("60m Change", *_format_kpi_change(kpis["pnl_60m"], total_val)),
        ("180m Change", *_format_kpi_change(kpis["pnl_180m"], total_val)),
        ("24h Change", *_format_kpi_change(kpis["pnl_24h"], total_val)),
    ]

    kpi_cards = dbc.Row(
        [
            dbc.Col(
                html.Div(
                    [
                        html.Div(title, className="text-secondary mb-1", style={"fontSize": "0.75rem"}),
                        html.Div(val_str, className=f"fw-bold {val_cls}", style={"fontFamily": "monospace", "fontSize": "0.92rem"}),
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

    badges = [
        dbc.Badge(f"Spot Coins: {kpis['coin_count']}", color="info", text_color="dark", className="px-2 py-1"),
        dbc.Badge(f"Total: {total_val:,.2f} $", color="dark", className="border border-secondary px-2 py-1"),
    ]
    if kpis["no_data_cnt"] > 0:
        badges.append(
            dbc.Badge(
                f"No Data (0$): {kpis['no_data_cnt']}",
                color="warning",
                text_color="dark",
                className="px-2 py-1",
            )
        )

    now_bp = datetime.now(TZ_BUDAPEST).strftime("%H:%M:%S")
    updated_txt = f"Updated: {now_bp}"

    if err_msg and not rows_data:
        table_view = html.Div(
            err_msg,
            className="text-warning",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )
        return fig, kpi_cards, table_view, badges, updated_txt

    if not rows_data:
        table_view = html.Div(
            "No Spot holdings found on MEXC account.",
            className="text-secondary",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )
        return fig, kpi_cards, table_view, badges, updated_txt

    table_rows = []
    for r in rows_data:
        has_data = r["has_data"]
        amt_txt = f"{r['amount']:,.6g}"

        if not has_data:
            table_rows.append(
                html.Tr(
                    [
                        html.Td(r["symbol"], className="text-secondary fw-bold"),
                        html.Td(amt_txt, className="text-end text-secondary"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                    ],
                    className="align-middle",
                )
            )
            continue

        p15_txt, p15_cls = _fmt_pct_cell(r["pct_15m"])
        p60_txt, p60_cls = _fmt_pct_cell(r["pct_60m"])
        p180_txt, p180_cls = _fmt_pct_cell(r["pct_180m"])
        p24_txt, p24_cls = _fmt_pct_cell(r["pct_24h"])

        pnl24 = r["pnl_24h"]
        if pnl24 is None:
            pnl24_txt, pnl24_cls = "no data", "text-secondary fst-italic"
        else:
            pnl24_txt = fmt_usdt(pnl24, signed=True)
            pnl24_cls = "text-success fw-bold" if pnl24 > 0 else ("text-danger fw-bold" if pnl24 < 0 else "text-secondary")

        table_rows.append(
            html.Tr(
                [
                    html.Td(r["symbol"], className="text-light fw-bold"),
                    html.Td(amt_txt, className="text-end text-light"),
                    html.Td(fmt_price(r["price"]), className="text-end text-light"),
                    html.Td(fmt_usdt(r["value"]), className="text-end text-info fw-semibold"),
                    html.Td(p15_txt, className=f"text-end {p15_cls}"),
                    html.Td(p60_txt, className=f"text-end {p60_cls}"),
                    html.Td(p180_txt, className=f"text-end {p180_cls}"),
                    html.Td(p24_txt, className=f"text-end {p24_cls}"),
                    html.Td(pnl24_txt, className=f"text-end {pnl24_cls}"),
                ],
                className="align-middle",
            )
        )

    holdings_table = dbc.Table(
        [
            html.Thead(
                html.Tr([
                    html.Th("Coin"),
                    html.Th("Amount", className="text-end"),
                    html.Th("Price ($)", className="text-end"),
                    html.Th("Value ($)", className="text-end"),
                    html.Th("15m %", className="text-end"),
                    html.Th("60m %", className="text-end"),
                    html.Th("180m %", className="text-end"),
                    html.Th("24h %", className="text-end"),
                    html.Th("24h PnL ($)", className="text-end"),
                ]),
                className="text-secondary",
            ),
            html.Tbody(table_rows),
        ],
        color="dark",
        hover=True,
        responsive=True,
        size="sm",
        className="mb-0",
        style={"fontFamily": "monospace", "fontSize": "0.8rem"},
    )

    if err_msg:
        holdings_table = html.Div([
            html.Div(err_msg, className="text-warning mb-2", style={"fontFamily": "monospace", "fontSize": "0.78rem"}),
            holdings_table,
        ])

    return fig, kpi_cards, holdings_table, badges, updated_txt
