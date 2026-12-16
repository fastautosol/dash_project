# 2026.12.16 12.00  — MEXC Spot Portfolio Dash Subpage (Spot API + bronze.mexc_candles + Spot Ticker Fallback)
import os
import json
import time
import threading
import urllib.request
import urllib.parse
import logging
from datetime import datetime
from zoneinfo import ZoneInfo

import ccxt
import pandas as pd
import plotly.graph_objects as go
import dash
from dash import html, dcc, Input, Output, callback, ctx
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
MEXC_SECRET_KEY = os.getenv("MEXC_API_SECRET", "").strip()

TZ_BUDAPEST              = ZoneInfo("Europe/Budapest")
BALANCE_CACHE_TTL        = 60        # Spot egyenleg és fallback ticker cache (mp)
REFRESH_INTERVAL_MS      = 300_000   # Automatikus frissítés (5 perc)
STALE_CANDLE_MIN         = 30        # Ennél régebbi utolsó gyertya -> Spot fallback
FIXED_CHART_HOURS        = 24        # Fix 24h chart időablak
MIN_HOLDING_USDT         = 1.0       # $1 alatti dust kiszűrése
STABLE_ASSETS            = {"USDT", "USDC"}
MEXC_SPOT_TICKER_24H_URL = "https://api.mexc.com/api/v3/ticker/24hr"

# Kizárt delisted / inaktív / elhanyagolható Spot coinok
IGNORED_SPOT_ASSETS = {
    "VTHO", "BABYDOGE", "YFII2", "XSHIB", "STFY", "SIMPSONP", "SAI1",
    "POGAI1", "MEGAUNI", "MDR", "MCTP", "KBC", "IPEPE", "DASH",
    "COLT", "CLAW", "BSCBB", "BORING", "AIDOGE",
}

PANEL_STYLE = {
    "backgroundColor": "#111317",
    "borderRadius": "10px",
    "padding": "14px",
    "border": "1px solid #23272f",
}

SPLIT_PANEL_HEIGHT = "420px"
CHART_HEIGHT_PX    = 390


# =========================================================
# 2. SERVER-SIDE SPOT CACHE & POSTGRESQL QUERY
# =========================================================
_SPOT_LOCK = threading.Lock()
_SPOT_CLIENT: ccxt.mexc | None = None
_BALANCE_CACHE: dict = {"ts": 0.0, "holdings": {}, "error": None}
_TICKER_CACHE: dict[str, tuple[float, float | None, float | None]] = {}


def _get_spot_client() -> ccxt.mexc:
    global _SPOT_CLIENT
    if _SPOT_CLIENT is None:
        _SPOT_CLIENT = ccxt.mexc({
            "apiKey": MEXC_API_KEY,
            "secret": MEXC_SECRET_KEY,
            "enableRateLimit": True,
            "timeout": 20_000,
            "options": {"defaultType": "spot"},
        })
    return _SPOT_CLIENT


def _fetch_spot_holdings(force: bool = False) -> tuple[dict[str, float], str | None]:
    """Lekéri a MEXC Spot egyenlegeket {ASSET: total_amount} formában, 60 mp-es cache-sel."""
    if not (MEXC_API_KEY and MEXC_SECRET_KEY):
        return {}, "Hiányzó MEXC_API_KEY vagy MEXC_SECRET_KEY környezeti változó."

    now = time.monotonic()
    with _SPOT_LOCK:
        if not force and (now - _BALANCE_CACHE["ts"]) < BALANCE_CACHE_TTL and _BALANCE_CACHE["holdings"]:
            return dict(_BALANCE_CACHE["holdings"]), _BALANCE_CACHE["error"]

        try:
            ex = _get_spot_client()
            bal = ex.fetch_balance({"type": "spot"})
            totals = bal.get("total") or {}
            holdings: dict[str, float] = {}
            for asset, raw_amt in totals.items():
                sym_upper = str(asset).upper()
                if sym_upper in IGNORED_SPOT_ASSETS:
                    continue
                try:
                    amt = float(raw_amt or 0.0)
                except (TypeError, ValueError):
                    amt = 0.0
                if amt > 0:
                    holdings[sym_upper] = amt

            _BALANCE_CACHE["ts"] = time.monotonic()
            _BALANCE_CACHE["holdings"] = holdings
            _BALANCE_CACHE["error"] = None
            return dict(holdings), None
        except Exception as e:
            err = f"MEXC Spot API hiba: {type(e).__name__}: {e}"
            log.warning(err)
            if _BALANCE_CACHE["holdings"]:
                return dict(_BALANCE_CACHE["holdings"]), err
            return {}, err


def _fetch_spot_fallback_tickers(assets: list[str], force: bool = False) -> dict[str, tuple[float | None, float | None]]:
    """Csak a bronze.mexc_candles táblából hiányzó aktív coinokra kér le Spot 24h tickert (1 weight/coin, 60s cache)."""
    result: dict[str, tuple[float | None, float | None]] = {}
    if not assets:
        return result

    now = time.monotonic()
    to_fetch: list[str] = []

    with _SPOT_LOCK:
        for asset in assets:
            if asset in IGNORED_SPOT_ASSETS:
                continue
            cached = _TICKER_CACHE.get(asset)
            if not force and cached and (now - cached[0]) < BALANCE_CACHE_TTL:
                result[asset] = (cached[1], cached[2])
            else:
                to_fetch.append(asset)

    for asset in to_fetch:
        pair = urllib.parse.quote(f"{asset}USDT")
        url = f"{MEXC_SPOT_TICKER_24H_URL}?symbol={pair}"
        last_px: float | None = None
        open_px: float | None = None
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "fas-crypto-dashboard/1.0"})
            with urllib.request.urlopen(req, timeout=6) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                lp = float(payload.get("lastPrice") or 0.0)
                op = float(payload.get("openPrice") or 0.0)
                if lp > 0:
                    last_px = lp
                if op > 0:
                    open_px = op
        except Exception as e:
            log.debug(f"[SPOT FALLBACK] {asset}USDT ticker unavailable: {type(e).__name__}: {e}")

        with _SPOT_LOCK:
            _TICKER_CACHE[asset] = (time.monotonic(), last_px, open_px)
        result[asset] = (last_px, open_px)

    return result


def _pg_connect():
    try:
        import psycopg2
        return psycopg2.connect(DB_URL)
    except ImportError:
        import psycopg
        return psycopg.connect(DB_URL)


def _load_candles_df(symbols: list[str], lookback_hours: int = FIXED_CHART_HOURS) -> pd.DataFrame:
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
        height=CHART_HEIGHT_PX,
        margin=dict(l=50, r=16, t=36, b=30),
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
    flat_baseline_usdt: float,
    chart_start: pd.Timestamp,
    chart_end: pd.Timestamp,
) -> go.Figure:
    if pivot_5m.empty or not valid_symbols:
        if flat_baseline_usdt > 0:
            idx = pd.date_range(start=chart_start, end=chart_end, freq="5min", tz="UTC")
            total_series = pd.Series(flat_baseline_usdt, index=idx)
        else:
            return _build_empty_figure("Waiting for MEXC Spot price data...")
    else:
        sub = pivot_5m.loc[pivot_5m.index >= chart_start, list(valid_symbols)].copy()
        if sub.empty:
            return _build_empty_figure("No candle data available in the 24h window.")

        sub = sub.ffill().bfill().fillna(0.0)
        total_series = pd.Series(flat_baseline_usdt, index=sub.index)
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
        annotation_text=f"24h Start: {start_val:,.2f} $",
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
        height=CHART_HEIGHT_PX,
        margin=dict(l=55, r=16, t=38, b=30),
        title=dict(
            text=f"24h Portfolio Curve ({diff_usd:+,.2f} $ / {diff_pct:+.2f}%)",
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


def _compute_portfolio_view(force_api: bool = False) -> tuple[go.Figure, dict, list[dict], str | None]:
    holdings, api_err = _fetch_spot_holdings(force=force_api)
    now_utc = pd.Timestamp.now(tz="UTC")

    empty_kpis = {
        "total": 0.0,
        "coins": 0.0,
        "usdt": 0.0,
        "pnl_24h": 0.0,
        "coin_count": 0,
        "spot_fb_cnt": 0,
        "no_data_cnt": 0,
    }

    if not holdings:
        return _build_empty_figure(api_err or "No active MEXC Spot balances found."), empty_kpis, [], api_err

    crypto_assets = sorted(a for a in holdings if a not in STABLE_ASSETS and a not in IGNORED_SPOT_ASSETS)
    symbols = [f"{a}/USDT" for a in crypto_assets]

    try:
        df = _load_candles_df(symbols, lookback_hours=FIXED_CHART_HOURS)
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

    db_series_map: dict[str, pd.Series] = {}
    db_px_now_map: dict[str, float] = {}
    missing_assets: list[str] = []

    for asset in crypto_assets:
        sym = f"{asset}/USDT"
        s = pivot_5m[sym].dropna() if (not pivot_5m.empty and sym in pivot_5m.columns) else pd.Series(dtype=float)
        px_now = _price_at_or_before(s, now_utc, max_gap_min=STALE_CANDLE_MIN)
        if px_now is not None:
            db_series_map[sym] = s
            db_px_now_map[sym] = px_now
        else:
            missing_assets.append(asset)

    spot_fallbacks = _fetch_spot_fallback_tickers(missing_assets, force=force_api)

    rows_data: list[dict] = []
    valid_chart_symbols: set[str] = set()
    total_coins_usdt = 0.0
    total_stable_usdt = 0.0
    spot_fallback_usdt = 0.0
    sum_pnl_24h = 0.0
    spot_fb_count = 0
    no_data_count = 0

    for asset, amt in holdings.items():
        if asset in IGNORED_SPOT_ASSETS:
            continue

        if asset in STABLE_ASSETS:
            total_stable_usdt += amt
            rows_data.append({
                "symbol": asset,
                "source": "STABLE",
                "amount": amt,
                "price": 1.0,
                "value": amt,
                "pct_24h": 0.0,
                "pnl_24h": 0.0,
                "has_price": True,
            })
            continue

        sym = f"{asset}/USDT"
        if sym in db_px_now_map:
            px_now = db_px_now_map[sym]
            val_now = amt * px_now
            if val_now < MIN_HOLDING_USDT:
                continue

            s = db_series_map[sym]
            valid_chart_symbols.add(sym)
            total_coins_usdt += val_now

            px_24h = _price_at_or_before(s, now_utc - pd.Timedelta(hours=24), max_gap_min=30)
            pct_24h: float | None = None
            pnl_24h: float | None = None
            if px_24h is not None and px_24h > 0:
                pct_24h = ((px_now - px_24h) / px_24h) * 100.0
                pnl_24h = amt * (px_now - px_24h)
                sum_pnl_24h += pnl_24h

            rows_data.append({
                "symbol": sym,
                "source": "DB",
                "amount": amt,
                "price": px_now,
                "value": val_now,
                "pct_24h": pct_24h,
                "pnl_24h": pnl_24h,
                "has_price": True,
            })
            continue

        fb_last, fb_open = spot_fallbacks.get(asset, (None, None))
        if fb_last is not None and fb_last > 0:
            val_now = amt * fb_last
            if val_now < MIN_HOLDING_USDT:
                continue

            spot_fb_count += 1
            total_coins_usdt += val_now
            spot_fallback_usdt += val_now

            pct_24h = None
            pnl_24h = None
            if fb_open is not None and fb_open > 0:
                pct_24h = ((fb_last - fb_open) / fb_open) * 100.0
                pnl_24h = amt * (fb_last - fb_open)
                sum_pnl_24h += pnl_24h

            rows_data.append({
                "symbol": sym,
                "source": "SPOT",
                "amount": amt,
                "price": fb_last,
                "value": val_now,
                "pct_24h": pct_24h,
                "pnl_24h": pnl_24h,
                "has_price": True,
            })
            continue

        no_data_count += 1
        rows_data.append({
            "symbol": sym,
            "source": "NONE",
            "amount": amt,
            "price": None,
            "value": 0.0,
            "pct_24h": None,
            "pnl_24h": None,
            "has_price": False,
        })

    rows_data.sort(key=lambda r: (1 if r["has_price"] else 0, r["value"], r["symbol"]), reverse=True)

    chart_start = (now_utc - pd.Timedelta(hours=FIXED_CHART_HOURS)).floor("5min")
    fig = _build_portfolio_line_chart(
        pivot_5m=pivot_5m,
        holdings=holdings,
        valid_symbols=valid_chart_symbols,
        flat_baseline_usdt=total_stable_usdt + spot_fallback_usdt,
        chart_start=chart_start,
        chart_end=now_utc.floor("5min"),
    )

    kpis = {
        "total": total_coins_usdt + total_stable_usdt,
        "coins": total_coins_usdt,
        "usdt": total_stable_usdt,
        "pnl_24h": sum_pnl_24h,
        "coin_count": sum(1 for r in rows_data if r["source"] != "STABLE"),
        "spot_fb_cnt": spot_fb_count,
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

        # Header + Badges + Refresh
        html.Div(
            [
                html.Div(
                    [
                        html.H3("MEXC Spot Portfolio", className="text-light fw-bold mb-0 me-3"),
                        html.Div(id="mp-summary-badges", className="d-flex gap-2 flex-wrap"),
                    ],
                    className="d-flex align-items-center flex-wrap gap-2",
                ),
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
                    className="d-flex align-items-center gap-2",
                ),
            ],
            className="d-flex justify-content-between align-items-center flex-wrap gap-2",
            style={"paddingBottom": "12px", "borderBottom": "1px solid #23272f", "marginBottom": "14px"},
        ),

        # KPI Cards Row
        html.Div(id="mp-kpi-panel", className="mb-3"),

        # 50% - 50% Split: 24h Portfolio Chart (Left) + Scrollable Holdings Table (Right)
        dbc.Row(
            [
                dbc.Col(
                    html.Div(
                        dcc.Loading(
                            dcc.Graph(
                                id="mp-portfolio-chart",
                                config={"displayModeBar": False},
                                style={"height": "100%", "width": "100%"},
                            ),
                            type="dot",
                            color="#198754",
                        ),
                        style={**PANEL_STYLE, "height": SPLIT_PANEL_HEIGHT},
                        className="w-100 d-flex flex-column justify-content-center",
                    ),
                    xs=12,
                    lg=6,
                    className="d-flex",
                ),
                dbc.Col(
                    html.Div(
                        [
                            html.Div(
                                [
                                    html.Span("MEXC Spot Holdings", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                                    html.Span(
                                        f"Spot API + bronze.mexc_candles ({REFRESH_INTERVAL_MS // 60000}m)",
                                        className="text-secondary",
                                        style={"fontSize": "0.72rem", "fontFamily": "monospace"},
                                    ),
                                ],
                                className="d-flex justify-content-between align-items-center flex-wrap gap-2 mb-2",
                                style={"flexShrink": 0},
                            ),
                            html.Div(
                                id="mp-holdings-table-panel",
                                style={
                                    "flex": "1 1 auto",
                                    "overflowY": "auto",
                                    "overflowX": "auto",
                                    "minHeight": "0",
                                },
                            ),
                        ],
                        style={**PANEL_STYLE, "height": SPLIT_PANEL_HEIGHT},
                        className="w-100 d-flex flex-column",
                    ),
                    xs=12,
                    lg=6,
                    className="d-flex",
                ),
            ],
            className="g-3",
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
    Input("mp-refresh-btn", "n_clicks"),
    prevent_initial_call=False,
)
def refresh_mexc_portfolio_page(_, __, n_clicks):
    force = ctx.triggered_id == "mp-refresh-btn" and bool(n_clicks)
    fig, kpis, rows_data, err_msg = _compute_portfolio_view(force_api=force)

    total_val = kpis["total"]
    kpi_items = [
        ("Total Portfolio", fmt_usdt(total_val), "text-light"),
        ("Coins Value", fmt_usdt(kpis["coins"]), "text-info"),
        ("Stable / USDT", fmt_usdt(kpis["usdt"]), "text-secondary"),
        ("24h Change", *_format_kpi_change(kpis["pnl_24h"], total_val)),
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
                sm=3,
            )
            for title, val_str, val_cls in kpi_items
        ],
        className="g-2",
    )

    badges = [
        dbc.Badge(f"Spot Coins: {kpis['coin_count']}", color="info", text_color="dark", className="px-2 py-1"),
        dbc.Badge(f"Total: {total_val:,.2f} $", color="dark", className="border border-secondary px-2 py-1"),
    ]
    if kpis["spot_fb_cnt"] > 0:
        badges.append(
            dbc.Badge(
                f"Spot Ticker: {kpis['spot_fb_cnt']}",
                color="secondary",
                className="px-2 py-1",
            )
        )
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
        has_price = r["has_price"]
        amt_txt = f"{r['amount']:,.6g}"

        if not has_price:
            table_rows.append(
                html.Tr(
                    [
                        html.Td(r["symbol"], className="text-secondary fw-bold"),
                        html.Td(amt_txt, className="text-end text-secondary"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                        html.Td("no data", className="text-end text-secondary fst-italic"),
                    ],
                    className="align-middle",
                )
            )
            continue

        src = r["source"]
        sym_cell = (
            html.Td(
                [
                    html.Span(r["symbol"], className="text-light fw-bold me-1"),
                    dbc.Badge("SPOT", color="secondary", style={"fontSize": "0.60rem"}),
                ]
            )
            if src == "SPOT"
            else html.Td(r["symbol"], className="text-light fw-bold")
        )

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
                    sym_cell,
                    html.Td(amt_txt, className="text-end text-light"),
                    html.Td(fmt_price(r["price"]), className="text-end text-light"),
                    html.Td(fmt_usdt(r["value"]), className="text-end text-info fw-semibold"),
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
                    html.Th("24h %", className="text-end"),
                    html.Th("24h PnL ($)", className="text-end"),
                ]),
                className="text-secondary",
                style={"position": "sticky", "top": 0, "backgroundColor": "#111317", "zIndex": 2},
            ),
            html.Tbody(table_rows),
        ],
        color="dark",
        hover=True,
        size="sm",
        className="mb-0",
        style={"fontFamily": "monospace", "fontSize": "0.78rem"},
    )

    if err_msg:
        holdings_table = html.Div([
            html.Div(err_msg, className="text-warning mb-2", style={"fontFamily": "monospace", "fontSize": "0.78rem"}),
            holdings_table,
        ])

    return fig, kpi_cards, holdings_table, badges, updated_txt


