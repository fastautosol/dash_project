# 2026.12.18 18.00 — MEXC Spot Portfolio Dash Subpage (Full 24h Curve: bronze.mexc_candles + Spot 5m Klines Fallback)
import os
import json
import time
import threading
import urllib.request
import urllib.parse
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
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
BALANCE_CACHE_TTL        = 60        # Spot egyenleg, ticker és kline cache (mp)
REFRESH_INTERVAL_MS      = 300_000   # Automatikus frissítés (5 perc)
STALE_CANDLE_MIN         = 30        # Ennél régebbi utolsó gyertya -> Spot fallback
FIXED_CHART_HOURS        = 24        # Fix 24h chart időablak
MIN_HOLDING_USDT         = 1.0       # $1 alatti dust kiszűrése
STABLE_ASSETS            = {"USDT", "USDC"}
MEXC_SPOT_TICKER_24H_URL = "https://api.mexc.com/api/v3/ticker/24hr"
MEXC_SPOT_KLINES_URL     = "https://api.mexc.com/api/v3/klines"

# Kizárt delisted / inaktív / elhanyagolható Spot coinok
IGNORED_SPOT_ASSETS = {
    "VTHO", "BABYDOGE", "YFII2", "XSHIB", "STFY", "SIMPSONP", "SAI1", "POGAI1",
    "MEGAUNI", "MDR", "MCTP", "KBC", "IPEPE", "DASH", "COLT", "CLAW", "BSCBB", "BORING", "AIDOGE",
}

PANEL_STYLE = {
    "backgroundColor": "#111317",
    "borderRadius": "10px",
    "padding": "14px",
    "border": "1px solid #23272f",
}

SPLIT_PANEL_HEIGHT = "500px"
CHART_HEIGHT_PX    = 470


# =========================================================
# 2. SERVER-SIDE SPOT CACHE & POSTGRESQL QUERY
# =========================================================
_SPOT_LOCK = threading.Lock()
_SPOT_CLIENT: ccxt.mexc | None = None
_BALANCE_CACHE: dict = {"ts": 0.0, "holdings": {}, "error": None}
_BULK_TICKER_CACHE: dict = {"ts": 0.0, "data": {}}
_KLINES_CACHE: dict[str, tuple[float, pd.Series]] = {}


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


def _fetch_spot_bulk_tickers(force: bool = False) -> dict[str, tuple[float | None, float | None]]:
    """Egyetlen REST hívással lekéri az összes Spot 24h tickert: {ASSET: (last_price, open_price)}."""
    now = time.monotonic()
    with _SPOT_LOCK:
        if not force and (now - _BULK_TICKER_CACHE["ts"]) < BALANCE_CACHE_TTL and _BULK_TICKER_CACHE["data"]:
            return dict(_BULK_TICKER_CACHE["data"])

    tickers_map: dict[str, tuple[float | None, float | None]] = {}
    try:
        req = urllib.request.Request(MEXC_SPOT_TICKER_24H_URL, headers={"User-Agent": "fas-crypto-dashboard/1.0"})
        with urllib.request.urlopen(req, timeout=8) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            if isinstance(payload, list):
                for item in payload:
                    sym = str(item.get("symbol") or "").upper()
                    if not sym.endswith("USDT"):
                        continue
                    asset = sym[:-4]
                    lp = float(item.get("lastPrice") or 0.0)
                    op = float(item.get("openPrice") or 0.0)
                    tickers_map[asset] = (lp if lp > 0 else None, op if op > 0 else None)
    except Exception as e:
        log.warning(f"[SPOT BULK TICKER] Unavailable: {type(e).__name__}: {e}")

    if tickers_map:
        with _SPOT_LOCK:
            _BULK_TICKER_CACHE["ts"] = time.monotonic()
            _BULK_TICKER_CACHE["data"] = tickers_map
        return tickers_map

    with _SPOT_LOCK:
        return dict(_BULK_TICKER_CACHE["data"])


def _fetch_single_spot_kline_24h(asset: str) -> tuple[str, pd.Series]:
    pair = urllib.parse.quote(f"{asset}USDT")
    url = f"{MEXC_SPOT_KLINES_URL}?symbol={pair}&interval=5m&limit=290"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "fas-crypto-dashboard/1.0"})
        with urllib.request.urlopen(req, timeout=8) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
        if not isinstance(raw, list) or not raw:
            return asset, pd.Series(dtype=float)

        times = []
        closes = []
        for k in raw:
            if not isinstance(k, (list, tuple)) or len(k) < 5:
                continue
            c_val = float(k[4] or 0.0)
            if c_val <= 0:
                continue
            times.append(pd.to_datetime(int(k[0]), unit="ms", utc=True).floor("5min"))
            closes.append(c_val)

        if not times:
            return asset, pd.Series(dtype=float)
        s = pd.Series(closes, index=pd.DatetimeIndex(times)).groupby(level=0).last().sort_index()
        return asset, s
    except Exception as e:
        log.debug(f"[SPOT KLINES] {asset}USDT unavailable: {type(e).__name__}: {e}")
        return asset, pd.Series(dtype=float)


def _fetch_spot_klines_24h(assets: list[str], force: bool = False) -> dict[str, pd.Series]:
    """Párhuzamosan lekéri a 24 órás (290 x 5m) Spot gyertyákat a megadott coinokra (60 mp cache)."""
    result: dict[str, pd.Series] = {}
    if not assets:
        return result

    now = time.monotonic()
    to_fetch: list[str] = []

    with _SPOT_LOCK:
        for asset in assets:
            if asset in IGNORED_SPOT_ASSETS:
                continue
            cached = _KLINES_CACHE.get(asset)
            if not force and cached and (now - cached[0]) < BALANCE_CACHE_TTL:
                result[asset] = cached[1]
            else:
                to_fetch.append(asset)

    if to_fetch:
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(_fetch_single_spot_kline_24h, a) for a in to_fetch]
            for fut in as_completed(futures):
                asset, series = fut.result()
                with _SPOT_LOCK:
                    _KLINES_CACHE[asset] = (time.monotonic(), series)
                result[asset] = series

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
          AND timestamp <= NOW() + INTERVAL '5 minutes'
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
    total_series: pd.Series,
    chart_start: pd.Timestamp,
    chart_end: pd.Timestamp,
) -> go.Figure:
    if total_series.empty:
        return _build_empty_figure("Waiting for MEXC Spot price data...")

    local_idx = total_series.index.tz_convert(TZ_BUDAPEST)
    x_start = chart_start.tz_convert(TZ_BUDAPEST)
    x_end = chart_end.tz_convert(TZ_BUDAPEST)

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
    pad = max((y_max - y_min) * 0.12, 3.0)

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
        xaxis=dict(
            range=[x_start, x_end],
            gridcolor="#23272f",
            showgrid=True,
            tickfont=dict(family="monospace", size=11),
        ),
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
    chart_end = now_utc.floor("5min")
    chart_start = chart_end - pd.Timedelta(hours=FIXED_CHART_HOURS)
    full_idx = pd.date_range(start=chart_start, end=chart_end, freq="5min", tz="UTC")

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

    db_series_raw: dict[str, pd.Series] = {}
    if not df.empty:
        df["bucket"] = df["timestamp"].dt.floor("5min")
        piv = df.pivot_table(index="bucket", columns="symbol", values="close", aggfunc="last").sort_index()
        for sym in piv.columns:
            s = piv[sym].dropna()
            if not s.empty:
                db_series_raw[sym] = s

    bulk_tickers = _fetch_spot_bulk_tickers(force=force_api)

    # Előszűrés: mely coinok érnek >= MIN_HOLDING_USDT-t és szorulnak 24h Spot kline kiegészítésre
    active_assets: list[str] = []
    need_klines_assets: list[str] = []
    latest_px_hint: dict[str, float] = {}

    for asset in crypto_assets:
        amt = holdings[asset]
        sym = f"{asset}/USDT"
        s_db = db_series_raw.get(sym, pd.Series(dtype=float))
        tk_last, _ = bulk_tickers.get(asset, (None, None))

        db_recent = (
            float(s_db.iloc[-1])
            if (not s_db.empty and (now_utc - s_db.index[-1]) <= pd.Timedelta(minutes=STALE_CANDLE_MIN))
            else None
        )
        px_hint = db_recent or tk_last
        if px_hint is not None:
            if (amt * px_hint) < MIN_HOLDING_USDT:
                continue
            latest_px_hint[asset] = px_hint

        active_assets.append(asset)
        has_full_db_24h = (
            not s_db.empty
            and s_db.index.min() <= (chart_start + pd.Timedelta(minutes=30))
            and s_db.index.max() >= (chart_end - pd.Timedelta(minutes=STALE_CANDLE_MIN))
        )
        if not has_full_db_24h:
            need_klines_assets.append(asset)

    spot_klines_map = _fetch_spot_klines_24h(need_klines_assets, force=force_api)

    rows_data: list[dict] = []
    total_coins_usdt = 0.0
    total_stable_usdt = 0.0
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

    total_series = pd.Series(total_stable_usdt, index=full_idx, dtype=float)

    for asset in active_assets:
        amt = holdings[asset]
        sym = f"{asset}/USDT"
        s_db = db_series_raw.get(sym, pd.Series(dtype=float))
        s_spot = spot_klines_map.get(asset, pd.Series(dtype=float))
        tk_last, tk_open = bulk_tickers.get(asset, (None, None))

        # DB gyertyák elsőbbsége, kiegészítve a 24h Spot 5m kline-okkal
        if not s_db.empty and not s_spot.empty:
            combined = s_db.combine_first(s_spot).sort_index()
            source = "SPOT"
        elif not s_db.empty:
            combined = s_db
            source = "DB"
        elif not s_spot.empty:
            combined = s_spot
            source = "SPOT"
        else:
            combined = pd.Series(dtype=float)
            source = "SPOT" if tk_last else "NONE"

        if not combined.empty:
            s_24h = combined.reindex(full_idx).ffill().bfill()
            if tk_last is not None and tk_last > 0:
                s_24h.iloc[-1] = tk_last
            px_now = float(s_24h.iloc[-1])
            px_24h = float(s_24h.iloc[0])
        elif tk_last is not None and tk_last > 0:
            px_now = tk_last
            px_24h = tk_open if (tk_open is not None and tk_open > 0) else tk_last
            s_24h = pd.Series(
                [px_24h + (px_now - px_24h) * (i / max(len(full_idx) - 1, 1)) for i in range(len(full_idx))],
                index=full_idx,
                dtype=float,
            )
        else:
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
            continue

        val_now = amt * px_now
        if val_now < MIN_HOLDING_USDT:
            continue

        if source == "SPOT":
            spot_fb_count += 1

        total_coins_usdt += val_now
        total_series = total_series + (s_24h * amt)

        pct_24h = ((px_now - px_24h) / px_24h) * 100.0 if px_24h > 0 else None
        pnl_24h = amt * (px_now - px_24h) if px_24h > 0 else None

        rows_data.append({
            "symbol": sym,
            "source": source,
            "amount": amt,
            "price": px_now,
            "value": val_now,
            "pct_24h": pct_24h,
            "pnl_24h": pnl_24h,
            "has_price": True,
        })

    rows_data.sort(key=lambda r: (1 if r["has_price"] else 0, r["value"], r["symbol"]), reverse=True)

    fig = _build_portfolio_line_chart(
        total_series=total_series if total_coins_usdt > 0 or total_stable_usdt > 0 else pd.Series(dtype=float),
        chart_start=chart_start,
        chart_end=chart_end,
    )

    total_now = total_coins_usdt + total_stable_usdt
    sum_pnl_24h = float(total_series.iloc[-1] - total_series.iloc[0]) if not total_series.empty else 0.0

    kpis = {
        "total": total_now,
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
dash.register_page(__name__, path="/mexc-portfolio", name="Mexc Asset", order=4, assets_folder="crypto_assets")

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
                f"Spot 24h Klines: {kpis['spot_fb_cnt']}",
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
