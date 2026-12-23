# 2026.12.23  12.00 — Bybit/Mexc Spot Portfolio Dash Subpage (24h Curve: DB candles + Spot 5m Klines Fallback)
import os
import json
import time
import threading
import urllib.request
import urllib.parse
import logging
from contextlib import closing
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
    from exchange_data import fmt_price, fmt_usdt, is_valid_num
except ImportError:
    from crypto_assets.exchange_data import fmt_price, fmt_usdt, is_valid_num


log = logging.getLogger("bybit_mexc_portfolio")

# =========================================================
# 1. CONFIGURATION & UI CONSTANTS
# =========================================================
PG_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
PG_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
PG_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
PG_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))
DB_URL  = os.getenv("DB_URL") or os.getenv("DATABASE_URL") or f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

MEXC_API_KEY     = os.getenv("MEXC_API_KEY", "").strip()
MEXC_SECRET_KEY  = os.getenv("MEXC_API_SECRET", "").strip()
BYBIT_API_KEY    = os.getenv("BYBIT_API_KEY", "").strip()
BYBIT_SECRET_KEY = os.getenv("BYBIT_API_SECRET", "").strip()

TZ_BUDAPEST               = ZoneInfo("Europe/Budapest")
BALANCE_CACHE_TTL         = 60        # Spot egyenleg, ticker és kline cache (mp)
REFRESH_INTERVAL_MS       = 300_000   # Automatikus frissítés (5 perc)
STALE_CANDLE_MIN          = 30        # Ennél régebbi utolsó gyertya -> Spot fallback
FIXED_CHART_HOURS         = 24        # Fix 24h chart időablak (289 x 5m pont)
KLINE_LIMIT_5M            = 290       # 24h (288 intervallum + puffer)
MIN_HOLDING_USDT          = 1.0       # $1 alatti dust kiszűrése
STABLE_ASSETS             = {"USDT", "USDC"}
REQUEST_HEADERS           = {"User-Agent": "fas-crypto-dashboard/1.0"}

MEXC_CANDLES_TABLE        = "bronze.mexc_candles"
BYBIT_CANDLES_TABLE       = "bronze.bybit_candles"
ALLOWED_CANDLE_TABLES     = {MEXC_CANDLES_TABLE, BYBIT_CANDLES_TABLE}

MEXC_SPOT_TICKER_24H_URL  = "https://api.mexc.com/api/v3/ticker/24hr"
MEXC_SPOT_KLINES_URL      = "https://api.mexc.com/api/v3/klines"
BYBIT_SPOT_TICKER_24H_URL = "https://api.bybit.com/v5/market/tickers?category=spot"
BYBIT_SPOT_KLINES_URL     = "https://api.bybit.com/v5/market/kline"

# Kizárt delisted / inaktív / elhanyagolható MEXC Spot coinok
IGNORED_MEXC_ASSETS = {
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


def _to_float(val, default: float = 0.0) -> float:
    try:
        return float(val) if val not in (None, "") else default
    except (TypeError, ValueError):
        return default


# =========================================================
# 2. SERVER-SIDE CACHES, EXCHANGE APIs & POSTGRESQL QUERY
# =========================================================
_MEXC_LOCK = threading.Lock()
_MEXC_CLIENT: ccxt.mexc | None = None
_MEXC_BALANCE_CACHE: dict = {"ts": 0.0, "holdings": {}, "error": None}
_MEXC_TICKER_CACHE: dict = {"ts": 0.0, "data": {}}
_MEXC_KLINES_CACHE: dict[str, tuple[float, pd.Series]] = {}

_BYBIT_LOCK = threading.Lock()
_BYBIT_CLIENT: ccxt.bybit | None = None
_BYBIT_BALANCE_CACHE: dict = {"ts": 0.0, "holdings": {}, "error": None}
_BYBIT_TICKER_CACHE: dict = {"ts": 0.0, "data": {}}
_BYBIT_KLINES_CACHE: dict[str, tuple[float, pd.Series]] = {}


def _get_mexc_client() -> ccxt.mexc:
    global _MEXC_CLIENT
    if _MEXC_CLIENT is None:
        _MEXC_CLIENT = ccxt.mexc({
            "apiKey": MEXC_API_KEY,
            "secret": MEXC_SECRET_KEY,
            "enableRateLimit": True,
            "timeout": 20_000,
            "options": {"defaultType": "spot"},
        })
    return _MEXC_CLIENT


def _get_bybit_client() -> ccxt.bybit:
    global _BYBIT_CLIENT
    if _BYBIT_CLIENT is None:
        _BYBIT_CLIENT = ccxt.bybit({
            "apiKey": BYBIT_API_KEY,
            "secret": BYBIT_SECRET_KEY,
            "enableRateLimit": True,
            "timeout": 20_000,
            "options": {"defaultType": "spot", "adjustForTimeDifference": True},
        })
    return _BYBIT_CLIENT


def _fetch_mexc_holdings(force: bool = False) -> tuple[dict[str, float], str | None]:
    """Lekéri a MEXC Spot egyenlegeket {ASSET: total_amount} formában, 60 mp-es cache-sel."""
    if not (MEXC_API_KEY and MEXC_SECRET_KEY):
        return {}, "Hiányzó MEXC_API_KEY vagy MEXC_API_SECRET környezeti változó."

    now = time.monotonic()
    with _MEXC_LOCK:
        if (
            not force
            and _MEXC_BALANCE_CACHE["ts"] > 0
            and (now - _MEXC_BALANCE_CACHE["ts"]) < BALANCE_CACHE_TTL
            and _MEXC_BALANCE_CACHE["error"] is None
        ):
            return dict(_MEXC_BALANCE_CACHE["holdings"]), None

        try:
            ex = _get_mexc_client()
            bal = ex.fetch_balance({"type": "spot"})
            totals = bal.get("total") or {}
            holdings: dict[str, float] = {}
            for asset, raw_amt in totals.items():
                sym_upper = str(asset).upper()
                if sym_upper in IGNORED_MEXC_ASSETS:
                    continue
                amt = _to_float(raw_amt)
                if amt > 0:
                    holdings[sym_upper] = amt

            _MEXC_BALANCE_CACHE["ts"] = time.monotonic()
            _MEXC_BALANCE_CACHE["holdings"] = holdings
            _MEXC_BALANCE_CACHE["error"] = None
            return dict(holdings), None
        except Exception as e:
            err = f"MEXC Spot API hiba: {type(e).__name__}: {e}"
            log.warning(err)
            if _MEXC_BALANCE_CACHE["holdings"]:
                return dict(_MEXC_BALANCE_CACHE["holdings"]), err
            return {}, err


def _fetch_bybit_holdings(force: bool = False) -> tuple[dict[str, float], str | None]:
    """Bybit UNIFIED (csak walletBalance, futures unrealisedPnl nélkül) + FUND coinonként összeadva."""
    if not (BYBIT_API_KEY and BYBIT_SECRET_KEY):
        return {}, "Hiányzó BYBIT_API_KEY vagy BYBIT_API_SECRET környezeti változó."

    now = time.monotonic()
    with _BYBIT_LOCK:
        if (
            not force
            and _BYBIT_BALANCE_CACHE["ts"] > 0
            and (now - _BYBIT_BALANCE_CACHE["ts"]) < BALANCE_CACHE_TTL
            and _BYBIT_BALANCE_CACHE["error"] is None
        ):
            return dict(_BYBIT_BALANCE_CACHE["holdings"]), None

        ex = _get_bybit_client()
        holdings: dict[str, float] = {}
        errors: list[str] = []
        ok_wallets = 0

        # 1) UNIFIED walletBalance (equity / unrealisedPnl nélkül); Classic fallback csak ha UNIFIED nem támogatott
        try:
            resp_uni = ex.private_get_v5_account_wallet_balance({"accountType": "UNIFIED"})
            for acct in ((resp_uni.get("result") or {}).get("list") or []):
                for item in (acct.get("coin") or []):
                    coin = str(item.get("coin") or "").upper()
                    amt = _to_float(item.get("walletBalance"))
                    if coin and amt > 0:
                        holdings[coin] = holdings.get(coin, 0.0) + amt
            ok_wallets += 1
        except Exception as e:
            msg = str(e).lower()
            if "10001" in msg or "unified" in msg:
                try:
                    resp_spot = ex.private_get_v5_asset_transfer_query_account_coins_balance({"accountType": "SPOT"})
                    for item in ((resp_spot.get("result") or {}).get("balance") or []):
                        coin = str(item.get("coin") or "").upper()
                        amt = _to_float(item.get("walletBalance"))
                        if coin and amt > 0:
                            holdings[coin] = holdings.get(coin, 0.0) + amt
                    ok_wallets += 1
                except Exception as e2:
                    errors.append(f"Bybit SPOT: {type(e2).__name__}: {e2}")
            else:
                errors.append(f"Bybit UNIFIED: {type(e).__name__}: {e}")

        # 2) FUND (Funding) tárca walletBalance
        try:
            resp_fund = ex.private_get_v5_asset_transfer_query_account_coins_balance({"accountType": "FUND"})
            for item in ((resp_fund.get("result") or {}).get("balance") or []):
                coin = str(item.get("coin") or "").upper()
                amt = _to_float(item.get("walletBalance"))
                if coin and amt > 0:
                    holdings[coin] = holdings.get(coin, 0.0) + amt
            ok_wallets += 1
        except Exception as e:
            errors.append(f"Bybit FUND: {type(e).__name__}: {e}")

        err_msg = " | ".join(errors) if errors else None
        if err_msg:
            log.warning(err_msg)

        if ok_wallets > 0:
            _BYBIT_BALANCE_CACHE["ts"] = time.monotonic()
            _BYBIT_BALANCE_CACHE["holdings"] = holdings
            _BYBIT_BALANCE_CACHE["error"] = err_msg
            return dict(holdings), err_msg

        if _BYBIT_BALANCE_CACHE["holdings"]:
            return dict(_BYBIT_BALANCE_CACHE["holdings"]), err_msg
        return {}, err_msg


def _fetch_mexc_bulk_tickers(force: bool = False) -> dict[str, tuple[float | None, float | None]]:
    """MEXC Spot 24h tickerek egyetlen REST hívással: {ASSET: (last_price, open_price)}."""
    now = time.monotonic()
    with _MEXC_LOCK:
        if not force and (now - _MEXC_TICKER_CACHE["ts"]) < BALANCE_CACHE_TTL and _MEXC_TICKER_CACHE["data"]:
            return dict(_MEXC_TICKER_CACHE["data"])

    tickers_map: dict[str, tuple[float | None, float | None]] = {}
    try:
        req = urllib.request.Request(MEXC_SPOT_TICKER_24H_URL, headers=REQUEST_HEADERS)
        with urllib.request.urlopen(req, timeout=8) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        if isinstance(payload, list):
            for item in payload:
                sym = str(item.get("symbol") or "").upper()
                if not sym.endswith("USDT"):
                    continue
                asset = sym[:-4]
                lp = _to_float(item.get("lastPrice"))
                op = _to_float(item.get("openPrice"))
                tickers_map[asset] = (lp if lp > 0 else None, op if op > 0 else None)
    except Exception as e:
        log.warning(f"[MEXC BULK TICKER] Unavailable: {type(e).__name__}: {e}")

    if tickers_map:
        with _MEXC_LOCK:
            _MEXC_TICKER_CACHE["ts"] = time.monotonic()
            _MEXC_TICKER_CACHE["data"] = tickers_map
        return tickers_map

    with _MEXC_LOCK:
        return dict(_MEXC_TICKER_CACHE["data"])


def _fetch_bybit_bulk_tickers(force: bool = False) -> dict[str, tuple[float | None, float | None]]:
    """Bybit Spot 24h tickerek egyetlen REST hívással: {ASSET: (last_price, prev_price_24h)}."""
    now = time.monotonic()
    with _BYBIT_LOCK:
        if not force and (now - _BYBIT_TICKER_CACHE["ts"]) < BALANCE_CACHE_TTL and _BYBIT_TICKER_CACHE["data"]:
            return dict(_BYBIT_TICKER_CACHE["data"])

    tickers_map: dict[str, tuple[float | None, float | None]] = {}
    try:
        req = urllib.request.Request(BYBIT_SPOT_TICKER_24H_URL, headers=REQUEST_HEADERS)
        with urllib.request.urlopen(req, timeout=8) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        if payload.get("retCode") == 0:
            for item in ((payload.get("result") or {}).get("list") or []):
                sym = str(item.get("symbol") or "").upper()
                if not sym.endswith("USDT"):
                    continue
                asset = sym[:-4]
                lp = _to_float(item.get("lastPrice"))
                op = _to_float(item.get("prevPrice24h"))
                tickers_map[asset] = (lp if lp > 0 else None, op if op > 0 else None)
    except Exception as e:
        log.warning(f"[BYBIT BULK TICKER] Unavailable: {type(e).__name__}: {e}")

    if tickers_map:
        with _BYBIT_LOCK:
            _BYBIT_TICKER_CACHE["ts"] = time.monotonic()
            _BYBIT_TICKER_CACHE["data"] = tickers_map
        return tickers_map

    with _BYBIT_LOCK:
        return dict(_BYBIT_TICKER_CACHE["data"])


def _raw_klines_to_series(raw: list) -> pd.Series:
    times: list[pd.Timestamp] = []
    closes: list[float] = []
    for k in raw:
        if not isinstance(k, (list, tuple)) or len(k) < 5:
            continue
        c_val = _to_float(k[4])
        if c_val <= 0:
            continue
        times.append(pd.to_datetime(int(k[0]), unit="ms", utc=True).floor("5min"))
        closes.append(c_val)
    if not times:
        return pd.Series(dtype=float)
    return pd.Series(closes, index=pd.DatetimeIndex(times)).groupby(level=0).last().sort_index()


def _fetch_single_mexc_kline_24h(asset: str) -> tuple[str, pd.Series]:
    pair = urllib.parse.quote(f"{asset}USDT")
    url = f"{MEXC_SPOT_KLINES_URL}?symbol={pair}&interval=5m&limit={KLINE_LIMIT_5M}"
    try:
        req = urllib.request.Request(url, headers=REQUEST_HEADERS)
        with urllib.request.urlopen(req, timeout=8) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
        if not isinstance(raw, list) or not raw:
            return asset, pd.Series(dtype=float)
        return asset, _raw_klines_to_series(raw)
    except Exception as e:
        log.debug(f"[MEXC KLINES] {asset}USDT unavailable: {type(e).__name__}: {e}")
        return asset, pd.Series(dtype=float)


def _fetch_single_bybit_kline_24h(asset: str) -> tuple[str, pd.Series]:
    pair = urllib.parse.quote(f"{asset}USDT")
    url = f"{BYBIT_SPOT_KLINES_URL}?category=spot&symbol={pair}&interval=5&limit={KLINE_LIMIT_5M}"
    try:
        req = urllib.request.Request(url, headers=REQUEST_HEADERS)
        with urllib.request.urlopen(req, timeout=8) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        raw = (payload.get("result") or {}).get("list") or []
        if payload.get("retCode") != 0 or not isinstance(raw, list) or not raw:
            return asset, pd.Series(dtype=float)
        return asset, _raw_klines_to_series(raw)
    except Exception as e:
        log.debug(f"[BYBIT KLINES] {asset}USDT unavailable: {type(e).__name__}: {e}")
        return asset, pd.Series(dtype=float)


def _fetch_spot_klines_24h(
    assets: list[str],
    lock: threading.Lock,
    cache: dict[str, tuple[float, pd.Series]],
    single_fn,
    ignored_assets: set[str],
    force: bool = False,
) -> dict[str, pd.Series]:
    """Párhuzamos 24h (290 x 5m) Spot gyertya lekérés tőzsdénkénti 60 mp-es cache-sel."""
    result: dict[str, pd.Series] = {}
    if not assets:
        return result

    now = time.monotonic()
    to_fetch: list[str] = []

    with lock:
        for asset in assets:
            if asset in ignored_assets:
                continue
            cached = cache.get(asset)
            if not force and cached and (now - cached[0]) < BALANCE_CACHE_TTL:
                result[asset] = cached[1]
            else:
                to_fetch.append(asset)

    if to_fetch:
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(single_fn, a) for a in to_fetch]
            for fut in as_completed(futures):
                asset, series = fut.result()
                with lock:
                    cache[asset] = (time.monotonic(), series)
                result[asset] = series

    return result


def _pg_connect():
    try:
        import psycopg2
        return psycopg2.connect(DB_URL)
    except ImportError:
        import psycopg
        return psycopg.connect(DB_URL)


def _load_candles_df(table_name: str, symbols: list[str], lookback_hours: int = FIXED_CHART_HOURS) -> pd.DataFrame:
    if not symbols:
        return pd.DataFrame(columns=["symbol", "timestamp", "close"])
    if table_name not in ALLOWED_CANDLE_TABLES:
        raise ValueError(f"Unsupported candles table: {table_name}")

    query_hours = max(int(lookback_hours), 26)
    sql = f"""
        SELECT symbol, timestamp, close
        FROM {table_name}
        WHERE symbol = ANY(%s)
          AND timestamp >= NOW() - (%s * INTERVAL '1 hour')
          AND timestamp <= NOW() + INTERVAL '5 minutes'
          AND close IS NOT NULL
          AND close > 0
        ORDER BY timestamp ASC
    """
    with closing(_pg_connect()) as conn:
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
        return _build_empty_figure("Waiting for Bybit/Mexc Spot price data...")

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


def _process_exchange(
    exchange_label: str,
    holdings_fn,
    candles_table: str,
    ignored_assets: set[str],
    bulk_tickers_fn,
    klines_lock: threading.Lock,
    klines_cache: dict[str, tuple[float, pd.Series]],
    single_kline_fn,
    full_idx: pd.DatetimeIndex,
    now_utc: pd.Timestamp,
    chart_start: pd.Timestamp,
    chart_end: pd.Timestamp,
    force_api: bool,
) -> tuple[pd.Series, list[dict], dict, str | None]:
    zero_series = pd.Series(0.0, index=full_idx, dtype=float)
    stats = {"coins_usdt": 0.0, "stable_usdt": 0.0, "spot_fb_cnt": 0, "no_data_cnt": 0}

    holdings, api_err = holdings_fn(force=force_api)
    if not holdings:
        return zero_series, [], stats, api_err

    crypto_assets = sorted(a for a in holdings if a not in STABLE_ASSETS and a not in ignored_assets)
    symbols = [f"{a}/USDT" for a in crypto_assets]

    db_series_raw: dict[str, pd.Series] = {}
    errors: list[str] = [api_err] if api_err else []
    try:
        df = _load_candles_df(candles_table, symbols, lookback_hours=FIXED_CHART_HOURS)
        if not df.empty:
            df["bucket"] = df["timestamp"].dt.floor("5min")
            piv = df.pivot_table(index="bucket", columns="symbol", values="close", aggfunc="last").sort_index()
            for sym in piv.columns:
                s = piv[sym].dropna()
                if not s.empty:
                    db_series_raw[sym] = s
    except Exception as db_err:
        err_msg = f"{exchange_label} DB hiba: {type(db_err).__name__}: {db_err}"
        log.error(err_msg)
        errors.append(err_msg)

    bulk_tickers = bulk_tickers_fn(force=force_api)

    active_assets: list[str] = []
    need_klines_assets: list[str] = []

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
        if px_hint is not None and (amt * px_hint) < MIN_HOLDING_USDT:
            continue

        active_assets.append(asset)
        has_full_db_24h = (
            not s_db.empty
            and s_db.index.min() <= (chart_start + pd.Timedelta(minutes=30))
            and s_db.index.max() >= (chart_end - pd.Timedelta(minutes=STALE_CANDLE_MIN))
        )
        if not has_full_db_24h:
            need_klines_assets.append(asset)

    spot_klines_map = _fetch_spot_klines_24h(
        assets=need_klines_assets,
        lock=klines_lock,
        cache=klines_cache,
        single_fn=single_kline_fn,
        ignored_assets=ignored_assets,
        force=force_api,
    )

    rows_data: list[dict] = []
    total_stable_usdt = 0.0
    for asset, amt in holdings.items():
        if asset in ignored_assets:
            continue
        if asset in STABLE_ASSETS:
            if amt < MIN_HOLDING_USDT:
                continue
            total_stable_usdt += amt
            rows_data.append({
                "symbol": asset,
                "exchange": exchange_label,
                "source": "STABLE",
                "amount": amt,
                "price": 1.0,
                "value": amt,
                "pct_24h": 0.0,
                "pnl_24h": 0.0,
                "has_price": True,
            })

    total_series = pd.Series(total_stable_usdt, index=full_idx, dtype=float)
    total_coins_usdt = 0.0
    spot_fb_count = 0
    no_data_count = 0

    for asset in active_assets:
        amt = holdings[asset]
        sym = f"{asset}/USDT"
        s_db = db_series_raw.get(sym, pd.Series(dtype=float))
        s_spot = spot_klines_map.get(asset, pd.Series(dtype=float))
        tk_last, tk_open = bulk_tickers.get(asset, (None, None))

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
                "exchange": exchange_label,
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
            "exchange": exchange_label,
            "source": source,
            "amount": amt,
            "price": px_now,
            "value": val_now,
            "pct_24h": pct_24h,
            "pnl_24h": pnl_24h,
            "has_price": True,
        })

    stats = {
        "coins_usdt": total_coins_usdt,
        "stable_usdt": total_stable_usdt,
        "spot_fb_cnt": spot_fb_count,
        "no_data_cnt": no_data_count,
    }
    return total_series, rows_data, stats, (" | ".join(errors) if errors else None)


def _compute_portfolio_view(force_api: bool = False) -> tuple[go.Figure, dict, list[dict], str | None]:
    now_utc = pd.Timestamp.now(tz="UTC")
    chart_end = now_utc.floor("5min")
    chart_start = chart_end - pd.Timedelta(hours=FIXED_CHART_HOURS)
    full_idx = pd.date_range(start=chart_start, end=chart_end, freq="5min", tz="UTC")

    exchanges_cfg = [
        ("Bybit", _fetch_bybit_holdings, BYBIT_CANDLES_TABLE, set(), _fetch_bybit_bulk_tickers, _BYBIT_LOCK, _BYBIT_KLINES_CACHE, _fetch_single_bybit_kline_24h),
        ("Mexc",  _fetch_mexc_holdings,  MEXC_CANDLES_TABLE,  IGNORED_MEXC_ASSETS, _fetch_mexc_bulk_tickers,  _MEXC_LOCK,  _MEXC_KLINES_CACHE,  _fetch_single_mexc_kline_24h),
    ]

    total_series = pd.Series(0.0, index=full_idx, dtype=float)
    rows_data: list[dict] = []
    errors: list[str] = []
    total_coins_usdt = 0.0
    total_stable_usdt = 0.0
    spot_fb_count = 0
    no_data_count = 0

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(
                _process_exchange,
                label, h_fn, tbl, ignored, t_fn, k_lock, k_cache, s_fn,
                full_idx, now_utc, chart_start, chart_end, force_api,
            )
            for label, h_fn, tbl, ignored, t_fn, k_lock, k_cache, s_fn in exchanges_cfg
        ]
        for fut in as_completed(futures):
            ex_series, ex_rows, ex_stats, ex_err = fut.result()
            total_series = total_series + ex_series
            rows_data.extend(ex_rows)
            total_coins_usdt += ex_stats["coins_usdt"]
            total_stable_usdt += ex_stats["stable_usdt"]
            spot_fb_count += ex_stats["spot_fb_cnt"]
            no_data_count += ex_stats["no_data_cnt"]
            if ex_err:
                errors.append(ex_err)

    combined_err = " | ".join(errors) if errors else None
    rows_data.sort(key=lambda r: (1 if r["has_price"] else 0, r["value"], r["symbol"], r["exchange"]), reverse=True)

    has_value = (total_coins_usdt > 0) or (total_stable_usdt > 0)
    if not rows_data:
        fig = _build_empty_figure(combined_err or "No active Bybit/Mexc Spot balances found.")
    else:
        fig = _build_portfolio_line_chart(
            total_series=total_series if has_value else pd.Series(dtype=float),
            chart_start=chart_start,
            chart_end=chart_end,
        )

    total_now = total_coins_usdt + total_stable_usdt
    sum_pnl_24h = float(total_series.iloc[-1] - total_series.iloc[0]) if has_value else 0.0

    kpis = {
        "total": total_now,
        "coins": total_coins_usdt,
        "usdt": total_stable_usdt,
        "pnl_24h": sum_pnl_24h,
        "coin_count": sum(1 for r in rows_data if r["source"] != "STABLE"),
        "spot_fb_cnt": spot_fb_count,
        "no_data_cnt": no_data_count,
    }
    return fig, kpis, rows_data, combined_err


# =========================================================
# 4. PAGE REGISTRATION & LAYOUT
# =========================================================
dash.register_page(__name__, path="/mexc-portfolio", name="Bybit/Mexc Asset", order=4, assets_folder="crypto_assets")

layout = dbc.Container(
    [
        html.Div(id="mp-page-load-trigger", style={"display": "none"}),
        dcc.Interval(id="mp-refresh-timer", interval=REFRESH_INTERVAL_MS, n_intervals=0),

        # Header + Badges + Refresh
        html.Div(
            [
                html.Div(
                    [
                        html.H3("Bybit/Mexc Spot Portfolio", className="text-light fw-bold mb-0 me-3"),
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
                                    html.Span("Bybit/Mexc Spot Holdings", className="fw-bold text-light", style={"fontSize": "0.9rem"}),
                                    html.Span(
                                        f"Spot API + Bybit/Mexc DB ({REFRESH_INTERVAL_MS // 60000}m)",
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


def _render_exchange_cell(exchange: str) -> html.Td:
    color = "warning" if exchange == "Bybit" else "info"
    return html.Td(
        dbc.Badge(
            exchange,
            color=color,
            text_color="dark",
            style={"fontSize": "0.62rem", "minWidth": "44px"},
        ),
        className="text-center",
    )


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
def refresh_portfolio_page(_, __, n_clicks):
    force = ctx.triggered_id == "mp-refresh-btn" and bool(n_clicks)
    fig, kpis, rows_data, err_msg = _compute_portfolio_view(force_api=force)

    total_val = kpis["total"]
    kpi_items = [
        ("Total Portfolio", fmt_usdt(total_val), "text-light"),
        ("Coins Value", fmt_usdt(kpis["coins"]), "text-info"),
        ("Stable / $", fmt_usdt(kpis["usdt"]), "text-secondary"),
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
            "No Spot holdings found on Bybit/Mexc accounts.",
            className="text-secondary",
            style={"fontFamily": "monospace", "fontSize": "0.8rem"},
        )
        return fig, kpi_cards, table_view, badges, updated_txt

    table_rows = []
    for r in rows_data:
        has_price = r["has_price"]
        amt_txt = f"{r['amount']:,.6g}"
        ex_cell = _render_exchange_cell(r["exchange"])

        if not has_price:
            table_rows.append(
                html.Tr(
                    [
                        html.Td(r["symbol"], className="text-secondary fw-bold"),
                        ex_cell,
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
        if pnl24 is None or not is_valid_num(pnl24):
            pnl24_txt, pnl24_cls = "no data", "text-secondary fst-italic"
        else:
            pnl24_txt = fmt_usdt(pnl24, signed=True)
            pnl24_cls = "text-success fw-bold" if pnl24 > 0 else ("text-danger fw-bold" if pnl24 < 0 else "text-secondary")

        table_rows.append(
            html.Tr(
                [
                    sym_cell,
                    ex_cell,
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
                    html.Th("Exchange", className="text-center"),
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
