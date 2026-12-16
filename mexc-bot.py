# 2026.12.16 18.00 — MEXC Linear (USDT-M Swap) Simplified 2-Client WebSocket Bot (24 Crypto + 24 Stocks, M5)
import os
# 2026.12.16 18.00 — MEXC Linear (USDT-M Swap) Simplified 2-Client WebSocket Bot (24 Crypto + 24 Stocks, M5)
import os
os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
os.environ.setdefault("MALLOC_ARENA_MAX", "2")

import asyncio
import ctypes
import gc
import json
import logging
import random
import signal
import time
import urllib.request
import uuid
from datetime import UTC, datetime
import ccxt.pro as ccxtpro
import dlt
from ccxt.base.errors import NetworkError

try:
    from dlt.common.storages.exceptions import LoadPackageAlreadyCompleted
except ImportError:
    LoadPackageAlreadyCompleted = ()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
log = logging.getLogger("mexc_bot")

# =========================
# CONFIGURATION & FIXED LISTS
# =========================
DB_URL = os.getenv("DB_URL", "postgresql://sql_admin:sql_pass@postgresql:5432/n8n")
ALERT_EVAL_URL = os.getenv("ALERT_EVAL_URL", "https://crypto.fastautosol.com/api/alerts/evaluate")

CRYPTO_SYMBOLS: list[str] = [
    "BTC/USDT", "ETH/USDT", "SOL/USDT", "XRP/USDT", "DOGE/USDT", "SUI/USDT",
    "PEPE/USDT", "ADA/USDT", "AVAX/USDT", "LINK/USDT", "BNB/USDT", "HYPE/USDT",
    "AAVE/USDT", "WIF/USDT", "LTC/USDT", "BCH/USDT", "NEAR/USDT", "APT/USDT",
    "DOT/USDT", "UNI/USDT", "ONDO/USDT", "ARB/USDT", "OP/USDT", "TRX/USDT",
]

STOCK_SYMBOLS: list[str] = [
    "NVDA/USDT", "TSLA/USDT", "AAPL/USDT", "MSFT/USDT", "AMZN/USDT", "GOOGL/USDT",
    "META/USDT", "AMD/USDT", "PLTR/USDT", "MSTR/USDT", "COIN/USDT", "HOOD/USDT",
    "NFLX/USDT", "INTC/USDT", "MU/USDT", "AVGO/USDT", "ORCL/USDT", "TSM/USDT",
    "ARM/USDT", "SMCI/USDT", "QCOM/USDT", "CRM/USDT", "UBER/USDT", "SHOP/USDT",
]

SYMBOL_ALIASES: dict[str, tuple[str, ...]] = {
    "PEPE": ("PEPE", "1000PEPE"),
    "TON": ("TON", "TONCOIN"),
    "NVDA": ("NVDA", "NVIDIA", "NVDASTOCK"),
    "TSLA": ("TSLA", "TESLA", "TSLASTOCK"),
    "COIN": ("COIN", "COINBASE", "COINSTOCK"),
    "HOOD": ("HOOD", "ROBINHOOD", "HOODSTOCK"),
    "DeepSeek":  ["DEEPSEEKSTOCK_USDT", "DEEPSEEK_USDT"],
    "Anthropic": ["ANT_USDT", "ANTHROPIC_USDT"],
    "SK hynix":  ["SKHYNIXSTOCK_USDT", "SKHYNIX_USDT", "SKHY_USDT"],
    "Micron":    ["MU_USDT", "MUSTOCK_USDT"],
    "Gold":      ["XAUT_USDT", "PAXG_USDT"],
    "Silver":    ["SILVER_USDT"],
    "WTI":       ["USOIL_USDT"],
    "Brent":     ["UKOIL_USDT"],
    "COST":  ["COSTSTOCK_USDT", "COST_USDT"],
    "SPOT":  ["SPOT_USDT", "SPOTSTOCK_USDT"],
    "ASML":  ["ASML_USDT", "ASMLSTOCK_USDT"],
    "LLY":   ["LLY_USDT", "LLYSTOCK_USDT"],
    "CSCO":  ["CSCO_USDT", "CSCOSTOCK_USDT"],
    "PEP":   ["PEPSTOCK_USDT", "PEP_USDT"],
    "MA":    ["MASTOCK_USDT", "MA_USDT"],
    "MRVL":  ["MRVL_USDT", "MRVLSTOCK_USDT"],
    "ACN":   ["ACN_USDT", "ACNSTOCK_USDT"],
    "GE":    ["GESTOCK_USDT", "GE_USDT"],
    "MSI":   ["MSI_USDT", "MSISTOCK_USDT"],
    "SO":    ["SO_USDT", "SOSTOCK_USDT"],
}

}


TIMEFRAME               = "5m"
TF_SECONDS              = 300
CRYPTO_UPSERT_INTERVAL  = 15        # Crypto DB upsert (mp)
STOCK_UPSERT_INTERVAL   = 60        # Stock DB upsert (mp)
TICKER_INTERVAL         = 300       # Bulk REST ticker + snapshot frissítés (mp)
CLEANUP_HOURS           = 60        # Adatmegőrzési ablak (óra)
KEEP_BARS               = 20        # Memóriában tartott M5 gyertyák száma (100 perc)

CRYPTO_IDLE_TIMEOUT     = 75        # Crypto WS csend-timeout (mp) — 24/7 piac
STOCK_IDLE_TIMEOUT      = None      # Stock WS-nél nincs csend-timeout (piaczárás/hétvége miatt)
SUB_SPACING_SEC         = 0.18      # Feliratkozások közti szünet (anti-flood)
REST_TIMEOUT_MS         = 30_000
REST_RETRIES            = 3
REST_RETRY_BASE         = 1.5
WS_SYMBOL_TIMEOUT       = 120       # Ennyi mp WS-csend után REST backfill (a ritkán kereskedett stockoknál ez tölti az adatot)
WS_RESET_AFTER_FAILS    = 3
WS_MAX_BACKOFF          = 15
BACKFILL_CONCURRENCY    = 4
UPSERT_CHUNK_SIZE       = 500


def _trim_memory() -> None:
    gc.collect()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def to_linear(symbol: str) -> str:
    return symbol if ":USDT" in symbol else f"{symbol}:USDT"


def _safe_float(value, default: float | None = 0.0) -> float | None:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


async def with_retry(fn, *args, retries: int = REST_RETRIES, base: float = REST_RETRY_BASE, **kwargs):
    for attempt in range(retries):
        try:
            return await fn(*args, **kwargs)
        except NetworkError as e:
            if attempt == retries - 1:
                raise
            wait = base * (2 ** attempt) + random.uniform(0, 1)
            log.warning(f"[REST] {type(e).__name__} — retry {attempt + 1}/{retries - 1} in {wait:.1f}s")
            await asyncio.sleep(wait)


# =========================
# SHARED STATE
# =========================
class MarketState:
    def __init__(self) -> None:
        self.ohlcv: dict[str, dict[int, list]] = {}
        self.flushed_bars: dict[str, dict[int, tuple]] = {}
        self.ticker_cache: dict[str, dict] = {}
        self.leverage_map: dict[str, int] = {}
        self.contract_size_map: dict[str, float] = {}
        self.asset_type_map: dict[str, str] = {}
        self.crypto_active: list[str] = []
        self.stock_active: list[str] = []
        self.last_cleanup: float = time.time()
        self.pipeline_lock = asyncio.Lock()
        self.candles_schema_ready: bool = False
        self.snapshots_schema_ready: bool = False


state = MarketState()
backfill_sem = asyncio.Semaphore(BACKFILL_CONCURRENCY)


def _create_mexc_client(markets: dict | None = None) -> ccxtpro.mexc:
    client = ccxtpro.mexc({
        "enableRateLimit": True,
        "rateLimit": 150,
        "timeout": REST_TIMEOUT_MS,
        "streaming": {"keepAlive": 15000, "maxPingPongMisses": 3.0},
        "options": {"defaultType": "swap", "newUpdates": True, "OHLCVLimit": 10},
    })
    if markets:
        client.set_markets(markets)
    return client


def _merge_bars(symbol: str, bars: list) -> int:
    max_valid_ts_ms = int((time.time() + TF_SECONDS) * 1000)
    sym_bars = state.ohlcv.setdefault(symbol, {})
    merged = 0
    for bar in bars:
        ts_ms = bar[0]
        if ts_ms is None or ts_ms > max_valid_ts_ms:
            continue
        sym_bars[ts_ms] = bar
        merged += 1
    if len(sym_bars) > KEEP_BARS:
        for old_ts in sorted(sym_bars.keys())[:-KEEP_BARS]:
            del sym_bars[old_ts]
    return merged



async def backfill_symbol(ex_rest: ccxtpro.mexc, symbol: str) -> bool:
    since = int((time.time() - KEEP_BARS * TF_SECONDS) * 1000)
    try:
        async with backfill_sem:
            bars = await with_retry(ex_rest.fetch_ohlcv, to_linear(symbol), TIMEFRAME, since)
        if bars:
            _merge_bars(symbol, bars[-KEEP_BARS:])
        return True
    except Exception as e:
        log.warning(f"[BACKFILL] {symbol} failed: {type(e).__name__}: {e}")
        return False


# =========================
# STARTUP SYMBOL VALIDATION & TICKER CACHE
# =========================
def _resolve_symbol(desired: str, swap_markets: dict[str, dict]) -> str | None:
    if desired in swap_markets:
        return desired
    base = desired.split("/", 1)[0].upper()
    candidates = list(SYMBOL_ALIASES.get(base, ())) + [f"{base}STOCK"]
    for cand_base in candidates:
        cand_sym = f"{cand_base}/USDT"
        if cand_sym in swap_markets:
            return cand_sym
    return None


async def init_markets_and_symbols(ex_rest: ccxtpro.mexc) -> None:
    await with_retry(ex_rest.load_markets, reload=True)
    swap_markets: dict[str, dict] = {}
    for ccxt_sym, market in ex_rest.markets.items():
        if market.get("swap") and market.get("linear") and market.get("quote") == "USDT" and market.get("active", True):
            swap_markets[ccxt_sym.replace(":USDT", "")] = market

    def resolve_group(raw_list: list[str], asset_type: str) -> list[str]:
        resolved: list[str] = []
        missing: list[str] = []
        for sym in raw_list:
            actual = _resolve_symbol(sym, swap_markets)
            if not actual:
                missing.append(sym)
                continue
            if actual in resolved:
                continue
            market = swap_markets[actual]
            m_info = market.get("info") or {}
            max_lev = int(float(m_info.get("maxLeverage") or (market.get("limits") or {}).get("leverage", {}).get("max") or 0))
            state.leverage_map[actual] = max_lev
            state.contract_size_map[actual] = _safe_float(market.get("contractSize"), 1.0) or 1.0
            state.asset_type_map[actual] = asset_type
            resolved.append(actual)
        if missing:
            log.warning(f"[INIT] Missing/inactive {asset_type} symbols on MEXC: {missing}")
        return resolved

    state.crypto_active = resolve_group(CRYPTO_SYMBOLS, "crypto")
    state.stock_active = resolve_group(STOCK_SYMBOLS, "tradfi")
    log.info(
        f"[INIT] Validated active pairs — Crypto: {len(state.crypto_active)}/{len(CRYPTO_SYMBOLS)}, "
        f"Stocks: {len(state.stock_active)}/{len(STOCK_SYMBOLS)}"
    )


async def refresh_tickers(ex_rest: ccxtpro.mexc) -> None:
    raw_tickers = await with_retry(ex_rest.fetch_tickers)
    active_all = set(state.crypto_active) | set(state.stock_active)
    updated = 0
    for sym in active_all:
        ticker = raw_tickers.get(to_linear(sym)) or raw_tickers.get(sym)
        if ticker:
            state.ticker_cache[sym] = ticker
            updated += 1
    log.info(f"[TICKER] Refreshed 24h metrics & OI for {updated}/{len(active_all)} pairs")


# =========================
# DEDICATED SINGLE-CLIENT WEBSOCKET MANAGER
# =========================
class DedicatedWsClient:
    def __init__(self, ex_rest: ccxtpro.mexc, name: str, idle_timeout: int | None) -> None:
        self.ex_rest = ex_rest
        self.name = name
        self.idle_timeout = idle_timeout
        self.client: ccxtpro.mexc = _create_mexc_client(ex_rest.markets)
        self.reset_lock = asyncio.Lock()
        self.sub_lock = asyncio.Lock()
        self.next_sub_at: float = 0.0
        self.last_msg_at: float = time.time()
        self.last_warn_at: float = 0.0

    def mark_alive(self) -> None:
        self.last_msg_at = time.time()

    def should_warn(self) -> bool:
        now = time.time()
        if now - self.last_warn_at >= 10.0:
            self.last_warn_at = now
            return True
        return False

    async def throttle_subscribe(self) -> None:
        async with self.sub_lock:
            now = time.monotonic()
            wait = self.next_sub_at - now
            if wait > 0:
                await asyncio.sleep(wait)
            self.next_sub_at = time.monotonic() + SUB_SPACING_SEC

    async def reset(self, failed_client: ccxtpro.mexc, reason: str) -> bool:
        async with self.reset_lock:
            if self.client is not failed_client:
                return False
            log.warning(f"[WS {self.name}] Resetting WebSocket client ({reason})...")
            try:
                failed_client.ohlcvs.clear()
                await failed_client.close()
            except Exception:
                pass
            await asyncio.sleep(1.5)
            self.client = _create_mexc_client(self.ex_rest.markets)
            self.next_sub_at = 0.0
            self.last_msg_at = time.time()
            return True

    async def watchdog_loop(self) -> None:
        if self.idle_timeout is None:
            return
        while True:
            await asyncio.sleep(15)
            idle = time.time() - self.last_msg_at
            if idle > self.idle_timeout:
                await self.reset(self.client, reason=f"idle={int(idle)}s > {self.idle_timeout}s")

    async def close(self) -> None:
        try:
            await self.client.close()
        except Exception:
            pass


async def watch_symbol_loop(ws_mgr: DedicatedWsClient, symbol: str, ex_rest: ccxtpro.mexc) -> None:
    ws_symbol = to_linear(symbol)
    fails = 0
    needs_backfill = len(state.ohlcv.get(symbol, {})) < KEEP_BARS
    need_sub_throttle = True

    while True:
        if needs_backfill:
            needs_backfill = not await backfill_symbol(ex_rest, symbol)

        exchange = ws_mgr.client
        try:
            if need_sub_throttle:
                await ws_mgr.throttle_subscribe()
                need_sub_throttle = False

            ohlcv = await asyncio.wait_for(exchange.watch_ohlcv(ws_symbol, timeframe=TIMEFRAME, limit=2), timeout=WS_SYMBOL_TIMEOUT)
            if ohlcv:
                if _merge_bars(symbol, ohlcv[-2:]) > 0:
                    ws_mgr.mark_alive()
                    fails = 0
                else:
                    await asyncio.sleep(1.0)
                
        except asyncio.CancelledError:
            break
        except asyncio.TimeoutError:
            # Nincs WS-üzenet: REST-ből pótoljuk a gyertyákat, a klienst nem resetelzük
            needs_backfill = True
            await asyncio.sleep(random.uniform(0.2, 1.0))
        except NetworkError as e:
            fails += 1
            needs_backfill = True
            need_sub_throttle = True
            if ws_mgr.should_warn():
                log.warning(f"[WS {ws_mgr.name}] {symbol} network error #{fails} ({type(e).__name__}: {e})")
            if fails >= WS_RESET_AFTER_FAILS:
                await ws_mgr.reset(exchange, reason=f"network errors ({symbol})")
                fails = 0
            await asyncio.sleep(min(2 ** fails, WS_MAX_BACKOFF) + random.uniform(0, 1))
        except Exception as e:
            needs_backfill = True
            need_sub_throttle = True
            log.warning(f"[WS {ws_mgr.name}] {symbol} error ({type(e).__name__}: {e}) — reconnecting")
            await ws_mgr.reset(exchange, reason=f"exception ({symbol})")
            await asyncio.sleep(random.uniform(1.0, 2.5))


# =========================
# DLT BOOTSTRAP + FAST SQL UPSERT
# =========================
CANDLE_COLS = (
    "symbol", "asset_type", "timestamp", "open", "high", "low", "close", "volume",
    "bid", "ask", "vwap", "turnover24h", "price24hpcnt",
    "funding", "max_leverage", "contract_size", "_dlt_load_id", "_dlt_id",
)
CANDLE_UPDATE_COLS = tuple(c for c in CANDLE_COLS if c not in ("symbol", "timestamp"))

SNAPSHOT_COLS = (
    "symbol", "timestamp", "open_interest", "open_interest_usdt",
    "funding", "last_price", "mark_price", "_dlt_load_id", "_dlt_id",
)
SNAPSHOT_UPDATE_COLS = tuple(c for c in SNAPSHOT_COLS if c not in ("symbol", "timestamp"))


def _is_already_completed_error(exc: BaseException) -> bool:
    cur: BaseException | None = exc
    seen: set[int] = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if (LoadPackageAlreadyCompleted and isinstance(cur, LoadPackageAlreadyCompleted)) or type(cur).__name__ == "LoadPackageAlreadyCompleted":
            return True
        cur = cur.__cause__ or cur.__context__
    return "LoadPackageAlreadyCompleted" in str(exc)


def _drop_pending(pipeline) -> None:
    """Eldobja a korábbi, félbemaradt (hibás) dlt load package-eket, hogy ne ismétlődjön a hiba."""
    try:
        if hasattr(pipeline, "abort_packages"):
            pipeline.abort_packages()
        elif hasattr(pipeline, "drop_pending_packages"):
            pipeline.drop_pending_packages()
    except Exception as e:
        log.warning(f"[DLT] drop pending packages failed: {type(e).__name__}: {e}")


def _ensure_unique_index(pipeline, table_name: str, index_name: str) -> None:
    with pipeline.sql_client() as client:
        qualified = client.make_qualified_table_name(table_name)
        client.execute_sql(
            f"DELETE FROM {qualified} a USING {qualified} b "
            f"WHERE a.ctid < b.ctid AND a.symbol = b.symbol AND a.timestamp = b.timestamp"
        )
        client.execute_sql(
            f"CREATE UNIQUE INDEX IF NOT EXISTS {index_name} ON {qualified} (symbol, timestamp)"
        )


def _table_exists(pipeline, table_name: str) -> bool:
    with pipeline.sql_client() as client:
        qualified = client.make_qualified_table_name(table_name)
        res = client.execute_sql("SELECT to_regclass(%s) IS NOT NULL", qualified)
        return bool(res and res[0][0])


def _run_dlt_bootstrap(pipeline, data: list[dict], table_name: str, index_name: str) -> bool:
    """Csak akkor használ dlt-t, ha a tábla még nem létezik (séma létrehozás).
    Ha már létezik (pl. újraindítás után), csak az egyedi indexet biztosítja.
    Visszatérés: True, ha a bootstrap kész és mehet a gyors upsert.
    """
    _drop_pending(pipeline)

    if _table_exists(pipeline, table_name):
        _ensure_unique_index(pipeline, table_name, index_name)
        return True

    try:
        pipeline.run(data, table_name=table_name, write_disposition="append")
    except Exception as exc:
        _drop_pending(pipeline)
        if _is_already_completed_error(exc):
            pipeline.run(data, table_name=table_name, write_disposition="append")
        else:
            raise
    _ensure_unique_index(pipeline, table_name, index_name)
    return True


def _fast_sql_upsert(pipeline, table_name: str, rows: list[dict], cols: tuple[str, ...], update_cols: tuple[str, ...]) -> None:
    load_id = f"fast_{int(time.time())}"
    row_ph = "(" + ", ".join(["%s"] * len(cols)) + ")"
    update_sql = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
    cols_sql = ", ".join(cols)

    with pipeline.sql_client() as client:
        qualified = client.make_qualified_table_name(table_name)
        for i in range(0, len(rows), UPSERT_CHUNK_SIZE):
            chunk = rows[i : i + UPSERT_CHUNK_SIZE]
            values_sql = ", ".join([row_ph] * len(chunk))
            params: list = []
            for r in chunk:
                for c in cols:
                    if c == "_dlt_load_id":
                        params.append(load_id)
                    elif c == "_dlt_id":
                        params.append(uuid.uuid4().hex[:16])
                    else:
                        params.append(r.get(c))
            sql = (
                f"INSERT INTO {qualified} ({cols_sql}) VALUES {values_sql} "
                f"ON CONFLICT (symbol, timestamp) DO UPDATE SET {update_sql}"
            )
            client.execute_sql(sql, *params)


def _build_dirty_candle_rows(symbols: list[str]) -> tuple[list[dict], dict[str, dict[int, tuple]]]:
    rows: list[dict] = []
    pending_flushed: dict[str, dict[int, tuple]] = {}

    for sym in symbols:
        sym_bars = state.ohlcv.get(sym)
        if not sym_bars:
            continue

        flushed = state.flushed_bars.get(sym, {})
        t = state.ticker_cache.get(sym) or {}
        t_info = t.get("info") or {}

        pct_24h = _safe_float(t.get("percentage"), None)
        if pct_24h is None:
            raw_rate = _safe_float(t_info.get("riseFallRate"), 0.0) or 0.0
            pct_24h = raw_rate * 100.0

        bid = _safe_float(t.get("bid") or t_info.get("bid1"), None)
        ask = _safe_float(t.get("ask") or t_info.get("ask1"), None)
        bid1_size = _safe_float(t.get("bidVolume") or t_info.get("bid1Size"), None)
        ask1_size = _safe_float(t.get("askVolume") or t_info.get("ask1Size"), None)
        vwap = _safe_float(t.get("vwap"), None)
        turnover24h = _safe_float(t.get("quoteVolume") or t_info.get("amount24"), 0.0)
        funding = _safe_float(t_info.get("fundingRate"), None)
        max_lev = state.leverage_map.get(sym, 0)
        c_size = state.contract_size_map.get(sym, 1.0)
        a_type = state.asset_type_map.get(sym, "crypto")

        for ts_ms, bar in list(sym_bars.items()):
            sig = (bar[1], bar[2], bar[3], bar[4], bar[5])
            if flushed.get(ts_ms) == sig:
                continue

            pending_flushed.setdefault(sym, {})[ts_ms] = sig
            rows.append({
                "symbol": sym,
                "asset_type": a_type,
                "timestamp": datetime.fromtimestamp(ts_ms / 1000, tz=UTC),
                "open": float(bar[1]),
                "high": float(bar[2]),
                "low": float(bar[3]),
                "close": float(bar[4]),
                "volume": float(bar[5]),
                "bid": bid,
                "ask": ask,
                "vwap": vwap,
                "turnover24h": turnover24h,
                "price24hpcnt": pct_24h,
                "funding": funding,
                "max_leverage": max_lev,
                "contract_size": c_size,
            })

    return rows, pending_flushed


def _push_alert_evaluation() -> None:
    if not ALERT_EVAL_URL:
        return
    try:
        req = urllib.request.Request(
            ALERT_EVAL_URL,
            data=json.dumps({}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            res = json.loads(resp.read().decode("utf-8"))
            if res.get("triggered", 0) > 0:
                log.info(f"[ALERT] Triggered {res['triggered']} signal(s)")
    except Exception as e:
        log.warning(f"[ALERT] Evaluation push failed: {type(e).__name__}: {e}")


# =========================
# PERIODIC LOOPS (UPSERT & SNAPSHOTS/CLEANUP)
# =========================
async def candle_upsert_loop(
    pipeline,
    symbols: list[str],
    interval_sec: int,
    label: str,
    trigger_alerts: bool = False,
) -> None:
    while True:
        delay = interval_sec - (time.time() % interval_sec)
        if delay < 0.5:
            delay += interval_sec
        await asyncio.sleep(delay)

        rows, pending_flushed = _build_dirty_candle_rows(symbols)
        if not rows:
            continue

        t0 = time.monotonic()
        try:
            async with state.pipeline_lock:
                if not state.candles_schema_ready:
                    await asyncio.to_thread(_run_dlt_bootstrap, pipeline, rows, "mexc_candles", "idx_mexc_candles_sym_ts")
                    state.candles_schema_ready = True
                # Mindig upsert: ha a dlt már beszúrta a sorokat, az ON CONFLICT idempotensen frissíti őket
                await asyncio.to_thread(_fast_sql_upsert, pipeline, "mexc_candles", rows, CANDLE_COLS, CANDLE_UPDATE_COLS)

            for sym, bars_sig in pending_flushed.items():
                flushed = state.flushed_bars.setdefault(sym, {})
                flushed.update(bars_sig)
                if len(flushed) > KEEP_BARS * 2:
                    for old_ts in sorted(flushed.keys())[: -KEEP_BARS * 2]:
                        del flushed[old_ts]

            elapsed = time.monotonic() - t0
            log.debug(f"[DB {label}] Upserted {len(rows)} M5 bar(s) in {elapsed:.2f}s")

            if trigger_alerts:
                asyncio.create_task(asyncio.to_thread(_push_alert_evaluation))
        except Exception as e:
            log.error(f"[DB {label}] Candle upsert failed: {type(e).__name__}: {e}")


def _write_snapshots_and_cleanup(pipeline, snap_rows: list[dict], do_cleanup: bool) -> None:
    if snap_rows:
        if not state.snapshots_schema_ready:
            _run_dlt_bootstrap(pipeline, snap_rows, "mexc_snapshots", "idx_mexc_snapshots_sym_ts")
            state.snapshots_schema_ready = True
        _fast_sql_upsert(pipeline, "mexc_snapshots", snap_rows, SNAPSHOT_COLS, SNAPSHOT_UPDATE_COLS)

    if do_cleanup and state.candles_schema_ready:
        with pipeline.sql_client() as client:
            c_tbl = client.make_qualified_table_name("mexc_candles")
            client.execute_sql(f"DELETE FROM {c_tbl} WHERE timestamp < NOW() - INTERVAL '{CLEANUP_HOURS} hours'")
            if state.snapshots_schema_ready:
                s_tbl = client.make_qualified_table_name("mexc_snapshots")
                client.execute_sql(f"DELETE FROM {s_tbl} WHERE timestamp < NOW() - INTERVAL '{CLEANUP_HOURS} hours'")


async def ticker_snapshot_loop(ex_rest: ccxtpro.mexc, pipeline) -> None:
    while True:
        try:
            await refresh_tickers(ex_rest)
            snap_ts = datetime.now(UTC).replace(second=0, microsecond=0)
            snap_rows: list[dict] = []

            for sym in state.crypto_active + state.stock_active:
                t = state.ticker_cache.get(sym)
                if not t:
                    continue
                info = t.get("info") or {}
                last_p = _safe_float(t.get("last") or info.get("lastPrice"), None)
                mark_p = _safe_float(info.get("fairPrice"), None)
                oi = _safe_float(info.get("holdVol"), None)
                c_size = state.contract_size_map.get(sym, 1.0)
                oi_usdt = (oi * c_size * last_p) if (oi is not None and last_p is not None) else None

                snap_rows.append({
                    "symbol": sym,
                    "timestamp": snap_ts,
                    "open_interest": oi,
                    "open_interest_usdt": oi_usdt,
                    "funding": _safe_float(info.get("fundingRate"), None),
                    "last_price": last_p,
                    "mark_price": mark_p,
                })

            do_cleanup = (time.time() - state.last_cleanup) >= 3600
            async with state.pipeline_lock:
                await asyncio.to_thread(_write_snapshots_and_cleanup, pipeline, snap_rows, do_cleanup)
            if do_cleanup:
                state.last_cleanup = time.time()
                log.info(f"[CLEANUP] Purged rows older than {CLEANUP_HOURS}h")

            _trim_memory()
        except Exception as e:
            log.warning(f"[TICKER/SNAP] Cycle failed: {type(e).__name__}: {e}")

        delay = TICKER_INTERVAL - (time.time() % TICKER_INTERVAL)
        if delay < 1.0:
            delay += TICKER_INTERVAL
        await asyncio.sleep(delay)


# =========================
# MAIN ENTRYPOINT
# =========================
async def main() -> None:
    pipeline = dlt.pipeline(
        pipeline_name="mexc_bot",
        destination=dlt.destinations.postgres(DB_URL),
        dataset_name="bronze",
    )

    ex_rest = _create_mexc_client()
    await init_markets_and_symbols(ex_rest)
    await refresh_tickers(ex_rest)

    # Kezdeti M5 historikus feltöltés párhuzamosan (max 4 szálon)
    all_symbols = state.crypto_active + state.stock_active
    log.info(f"[INIT] Backfilling last {KEEP_BARS} M5 bars for {len(all_symbols)} pairs...")
    await asyncio.gather(*(backfill_symbol(ex_rest, sym) for sym in all_symbols))

    crypto_ws = DedicatedWsClient(ex_rest, name="CRYPTO", idle_timeout=CRYPTO_IDLE_TIMEOUT)
    stock_ws = DedicatedWsClient(ex_rest, name="STOCK", idle_timeout=STOCK_IDLE_TIMEOUT)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    tasks: list[asyncio.Task] = [
        asyncio.create_task(crypto_ws.watchdog_loop(), name="ws-crypto-watchdog"),
        asyncio.create_task(
            candle_upsert_loop(pipeline, state.crypto_active, CRYPTO_UPSERT_INTERVAL, "CRYPTO", trigger_alerts=True),
            name="db-crypto-upsert",
        ),
        asyncio.create_task(
            candle_upsert_loop(pipeline, state.stock_active, STOCK_UPSERT_INTERVAL, "STOCK", trigger_alerts=False),
            name="db-stock-upsert",
        ),
        asyncio.create_task(ticker_snapshot_loop(ex_rest, pipeline), name="ticker-snapshot-loop"),
    ]

    for sym in state.crypto_active:
        tasks.append(asyncio.create_task(watch_symbol_loop(crypto_ws, sym, ex_rest), name=f"ws-crypto-{sym}"))
    for sym in state.stock_active:
        tasks.append(asyncio.create_task(watch_symbol_loop(stock_ws, sym, ex_rest), name=f"ws-stock-{sym}"))

    log.info(
        f"[READY] Running 2 dedicated WS clients | Crypto: {len(state.crypto_active)} ({CRYPTO_UPSERT_INTERVAL}s) | "
        f"Stocks: {len(state.stock_active)} ({STOCK_UPSERT_INTERVAL}s)"
    )

    try:
        await stop_event.wait()
    finally:
        log.info("[SHUTDOWN] Stopping tasks and closing connections...")
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(crypto_ws.close(), stock_ws.close(), ex_rest.close(), return_exceptions=True)
        log.info("[SHUTDOWN] Clean exit.")


if __name__ == "__main__":
    asyncio.run(main())
