# 2026.12.16 11.00 — MEXC Linear (USDT-M Swap) WebSocket Candles Bot (memory)
import os
os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
os.environ.setdefault("MALLOC_ARENA_MAX", "2")

import asyncio
import ccxt.pro as ccxtpro
from ccxt.base.errors import NetworkError
import dlt
from datetime import datetime, UTC, timedelta
import time
import logging
import json
import urllib.request
import random
import ctypes
import gc
import uuid

try:
    from dlt.common.storages.exceptions import LoadPackageAlreadyCompleted
except ImportError:
    LoadPackageAlreadyCompleted = ()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
log = logging.getLogger("mexc_bot")

# =========================
# CONFIGURATION
# =========================
DB_URL = os.getenv("DB_URL", "postgresql://sql_admin:sql_pass@postgresql:5432/n8n")
ALERT_EVAL_URL = os.getenv("ALERT_EVAL_URL", "https://crypto.fastautosol.com/api/alerts/evaluate")

TIMEFRAME             = "5m"
TF_SECONDS            = 300
POLL_INTERVAL         = 15        # DB upsert interval (sec)
TICKER_INTERVAL       = 300       # Ticker cache refresh (1 bulk REST call / cycle)
TICKER_RETRY_INTERVAL = 60
UNIVERSE_INTERVAL     = 900       # Full market reload interval (15 min)
CLEANUP_HOURS         = 60        # Retention window (hours)

MIN_LEVERAGE             = 20
MIN_TURNOVER_24H         = 300_000
MIN_TRADFI_LEVERAGE      = 5
MIN_TRADFI_TURNOVER_24H  = 100_000
MAX_CRYPTO_SYMBOLS    = 200
MAX_TRADFI_SYMBOLS    = 100

WS_SHARD_SIZE         = 20        # 30 helyett kisebb shard méret
WS_SHARD_MAX_AGE      = 7200
WS_SHARD_MAX_STALE    = 10
WS_SYMBOL_TIMEOUT     = 120       # Ennyi mp csend után REST backfill + ellenőrzés
WS_SHARD_IDLE_TIMEOUT = 60        # Ha az egész shard ennyi ideig néma -> reset
REST_TIMEOUT_MS       = 30_000
REST_RETRIES          = 3
REST_RETRY_BASE       = 1.5
WS_RESET_AFTER_FAILS  = 3
WS_MAX_BACKOFF        = 15
WS_WARN_WINDOW        = 10
KEEP_BARS             = 20        # 12 helyett 20 (100 perc), hogy az 1h hozam mindig számolható legyen
BACKFILL_CONCURRENCY  = 3

TRADFI_BASES = {
    "NVIDIA", "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "GOOGL", "GOOG", "META",
    "AMD", "INTC", "NFLX", "PLTR", "MSTR", "COIN", "COINBASE", "HOOD", "ROBINHOOD",
    "ORCL", "AVGO", "CRM", "UBER", "SHOP", "PYPL", "MU", "SNDK", "SNXX", "MCD",
    "ATI", "BRK", "TSM", "ARM", "QCOM", "SMCI", "CRCL", "SPCX", "ANT", "DEEPSEEK",
    "EWY", "SOXS", "SOXL", "KORU", "QQQ", "TQQQ", "SQQQ", "SPY", "IWM", "TLT",
    "NVDL", "TSLL", "SOXX", "UVXY", "XLE", "XLU", "KRE", "ARTY",
    "XAUT", "PAXG", "XAU", "XAG", "XPT", "XPD", "XCU", "XZN", "XAL",
    "USOIL", "UKOIL", "WTI", "BRENT", "NATGAS", "NG", "COPPER", "ALUMINUM",
}
TRADFI_PLATE_KEYWORDS = ("STOCK", "TRADFI", "EQUITY", "ETF", "COMMODITY", "METAL", "INDEX", "FOREX", "PRE-IPO")


def _trim_memory() -> None:
    """Felszabadított Python objektumok gyűjtése és glibc RSS memória visszaadása az OS-nek."""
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


def classify_asset_type(clean_sym: str, market: dict) -> str:
    base = clean_sym.split("/", 1)[0].upper()
    if base.endswith("STOCK") or base in TRADFI_BASES:
        return "tradfi"

    info = market.get("info") or {}
    plates = info.get("conceptPlate") or []
    if isinstance(plates, str):
        plates = [plates]
    plate_str = " ".join(str(p).upper() for p in plates)
    if any(kw in plate_str for kw in TRADFI_PLATE_KEYWORDS):
        return "tradfi"

    return "crypto"


# =========================
# RETRY HELPER (REST)
# =========================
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
        self.active_symbols: list[str] = []
        self.ticker_updated_at: datetime | None = None
        self.last_snapshot_ts: datetime | None = None
        self.last_cleanup: float = time.time()
        self.pipeline_lock = asyncio.Lock()
        self.candles_schema_ready: bool = False
        self.snapshots_schema_ready: bool = False


state = MarketState()
backfill_sem = asyncio.Semaphore(BACKFILL_CONCURRENCY)


def _create_mexc_client(markets: dict | None = None) -> ccxtpro.mexc:
    client = ccxtpro.mexc({
        "enableRateLimit": True,  "rateLimit": 150,
        "timeout": REST_TIMEOUT_MS,
        "streaming": {"keepAlive": 15000, "maxPingPongMisses": 3.0},
        "options": {"defaultType": "swap", "newUpdates": True, "OHLCVLimit": 10},
    })
    if markets:
        client.set_markets(markets)
    return client


def _merge_bars(symbol: str, bars: list) -> None:
    sym_bars = state.ohlcv.setdefault(symbol, {})
    for bar in bars:
        sym_bars[bar[0]] = bar
    if len(sym_bars) > KEEP_BARS:
        for old_ts in sorted(sym_bars.keys())[:-KEEP_BARS]:
            del sym_bars[old_ts]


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
# UNIVERSE & TICKER DISCOVERY (1 REST CALL)
# =========================
async def refresh_tickers_and_universe(ex_rest: ccxtpro.mexc, reload_markets: bool = False) -> list[str]:
    if reload_markets or not ex_rest.markets:
        await with_retry(ex_rest.load_markets, reload=reload_markets)

    raw_tickers = await with_retry(ex_rest.fetch_tickers)
    crypto_qualifying: list[tuple[str, float]] = []
    tradfi_qualifying: list[tuple[str, float]] = []

    new_ticker_cache: dict[str, dict] = {}
    new_lev_map: dict[str, int] = {}
    new_csize_map: dict[str, float] = {}
    new_atype_map: dict[str, str] = {}

    for ccxt_sym, market in ex_rest.markets.items():
        if not (market.get("swap") and market.get("linear") and market.get("quote") == "USDT" and market.get("active", True)):
            continue

        m_info = market.get("info") or {}
        max_lev = int(float(m_info.get("maxLeverage") or (market.get("limits") or {}).get("leverage", {}).get("max") or 0))

        ticker = raw_tickers.get(ccxt_sym)
        if not ticker:
            continue

        t_info = ticker.get("info") or {}
        turnover_24h = _safe_float(ticker.get("quoteVolume") or t_info.get("amount24"), default=0.0) or 0.0

        clean_sym = ccxt_sym.replace(":USDT", "")
        a_type = classify_asset_type(clean_sym, market)

        min_lev = MIN_TRADFI_LEVERAGE if a_type == "tradfi" else MIN_LEVERAGE
        min_turn = MIN_TRADFI_TURNOVER_24H if a_type == "tradfi" else MIN_TURNOVER_24H

        if max_lev < min_lev or turnover_24h < min_turn:
            continue

        if a_type == "tradfi":
            tradfi_qualifying.append((clean_sym, turnover_24h))
        else:
            crypto_qualifying.append((clean_sym, turnover_24h))

        new_ticker_cache[clean_sym] = ticker
        new_lev_map[clean_sym] = max_lev
        new_csize_map[clean_sym] = _safe_float(market.get("contractSize"), default=1.0) or 1.0
        new_atype_map[clean_sym] = a_type

    crypto_qualifying.sort(key=lambda x: x[1], reverse=True)
    tradfi_qualifying.sort(key=lambda x: x[1], reverse=True)

    selected = (
        [sym for sym, _ in crypto_qualifying[:MAX_CRYPTO_SYMBOLS]]
        + [sym for sym, _ in tradfi_qualifying[:MAX_TRADFI_SYMBOLS]]
    )

    state.ticker_cache = new_ticker_cache
    state.leverage_map = new_lev_map
    state.contract_size_map = new_csize_map
    state.asset_type_map = new_atype_map
    state.active_symbols = selected
    state.ticker_updated_at = (datetime.now(UTC) + timedelta(seconds=5)).replace(second=0, microsecond=0)

    return selected


# =========================
# WEBSOCKET SHARD POOL & 5M OHLCV WATCHER
# =========================
class WsShardPool:
    def __init__(self, ex_rest: ccxtpro.mexc) -> None:
        self.ex_rest = ex_rest
        self.clients: list[ccxtpro.mexc | None] = []
        self.counts: list[int] = []
        self.locks: list[asyncio.Lock] = []
        self.sub_locks: list[asyncio.Lock] = []
        self.next_sub_at: list[float] = []
        self.last_msg_at: list[float] = []
        self.last_warn: list[float] = []
        self.created_at: list[float] = []
        self.stale_subs: list[int] = []

    def _new_client(self) -> ccxtpro.mexc:
        return _create_mexc_client(self.ex_rest.markets)

    def assign(self) -> int:
        now = time.time()
        for idx, count in enumerate(self.counts):
            if count < WS_SHARD_SIZE:
                if self.clients[idx] is None:
                    self.clients[idx] = self._new_client()
                    self.created_at[idx] = now
                    self.last_msg_at[idx] = now
                    self.stale_subs[idx] = 0
                self.counts[idx] += 1
                return idx
        self.clients.append(self._new_client())
        self.counts.append(1)
        self.locks.append(asyncio.Lock())
        self.sub_locks.append(asyncio.Lock())
        self.next_sub_at.append(0.0)
        self.last_msg_at.append(now)
        self.last_warn.append(0.0)
        self.created_at.append(now)
        self.stale_subs.append(0)
        return len(self.clients) - 1

    def release(self, idx: int) -> None:
        if 0 <= idx < len(self.counts):
            self.counts[idx] = max(0, self.counts[idx] - 1)
            self.stale_subs[idx] += 1

    def get(self, idx: int) -> ccxtpro.mexc | None:
        return self.clients[idx]

    def mark_alive(self, idx: int) -> None:
        if 0 <= idx < len(self.last_msg_at):
            self.last_msg_at[idx] = time.time()

    def is_stale(self, idx: int) -> bool:
        if 0 <= idx < len(self.counts) and self.counts[idx] > 0:
            return (time.time() - self.last_msg_at[idx]) > WS_SHARD_IDLE_TIMEOUT
        return False

    async def throttle_subscribe(self, idx: int, spacing: float = 0.15) -> None:
        """Megakadályozza a burst sub.kline floodot shard-reset után."""
        if not (0 <= idx < len(self.sub_locks)):
            return
        async with self.sub_locks[idx]:
            now = time.monotonic()
            wait = self.next_sub_at[idx] - now
            if wait > 0:
                await asyncio.sleep(wait)
            self.next_sub_at[idx] = time.monotonic() + spacing

    def active_shard_count(self) -> int:
        return sum(1 for c in self.clients if c is not None)

    def should_warn(self, idx: int) -> bool:
        now = time.time()
        if now - self.last_warn[idx] >= WS_WARN_WINDOW:
            self.last_warn[idx] = now
            return True
        return False

    async def reset(self, idx: int, failed_client: ccxtpro.mexc | None, reason: str = "dead client") -> None:
        async with self.locks[idx]:
            if self.clients[idx] is not failed_client:
                return
            log.warning(f"[WS SHARD {idx}] Resetting WebSocket client ({reason})...")
            if failed_client is not None:
                try:
                    failed_client.ohlcvs.clear()
                    await failed_client.close()
                except Exception:
                    pass
            now = time.time()
            if self.counts[idx] > 0:
                self.clients[idx] = self._new_client()
                self.created_at[idx] = now
                self.last_msg_at[idx] = now
                self.next_sub_at[idx] = 0.0
                self.stale_subs[idx] = 0
                await asyncio.sleep(1.0)
            else:
                self.clients[idx] = None
                self.stale_subs[idx] = 0

    async def prune_and_recycle(self) -> int:
        now = time.time()
        recycled = 0
        for idx, client in enumerate(self.clients):
            if client is None:
                continue
            if self.counts[idx] == 0:
                await self.reset(idx, client, reason="empty shard")
                recycled += 1
            elif self.is_stale(idx):
                await self.reset(idx, client, reason=f"idle={int(now - self.last_msg_at[idx])}s")
                recycled += 1
            elif (now - self.created_at[idx]) >= WS_SHARD_MAX_AGE or self.stale_subs[idx] >= WS_SHARD_MAX_STALE:
                await self.reset(idx, client, reason=f"age={int(now - self.created_at[idx])}s, stale={self.stale_subs[idx]}")
                recycled += 1
        return recycled

    async def close_all(self) -> None:
        await asyncio.gather(*(c.close() for c in self.clients if c is not None), return_exceptions=True)


async def watch_ohlcv_symbol(shard_pool: WsShardPool, shard_idx: int, symbol: str,
                             ex_rest: ccxtpro.mexc, start_delay: float = 0.0) -> None:
    if start_delay > 0:
        await asyncio.sleep(start_delay)

    ws_symbol = to_linear(symbol)
    fails = 0
    timeouts = 0
    needs_backfill = len(state.ohlcv.get(symbol, {})) < 14
    need_sub_throttle = True

    while True:
        if needs_backfill:
            needs_backfill = not await backfill_symbol(ex_rest, symbol)

        exchange = shard_pool.get(shard_idx)
        if exchange is None:
            need_sub_throttle = True
            await asyncio.sleep(0.5)
            continue

        try:
            if need_sub_throttle:
                await shard_pool.throttle_subscribe(shard_idx)
                need_sub_throttle = False

            ohlcv = await asyncio.wait_for(
                exchange.watch_ohlcv(ws_symbol, timeframe=TIMEFRAME, limit=2),
                timeout=WS_SYMBOL_TIMEOUT,
            )
            if ohlcv:
                _merge_bars(symbol, ohlcv[-2:])
                shard_pool.mark_alive(shard_idx)
                fails = 0
                timeouts = 0
        except asyncio.CancelledError:
            break
        except asyncio.TimeoutError:
            timeouts += 1
            needs_backfill = True
            if shard_pool.is_stale(shard_idx) or timeouts >= 2:
                await shard_pool.reset(shard_idx, exchange, reason=f"timeout #{timeouts} ({symbol})")
                timeouts = 0
                need_sub_throttle = True
            await asyncio.sleep(random.uniform(0.2, 1.0))
        except NetworkError as e:
            fails += 1
            needs_backfill = True
            need_sub_throttle = True
            err_txt = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
            if shard_pool.should_warn(shard_idx):
                log.warning(f"[WS SHARD {shard_idx}] {symbol} network error #{fails} ({err_txt}) — retrying")

            delay = min(2 ** fails, WS_MAX_BACKOFF) + random.uniform(0, 1)
            if fails >= WS_RESET_AFTER_FAILS:
                await shard_pool.reset(shard_idx, exchange)
                fails = 0
            await asyncio.sleep(delay)
        except Exception as e:
            needs_backfill = True
            need_sub_throttle = True
            err_txt = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
            log.warning(f"[WS] {symbol} error ({err_txt}) — reconnecting")
            await shard_pool.reset(shard_idx, exchange)
            await asyncio.sleep(random.uniform(0.3, 2.5))


# =========================
# UNIVERSE & TICKER LOOP
# =========================
async def ticker_and_universe_loop(ex_rest: ccxtpro.mexc) -> None:
    shard_pool = WsShardPool(ex_rest)
    watcher_tasks: dict[str, tuple[asyncio.Task, int]] = {}
    last_market_reload = time.time()

    try:
        while True:
            now = time.time()
            need_reload = (now - last_market_reload) >= UNIVERSE_INTERVAL
            sleep_for = TICKER_INTERVAL
            try:
                selected = await refresh_tickers_and_universe(ex_rest, reload_markets=need_reload)
                if need_reload:
                    last_market_reload = now
                    for cl in shard_pool.clients:
                        if cl is not None:
                            cl.set_markets(ex_rest.markets)

                selected_set = set(selected)
                current_set = set(watcher_tasks.keys())

                removed = current_set - selected_set
                removed_tasks = []
                removed_info = []
                for sym in removed:
                    task, shard_idx = watcher_tasks.pop(sym)
                    task.cancel()
                    shard_pool.release(shard_idx)
                    state.ohlcv.pop(sym, None)
                    state.flushed_bars.pop(sym, None)
                    removed_tasks.append(task)
                    removed_info.append((sym, shard_idx))

                if removed_tasks:
                    await asyncio.gather(*removed_tasks, return_exceptions=True)
                    for sym, shard_idx in removed_info:
                        cl = shard_pool.get(shard_idx)
                        if cl is not None:
                            cl.ohlcvs.pop(to_linear(sym), None)

                added = [s for s in selected if s not in watcher_tasks]
                for i, sym in enumerate(added):
                    shard_idx = shard_pool.assign()
                    delay = i * 0.05
                    t = asyncio.create_task(
                        watch_ohlcv_symbol(shard_pool, shard_idx, sym, ex_rest, start_delay=delay),
                        name=f"ws-mexc-{sym}",
                    )
                    watcher_tasks[sym] = (t, shard_idx)

                recycled = await shard_pool.prune_and_recycle()
                _trim_memory()

                crypto_cnt = sum(1 for s in selected if state.asset_type_map.get(s) == "crypto")
                tradfi_cnt = len(selected) - crypto_cnt
                cached = sum(
                    len(c)
                    for cl in shard_pool.clients
                    if cl is not None
                    for tfs in cl.ohlcvs.values()
                    for c in tfs.values()
                )
                log.info("")
                log.info("----- MEXC Bot Cycle (5m) ----- (ccxt cached bars: %d)", cached)
                log.info(
                    f"[TICKER/UNIVERSE] Active: {len(watcher_tasks)} pairs (crypto: {crypto_cnt}, tradfi: {tradfi_cnt}) | "
                    f"+{len(added)} / -{len(removed)} | WS shards: {shard_pool.active_shard_count()} (recycled: {recycled})"
                )
            except Exception as e:
                sleep_for = TICKER_RETRY_INTERVAL
                log.warning(f"[TICKER/UNIVERSE] refresh failed: {type(e).__name__}: {e} — retry in {sleep_for}s")

            delay = sleep_for - (time.time() % sleep_for)
            if delay < 1.0:
                delay += sleep_for
            log.debug("[TICKER/UNIVERSE] Next cycle in %.1f seconds.", delay)
            await asyncio.sleep(delay)
    finally:
        remaining_tasks = [task for task, _ in watcher_tasks.values()]
        for task in remaining_tasks:
            task.cancel()
        if remaining_tasks:
            await asyncio.gather(*remaining_tasks, return_exceptions=True)
        await shard_pool.close_all()
        log.info("[WS] All watchers stopped. WebSocket clients closed.")


# =========================
# PUSH ALERTS
# =========================
_alert_eval_in_flight = False
def _push_alert_evaluation() -> None:
    global _alert_eval_in_flight
    if not ALERT_EVAL_URL or _alert_eval_in_flight:
        return
    _alert_eval_in_flight = True
    try:
        req = urllib.request.Request(ALERT_EVAL_URL, data=json.dumps({}).encode("utf-8"), headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=10) as resp:
            res = json.loads(resp.read().decode("utf-8"))
            if res.get("triggered", 0) > 0:
                log.info(f"[ALERT] Triggered {res['triggered']} signal(s) out of {res.get('evaluated', 0)}")
    except Exception as e:
        log.warning(f"[ALERT] Evaluation push failed: {type(e).__name__}: {e}")
    finally:
        _alert_eval_in_flight = False


# =========================
# DLT BOOTSTRAP + FAST SQL UPSERT
# =========================
# =========================
# DLT BOOTSTRAP + FAST SQL UPSERT
# =========================
UPSERT_CHUNK_SIZE = 500  # 500 * 20 = 10 000 paraméter (< 65 535 PG limit)

CANDLE_COLS = (
    "symbol", "asset_type", "timestamp", "open", "high", "low", "close", "volume",
    "bid", "ask", "bid1_size", "ask1_size", "vwap", "turnover24h", "price24hpcnt",
    "funding", "max_leverage", "contract_size", "_dlt_load_id", "_dlt_id",
)
CANDLE_UPDATE_COLS = tuple(c for c in CANDLE_COLS if c not in ("symbol", "timestamp"))

SNAPSHOT_COLS = (
    "symbol", "timestamp", "open_interest", "open_interest_usdt",
    "funding", "last_price", "mark_price", "_dlt_load_id", "_dlt_id",
)
SNAPSHOT_UPDATE_COLS = tuple(c for c in SNAPSHOT_COLS if c not in ("symbol", "timestamp"))


def _drop_stale_packages(pipeline) -> None:
    if hasattr(pipeline, "abort_packages"):
        pipeline.abort_packages()
    elif hasattr(pipeline, "drop_pending_packages"):
        pipeline.drop_pending_packages()


def _is_already_completed_error(exc: BaseException) -> bool:
    cur: BaseException | None = exc
    seen: set[int] = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if (LoadPackageAlreadyCompleted and isinstance(cur, LoadPackageAlreadyCompleted)) or type(cur).__name__ == "LoadPackageAlreadyCompleted":
            return True
        cur = cur.__cause__ or cur.__context__
    return "LoadPackageAlreadyCompleted" in str(exc)


def run_dlt_pipeline(pipeline, data, **run_kwargs):
    try:
        return pipeline.run(data, **run_kwargs)
    except Exception as exc:
        if _is_already_completed_error(exc):
            log.warning("[DB] Stale dlt load package detected — aborting pending packages and retrying...")
            _drop_stale_packages(pipeline)
            return pipeline.run(data, **run_kwargs)
        raise


def _ensure_unique_index(pipeline, table_name: str, index_name: str) -> None:
    """Biztosítja az ON CONFLICT (symbol, timestamp) működéséhez szükséges egyedi indexet."""
    with pipeline.sql_client() as client:
        qualified = client.make_qualified_table_name(table_name)
        client.execute_sql(
            f"DELETE FROM {qualified} a USING {qualified} b "
            f"WHERE a.ctid < b.ctid AND a.symbol = b.symbol AND a.timestamp = b.timestamp"
        )
        client.execute_sql(
            f"CREATE UNIQUE INDEX IF NOT EXISTS {index_name} ON {qualified} (symbol, timestamp)"
        )


def _fast_sql_upsert(pipeline, table_name: str, rows: list[dict], cols: tuple[str, ...], update_cols: tuple[str, ...]) -> None:
    """Közvetlen bulk INSERT ... ON CONFLICT DO UPDATE (elkerüli a 15 mp-es dlt staging/normalizer memória-szivárgást)."""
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
                f"INSERT INTO {qualified} ({cols_sql}) "
                f"VALUES {values_sql} "
                f"ON CONFLICT (symbol, timestamp) DO UPDATE SET {update_sql}"
            )
            client.execute_sql(sql, *params)


async def db_writer_loop(pipeline) -> None:
    while True:
        await asyncio.sleep(POLL_INTERVAL)
        now = time.time()
        now_utc = datetime.now(UTC)

        try:
            records = []
            pending_marks: list[tuple[str, int, tuple]] = []

            for sym in list(state.active_symbols):
                bars_map = state.ohlcv.get(sym)
                if not bars_map:
                    continue

                ticker = state.ticker_cache.get(sym) or {}
                info = ticker.get("info") or {}
                a_type = state.asset_type_map.get(sym, "crypto")
                sym_flushed = state.flushed_bars.setdefault(sym, {})

                sorted_ts = sorted(bars_map.keys())
                latest_ts = sorted_ts[-1]

                for ts_ms in sorted_ts:
                    bar = bars_map[ts_ms]
                    bar_sig = (bar[1], bar[2], bar[3], bar[4], bar[5])
                    if ts_ms != latest_ts and sym_flushed.get(ts_ms) == bar_sig:
                        continue

                    pending_marks.append((sym, ts_ms, bar_sig))
                    records.append({
                        "symbol":        sym,
                        "asset_type":    a_type,
                        "timestamp":     datetime.fromtimestamp(ts_ms / 1000, tz=UTC),
                        "open":          _safe_float(bar[1]),
                        "high":          _safe_float(bar[2]),
                        "low":           _safe_float(bar[3]),
                        "close":         _safe_float(bar[4]),
                        "volume":        _safe_float(bar[5]),
                        "bid":           _safe_float(ticker.get("bid") or info.get("bid1")),
                        "ask":           _safe_float(ticker.get("ask") or info.get("ask1")),
                        "bid1_size":     _safe_float(ticker.get("bidVolume")),
                        "ask1_size":     _safe_float(ticker.get("askVolume")),
                        "vwap":          _safe_float(ticker.get("vwap"), default=None),
                        "turnover24h":   _safe_float(ticker.get("quoteVolume") or info.get("amount24")),
                        "price24hpcnt":  _safe_float(info.get("riseFallRate")),
                        "funding":       _safe_float(info.get("fundingRate")),
                        "max_leverage":  state.leverage_map.get(sym),
                        "contract_size": state.contract_size_map.get(sym),
                    })

            if records:
                async with state.pipeline_lock:
                    if not state.candles_schema_ready:
                        await asyncio.to_thread(
                            run_dlt_pipeline,
                            pipeline,
                            records,
                            table_name="mexc_candles",
                            write_disposition="merge",
                            primary_key=["symbol", "timestamp"],
                        )
                        await asyncio.to_thread(_ensure_unique_index, pipeline, "mexc_candles", "uq_mexc_candles_sym_ts")
                        state.candles_schema_ready = True
                        _trim_memory()
                    else:
                        try:
                            await asyncio.to_thread(
                                _fast_sql_upsert,
                                pipeline,
                                "mexc_candles",
                                records,
                                CANDLE_COLS,
                                CANDLE_UPDATE_COLS,
                            )
                        except Exception:
                            state.candles_schema_ready = False
                            raise

                for sym, ts_ms, bar_sig in pending_marks:
                    f_map = state.flushed_bars.setdefault(sym, {})
                    f_map[ts_ms] = bar_sig
                    if len(f_map) > KEEP_BARS + 2:
                        for old_ts in sorted(f_map.keys())[:-(KEEP_BARS + 2)]:
                            del f_map[old_ts]

                asyncio.create_task(asyncio.to_thread(_push_alert_evaluation))

        except Exception as e:
            log.error(f"[DB] Upsert failed: {type(e).__name__}: {e}")

        snap_ts = state.ticker_updated_at
        if snap_ts and snap_ts != state.last_snapshot_ts:
            try:
                snapshots = []
                for sym in list(state.active_symbols):
                    t = state.ticker_cache.get(sym) or {}
                    info = t.get("info") or {}
                    hold = _safe_float(info.get("holdVol"), default=None)
                    last = _safe_float(t.get("last") or info.get("lastPrice"), default=None)
                    mark = _safe_float(info.get("fairPrice"), default=None)
                    csize = state.contract_size_map.get(sym, 1.0)
                    ref_px = mark or last

                    snapshots.append({
                        "symbol": sym,
                        "timestamp": snap_ts,
                        "open_interest": hold,
                        "open_interest_usdt": (hold * csize * ref_px) if (hold is not None and ref_px is not None) else None,
                        "funding": _safe_float(info.get("fundingRate"), default=None),
                        "last_price": last,
                        "mark_price": mark,
                    })

                if snapshots:
                    async with state.pipeline_lock:
                        if not state.snapshots_schema_ready:
                            await asyncio.to_thread(
                                run_dlt_pipeline,
                                pipeline,
                                snapshots,
                                table_name="mexc_snapshots",
                                write_disposition="merge",
                                primary_key=["symbol", "timestamp"],
                            )
                            await asyncio.to_thread(_ensure_unique_index, pipeline, "mexc_snapshots", "uq_mexc_snapshots_sym_ts")
                            state.snapshots_schema_ready = True
                            _trim_memory()
                        else:
                            try:
                                await asyncio.to_thread(
                                    _fast_sql_upsert,
                                    pipeline,
                                    "mexc_snapshots",
                                    snapshots,
                                    SNAPSHOT_COLS,
                                    SNAPSHOT_UPDATE_COLS,
                                )
                            except Exception:
                                state.snapshots_schema_ready = False
                                raise

                    state.last_snapshot_ts = snap_ts
                    log.debug(f"[DB] Upserted {len(snapshots)} snapshot rows")
            except Exception as e:
                log.error(f"[DB] Snapshot upsert failed: {type(e).__name__}: {e}")

        if now - state.last_cleanup >= 3600:
            threshold = now_utc - timedelta(hours=CLEANUP_HOURS)
            try:
                async with state.pipeline_lock:
                    def _cleanup():
                        with pipeline.sql_client() as client:
                            t_candles = client.make_qualified_table_name("mexc_candles")
                            client.execute_sql(f"CREATE INDEX IF NOT EXISTS idx_mexc_candles_ts ON {t_candles} (timestamp)")
                            client.execute_sql(f"DELETE FROM {t_candles} WHERE timestamp < %s", threshold)
                            t_snaps = client.make_qualified_table_name("mexc_snapshots")
                            client.execute_sql(f"CREATE INDEX IF NOT EXISTS idx_mexc_snapshots_ts ON {t_snaps} (timestamp)")
                            client.execute_sql(f"DELETE FROM {t_snaps} WHERE timestamp < %s", threshold)

                    await asyncio.to_thread(_cleanup)
                log.info(f"[CLEANUP] Removed mexc_candles older than {CLEANUP_HOURS}h")
                _trim_memory()
            except Exception as e:
                log.error(f"[CLEANUP] Failed: {type(e).__name__}: {e}")
            state.last_cleanup = now


# =========================
# MAIN (egy futás) + SUPERVISOR
# =========================
async def main() -> None:
    ex_rest = _create_mexc_client()

    pipeline = dlt.pipeline(
        pipeline_name="crypto_candles_mexc",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name="bronze",
    )
    logging.getLogger("dlt").setLevel(logging.WARNING)
    try:
        _drop_stale_packages(pipeline)
    except Exception as e:
        log.warning(f"[DB] Initial pending package cleanup skipped: {type(e).__name__}: {e}")

    tasks = [
        asyncio.create_task(ticker_and_universe_loop(ex_rest), name="mexc-universe-ticker"),
        asyncio.create_task(db_writer_loop(pipeline), name="mexc-db-writer"),
    ]

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        log.info("Shutdown signal received.")
        raise
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(ex_rest.close(), return_exceptions=True)
        log.info("All MEXC connections closed.")


async def run_forever() -> None:
    backoff = 5
    while True:
        started = time.time()
        try:
            await main()
            return
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if time.time() - started > 600:
                backoff = 5
            log.error(f"[SUPERVISOR] main() crashed: {type(e).__name__}: {e} — restart in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 120)
            state.ohlcv.clear()
            state.flushed_bars.clear()


if __name__ == "__main__":
    try:
        asyncio.run(run_forever())
    except KeyboardInterrupt:
        log.info("Bye.")
