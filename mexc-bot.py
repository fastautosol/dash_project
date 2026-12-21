# 2026.12.21 19.00  — MEXC Linear (USDT-M Swap) 2-Client WS Bot + Embedded SHA50 Alert Engine
import os
os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
os.environ.setdefault("MALLOC_ARENA_MAX", "2")

import asyncio
import ctypes
import gc
import logging
import math
import random
import resource
import signal
import time
import uuid
import threading
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import aiohttp
import ccxt.pro as ccxtpro
import psycopg
from ccxt.base.errors import NetworkError
from psycopg import errors as pg_errors
from psycopg_pool import ConnectionPool

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
log = logging.getLogger("mexc_bot")

# =========================
# CONFIGURATION & FIXED LISTS
# =========================
PG_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
PG_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
PG_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
PG_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))
DB_URL  = os.getenv("DB_URL") or f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

DATASET_NAME       = "bronze"
CANDLES_TABLE      = "mexc_candles"
SNAPSHOTS_TABLE    = "mexc_snapshots"
ALERTS_TABLE       = "mexc_alerts"
CANDLES_QT         = f"{DATASET_NAME}.{CANDLES_TABLE}"
SNAPSHOTS_QT       = f"{DATASET_NAME}.{SNAPSHOTS_TABLE}"
ALERTS_QT          = f"{DATASET_NAME}.{ALERTS_TABLE}"
CANDLES_UQ_IDX     = "idx_mexc_candles_sym_ts"
CANDLES_TS_IDX     = "idx_mexc_candles_ts"
SNAPSHOTS_UQ_IDX   = "idx_mexc_snapshots_sym_ts"
SNAPSHOTS_TS_IDX   = "idx_mexc_snapshots_ts"

# Alert Engine (mexc_alert.py kompatibilis env változók)
N8N_ALERT_WEBHOOK_URL  = os.getenv("N8N_ALERT_WEBHOOK_URL", "https://n8n.fastautosol.com/webhook/mexc-alert").strip()
ALERT_MIN_BUFFER_PCT   = float(os.getenv("ALERT_MIN_BUFFER_PCT", "0.0015"))     # 0.15% min elszakadás
ALERT_ATR_MULT         = float(os.getenv("ALERT_ATR_MULT", "0.35"))             # 0.35 * ATR(14)
ALERT_MIN_VOL_RATIO    = float(os.getenv("ALERT_MIN_VOL_RATIO", "1.5"))         # min 1.5x 1h átlagvolumen
ALERT_MAX_SPREAD_BPS   = float(os.getenv("ALERT_MAX_SPREAD_BPS", "10.0"))       # max 10.0 bps spread
ALERT_MIN_TURNOVER_24H = float(os.getenv("ALERT_MIN_TURNOVER_24H", "1500000"))  # min $1.5M 24h forgalom
ALERT_COOLDOWN_SEC     = int(os.getenv("ALERT_COOLDOWN_SEC", "1800"))           # 30 perc cooldown
ALERT_FETCH_HOURS      = int(os.getenv("ALERT_FETCH_HOURS", "25"))              # warmup ablak (DB: max 60h)
ALERT_RETENTION_DAYS   = int(os.getenv("ALERT_RETENTION_DAYS", "30"))           # 30 napos retention
ALERT_SHA_LEN          = int(os.getenv("ALERT_SHA_LEN", "50"))                  # SHA50 periódus

try:
    TZ_BUDAPEST = ZoneInfo("Europe/Budapest")
except Exception:
    log.warning("[ALERT] Europe/Budapest tzdata not found; falling back to UTC")
    TZ_BUDAPEST = UTC

CRYPTO_SYMBOLS: list[str] = [
    "BTC/USDT", "HOME/USDT", "FRAX/USDT", "FILECOIN/USDT", "ZKSYNC/USDT", "PI/USDT", "TAKE/USDT", "SKYAI/USDT", "AVNT/USDT", "SYRUP/USDT",
    "BR/USDT", "BIO/USDT", "AIN/USDT", "LISTA/USDT", "AGT/USDT", "MONAD/USDT", "MANTRA/USDT", "RAY/USDT", "SKY/USDT", "NMR/USDT",
    "MARSCOIN/USDT", "PENGU/USDT", "ZEN/USDT", "AIOT/USDT", "AIA/USDT", "BEAMX/USDT",
]

STOCK_SYMBOLS: list[str] = [
    "XAU/USDT", "SILVER/USDT", "USOIL/USDT", "UKOIL/USDT", "SKHYNIXSTOCK/USDT",
    "SNDKSTOCK/USDT", "MUSTOCK/USDT", "MSTRSTOCK/USDT", "US30/USDT", "CRWVSTOCK/USDT",
    "SAMSUNGSTOCK/USDT", "SPCXSTOCK/USDT", "NBISSTOCK/USDT", "DELLSTOCK/USDT",
    "COSTSTOCK/USDT", "ASMLSTOCK/USDT", "LLYSTOCK/USDT", "SPX500/USDT",
    "NAS100/USDT", "ANTHROPIC/USDT", "MRVLSTOCK/USDT", "TSMSTOCK/USDT", "GESTOCK/USDT", "QQQSTOCK/USDT",
]

TIMEFRAME               = "5m"
TF_SECONDS              = 300
CANDLE_MINUTES          = TF_SECONDS // 60

CRYPTO_UPSERT_INTERVAL  = 30
CRYPTO_UPSERT_OFFSET    = 5         # :05, :35
STOCK_UPSERT_INTERVAL   = 60
STOCK_UPSERT_OFFSET     = 15
TICKER_INTERVAL         = 150
TICKER_OFFSET           = 25        # :25
SNAPSHOT_INTERVAL       = 300
CLEANUP_HOURS           = 60
KEEP_BARS               = 20
MEM_DIAG_INTERVAL       = 300

CRYPTO_IDLE_TIMEOUT     = 75
STOCK_IDLE_TIMEOUT      = None
WS_MAX_AGE              = 14400
WS_STOCK_MAX_AGE_OFFSET = 600
SUB_SPACING_SEC         = 0.25
REST_TIMEOUT_MS         = 30_000
REST_RETRIES            = 3
REST_RETRY_BASE         = 1.5
WS_CRYPTO_TIMEOUT       = 120
WS_STOCK_TIMEOUT        = 900
WS_RESET_AFTER_FAILS    = 3
WS_MAX_BACKOFF          = 15
BACKFILL_CONCURRENCY    = 3
UPSERT_CHUNK_SIZE       = 500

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

ALERT_COLS = (
    "uid", "created_at", "event", "symbol", "side", "timeframe", "bar_time",
    "time_cet", "close", "sha_level", "buffer", "atr14", "vol_ratio",
    "spread_bps", "turnover24h", "webhook_ok", "webhook_info", "message",
)


def _trim_memory() -> None:
    gc.collect()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def _next_aligned_delay(interval_sec: int, offset_sec: int = 0) -> float:
    shifted = (time.time() - offset_sec) % interval_sec
    delay = interval_sec - shifted
    if delay < 0.5:
        delay += interval_sec
    return delay


def to_linear(symbol: str) -> str:
    return symbol if ":USDT" in symbol else f"{symbol}:USDT"


def _safe_float(value, default: float | None = 0.0) -> float | None:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def _to_finite_float(value) -> float | None:
    if value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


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
# PERSISTENT PSYCOPG v3 CLIENT & LAZY DLT BOOTSTRAP
# =========================
class PersistentDB:
    def __init__(self, db_url: str, min_size: int = 1, max_size: int = 2) -> None:
        self.db_url = db_url
        self._pool = ConnectionPool(
            conninfo=db_url,
            min_size=min_size,
            max_size=max_size,
            num_workers=1,
            timeout=15.0,
            max_idle=300.0,
            max_lifetime=3600.0,
            check=ConnectionPool.check_connection,
            open=True,
            kwargs={
                "autocommit": True,
                "connect_timeout": 10,
                "prepare_threshold": None,
            },
        )

    def close(self) -> None:
        self._pool.close(timeout=5.0)

    def execute(self, sql: str, params: tuple | list | None = None) -> None:
        for attempt in range(2):
            try:
                with self._pool.connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute(sql, params) if params is not None else cur.execute(sql)
                return
            except (psycopg.OperationalError, psycopg.InterfaceError):
                if attempt == 1:
                    raise

    def execute_many(self, sql: str, params_seq: list[tuple]) -> None:
        if not params_seq:
            return
        for attempt in range(2):
            try:
                with self._pool.connection() as conn:
                    with conn.cursor() as cur:
                        cur.executemany(sql, params_seq)
                return
            except (psycopg.OperationalError, psycopg.InterfaceError):
                if attempt == 1:
                    raise

    def fetchall(self, sql: str, params: tuple | list | None = None) -> list[tuple]:
        for attempt in range(2):
            try:
                with self._pool.connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute(sql, params) if params is not None else cur.execute(sql)
                        return cur.fetchall()
            except (psycopg.OperationalError, psycopg.InterfaceError):
                if attempt == 1:
                    raise
        return []

    def table_exists(self, qualified_table: str) -> bool:
        rows = self.fetchall("SELECT to_regclass(%s) IS NOT NULL", (qualified_table,))
        return bool(rows and rows[0][0])

    def ensure_indexes(self, schema: str, table: str, uq_index: str, ts_index: str) -> None:
        qt = f"{schema}.{table}"
        has_uq = self.fetchall(
            "SELECT 1 FROM pg_indexes WHERE schemaname = %s AND tablename = %s AND indexname = %s",
            (schema, table, uq_index),
        )
        if not has_uq:
            self.execute(
                f"DELETE FROM {qt} a USING {qt} b "
                f"WHERE a.ctid < b.ctid AND a.symbol = b.symbol AND a.timestamp = b.timestamp"
            )
            self.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS {uq_index} ON {qt} (symbol, timestamp)")
        self.execute(f"CREATE INDEX IF NOT EXISTS {ts_index} ON {qt} (timestamp)")

    def upsert_rows(
        self,
        qualified_table: str,
        rows: list[dict],
        cols: tuple[str, ...],
        update_cols: tuple[str, ...],
        chunk_size: int = UPSERT_CHUNK_SIZE,
        load_id_prefix: str = "fast",
    ) -> None:
        if not rows:
            return
        load_id = f"{load_id_prefix}_{int(time.time())}"
        row_ph = "(" + ", ".join(["%s"] * len(cols)) + ")"
        cols_sql = ", ".join(cols)
        update_sql = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)

        for i in range(0, len(rows), chunk_size):
            chunk = rows[i : i + chunk_size]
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
                f"INSERT INTO {qualified_table} ({cols_sql}) VALUES {values_sql} "
                f"ON CONFLICT (symbol, timestamp) DO UPDATE SET {update_sql}"
            )
            for attempt in range(2):
                try:
                    with self._pool.connection() as conn:
                        with conn.cursor() as cur:
                            cur.execute(sql, params)
                    break
                except (psycopg.OperationalError, psycopg.InterfaceError):
                    if attempt == 1:
                        raise


def bootstrap_table_with_dlt(
    db: PersistentDB,
    table_name: str,
    uq_index: str,
    ts_index: str,
    records: list[dict],
) -> bool:
    """True, ha a dlt beszúrta a sorokat; False, ha a tábla már létezett."""
    qualified = f"{DATASET_NAME}.{table_name}"
    if db.table_exists(qualified):
        db.ensure_indexes(DATASET_NAME, table_name, uq_index, ts_index)
        return False

    import dlt
    try:
        from dlt.common.storages.exceptions import LoadPackageAlreadyCompleted
    except ImportError:
        LoadPackageAlreadyCompleted = ()

    logging.getLogger("dlt").setLevel(logging.WARNING)
    pipeline = dlt.pipeline(
        pipeline_name="mexc_bot",
        destination=dlt.destinations.postgres(db.db_url),
        dataset_name=DATASET_NAME,
    )
    try:
        if hasattr(pipeline, "abort_packages"):
            pipeline.abort_packages()
        elif hasattr(pipeline, "drop_pending_packages"):
            pipeline.drop_pending_packages()
        try:
            pipeline.run(records, table_name=table_name, write_disposition="append")
        except Exception as exc:
            is_stale = (
                (LoadPackageAlreadyCompleted and isinstance(exc, LoadPackageAlreadyCompleted))
                or "LoadPackageAlreadyCompleted" in str(exc)
            )
            if is_stale:
                if hasattr(pipeline, "abort_packages"):
                    pipeline.abort_packages()
                elif hasattr(pipeline, "drop_pending_packages"):
                    pipeline.drop_pending_packages()
                pipeline.run(records, table_name=table_name, write_disposition="append")
            else:
                raise
    finally:
        del pipeline

    db.ensure_indexes(DATASET_NAME, table_name, uq_index, ts_index)
    _trim_memory()
    return True


# =========================
# SHARED STATE & SLIM TICKER
# =========================
@dataclass(slots=True)
class TickerSnapshot:
    bid: float | None
    ask: float | None
    vwap: float | None
    turnover24h: float
    price24hpcnt: float
    funding: float | None
    last_price: float | None
    mark_price: float | None
    oi: float | None


def _to_ticker_snapshot(t: dict) -> TickerSnapshot:
    info = t.get("info") or {}
    pct_24h = _safe_float(t.get("percentage"), None)
    if pct_24h is None:
        raw_rate = _safe_float(info.get("riseFallRate"), 0.0) or 0.0
        pct_24h = raw_rate * 100.0
    return TickerSnapshot(
        bid=_safe_float(t.get("bid") or info.get("bid1"), None),
        ask=_safe_float(t.get("ask") or info.get("ask1"), None),
        vwap=_safe_float(t.get("vwap"), None),
        turnover24h=_safe_float(t.get("quoteVolume") or info.get("amount24"), 0.0) or 0.0,
        price24hpcnt=pct_24h,
        funding=_safe_float(info.get("fundingRate"), None),
        last_price=_safe_float(t.get("last") or info.get("lastPrice"), None),
        mark_price=_safe_float(info.get("fairPrice"), None),
        oi=_safe_float(info.get("holdVol"), None),
    )


class MarketState:
    def __init__(self) -> None:
        self.ohlcv: dict[str, dict[int, list]] = {}
        self.flushed_bars: dict[str, dict[int, tuple]] = {}
        self.ticker_cache: dict[str, TickerSnapshot] = {}
        self.leverage_map: dict[str, int] = {}
        self.contract_size_map: dict[str, float] = {}
        self.asset_type_map: dict[str, str] = {}
        self.crypto_active: list[str] = []
        self.stock_active: list[str] = []
        self.last_cleanup: float = time.time()
        self.last_snap_bucket: int = -1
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
            actual = sym.strip()
            if actual not in swap_markets:
                missing.append(actual)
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
    ex_rest.tickers.clear()
    active_all = set(state.crypto_active) | set(state.stock_active)
    updated = 0
    for sym in active_all:
        ticker = raw_tickers.get(to_linear(sym)) or raw_tickers.get(sym)
        if ticker:
            state.ticker_cache[sym] = _to_ticker_snapshot(ticker)
            updated += 1
    del raw_tickers
    #log.info(f"[TICKER] Refreshed 24h metrics & OI for {updated}/{len(active_all)} pairs")


# =========================
# DEDICATED SINGLE-CLIENT WEBSOCKET MANAGER
# =========================
class DedicatedWsClient:
    def __init__(self, ex_rest: ccxtpro.mexc, name: str, idle_timeout: int | None, max_age: int | None = WS_MAX_AGE) -> None:
        self.ex_rest = ex_rest
        self.name = name
        self.idle_timeout = idle_timeout
        self.max_age = max_age
        self.client: ccxtpro.mexc = _create_mexc_client(ex_rest.markets)
        self.created_at: float = time.time()
        self.generation: int = 0
        self.reset_lock = asyncio.Lock()
        self.sub_lock = asyncio.Lock()
        self.ready = asyncio.Event()
        self.ready.set()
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
            self.ready.clear()
            log.warning(f"[WS {self.name}] Resetting WebSocket client ({reason})...")
            try:
                try:
                    await asyncio.wait_for(failed_client.close(), timeout=10.0)
                except Exception:
                    pass
                finally:
                    failed_client.ohlcvs.clear()
                    failed_client.tickers.clear()
                    failed_client.markets = {}
                await asyncio.sleep(1.5)
                self.client = _create_mexc_client(self.ex_rest.markets)
                self.created_at = time.time()
                self.generation += 1
                self.next_sub_at = 0.0
                self.last_msg_at = time.time()
                _trim_memory()
                log.info(f"[WS {self.name}] Reset complete (gen={self.generation})")
                return True
            finally:
                self.ready.set()

    async def watchdog_loop(self) -> None:
        if self.idle_timeout is None and self.max_age is None:
            return
        while True:
            await asyncio.sleep(15)
            now = time.time()
            if self.idle_timeout is not None and (now - self.last_msg_at) > self.idle_timeout:
                await self.reset(self.client, reason=f"idle={int(now - self.last_msg_at)}s > {self.idle_timeout}s")
            elif self.max_age is not None and (now - self.created_at) >= self.max_age:
                await self.reset(self.client, reason=f"age={int(now - self.created_at)}s >= {self.max_age}s")

    async def close(self) -> None:
        try:
            await asyncio.wait_for(self.client.close(), timeout=10.0)
        except Exception:
            pass


async def watch_symbol_loop(
    ws_mgr: DedicatedWsClient,
    symbol: str,
    ex_rest: ccxtpro.mexc,
    stop_event: asyncio.Event,
    ws_timeout: int = WS_CRYPTO_TIMEOUT,
) -> None:
    ws_symbol = to_linear(symbol)
    fails = 0
    needs_backfill = len(state.ohlcv.get(symbol, {})) < KEEP_BARS
    need_sub_throttle = True

    while not stop_event.is_set():
        await ws_mgr.ready.wait()
        if needs_backfill:
            needs_backfill = not await backfill_symbol(ex_rest, symbol)

        await ws_mgr.ready.wait()
        exchange = ws_mgr.client
        try:
            if need_sub_throttle:
                await ws_mgr.throttle_subscribe()
                need_sub_throttle = False

            ohlcv = await asyncio.wait_for(
                exchange.watch_ohlcv(ws_symbol, timeframe=TIMEFRAME, limit=2),
                timeout=ws_timeout,
            )
            if ohlcv:
                if _merge_bars(symbol, ohlcv[-2:]) > 0:
                    ws_mgr.mark_alive()
                    fails = 0
                else:
                    await asyncio.sleep(1.0)
        except asyncio.CancelledError:
            task = asyncio.current_task()
            is_outer_cancel = stop_event.is_set() or (task is not None and task.cancelling() > 0)
            if is_outer_cancel:
                break
            exchange = None
            needs_backfill = True
            need_sub_throttle = True
            if ws_mgr.should_warn():
                log.warning(f"[WS {ws_mgr.name}] Inner CancelledError during reset ({symbol}...) — resuming")
            await asyncio.sleep(random.uniform(0.3, 1.2))
        except asyncio.TimeoutError:
            exchange = None
            needs_backfill = True
            await asyncio.sleep(random.uniform(0.2, 1.0))
        except NetworkError as e:
            old_ex = exchange
            exchange = None
            fails += 1
            needs_backfill = True
            need_sub_throttle = True
            if ws_mgr.should_warn():
                log.warning(f"[WS {ws_mgr.name}] {symbol} network error #{fails} ({type(e).__name__}: {e})")
            if fails >= WS_RESET_AFTER_FAILS:
                await ws_mgr.reset(old_ex, reason=f"network errors ({symbol})")
                fails = 0
            old_ex = None
            await asyncio.sleep(min(2 ** fails, WS_MAX_BACKOFF) + random.uniform(0, 1))
        except Exception as e:
            old_ex = exchange
            exchange = None
            needs_backfill = True
            need_sub_throttle = True
            log.warning(f"[WS {ws_mgr.name}] {symbol} error ({type(e).__name__}: {e}) — reconnecting")
            await ws_mgr.reset(old_ex, reason=f"exception ({symbol})")
            old_ex = None
            await asyncio.sleep(random.uniform(1.0, 2.5))


# =========================
# EMBEDDED SHA50 ALERT ENGINE (mexc_alert.py minta, pure Python + aiohttp)
# =========================
def _fmt_price(val: float | None) -> str:
    if val is None or not math.isfinite(float(val)):
        return "—"
    v = float(val)
    if v >= 1000:
        return f"{v:,.2f}"
    if v >= 1:
        return f"{v:.4f}"
    if v >= 0.01:
        return f"{v:.6f}"
    return f"{v:.8f}".rstrip("0").rstrip(".")


def _fmt_vol(val: float | None) -> str:
    if val is None or not math.isfinite(float(val)) or float(val) <= 0:
        return "—"
    v = float(val)
    if v >= 1_000_000_000:
        return f"${v / 1_000_000_000:.2f}B"
    if v >= 1_000_000:
        return f"${v / 1_000_000:.1f}M"
    return f"${v / 1_000:.0f}K"


def _ema(values: list[float], period: int) -> list[float]:
    alpha = 2.0 / (period + 1.0)
    out = [values[0]]
    prev = values[0]
    for v in values[1:]:
        prev = alpha * v + (1.0 - alpha) * prev
        out.append(prev)
    return out


def _add_smoothed_ha(
    opens: list[float],
    highs: list[float],
    lows: list[float],
    closes: list[float],
    length: int = ALERT_SHA_LEN,
) -> tuple[list[float], list[float]]:
    """Single-smoothed Heikin-Ashi (EMA OHLC -> HA), pontosan mint az exchange_data.py-ban."""
    if not closes:
        return [], []
    eo = _ema(opens, length)
    eh = _ema(highs, length)
    el = _ema(lows, length)
    ec = _ema(closes, length)

    ha_close = [(eo[i] + eh[i] + el[i] + ec[i]) / 4.0 for i in range(len(closes))]
    ha_open = [(eo[0] + ec[0]) / 2.0]
    for i in range(1, len(closes)):
        ha_open.append((ha_open[i - 1] + ha_close[i - 1]) / 2.0)

    return ha_open, ha_close



def _load_recent_alert_cooldowns(db: PersistentDB) -> tuple[bool, list[tuple[str, str, int, float]]]:
    try:
        if not db.table_exists(ALERTS_QT):
            return True, []
        rows = db.fetchall(
            f"""
            SELECT symbol, side, bar_time, EXTRACT(EPOCH FROM (NOW() - created_at)) AS age_sec
            FROM {ALERTS_QT}
            ORDER BY uid DESC
            LIMIT 50
            """
        )
        out: list[tuple[str, str, int, float]] = []
        for sym, side, bar_time, age_sec in rows:
            if sym and side and bar_time is not None:
                out.append((str(sym), str(side), int(bar_time), float(age_sec or 0.0)))
        return True, out
    except Exception as exc:
        log.warning(f"[ALERTS HYDRATE ERROR] {type(exc).__name__}: {exc}")
        return False, []


def _save_alerts_to_pg(db: PersistentDB, alerts: list[dict]) -> None:
    if not alerts:
        return
    try:
        db.execute(f"CREATE SCHEMA IF NOT EXISTS {DATASET_NAME};")
        db.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {ALERTS_QT} (
                uid          BIGINT,
                created_at   TIMESTAMPTZ,
                event        TEXT,
                symbol       TEXT,
                side         TEXT,
                timeframe    TEXT,
                bar_time     BIGINT,
                time_cet     TEXT,
                close        DOUBLE PRECISION,
                sha_level    DOUBLE PRECISION,
                buffer       DOUBLE PRECISION,
                atr14        DOUBLE PRECISION,
                vol_ratio    DOUBLE PRECISION,
                spread_bps   DOUBLE PRECISION,
                turnover24h  DOUBLE PRECISION,
                webhook_ok   BOOLEAN,
                webhook_info TEXT,
                message      TEXT
            );
            """
        )
        db.execute(f"CREATE INDEX IF NOT EXISTS idx_mexc_alerts_created_at ON {ALERTS_QT} (created_at DESC);")
        db.execute(f"CREATE INDEX IF NOT EXISTS idx_mexc_alerts_symbol ON {ALERTS_QT} (symbol, created_at DESC);")

        now_utc = datetime.now(UTC)
        cols_sql = ", ".join(ALERT_COLS)
        ph_sql = ", ".join(["%s"] * len(ALERT_COLS))
        params_seq = [
            tuple(now_utc if c == "created_at" else a.get(c) for c in ALERT_COLS)
            for a in alerts
        ]
        db.execute_many(f"INSERT INTO {ALERTS_QT} ({cols_sql}) VALUES ({ph_sql});", params_seq)
        db.execute(f"DELETE FROM {ALERTS_QT} WHERE created_at < %s;", (now_utc - timedelta(days=ALERT_RETENTION_DAYS),))
    except Exception as exc:
        log.warning(f"[ALERTS SAVE ERROR] {type(exc).__name__}: {exc}")


def _evaluate_sha_breakout_candidates(db: PersistentDB, symbols: list[str]) -> list[dict]:
    if not symbols:
        return []

    cutoff = datetime.now(UTC) - timedelta(hours=ALERT_FETCH_HOURS)
    rows = db.fetchall(
        f"""
        SELECT symbol, timestamp, open, high, low, close, volume, bid, ask, turnover24h
        FROM {CANDLES_QT}
        WHERE asset_type = 'crypto' AND timestamp >= %s AND symbol = ANY(%s)
        ORDER BY symbol, timestamp
        """,
        (cutoff, symbols),
    )
    if not rows:
        return []

    by_sym: dict[str, dict[int, tuple]] = {}
    for sym, ts, o, h, l, c, v, bid, ask, turnover24h in rows:
        if ts is None:
            continue
        ts_utc = ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)
        bar_time = int(ts_utc.timestamp())
        fo, fh, fl, fc, fv = (
            _to_finite_float(o),
            _to_finite_float(h),
            _to_finite_float(l),
            _to_finite_float(c),
            _to_finite_float(v),
        )
        if None in (fo, fh, fl, fc, fv):
            continue
        by_sym.setdefault(sym, {})[bar_time] = (
            fo, fh, fl, fc, fv,
            _to_finite_float(bid),
            _to_finite_float(ask),
            _to_finite_float(turnover24h),
        )

    candidates: list[dict] = []
    alpha_atr = 1.0 / 14.0

    for sym, bars_map in by_sym.items():
        if len(bars_map) < 65:
            continue

        sorted_ts = sorted(bars_map.keys())
        opens: list[float] = []
        highs: list[float] = []
        lows: list[float] = []
        closes: list[float] = []
        volumes: list[float] = []
        for t in sorted_ts:
            b = bars_map[t]
            opens.append(b[0])
            highs.append(b[1])
            lows.append(b[2])
            closes.append(b[3])
            volumes.append(b[4])

        curr_bid, curr_ask, turnover24h = bars_map[sorted_ts[-1]][5:8]
        if turnover24h is None or curr_bid is None or curr_ask is None or (curr_ask + curr_bid) <= 0.0:
            continue

        spread_bps = ((curr_ask - curr_bid) / ((curr_ask + curr_bid) * 0.5)) * 10000.0
        avg_vol_1h = sum(volumes[-13:-1]) / 12.0
        if avg_vol_1h <= 0.0:
            continue
        vol_ratio = volumes[-1] / avg_vol_1h

        if not (math.isfinite(vol_ratio) and math.isfinite(spread_bps)):
            continue

        # 1. Volumen- és mikrostruktúra-szűrő
        if turnover24h < ALERT_MIN_TURNOVER_24H:
            continue
        if not (0.0 <= spread_bps <= ALERT_MAX_SPREAD_BPS):
            continue
        if vol_ratio < ALERT_MIN_VOL_RATIO:
            continue

        sha_open, sha_close = _add_smoothed_ha(opens, highs, lows, closes, ALERT_SHA_LEN)

        # Wilder ATR(14) — Polars ewm_mean(alpha=1/14, adjust=False) megfelelője
        atr = highs[0] - lows[0]
        prev_atr = atr
        for i in range(1, len(closes)):
            prev_atr = atr
            prev_c = closes[i - 1]
            tr = max(highs[i] - lows[i], abs(highs[i] - prev_c), abs(lows[i] - prev_c))
            atr = alpha_atr * tr + (1.0 - alpha_atr) * atr
        curr_atr = atr

        p_close, c_close = closes[-2], closes[-1]
        p_sha_top = max(sha_open[-2], sha_close[-2])
        p_sha_bot = min(sha_open[-2], sha_close[-2])
        c_sha_top = max(sha_open[-1], sha_close[-1])
        c_sha_bot = min(sha_open[-1], sha_close[-1])

        p_buf = max(p_close * ALERT_MIN_BUFFER_PCT, prev_atr * ALERT_ATR_MULT)
        c_buf = max(c_close * ALERT_MIN_BUFFER_PCT, curr_atr * ALERT_ATR_MULT)
        p_upper, p_lower = p_sha_top + p_buf, p_sha_bot - p_buf
        c_upper, c_lower = c_sha_top + c_buf, c_sha_bot - c_buf

        if not all(math.isfinite(x) for x in (c_upper, p_upper, c_lower, p_lower, c_buf, curr_atr)):
            continue

        # 2. Sávhatár + Breakout Buffer & ATR áttörés
        side: str | None = None
        sha_ref = 0.0
        if c_close > c_upper and p_close <= p_upper:
            side = "LONG"
            sha_ref = c_sha_top
        elif c_close < c_lower and p_close >= p_lower:
            side = "SHORT"
            sha_ref = c_sha_bot

        if not side:
            continue

        candidates.append({
            "symbol": sym,
            "side": side,
            "bar_time": sorted_ts[-1],
            "close": c_close,
            "sha_ref": sha_ref,
            "buffer": c_buf,
            "atr14": curr_atr,
            "vol_ratio": vol_ratio,
            "spread_bps": spread_bps,
            "turnover24h": turnover24h,
        })

    return candidates


async def _post_n8n_webhook(session: aiohttp.ClientSession, payload: dict) -> tuple[bool, str]:
    if not N8N_ALERT_WEBHOOK_URL:
        return False, "N8N_ALERT_WEBHOOK_URL not configured"
    try:
        async with session.post(N8N_ALERT_WEBHOOK_URL, json=payload) as resp:
            ok = 200 <= resp.status < 300
            if not ok:
                raw = await resp.text()
                log.warning(f"[N8N WEBHOOK ERROR] {payload.get('symbol')}: HTTP {resp.status} {raw[:160]!r}")
            return ok, f"HTTP {resp.status}"
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        log.warning(f"[N8N WEBHOOK ERROR] {payload.get('symbol')}: {type(exc).__name__}: {exc}")
        return False, str(exc)


async def trigger_alert_safe(db: PersistentDB, symbols: list[str], alert_holder: dict) -> None:
    if alert_holder["lock"].locked():
        return
    async with alert_holder["lock"]:
        try:
            sent_state: dict[tuple[str, str], dict] = alert_holder["sent_state"]
            if not alert_holder["hydrated"]:
                ok, hist_rows = await asyncio.to_thread(_load_recent_alert_cooldowns, db)
                if ok:
                    now_mono = time.monotonic()
                    for sym, side, bar_time, age_sec in hist_rows:
                        if 0.0 <= age_sec < ALERT_COOLDOWN_SEC:
                            key = (sym, side)
                            if key not in sent_state:
                                sent_state[key] = {"bar_time": bar_time, "sent_mono": now_mono - age_sec}
                    alert_holder["hydrated"] = True

            candidates = await asyncio.to_thread(_evaluate_sha_breakout_candidates, db, list(symbols))
            if not candidates:
                return

            session: aiohttp.ClientSession | None = alert_holder.get("session")
            if session is None or session.closed:
                session = aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=6),
                    connector=aiohttp.TCPConnector(limit=2),
                )
                alert_holder["session"] = session

            now_mono = time.monotonic()
            triggered_alerts: list[dict] = []

            for c in candidates:
                sym = c["symbol"]
                side = c["side"]
                bar_time = c["bar_time"]
                key = (sym, side)

                prev_sent = sent_state.get(key)
                if prev_sent:
                    if prev_sent["bar_time"] == bar_time:
                        continue
                    if (now_mono - prev_sent["sent_mono"]) < ALERT_COOLDOWN_SEC:
                        continue
                sent_state[key] = {"bar_time": bar_time, "sent_mono": now_mono}

                bar_dt_cet = datetime.fromtimestamp(bar_time, tz=TZ_BUDAPEST).strftime("%Y-%m-%d %H:%M")
                icon = "🟢" if side == "LONG" else "🔴"
                c_close = c["close"]
                sha_ref = c["sha_ref"]
                buf_val = c["buffer"]
                atr_val = c["atr14"]
                vol_ratio = c["vol_ratio"]
                spread_bps = c["spread_bps"]
                turnover24h = c["turnover24h"]

                tg_msg = (
                    f"{icon} MEXC {CANDLE_MINUTES}m {side} ALERT | {sym}\n"
                    f"Price: {_fmt_price(c_close)} (SHA50: {_fmt_price(sha_ref)} | Buf: {_fmt_price(buf_val)})\n"
                    f"Vol Ratio: {vol_ratio:.2f}x | Spread: {spread_bps:.1f} bps | 24h Vol: {_fmt_vol(turnover24h)}\n"
                    f"Time (CET): {bar_dt_cet}"
                )

                uid = int(time.time() * 1000) + len(triggered_alerts)
                alert_obj = {
                    "uid": uid,
                    "event": "sha50_breakout",
                    "symbol": sym,
                    "side": side,
                    "timeframe": f"{CANDLE_MINUTES}m",
                    "bar_time": bar_time,
                    "time_cet": bar_dt_cet,
                    "close": round(float(c_close), 8),
                    "sha_level": round(sha_ref, 8),
                    "buffer": round(buf_val, 8),
                    "atr14": round(atr_val, 8),
                    "vol_ratio": round(float(vol_ratio), 2),
                    "spread_bps": round(float(spread_bps), 2),
                    "turnover24h": round(float(turnover24h), 2),
                    "message": tg_msg,
                }

                webhook_ok, webhook_info = await _post_n8n_webhook(session, alert_obj)
                alert_obj["webhook_ok"] = webhook_ok
                alert_obj["webhook_info"] = webhook_info
                triggered_alerts.append(alert_obj)

                log.info(
                    "[ALERT %s] %s @ %s (vol=%.2fx, spread=%.1fbps, n8n=%s)",
                    side, sym, c_close, vol_ratio, spread_bps, webhook_info,
                )

            if triggered_alerts:
                await asyncio.to_thread(_save_alerts_to_pg, db, triggered_alerts)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning(f"[ALERT] Evaluation failed: {type(e).__name__}: {e}")


# =========================
# DIRTY ROWS & PERIODIC LOOPS
# =========================
def _build_dirty_candle_rows(symbols: list[str]) -> tuple[list[dict], dict[str, dict[int, tuple]]]:
    rows: list[dict] = []
    pending_flushed: dict[str, dict[int, tuple]] = {}

    for sym in symbols:
        sym_bars = state.ohlcv.get(sym)
        if not sym_bars:
            continue

        flushed = state.flushed_bars.get(sym, {})
        tk = state.ticker_cache.get(sym)
        bid = tk.bid if tk else None
        ask = tk.ask if tk else None
        vwap = tk.vwap if tk else None
        turnover24h = tk.turnover24h if tk else 0.0
        pct_24h = tk.price24hpcnt if tk else 0.0
        funding = tk.funding if tk else None
        max_lev = state.leverage_map.get(sym, 0)
        c_size = state.contract_size_map.get(sym, 1.0)
        a_type = state.asset_type_map.get(sym, "crypto")

        sorted_ts = sorted(sym_bars.keys())
        latest_ts = sorted_ts[-1]

        for ts_ms in sorted_ts:
            bar = sym_bars[ts_ms]
            o, h, l, c, v = float(bar[1]), float(bar[2]), float(bar[3]), float(bar[4]), float(bar[5])
            if ts_ms == latest_ts:
                sig = (o, h, l, c, v, bid, ask, vwap, turnover24h, pct_24h, funding)
            else:
                sig = (o, h, l, c, v)

            if flushed.get(ts_ms) == sig:
                continue

            pending_flushed.setdefault(sym, {})[ts_ms] = sig
            rows.append({
                "symbol": sym,
                "asset_type": a_type,
                "timestamp": datetime.fromtimestamp(ts_ms / 1000, tz=UTC),
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": v,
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


async def candle_upsert_loop(
    db: PersistentDB,
    symbols: list[str],
    interval_sec: int,
    label: str,
    alert_holder: dict | None = None,
    offset_sec: int = 0,
) -> None:
    while True:
        await asyncio.sleep(_next_aligned_delay(interval_sec, offset_sec))

        rows, pending_flushed = _build_dirty_candle_rows(symbols)
        if not rows:
            continue

        t0 = time.monotonic()
        try:
            if not state.candles_schema_ready:
                inserted_by_dlt = await asyncio.to_thread(
                    bootstrap_table_with_dlt, db, CANDLES_TABLE, CANDLES_UQ_IDX, CANDLES_TS_IDX, rows,
                )
                state.candles_schema_ready = True
                if not inserted_by_dlt:
                    await asyncio.to_thread(db.upsert_rows, CANDLES_QT, rows, CANDLE_COLS, CANDLE_UPDATE_COLS)
            else:
                await asyncio.to_thread(db.upsert_rows, CANDLES_QT, rows, CANDLE_COLS, CANDLE_UPDATE_COLS)

            for sym, bars_sig in pending_flushed.items():
                flushed = state.flushed_bars.setdefault(sym, {})
                flushed.update(bars_sig)
                if len(flushed) > KEEP_BARS * 2:
                    for old_ts in sorted(flushed.keys())[: -KEEP_BARS * 2]:
                        del flushed[old_ts]

            log.debug(f"[DB {label}] Upserted {len(rows)} M5 bar(s) in {time.monotonic() - t0:.2f}s")

            if alert_holder is not None and not alert_holder["lock"].locked():
                alert_holder["task"] = asyncio.create_task(
                    trigger_alert_safe(db, symbols, alert_holder),
                    name="alert-eval",
                )
        except pg_errors.UndefinedTable:
            state.candles_schema_ready = False
            log.error(f"[DB {label}] Table {CANDLES_QT} missing — will re-bootstrap")
        except Exception as e:
            log.error(f"[DB {label}] Candle upsert failed: {type(e).__name__}: {e}")


def _write_snapshots_and_cleanup(db: PersistentDB, snap_rows: list[dict], do_cleanup: bool) -> None:
    if snap_rows:
        if not state.snapshots_schema_ready:
            inserted_by_dlt = bootstrap_table_with_dlt(db, SNAPSHOTS_TABLE, SNAPSHOTS_UQ_IDX, SNAPSHOTS_TS_IDX, snap_rows)
            state.snapshots_schema_ready = True
            if not inserted_by_dlt:
                db.upsert_rows(SNAPSHOTS_QT, snap_rows, SNAPSHOT_COLS, SNAPSHOT_UPDATE_COLS)
        else:
            try:
                db.upsert_rows(SNAPSHOTS_QT, snap_rows, SNAPSHOT_COLS, SNAPSHOT_UPDATE_COLS)
            except pg_errors.UndefinedTable:
                state.snapshots_schema_ready = False
                raise

    if do_cleanup and state.candles_schema_ready:
        threshold = datetime.now(UTC) - timedelta(hours=CLEANUP_HOURS)
        db.execute(f"DELETE FROM {CANDLES_QT} WHERE timestamp < %s", (threshold,))
        if state.snapshots_schema_ready:
            db.execute(f"DELETE FROM {SNAPSHOTS_QT} WHERE timestamp < %s", (threshold,))


async def ticker_snapshot_loop(ex_rest: ccxtpro.mexc, db: PersistentDB) -> None:
    first_run = True
    while True:
        try:
            if not first_run:
                await refresh_tickers(ex_rest)
            first_run = False

            now_ts = time.time()
            snap_bucket = int(now_ts // SNAPSHOT_INTERVAL)
            snap_rows: list[dict] = []

            if snap_bucket != state.last_snap_bucket:
                snap_ts = datetime.now(UTC).replace(second=0, microsecond=0)
                for sym in state.crypto_active + state.stock_active:
                    tk = state.ticker_cache.get(sym)
                    if not tk:
                        continue
                    c_size = state.contract_size_map.get(sym, 1.0)
                    oi_usdt = (tk.oi * c_size * tk.last_price) if (tk.oi is not None and tk.last_price is not None) else None
                    snap_rows.append({
                        "symbol": sym,
                        "timestamp": snap_ts,
                        "open_interest": tk.oi,
                        "open_interest_usdt": oi_usdt,
                        "funding": tk.funding,
                        "last_price": tk.last_price,
                        "mark_price": tk.mark_price,
                    })

            do_cleanup = (now_ts - state.last_cleanup) >= 3600
            if snap_rows or do_cleanup:
                await asyncio.to_thread(_write_snapshots_and_cleanup, db, snap_rows, do_cleanup)
                if snap_rows:
                    state.last_snap_bucket = snap_bucket
                if do_cleanup:
                    state.last_cleanup = now_ts
                    log.info(f"[CLEANUP] Purged rows older than {CLEANUP_HOURS}h")
                    _trim_memory()
        except Exception as e:
            log.warning(f"[TICKER/SNAP] Cycle failed: {type(e).__name__}: {e}")

        await asyncio.sleep(_next_aligned_delay(TICKER_INTERVAL, TICKER_OFFSET))


async def mem_diag_loop(
    ex_rest: ccxtpro.mexc,
    crypto_ws: DedicatedWsClient,
    stock_ws: DedicatedWsClient,
    ws_tasks: list[asyncio.Task],
) -> None:
    while True:
        await asyncio.sleep(MEM_DIAG_INTERVAL)
        peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
        try:
            with open("/proc/self/status") as f:
                vm_rss = next(line for line in f if line.startswith("VmRSS:")).split()[1]
                cur_mb = int(vm_rss) / 1024
        except Exception:
            cur_mb = peak_mb

        def _stats(ex: ccxtpro.mexc) -> str:
            clients = getattr(ex, "clients", {})
            subs = sum(len(getattr(c, "subscriptions", {})) for c in clients.values())
            return f"c={len(clients)}/s={subs}/o={len(getattr(ex, 'ohlcvs', {}))}/t={len(getattr(ex, 'tickers', {}))}"

        ws_alive = sum(1 for t in ws_tasks if not t.done())
        log.info(
            "[MEM] cur=%.1fMB peak=%.1fMB threads=%d tasks=%d ws=%d/%d rest[%s] crypto[%s] stock[%s]",
            cur_mb, peak_mb, threading.active_count(), len(asyncio.all_tasks()),
            ws_alive, len(ws_tasks),
            _stats(ex_rest), _stats(crypto_ws.client), _stats(stock_ws.client),
        )


# =========================
# MAIN ENTRYPOINT
# =========================
async def main() -> None:
    db = PersistentDB(DB_URL)
    if await asyncio.to_thread(db.table_exists, CANDLES_QT):
        await asyncio.to_thread(db.ensure_indexes, DATASET_NAME, CANDLES_TABLE, CANDLES_UQ_IDX, CANDLES_TS_IDX)
        state.candles_schema_ready = True
    if await asyncio.to_thread(db.table_exists, SNAPSHOTS_QT):
        await asyncio.to_thread(db.ensure_indexes, DATASET_NAME, SNAPSHOTS_TABLE, SNAPSHOTS_UQ_IDX, SNAPSHOTS_TS_IDX)
        state.snapshots_schema_ready = True
    if state.candles_schema_ready and state.snapshots_schema_ready:
        log.info("[INIT] Both tables ready (dlt skipped).")

    ex_rest = _create_mexc_client()
    await init_markets_and_symbols(ex_rest)
    await refresh_tickers(ex_rest)

    all_symbols = state.crypto_active + state.stock_active
    log.info(f"[INIT] Backfilling last {KEEP_BARS} M5 bars for {len(all_symbols)} pairs...")
    await asyncio.gather(*(backfill_symbol(ex_rest, sym) for sym in all_symbols))

    crypto_ws = DedicatedWsClient(ex_rest, name="CRYPTO", idle_timeout=CRYPTO_IDLE_TIMEOUT, max_age=WS_MAX_AGE)
    stock_ws = DedicatedWsClient(
        ex_rest, name="STOCK", idle_timeout=STOCK_IDLE_TIMEOUT, max_age=WS_MAX_AGE + WS_STOCK_MAX_AGE_OFFSET,
    )
    alert_holder: dict = {
        "lock": asyncio.Lock(),
        "session": None,
        "task": None,
        "hydrated": False,
        "sent_state": {},
    }

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    def _on_task_done(t: asyncio.Task) -> None:
        if stop_event.is_set():
            return
        if t.cancelled():
            log.error(f"[TASK] {t.get_name()} cancelled unexpectedly")
        elif exc := t.exception():
            log.error(f"[TASK] {t.get_name()} died: {type(exc).__name__}: {exc}")
        else:
            log.error(f"[TASK] {t.get_name()} exited unexpectedly")

    ws_tasks: list[asyncio.Task] = []
    for sym in state.crypto_active:
        t = asyncio.create_task(
            watch_symbol_loop(crypto_ws, sym, ex_rest, stop_event, WS_CRYPTO_TIMEOUT),
            name=f"ws-crypto-{sym}",
        )
        t.add_done_callback(_on_task_done)
        ws_tasks.append(t)
    for sym in state.stock_active:
        t = asyncio.create_task(
            watch_symbol_loop(stock_ws, sym, ex_rest, stop_event, WS_STOCK_TIMEOUT),
            name=f"ws-stock-{sym}",
        )
        t.add_done_callback(_on_task_done)
        ws_tasks.append(t)

    tasks: list[asyncio.Task] = [
        asyncio.create_task(crypto_ws.watchdog_loop(), name="ws-crypto-watchdog"),
        asyncio.create_task(stock_ws.watchdog_loop(), name="ws-stock-watchdog"),
        asyncio.create_task(
            candle_upsert_loop(db, state.crypto_active, CRYPTO_UPSERT_INTERVAL, "CRYPTO", alert_holder=alert_holder, offset_sec=CRYPTO_UPSERT_OFFSET),
            name="db-crypto-upsert",
        ),
        asyncio.create_task(
            candle_upsert_loop(db, state.stock_active, STOCK_UPSERT_INTERVAL, "STOCK", alert_holder=None, offset_sec=STOCK_UPSERT_OFFSET),
            name="db-stock-upsert",
        ),
        asyncio.create_task(ticker_snapshot_loop(ex_rest, db), name="ticker-snapshot-loop"),
        asyncio.create_task(mem_diag_loop(ex_rest, crypto_ws, stock_ws, ws_tasks), name="mem-diag"),
        *ws_tasks,
    ]

    log.info(
        f"[READY] 2 WS clients | Crypto: {len(state.crypto_active)} ({CRYPTO_UPSERT_INTERVAL}s +{CRYPTO_UPSERT_OFFSET}s) | "
        f"Stocks: {len(state.stock_active)} ({STOCK_UPSERT_INTERVAL}s +{STOCK_UPSERT_OFFSET}s) | "
        f"Ticker: {TICKER_INTERVAL}s +{TICKER_OFFSET}s | Snap: {SNAPSHOT_INTERVAL}s | "
        f"Alert n8n: {'ON' if N8N_ALERT_WEBHOOK_URL else 'OFF'}"
    )

    try:
        await stop_event.wait()
    finally:
        log.info("[SHUTDOWN] Stopping tasks and closing connections...")
        alert_task = alert_holder["task"]
        if alert_task is not None and not alert_task.done():
            alert_task.cancel()
            await asyncio.gather(alert_task, return_exceptions=True)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if alert_holder["session"] is not None and not alert_holder["session"].closed:
            await alert_holder["session"].close()
        await asyncio.gather(
            crypto_ws.close(),
            stock_ws.close(),
            asyncio.wait_for(ex_rest.close(), timeout=10.0),
            return_exceptions=True,
        )
        db.close()
        log.info("[SHUTDOWN] Clean exit.")


if __name__ == "__main__":
    asyncio.run(main())
