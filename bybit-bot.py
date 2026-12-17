# 2026.12.17 18.00 — Dynamic Linear WebSocket Candles Bot (memory-hardened ccxt.pro + fast SQL upsert)
import os
os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
os.environ.setdefault("MALLOC_ARENA_MAX", "2")

import asyncio
import ctypes
import gc
import logging
import math
import time
import uuid
from datetime import UTC, datetime, timedelta
import ccxt.pro as ccxtpro
import dlt
from bybit_history import async_bybit_candles_backfill

try:
    from dlt.common.storages.exceptions import LoadPackageAlreadyCompleted
except ImportError:
    LoadPackageAlreadyCompleted = ()

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
log = logging.getLogger("bybit_bot")

# =========================
# CONFIGURATION
# =========================
PG_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
PG_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
PG_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
PG_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))
DB_URL  = f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

TIMEFRAME              = "3m"
MIN_LEVERAGE           = 20.0

POLL_INTERVAL          = 15         # Crypto DB upsert (mp)
UPSERT_OFFSET_SEC      = 0          # :00, :15, :30, :45
STOCK_UPSERT_INTERVAL  = 30         # TradFi/xStocks DB upsert (mp) — :00, :30
TICKER_INTERVAL        = 60         # REST fetch_tickers (mp)
TICKER_OFFSET_SEC      = 20         # :20
UNIVERSE_SYNC_INTERVAL = 300        # Aktív párlista + WS sync (mp)
UNIVERSE_MIN_ENTER     = 1_200_000  # Hiszterézis belépés (USDT / 24h)
UNIVERSE_MIN_EXIT      = 800_000    # Hiszterézis kilépés (USDT / 24h)
BACKFILL_INTERVAL      = 300        # Külön háttér backfill (mp)
BACKFILL_OFFSET_SEC    = 35         # :35
MARKET_REFRESH_SEC     = 3600       # 1 óra (piaci univerzum / tőkeáttétel újratöltése)
CLEANUP_HOURS          = 30         # Megőrzött adatok hossza (óra)

WS_MAX_AGE             = 7200       # 2 óránként WS kliens frissítés (ccxt.pro / aiohttp buffer ürítés)
WS_MAX_STALE           = 15         # Ennyi sikertelen unwatch után WS kliens reset
UPSERT_CHUNK_SIZE      = 500        # 500 * 25 = 12 500 paraméter (< 65 535 PG limit)

DATASET_NAME           = "bronze"
TABLE_NAME             = "bybit_candles"

CANDLE_COLS = (
    "symbol", "timestamp", "asset_type", "market_type", "max_leverage", "open", "high", "low", "close", "volume",
    "mark_price", "index_price", "high_24h", "low_24h", "bid", "ask", "vwap",
    "turnover24h", "prev_price_1h", "price_24h_pcnt", "funding", "oi", "oi_value", "_dlt_load_id", "_dlt_id",
)
CANDLE_UPDATE_COLS = tuple(c for c in CANDLE_COLS if c not in ("symbol", "timestamp"))


def _trim_memory() -> None:
    """glibc-nek visszaadja a felszabadított, de még lefoglalt memóriát (RSS csökken)."""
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


def _f(value, default=None):
    try:
        if value is None:
            return default
        x = float(value)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def _classify_asset_type(info: dict) -> str:
    sym_type = str(info.get("symbolType") or "").strip().lower()
    if sym_type in {"stock", "etf", "commodity", "forex", "tradfi"} or info.get("marketRegion") or info.get("underlyingTicker"):
        return "tradfi"
    return "crypto"


def _create_bybit_client(markets: dict | None = None) -> ccxtpro.bybit:
    client = ccxtpro.bybit({"enableRateLimit": True, "options": {"defaultType": "linear", "OHLCVLimit": 10}})
    if markets:
        client.set_markets(markets)
    return client


# =========================
# SHARED STATE
# =========================
class MarketState:
    def __init__(self) -> None:
        self.eligible_markets: dict[str, dict] = {}
        self.active_markets: dict[str, dict] = {}
        self.ohlcv: dict[str, dict[int, list]] = {}
        self.flushed_bars: dict[str, dict[int, tuple]] = {}
        self.ticker_cache: dict[str, dict] = {}
        self.ws_tasks: dict[str, asyncio.Task] = {}
        self.ws_created_at: float = time.time()
        self.stale_unwatches: int = 0
        self.last_market_refresh: float = 0.0
        self.last_universe_sync: float = 0.0
        self.last_stock_bucket: int = -1
        self.last_cleanup: float = 0.0
        self.pipeline_lock = asyncio.Lock()
        self.schema_ready: bool = False


state = MarketState()


# =========================
# MARKET DISCOVERY (LINEAR >= MIN_LEVERAGE)
# =========================
async def fetch_eligible_markets(ex_linear: ccxtpro.bybit) -> dict[str, dict]:
    markets = await ex_linear.load_markets(reload=True)
    eligible: dict[str, dict] = {}

    for ccxt_sym, m in markets.items():
        if (not m or not m.get("swap") or not m.get("linear") or m.get("quote") != "USDT" or m.get("settle") != "USDT" or m.get("active") is False):
            continue

        info = m.get("info") or {}
        lev = _f((info.get("leverageFilter") or {}).get("maxLeverage"), 0.0)
        if lev < MIN_LEVERAGE:
            continue

        norm_sym = f"{m['base']}/{m['quote']}"
        eligible[norm_sym] = {
            "symbol": norm_sym,
            "ccxt_symbol": ccxt_sym,
            "asset_type": _classify_asset_type(info),
            "market_type": "linear",
            "max_leverage": lev,
        }

    return eligible


# =========================
# WEBSOCKET — OHLCV WATCHER
# =========================
async def watch_ohlcv_symbol(exchange: ccxtpro.bybit, norm_sym: str, ws_symbol: str, start_delay: float = 0.0) -> None:
    if start_delay > 0:
        await asyncio.sleep(start_delay)

    while norm_sym in state.active_markets:
        try:
            ohlcv = await exchange.watch_ohlcv(ws_symbol, timeframe=TIMEFRAME, limit=2)
            if ohlcv:
                sym_bars = state.ohlcv.setdefault(norm_sym, {})
                for bar in ohlcv[-2:]:
                    sym_bars[bar[0]] = bar
                if len(sym_bars) > 2:
                    for old_ts in sorted(sym_bars.keys())[:-2]:
                        del sym_bars[old_ts]
        except asyncio.CancelledError:
            break
        except Exception as e:
            if norm_sym not in state.active_markets:
                break
            log.warning("[WS] %s error: %s — reconnecting in 3s", norm_sym, e)
            await asyncio.sleep(3)


async def sync_ws_tasks(ex_linear: ccxtpro.bybit) -> None:
    active_syms = set(state.active_markets.keys())
    current_syms = set(state.ws_tasks.keys())

    # ----- Kiesett párok leállítása -----
    removed = current_syms - active_syms
    removed_tasks = []
    for sym in removed:
        task = state.ws_tasks.pop(sym, None)
        if task:
            task.cancel()
            removed_tasks.append(task)
        state.ohlcv.pop(sym, None)
        state.flushed_bars.pop(sym, None)
        cs = state.eligible_markets.get(sym, {}).get("ccxt_symbol") or f"{sym}:USDT"
        try:
            await asyncio.wait_for(ex_linear.un_watch_ohlcv(cs, timeframe=TIMEFRAME), timeout=3.0)
        except Exception:
            state.stale_unwatches += 1
        ex_linear.ohlcvs.pop(cs, None)

    if removed_tasks:
        await asyncio.gather(*removed_tasks, return_exceptions=True)

    # ----- Új párok indítása enyhe lépcsőzéssel -----
    added = sorted(active_syms - current_syms)
    for i, sym in enumerate(added):
        meta = state.active_markets[sym]
        state.ws_tasks[sym] = asyncio.create_task(
            watch_ohlcv_symbol(ex_linear, sym, meta["ccxt_symbol"], start_delay=i * 0.05),
            name=f"ws-{sym}",
        )


async def recycle_ws_client(ex_linear: ccxtpro.bybit, reason: str) -> ccxtpro.bybit:
    """Tiszta WS kliens újraindítás a ccxt.pro / aiohttp belső bufferek ürítéséhez."""
    log.info("[WS] Recycling Bybit WS client (%s)...", reason)
    old_tasks = list(state.ws_tasks.values())
    state.ws_tasks.clear()
    for t in old_tasks:
        t.cancel()
    if old_tasks:
        await asyncio.gather(*old_tasks, return_exceptions=True)

    cached_markets = ex_linear.markets
    try:
        await ex_linear.close()
    except Exception:
        pass

    new_client = _create_bybit_client(cached_markets)
    state.ws_created_at = time.time()
    state.stale_unwatches = 0
    _trim_memory()

    await sync_ws_tasks(new_client)
    return new_client


# =========================
# TICKER & ACTIVE UNIVERSE LOOP
# =========================
async def refresh_ticker_loop(ex_holder: dict[str, ccxtpro.bybit]) -> None:
    while True:
        ex_linear = ex_holder["client"]
        try:
            now = time.time()
            if not state.eligible_markets or (now - state.last_market_refresh >= MARKET_REFRESH_SEC):
                state.eligible_markets = await fetch_eligible_markets(ex_linear)
                state.last_market_refresh = now
                _trim_memory()
                log.info("[MARKETS] Eligible linear (>=%.0fx): %d", MIN_LEVERAGE, len(state.eligible_markets))

            tickers_raw = await ex_linear.fetch_tickers(params={"category": "linear"})
            should_sync = (not state.active_markets) or ((now - state.last_universe_sync) >= UNIVERSE_SYNC_INTERVAL)

            if should_sync:
                cur_active = set(state.active_markets.keys())
                new_active: dict[str, dict] = {}
                new_tickers: dict[str, dict] = {}

                for norm_sym, meta in state.eligible_markets.items():
                    tk = tickers_raw.get(meta["ccxt_symbol"])
                    if not tk:
                        continue
                    info = tk.get("info") or {}
                    turnover = _f(info.get("turnover24h"), 0.0)
                    threshold = UNIVERSE_MIN_EXIT if norm_sym in cur_active else UNIVERSE_MIN_ENTER
                    if turnover < threshold:
                        continue
                    new_active[norm_sym] = meta
                    new_tickers[norm_sym] = tk

                state.active_markets = new_active
                state.ticker_cache = new_tickers
                state.last_universe_sync = now
            else:
                for norm_sym, meta in list(state.active_markets.items()):
                    tk = tickers_raw.get(meta["ccxt_symbol"])
                    if tk:
                        state.ticker_cache[norm_sym] = tk

            if (now - state.ws_created_at) >= WS_MAX_AGE or state.stale_unwatches >= WS_MAX_STALE:
                reason = f"age={int(now - state.ws_created_at)}s, stale={state.stale_unwatches}"
                ex_holder["client"] = await recycle_ws_client(ex_linear, reason)
                ex_linear = ex_holder["client"]
            elif should_sync:
                await sync_ws_tasks(ex_linear)

            cached = sum(len(c) for tfs in ex_linear.ohlcvs.values() for c in tfs.values())
            log.debug(
                "[TICKER] Active: %d | WS: %d | cached bars: %d | sync=%s",
                len(state.active_markets), len(state.ws_tasks), cached, should_sync,
            )

        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("[TICKER] Refresh failed: %s", e)

        await asyncio.sleep(_next_aligned_delay(TICKER_INTERVAL, TICKER_OFFSET_SEC))


# =========================
# DLT BOOTSTRAP + FAST SQL UPSERT
# =========================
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
            log.warning("[DB] Stale dlt load package detected — aborting and retrying...")
            _drop_stale_packages(pipeline)
            return pipeline.run(data, **run_kwargs)
        raise


def _ensure_unique_index(pipeline) -> None:
    with pipeline.sql_client() as client:
        qualified = client.make_qualified_table_name(TABLE_NAME)
        client.execute_sql(f"DELETE FROM {qualified} a USING {qualified} b WHERE a.ctid < b.ctid AND a.symbol = b.symbol AND a.timestamp = b.timestamp")
        client.execute_sql(f"CREATE UNIQUE INDEX IF NOT EXISTS uq_bybit_candles_sym_ts ON {qualified} (symbol, timestamp)")


def _fast_sql_upsert(pipeline, rows: list[dict]) -> None:
    """Közvetlen bulk INSERT ... ON CONFLICT DO UPDATE (elkerüli a 15 mp-es dlt staging/normalizer memória-szivárgást)."""
    load_id = f"fast_{int(time.time())}"
    row_ph = "(" + ", ".join(["%s"] * len(CANDLE_COLS)) + ")"
    cols_sql = ", ".join(CANDLE_COLS)
    update_sql = ", ".join(f"{c} = EXCLUDED.{c}" for c in CANDLE_UPDATE_COLS)

    with pipeline.sql_client() as client:
        qualified = client.make_qualified_table_name(TABLE_NAME)
        for i in range(0, len(rows), UPSERT_CHUNK_SIZE):
            chunk = rows[i : i + UPSERT_CHUNK_SIZE]
            values_sql = ", ".join([row_ph] * len(chunk))
            params: list = []
            for r in chunk:
                for c in CANDLE_COLS:
                    if c == "_dlt_load_id":
                        params.append(load_id)
                    elif c == "_dlt_id":
                        params.append(uuid.uuid4().hex[:16])
                    else:
                        params.append(r.get(c))

            sql = f"INSERT INTO {qualified} ({cols_sql}) VALUES {values_sql} ON CONFLICT (symbol, timestamp) DO UPDATE SET {update_sql}"
            client.execute_sql(sql, *params)


# =========================
# DB WRITER, BACKFILL & CLEANUP
# =========================
async def db_writer_loop(pipeline) -> None:
    while True:
        await asyncio.sleep(_next_aligned_delay(POLL_INTERVAL, UPSERT_OFFSET_SEC))

        now = time.time()
        now_utc = datetime.now(UTC)
        stock_bucket = int((now + 1.0) // STOCK_UPSERT_INTERVAL)
        include_stocks = stock_bucket != state.last_stock_bucket

        records: list[dict] = []
        pending_marks: list[tuple[str, int, tuple]] = []

        for norm_sym, meta in list(state.active_markets.items()):
            if meta["asset_type"] == "tradfi" and not include_stocks:
                continue

            bars_map = state.ohlcv.get(norm_sym)
            if not bars_map:
                continue

            ticker = state.ticker_cache.get(norm_sym, {})
            info = ticker.get("info") or {}
            sym_flushed = state.flushed_bars.setdefault(norm_sym, {})

            bid = _f(info.get("bid1Price") or ticker.get("bid"))
            ask = _f(info.get("ask1Price") or ticker.get("ask"))
            mark_p = _f(info.get("markPrice"))
            turnover = _f(info.get("turnover24h"), 0.0)
            funding = _f(info.get("fundingRate") or info.get("lastFundingRate"))
            oi = _f(info.get("openInterest"))

            sorted_ts = sorted(bars_map.keys())
            latest_ts = sorted_ts[-1]

            for ts_ms in sorted_ts:
                bar = bars_map[ts_ms]
                o, h, l, c, v = _f(bar[1], 0.0), _f(bar[2], 0.0), _f(bar[3], 0.0), _f(bar[4], 0.0), _f(bar[5], 0.0)
                if ts_ms == latest_ts:
                    bar_sig = (o, h, l, c, v, bid, ask, mark_p, turnover, funding, oi)
                else:
                    bar_sig = (o, h, l, c, v)

                if sym_flushed.get(ts_ms) == bar_sig:
                    continue

                pending_marks.append((norm_sym, ts_ms, bar_sig))
                records.append({
                    "symbol":         norm_sym,
                    "timestamp":      datetime.fromtimestamp(ts_ms / 1000, tz=UTC),
                    "asset_type":     meta["asset_type"],
                    "market_type":    meta["market_type"],
                    "max_leverage":   meta["max_leverage"],
                    "open":           o,
                    "high":           h,
                    "low":            l,
                    "close":          c,
                    "volume":         v,
                    "mark_price":     mark_p,
                    "index_price":    _f(info.get("indexPrice")),
                    "high_24h":       _f(info.get("highPrice24h")),
                    "low_24h":        _f(info.get("lowPrice24h")),
                    "bid":            bid,
                    "ask":            ask,
                    "vwap":           _f(ticker.get("vwap")),
                    "turnover24h":    turnover,
                    "prev_price_1h":  _f(info.get("prevPrice1h")),
                    "price_24h_pcnt": _f(info.get("price24hPcnt")),
                    "funding":        funding,
                    "oi":             oi,
                    "oi_value":       _f(info.get("openInterestValue")),
                })

        if records:
            try:
                async with state.pipeline_lock:
                    t0 = time.perf_counter()
                    if not state.schema_ready:
                        await asyncio.to_thread(
                            run_dlt_pipeline,
                            pipeline,
                            records,
                            table_name=TABLE_NAME,
                            write_disposition="merge",
                            primary_key=["symbol", "timestamp"],
                        )
                        await asyncio.to_thread(_ensure_unique_index, pipeline)
                        state.schema_ready = True
                        _trim_memory()
                    else:
                        try:
                            await asyncio.to_thread(_fast_sql_upsert, pipeline, records)
                        except Exception:
                            state.schema_ready = False
                            raise

                    for norm_sym, ts_ms, bar_sig in pending_marks:
                        f_map = state.flushed_bars.setdefault(norm_sym, {})
                        f_map[ts_ms] = bar_sig
                        if len(f_map) > 4:
                            for old_ts in sorted(f_map.keys())[:-4]:
                                del f_map[old_ts]

                    if include_stocks:
                        state.last_stock_bucket = stock_bucket

                    log.debug(
                        "[DB] %d candles saved (%d pairs, stocks=%s, %.2fs)",
                        len(records), len(state.active_markets), include_stocks, time.perf_counter() - t0,
                    )
            except Exception as e:
                log.error("[DB] Upsert failed: %s", e)
        elif include_stocks:
            state.last_stock_bucket = stock_bucket

        if now - state.last_cleanup >= 3600:
            threshold = now_utc - timedelta(hours=CLEANUP_HOURS)
            try:
                async with state.pipeline_lock:
                    def _cleanup():
                        with pipeline.sql_client() as client:
                            tname = client.make_qualified_table_name(TABLE_NAME)
                            client.execute_sql(f"CREATE INDEX IF NOT EXISTS idx_bronze_candles_ts ON {tname} (timestamp)")
                            client.execute_sql(f"DELETE FROM {tname} WHERE timestamp < %s", threshold)

                    await asyncio.to_thread(_cleanup)
                log.info("[CLEANUP] candles deleted older than %dh", CLEANUP_HOURS)
                _trim_memory()
            except Exception as e:
                log.error("[CLEANUP] Failed: %s", e)
            state.last_cleanup = now


async def backfill_loop(ex_holder: dict[str, ccxtpro.bybit]) -> None:
    while not (state.schema_ready and state.active_markets):
        await asyncio.sleep(2)

    while True:
        try:
            await async_bybit_candles_backfill(
                markets=list(state.active_markets.values()),
                raw_markets=ex_holder["client"].markets,
                schema_already_ready=state.schema_ready,
            )
            _trim_memory()
            log.info("----- Bybit Backfill (3m) ----- %d pairs, %d WS tasks", len(state.active_markets), len(state.ws_tasks))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("[BACKFILL] Failed: %s", e)

        await asyncio.sleep(_next_aligned_delay(BACKFILL_INTERVAL, BACKFILL_OFFSET_SEC))


# =========================
# MAIN + SUPERVISOR
# =========================
async def main() -> None:
    ex_holder = {"client": _create_bybit_client()}
    state.ws_created_at = time.time()

    pipeline = dlt.pipeline(
        pipeline_name="bybit_bot",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name=DATASET_NAME,
    )
    logging.getLogger("dlt").setLevel(logging.WARNING)
    try:
        _drop_stale_packages(pipeline)
    except Exception as e:
        log.warning("[DB] Initial pending package cleanup skipped: %s", e)

    tasks = [
        asyncio.create_task(refresh_ticker_loop(ex_holder), name="ticker-loop"),
        asyncio.create_task(db_writer_loop(pipeline), name="db-writer"),
        asyncio.create_task(backfill_loop(ex_holder), name="backfill-loop"),
    ]

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        log.info("Shutdown signal received.")
        raise
    finally:
        for t in list(state.ws_tasks.values()) + tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(ex_holder["client"].close(), return_exceptions=True)
        log.info("All connections closed.")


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
            log.error("[SUPERVISOR] main() crashed: %s — restart in %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 120)
            state.ohlcv.clear()
            state.flushed_bars.clear()
            state.ws_tasks.clear()
            state.last_stock_bucket = -1
            state.last_universe_sync = 0.0


if __name__ == "__main__":
    try:
        asyncio.run(run_forever())
    except KeyboardInterrupt:
        log.info("[STOP] Bot stopped by user.")

