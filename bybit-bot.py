# 2026.12.15  12.00 — Dynamic Linear WebSocket Candles Bot (ccxt.pro + dlt)
import asyncio
import logging
import math
import os
import time
from datetime import UTC, datetime, timedelta
import ccxt.pro as ccxtpro
import dlt
from bybit_history import run_bybit_candles_backfill
import ctypes
import gc

os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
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

TIMEFRAME          = "3m"
MIN_LEVERAGE       = 20.0
MIN_TURNOVER       = 500_000   # USDT / 24h (linear párokra)

POLL_INTERVAL      = 15          # Másodperc a DB mentések között
TICKER_INTERVAL    = 15          # Másodperc a ticker + aktív lista frissítése között
BACKFILL_INTERVAL  = 180         # Másodperc a historikus backfill ellenőrzések között
MARKET_REFRESH_SEC = 3600        # 1 óra (piaci univerzum / tőkeáttétel újratöltése)
CLEANUP_HOURS      = 30          # Megőrzött adatok hossza (óra)

DATASET_NAME       = "bronze"
TABLE_NAME         = "bybit_candles"


def _trim_memory() -> None:
    """glibc-nek visszaadja a felszabadított, de még lefoglalt memóriát (RSS csökken)."""
    gc.collect()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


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


# =========================
# SHARED STATE
# =========================
class MarketState:
    def __init__(self) -> None:
        self.eligible_markets: dict[str, dict] = {}         # norm_sym -> meta (linear >= MIN_LEVERAGE)
        self.active_markets: dict[str, dict] = {}           # norm_sym -> meta (turnover24h >= MIN_TURNOVER)
        self.ohlcv: dict[str, dict[int, list]] = {}         # norm_sym -> {ts_ms: bar} (utolsó 2 gyertya)
        self.ticker_cache: dict[str, dict] = {}             # norm_sym -> ticker dict
        self.ws_tasks: dict[str, asyncio.Task] = {}         # norm_sym -> WS watcher task
        self.last_market_refresh: float = 0.0
        self.last_backfill: float = 0.0
        self.last_cleanup: float = 0.0
        self.pipeline_lock = asyncio.Lock()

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
        eligible[norm_sym] = {"symbol": norm_sym, "ccxt_symbol": ccxt_sym, "asset_type": _classify_asset_type(info), "market_type": "linear", "max_leverage": lev}

    return eligible


# =========================
# WEBSOCKET — OHLCV WATCHER
# =========================
async def watch_ohlcv_symbol(exchange: ccxtpro.bybit, norm_sym: str, ws_symbol: str) -> None:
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
    for sym in current_syms - active_syms:
        task = state.ws_tasks.pop(sym, None)
        if task:
            task.cancel()
        state.ohlcv.pop(sym, None)
        cs = state.eligible_markets.get(sym, {}).get("ccxt_symbol") or f"{sym}:USDT"
        try:
            await asyncio.wait_for(ex_linear.un_watch_ohlcv(cs, timeframe=TIMEFRAME), timeout=3.0)
        except Exception:
            pass
        ex_linear.ohlcvs.pop(cs, None)

    # ----- Új párok indítása enyhe lépcsőzéssel (WS subscribe rate limit ellen) -----
    for sym in sorted(active_syms - current_syms):
        meta = state.active_markets[sym]
        state.ws_tasks[sym] = asyncio.create_task(watch_ohlcv_symbol(ex_linear, sym, meta["ccxt_symbol"]), name=f"ws-{sym}")
        await asyncio.sleep(0.05)


# =========================
# TICKER & ACTIVE UNIVERSE LOOP
# =========================
async def refresh_ticker_loop(ex_linear: ccxtpro.bybit) -> None:
    while True:
        try:
            now = time.time()
            if not state.eligible_markets or (now - state.last_market_refresh >= MARKET_REFRESH_SEC):
                state.eligible_markets = await fetch_eligible_markets(ex_linear)
                state.last_market_refresh = now
                log.info("[MARKETS] Eligible linear (>=%.0fx): %d", MIN_LEVERAGE, len(state.eligible_markets))

            tickers_raw = await ex_linear.fetch_tickers(params={"category": "linear"})
            new_active: dict[str, dict] = {}
            new_tickers: dict[str, dict] = {}

            for norm_sym, meta in state.eligible_markets.items():
                tk = tickers_raw.get(meta["ccxt_symbol"])
                if not tk:
                    continue
                info = tk.get("info") or {}
                turnover = _f(info.get("turnover24h"), 0.0)
                if turnover < MIN_TURNOVER:
                    continue

                new_active[norm_sym] = meta
                new_tickers[norm_sym] = tk

            state.active_markets = new_active
            state.ticker_cache = new_tickers
            await sync_ws_tasks(ex_linear)

            cached = sum(len(c) for tfs in ex_linear.ohlcvs.values() for c in tfs.values())
            log.debug("[TICKER] Active linear pairs: %d | WS tasks: %d | ccxt cached bars: %d", len(new_active), len(state.ws_tasks), cached)
            
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("[TICKER] Refresh failed: %s", e)

        await asyncio.sleep(TICKER_INTERVAL)


# =========================
# DB WRITER, OPTIONAL HOOKS & CLEANUP
# =========================
async def db_writer_loop(pipeline) -> None:
    while True:
        delay = POLL_INTERVAL - (time.time() % POLL_INTERVAL)
        if delay < 1.0:
            delay += POLL_INTERVAL
        log.debug("[WAIT] Next cycle in %.1f seconds.", delay)
        await asyncio.sleep(delay)
        
        now = time.time()
        now_utc = datetime.now(UTC)
        records = []

        for norm_sym, meta in list(state.active_markets.items()):
            bars_map = state.ohlcv.get(norm_sym)
            if not bars_map:
                continue

            ticker = state.ticker_cache.get(norm_sym, {})
            info = ticker.get("info") or {}

            for bar in list(bars_map.values()):
                records.append({
                    "symbol":         norm_sym,
                    "timestamp":      datetime.fromtimestamp(bar[0] / 1000, tz=UTC),
                    "asset_type":     meta["asset_type"],
                    "market_type":    meta["market_type"],
                    "max_leverage":   meta["max_leverage"],
                    "open":           _f(bar[1], 0.0),
                    "high":           _f(bar[2], 0.0),
                    "low":            _f(bar[3], 0.0),
                    "close":          _f(bar[4], 0.0),
                    "volume":         _f(bar[5], 0.0),
                    "mark_price":     _f(info.get("markPrice")),
                    "index_price":    _f(info.get("indexPrice")),
                    "high_24h":       _f(info.get("highPrice24h")),
                    "low_24h":        _f(info.get("lowPrice24h")),
                    "bid":            _f(info.get("bid1Price") or ticker.get("bid")),
                    "ask":            _f(info.get("ask1Price") or ticker.get("ask")),
                    "bid1_size":      _f(info.get("bid1Size") or ticker.get("bidVolume")),
                    "ask1_size":      _f(info.get("ask1Size") or ticker.get("askVolume")),
                    "vwap":           _f(ticker.get("vwap")),
                    "turnover24h":    _f(info.get("turnover24h"), 0.0),
                    "prev_price_1h":  _f(info.get("prevPrice1h")),
                    "price_24h_pcnt": _f(info.get("price24hPcnt")),
                    "funding":        _f(info.get("fundingRate") or info.get("lastFundingRate")),
                    "oi":             _f(info.get("openInterest")),
                    "oi_value":       _f(info.get("openInterestValue")),
                })

        if records:
            try:
                async with state.pipeline_lock:
                    t0 = time.perf_counter()
                    await asyncio.to_thread(pipeline.run, records, table_name=TABLE_NAME, write_disposition="merge", primary_key=["symbol", "timestamp"])
                    log.debug("[DB] %d candles saved (%d pairs, %.2fs)", len(records), len(state.active_markets), time.perf_counter() - t0)

                    if now - state.last_backfill >= BACKFILL_INTERVAL:
                        await asyncio.to_thread(run_bybit_candles_backfill, list(state.active_markets.values()))
                        state.last_backfill = time.time()
                        _trim_memory()
                        log.info("")
                        log.info("----- Bybit Bot Cycle (3m) ----- %d pairs, %d WS tasks", len(state.active_markets), len(state.ws_tasks))
                    
            except Exception as e:
                log.error("[DB] Upsert / post-hook failed: %s", e)

        if now - state.last_cleanup >= 3600:
            threshold = now_utc - timedelta(hours=CLEANUP_HOURS)
            try:
                async with state.pipeline_lock:
                    def _cleanup():
                        with pipeline.sql_client() as client:
                            tname = client.make_qualified_table_name(TABLE_NAME)
                            client.execute_sql(f"CREATE INDEX IF NOT EXISTS idx_bronze_candles_ts ON {tname} (timestamp)")
                            client.execute_sql(f"DELETE FROM {tname} WHERE timestamp < %s", (threshold,))

                    await asyncio.to_thread(_cleanup)
                log.info("[CLEANUP] candles deleted older than %dh", CLEANUP_HOURS)
                _trim_memory()
            except Exception as e:
                log.error("[CLEANUP] Failed: %s", e)
            state.last_cleanup = now


# =========================
# MAIN
# =========================
async def main() -> None:
    ex_linear = ccxtpro.bybit({"enableRateLimit": True, "options": {"defaultType": "linear", "OHLCVLimit": 10}})

    pipeline = dlt.pipeline(pipeline_name="crypto_candles_bybit", destination=dlt.destinations.postgres(credentials=DB_URL), dataset_name=DATASET_NAME)
    pipeline.abort_packages()

    tasks = [
        asyncio.create_task(refresh_ticker_loop(ex_linear), name="ticker-loop"),
        asyncio.create_task(db_writer_loop(pipeline), name="db-writer")]

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        log.info("Shutdown signal received.")
    finally:
        for t in list(state.ws_tasks.values()) + tasks:
            t.cancel()
        await asyncio.gather(ex_linear.close(), return_exceptions=True)
        log.info("All connections closed.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("[STOP] Bot stopped by user.")
