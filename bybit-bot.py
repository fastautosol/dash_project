# 2026.12.28  19.00 — Dynamic Linear WebSocket Candles Bot (psycopg v3 + slim ticker cache + mem diag)
import os
os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
os.environ.setdefault("MALLOC_ARENA_MAX", "2")

import asyncio
import logging
import math
import resource
import signal
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import ccxt.pro as ccxtpro
from psycopg import errors as pg_errors

from bybit_history import (DATASET_NAME, DB_URL, TABLE_NAME, TS_INDEX_NAME, UQ_INDEX_NAME, PersistentDB, _trim_memory, async_bybit_candles_backfill, bootstrap_table_with_dlt)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
log = logging.getLogger("bybit_bot")

# =========================
# CONFIGURATION
# =========================
TIMEFRAME              = "3m"
MIN_LEVERAGE           = 20.0

POLL_INTERVAL           = 15
UPSERT_OFFSET_SEC       = 5         # :05, :20, :35, :50
STOCK_UPSERT_INTERVAL   = 30        # :05, :35
TICKER_INTERVAL         = 60
TICKER_OFFSET_SEC       = 0         # :00 (5 mp-es friss adat a :05-ös upserthez)

UNIVERSE_SYNC_INTERVAL = 300
UNIVERSE_MIN_ENTER     = 1_200_000  # Hiszterézis belépés (USDT / 24h)
UNIVERSE_MIN_EXIT      = 800_000    # Hiszterézis kilépés (USDT / 24h)
BACKFILL_INTERVAL      = 300        # :50 (10 mp tiszta ablak :00-ig)
BACKFILL_OFFSET_SEC    = 25

MARKET_REFRESH_SEC     = 3600       # 1 óra
CLEANUP_HOURS          = 36         # Megőrzött adatok hossza (óra)
MEM_DIAG_INTERVAL      = 300        # 5 perces memória-diagnosztika

WS_MAX_AGE             = 7200       # 2 óránként WS kliens frissítés
WS_MAX_STALE           = 15
UPSERT_CHUNK_SIZE      = 500        # 500 * 25 = 12 500 paraméter (< 65 535 PG limit)
QUALIFIED_TABLE        = f"{DATASET_NAME}.{TABLE_NAME}"

CANDLE_COLS = (
    "symbol", "timestamp", "asset_type", "market_type", "max_leverage", "open", "high", "low", "close", "volume", "mark_price", "index_price", "high_24h", "low_24h", 
    "bid", "ask", "vwap", "turnover24h", "prev_price_1h", "price_24h_pcnt", "funding", "oi", "oi_value", "_dlt_load_id", "_dlt_id")
CANDLE_UPDATE_COLS = tuple(c for c in CANDLE_COLS if c not in ("symbol", "timestamp"))


def _next_aligned_delay(interval_sec: int, offset_sec: int = 0) -> float:
    shifted = (time.time() - offset_sec) % interval_sec
    delay = interval_sec - shifted
    if delay < 0.5:
        delay += interval_sec
    return delay


def _f(value, default=None):
    try:
        if value is None or value == "":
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


@dataclass(slots=True)
class TickerSnapshot:
    bid: float | None
    ask: float | None
    mark_price: float | None
    index_price: float | None
    high_24h: float | None
    low_24h: float | None
    vwap: float | None
    turnover24h: float
    prev_price_1h: float | None
    price_24h_pcnt: float | None
    funding: float | None
    oi: float | None
    oi_value: float | None

# =============================================================================================
def _to_ticker_snapshot(tk: dict) -> TickerSnapshot:
    info = tk.get("info") or {}
    return TickerSnapshot(
        bid=_f(info.get("bid1Price") or tk.get("bid")),
        ask=_f(info.get("ask1Price") or tk.get("ask")),
        mark_price=_f(info.get("markPrice")),
        index_price=_f(info.get("indexPrice")),
        high_24h=_f(info.get("highPrice24h")),
        low_24h=_f(info.get("lowPrice24h")),
        vwap=_f(tk.get("vwap")),
        turnover24h=_f(info.get("turnover24h"), 0.0) or 0.0,
        prev_price_1h=_f(info.get("prevPrice1h")),
        price_24h_pcnt=_f(info.get("price24hPcnt")),
        funding=_f(info.get("fundingRate") or info.get("lastFundingRate")),
        oi=_f(info.get("openInterest")),
        oi_value=_f(info.get("openInterestValue")),
    )

# =============================================================================================
def _extract_eligible_markets(markets: dict) -> dict[str, dict]:
    eligible: dict[str, dict] = {}
    for ccxt_sym, m in markets.items():
        if not m or not m.get("swap") or not m.get("linear") or m.get("quote") != "USDT" or m.get("settle") != "USDT" or m.get("active") is False:
            continue
        info = m.get("info") or {}
        lev = _f((info.get("leverageFilter") or {}).get("maxLeverage"), 0.0)
        if lev < MIN_LEVERAGE:
            continue
        norm_sym = f"{m['base']}/{m['quote']}"
        eligible[norm_sym] = {
            "symbol": norm_sym,
            "ccxt_symbol": ccxt_sym,
            "bybit_id": m["id"],
            "asset_type": _classify_asset_type(info),
            "market_type": "linear",
            "max_leverage": lev}
        
    return eligible


# =========================
# SHARED STATE
# =========================
class MarketState:
    def __init__(self) -> None:
        self.eligible_markets: dict[str, dict] = {}
        self.active_markets: dict[str, dict] = {}
        self.ohlcv: dict[str, dict[int, list]] = {}
        self.flushed_bars: dict[str, dict[int, tuple]] = {}
        self.ticker_cache: dict[str, TickerSnapshot] = {}
        self.ws_tasks: dict[str, asyncio.Task] = {}
        self.ws_created_at: float = time.time()
        self.stale_unwatches: int = 0
        self.last_market_refresh: float = 0.0
        self.last_universe_sync: float = 0.0
        self.last_stock_bucket: int = -1
        self.last_cleanup: float = 0.0
        self.schema_ready: bool = False

state = MarketState()

# =============================================================================================
WS_RETRY_SEC = 5
class _WsErrorBatcher:
    def __init__(self, window_sec: float = 1.5, cooldown_sec: float = 30.0) -> None:
        self.window_sec = window_sec
        self.cooldown_sec = cooldown_sec
        self._buckets: dict[str, dict[str, None]] = {}
        self._last_logged: dict[str, float] = {}
        self._suppressed: dict[str, int] = {}
        self._flush_handle: asyncio.TimerHandle | None = None

    def report(self, norm_sym: str, err: Exception) -> None:
        msg = str(err).strip() or type(err).__name__
        self._buckets.setdefault(msg, {})[norm_sym] = None
        if self._flush_handle is None:
            self._flush_handle = asyncio.get_running_loop().call_later(self.window_sec, self.flush)

    def flush(self) -> None:
        if self._flush_handle is not None:
            self._flush_handle.cancel()
            self._flush_handle = None
        if not self._buckets:
            return
        now = time.monotonic()
        buckets, self._buckets = self._buckets, {}
        for msg, sym_map in buckets.items():
            last = self._last_logged.get(msg)
            if last is not None and (now - last) < self.cooldown_sec:
                self._suppressed[msg] = self._suppressed.get(msg, 0) + 1
                continue
            sup = self._suppressed.pop(msg, 0) if (last is not None and (now - last) <= self.cooldown_sec * 2) else 0
            if len(self._last_logged) > 100:
                cutoff = now - self.cooldown_sec * 2
                self._last_logged = {k: v for k, v in self._last_logged.items() if v >= cutoff}
                self._suppressed = {k: v for k, v in self._suppressed.items() if k in self._last_logged}
            self._last_logged[msg] = now
            syms = list(sym_map)
            sup_note = f" [skipped={sup}x]" if sup else ""
            if len(syms) == 1:
                log.warning("[WS] %s error: %s%s — reconnecting in %ds", syms[0], msg, sup_note, WS_RETRY_SEC)
            else:
                sample = ", ".join(syms[:3])
                extra = f", +{len(syms) - 3}" if len(syms) > 3 else ""
                log.warning("[WS] %d symbols error (%s%s): %s%s — reconnecting in %ds", len(syms), sample, extra, msg, sup_note, WS_RETRY_SEC)

ws_err_batcher = _WsErrorBatcher(window_sec=1.5, cooldown_sec=30.0)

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
            ws_err_batcher.report(norm_sym, e)
            await asyncio.sleep(WS_RETRY_SEC)

# =============================================================================================
async def sync_ws_tasks(ex_linear: ccxtpro.bybit) -> None:
    active_syms = set(state.active_markets.keys())
    current_syms = set(state.ws_tasks.keys())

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

    added = sorted(active_syms - current_syms)
    for i, sym in enumerate(added):
        meta = state.active_markets[sym]
        state.ws_tasks[sym] = asyncio.create_task(watch_ohlcv_symbol(ex_linear, sym, meta["ccxt_symbol"], start_delay=i * 0.05), name=f"ws-{sym}")

# =============================================================================================
async def recycle_ws_client(ex_linear: ccxtpro.bybit, reason: str) -> ccxtpro.bybit:
    log.info("[WS] Recycling Bybit WS client (%s)...", reason)
    old_tasks = list(state.ws_tasks.values())
    state.ws_tasks.clear()
    for t in old_tasks:
        t.cancel()
    if old_tasks:
        await asyncio.gather(*old_tasks, return_exceptions=True)

    cached_markets = ex_linear.markets
    ex_linear.ohlcvs.clear()
    ex_linear.tickers.clear()
    try:
        await asyncio.wait_for(ex_linear.close(), timeout=10.0)
    except Exception:
        pass
    ex_linear.markets = {}
    del ex_linear

    new_client = _create_bybit_client()
    try:
        markets = await new_client.load_markets(reload=True)
        new_client.tickers.clear()
        state.eligible_markets = _extract_eligible_markets(markets)
        state.last_market_refresh = time.time()
    except Exception as e:
        log.warning("[WS] load_markets failed on recycle (%s) — reusing cached markets", e)
        if cached_markets:
            new_client.set_markets(cached_markets)
    del cached_markets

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
                markets = await ex_linear.load_markets(reload=True)
                state.eligible_markets = _extract_eligible_markets(markets)
                state.last_market_refresh = now
                ex_linear.tickers.clear()
                _trim_memory()
                log.info("[MARKETS] Eligible linear (>=%.0fx): %d", MIN_LEVERAGE, len(state.eligible_markets))

            tickers_raw = await ex_linear.fetch_tickers(params={"category": "linear"})
            ex_linear.tickers.clear()

            should_sync = (not state.active_markets) or ((now - state.last_universe_sync) >= UNIVERSE_SYNC_INTERVAL)
            if should_sync:
                cur_active = set(state.active_markets.keys())
                new_active: dict[str, dict] = {}
                new_tickers: dict[str, TickerSnapshot] = {}

                for norm_sym, meta in state.eligible_markets.items():
                    tk = tickers_raw.get(meta["ccxt_symbol"])
                    if not tk:
                        continue
                    snap = _to_ticker_snapshot(tk)
                    threshold = UNIVERSE_MIN_EXIT if norm_sym in cur_active else UNIVERSE_MIN_ENTER
                    if snap.turnover24h < threshold:
                        continue
                    new_active[norm_sym] = meta
                    new_tickers[norm_sym] = snap

                state.active_markets = new_active
                state.ticker_cache = new_tickers
                state.last_universe_sync = now
            else:
                for norm_sym, meta in list(state.active_markets.items()):
                    tk = tickers_raw.get(meta["ccxt_symbol"])
                    if tk:
                        state.ticker_cache[norm_sym] = _to_ticker_snapshot(tk)
            del tickers_raw

            if (now - state.ws_created_at) >= WS_MAX_AGE or state.stale_unwatches >= WS_MAX_STALE:
                reason = f"age={int(now - state.ws_created_at)}s, stale={state.stale_unwatches}"
                ex_holder["client"] = await recycle_ws_client(ex_linear, reason)
                ex_linear = ex_holder["client"]
            elif should_sync:
                await sync_ws_tasks(ex_linear)

            cached = sum(len(c) for tfs in ex_linear.ohlcvs.values() for c in tfs.values())
            log.debug("[TICKER] Active: %d | WS: %d | cached bars: %d | sync=%s", len(state.active_markets), len(state.ws_tasks), cached, should_sync)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("[TICKER] Refresh failed: %s", e)

        await asyncio.sleep(_next_aligned_delay(TICKER_INTERVAL, TICKER_OFFSET_SEC))


# =========================
# DB WRITER, BACKFILL & CLEANUP
# =========================
async def db_writer_loop(db: PersistentDB) -> None:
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

            tk = state.ticker_cache.get(norm_sym)
            sym_flushed = state.flushed_bars.setdefault(norm_sym, {})

            bid = tk.bid if tk else None
            ask = tk.ask if tk else None
            mark_p = tk.mark_price if tk else None
            turnover = tk.turnover24h if tk else 0.0
            funding = tk.funding if tk else None
            oi = tk.oi if tk else None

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
                    "index_price":    tk.index_price if tk else None,
                    "high_24h":       tk.high_24h if tk else None,
                    "low_24h":        tk.low_24h if tk else None,
                    "bid":            bid,
                    "ask":            ask,
                    "vwap":           tk.vwap if tk else None,
                    "turnover24h":    turnover,
                    "prev_price_1h":  tk.prev_price_1h if tk else None,
                    "price_24h_pcnt": tk.price_24h_pcnt if tk else None,
                    "funding":        funding,
                    "oi":             oi,
                    "oi_value":       tk.oi_value if tk else None,
                })

        if records:
            try:
                t0 = time.perf_counter()
                if not state.schema_ready:
                    inserted_by_dlt = await asyncio.to_thread(bootstrap_table_with_dlt, db, DATASET_NAME, TABLE_NAME, UQ_INDEX_NAME, TS_INDEX_NAME, records, "bybit_bot")
                    state.schema_ready = True
                    if not inserted_by_dlt:
                        await asyncio.to_thread(db.upsert_rows, QUALIFIED_TABLE, records, CANDLE_COLS, CANDLE_UPDATE_COLS, UPSERT_CHUNK_SIZE, "fast")
                else:
                    await asyncio.to_thread(db.upsert_rows, QUALIFIED_TABLE, records, CANDLE_COLS, CANDLE_UPDATE_COLS, UPSERT_CHUNK_SIZE, "fast")

                for norm_sym, ts_ms, bar_sig in pending_marks:
                    f_map = state.flushed_bars.setdefault(norm_sym, {})
                    f_map[ts_ms] = bar_sig
                    if len(f_map) > 4:
                        for old_ts in sorted(f_map.keys())[:-4]:
                            del f_map[old_ts]

                if include_stocks:
                    state.last_stock_bucket = stock_bucket

                log.debug("[DB] %d candles saved (%d pairs, stocks=%s, %.2fs)", len(records), len(state.active_markets), include_stocks, time.perf_counter() - t0)
            except pg_errors.UndefinedTable:
                state.schema_ready = False
                log.error("[DB] Table missing — will re-bootstrap on next cycle")
            except Exception as e:
                log.error("[DB] Upsert failed: %s", e)
        elif include_stocks:
            state.last_stock_bucket = stock_bucket

        if state.schema_ready and (now - state.last_cleanup >= 3600 * 3):
            threshold = now_utc - timedelta(hours=CLEANUP_HOURS)
            try:
                await asyncio.to_thread(db.execute, f"DELETE FROM {QUALIFIED_TABLE} WHERE timestamp < %s", (threshold,))
                log.info("[CLEANUP] candles deleted older than %dh", CLEANUP_HOURS)
                _trim_memory()
            except Exception as e:
                log.error("[CLEANUP] Failed: %s", e)
            state.last_cleanup = now


# =============================================================================================
async def backfill_loop(db: PersistentDB) -> None:
    while not (state.schema_ready and state.active_markets):
        await asyncio.sleep(2)

    checked_syms: set[str] = set()
    last_full_check = 0.0

    while True:
        now = time.time()
        cur_syms = set(state.active_markets.keys())
        checked_syms &= cur_syms  # kikerült pár újrabelépéskor újra ellenőrizve legyen

        is_full = (now - last_full_check) >= 3600
        target_syms = cur_syms if is_full else (cur_syms - checked_syms)

        if target_syms:
            try:
                markets = [state.active_markets[s] for s in sorted(target_syms)]
                await async_bybit_candles_backfill(markets=markets, schema_already_ready=state.schema_ready, db=db)
                checked_syms |= target_syms
                if is_full:
                    last_full_check = now
                log.debug("----- Bybit Backfill (3m) ----- checked=%d (total=%d, ws=%d)", len(target_syms), len(cur_syms), len(state.ws_tasks))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.error("[BACKFILL] Failed: %s", e)

        await asyncio.sleep(_next_aligned_delay(BACKFILL_INTERVAL, BACKFILL_OFFSET_SEC))



# =============================================================================================
async def mem_diag_loop(ex_holder: dict[str, ccxtpro.bybit]) -> None:
    while True:
        await asyncio.sleep(MEM_DIAG_INTERVAL)
        peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
        try:
            with open("/proc/self/status") as f:
                vm_rss = next(line for line in f if line.startswith("VmRSS:")).split()[1]
                cur_mb = int(vm_rss) / 1024
        except Exception:
            cur_mb = peak_mb
        ex = ex_holder["client"]
        clients = getattr(ex, "clients", {})
        subs = sum(len(getattr(c, "subscriptions", {})) for c in clients.values())
        log.info(
            "[MEM] cur=%.1fMB peak=%.1fMB threads=%d tasks=%d clients=%d subs=%d ex_ohlcvs=%d ex_tickers=%d cache=%d",
            cur_mb, peak_mb, threading.active_count(), len(asyncio.all_tasks()),
            len(clients), subs, len(getattr(ex, "ohlcvs", {})), len(getattr(ex, "tickers", {})), len(state.ticker_cache))


# =========================
# MAIN + SUPERVISOR
# =========================
async def main() -> bool:
    """Visszatérés: True tiszta shutdown esetén."""
    db = PersistentDB(DB_URL)
    if await asyncio.to_thread(db.table_exists, QUALIFIED_TABLE):
        await asyncio.to_thread(db.ensure_indexes, DATASET_NAME, TABLE_NAME, UQ_INDEX_NAME, TS_INDEX_NAME)
        state.schema_ready = True
        log.info("[INIT] Table %s ready (dlt skipped).", QUALIFIED_TABLE)

    ex_holder = {"client": _create_bybit_client()}
    state.ws_created_at = time.time()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    tasks = [
        asyncio.create_task(refresh_ticker_loop(ex_holder), name="ticker-loop"),
        asyncio.create_task(db_writer_loop(db), name="db-writer"),
        asyncio.create_task(backfill_loop(db), name="backfill-loop"),
        asyncio.create_task(mem_diag_loop(ex_holder), name="mem-diag"),
    ]
    stop_task = asyncio.create_task(stop_event.wait(), name="stop-signal")

    try:
        done, _ = await asyncio.wait([stop_task, *tasks], return_when=asyncio.FIRST_COMPLETED)
        if stop_task in done:
            log.info("[SHUTDOWN] Signal received.")
            return True
        for t in done:
            exc = t.exception()
            if exc:
                raise exc
        return False
        
    finally:
        stop_task.cancel()
        for t in list(state.ws_tasks.values()) + tasks:
            t.cancel()           
        await asyncio.gather(*tasks, stop_task, return_exceptions=True)
        ws_err_batcher.flush()
        await asyncio.gather(asyncio.wait_for(ex_holder["client"].close(), timeout=10.0), return_exceptions=True)
        db.close()
        log.info("[SHUTDOWN] All connections closed.")


# =============================================================================================
async def run_forever() -> None:
    backoff = 5
    while True:
        started = time.time()
        try:
            clean_exit = await main()
            if clean_exit:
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
            state.ticker_cache.clear()
            state.ws_tasks.clear()
            state.last_stock_bucket = -1
            state.last_universe_sync = 0.0
            _trim_memory()


if __name__ == "__main__":
    try:
        asyncio.run(run_forever())
    except KeyboardInterrupt:
        log.info("[STOP] Bot stopped by user.")
