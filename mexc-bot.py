# 2026.12.10  19.00 — MEXC Linear (USDT-M Swap) WebSocket Candles Bot
import asyncio
import ccxt.pro as ccxtpro
import dlt
from datetime import datetime, UTC, timedelta
import time
import logging
import os
import json
import urllib.request
import random

os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
log = logging.getLogger(__name__)

# =========================
# CONFIGURATION
# =========================
DB_URL = os.getenv("DB_URL", "postgresql://sql_admin:sql_pass@postgresql:5432/n8n")
ALERT_EVAL_URL = os.getenv("ALERT_EVAL_URL", "https://crypto.fastautosol.com/api/alerts/evaluate")

TIMEFRAME          = "5m"      # Native MEXC Futures 5m WS timeframe
POLL_INTERVAL      = 30        # DB upsert interval (sec)
TICKER_INTERVAL    = 300       # Ticker cache refresh (1 bulk REST call / cycle)
UNIVERSE_INTERVAL  = 900       # Full market reload interval (15 min)
CLEANUP_HOURS      = 60        # Retention window (hours)

MIN_LEVERAGE       = 20        # Minimum maxLeverage (20x)
MIN_TURNOVER_24H   = 500_000   # Minimum 24h turnover ($500,000)
MAX_CRYPTO_SYMBOLS = 200       # Dedicated cap for crypto pairs
MAX_TRADFI_SYMBOLS = 50        # Dedicated cap for TradFi pairs
WS_SHARD_SIZE      = 30        # Channels per WebSocket client

TRADFI_BASES = {
    "NVIDIA", "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "GOOGL", "META", "AMD", "INTC",
    "NFLX", "PLTR", "MSTR", "COIN", "ORCL", "AVGO", "CRM", "UBER", "SHOP", "PYPL",
    "EWY", "SOXS", "SOXL", "KORU", "QQQ", "SPY", "IWM", "TLT",
    "XAUT", "PAXG", "XAU", "XAG", "USOIL", "UKOIL", "NATGAS", "COPPER", "ALUMINUM"}
TRADFI_PLATE_KEYWORDS = ("STOCK", "TRADFI", "ETF", "COMMODITY", "METAL", "INDEX", "FOREX")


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
# SHARED STATE
# =========================
class MarketState:
    def __init__(self) -> None:
        self.ohlcv: dict[str, dict[int, list]] = {}      # symbol -> {ts_ms: bar}
        self.flushed_bars: dict[str, dict[int, tuple]] = {}  # symbol -> {ts_ms: bar_tuple}
        self.ticker_cache: dict[str, dict] = {}
        self.leverage_map: dict[str, int] = {}
        self.contract_size_map: dict[str, float] = {}
        self.asset_type_map: dict[str, str] = {}
        self.active_symbols: list[str] = []
        self.ticker_updated_at: datetime | None = None
        self.last_snapshot_ts: datetime | None = None
        self.last_cleanup: float = time.time()
        self.pipeline_lock = asyncio.Lock()

state = MarketState()


def _create_mexc_client() -> ccxtpro.mexc:
    return ccxtpro.mexc({"enableRateLimit": True, "options": {"defaultType": "swap", "keepAlive": 15000, "newUpdates": True}})


# =========================
# UNIVERSE & TICKER DISCOVERY (1 REST CALL)
# =========================
async def refresh_tickers_and_universe(ex_rest: ccxtpro.mexc, reload_markets: bool = False) -> list[str]:
    if reload_markets or not ex_rest.markets:
        await ex_rest.load_markets(reload=reload_markets)

    raw_tickers = await ex_rest.fetch_tickers()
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
        if max_lev < MIN_LEVERAGE:
            continue

        ticker = raw_tickers.get(ccxt_sym)
        if not ticker:
            continue

        t_info = ticker.get("info") or {}
        turnover_24h = _safe_float(ticker.get("quoteVolume") or t_info.get("amount24"), default=0.0) or 0.0
        if turnover_24h < MIN_TURNOVER_24H:
            continue

        clean_sym = ccxt_sym.replace(":USDT", "")
        a_type = classify_asset_type(clean_sym, market)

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

    selected = ([sym for sym, _ in crypto_qualifying[:MAX_CRYPTO_SYMBOLS]] + [sym for sym, _ in tradfi_qualifying[:MAX_TRADFI_SYMBOLS]])

    state.ticker_cache = new_ticker_cache
    state.leverage_map = new_lev_map
    state.contract_size_map = new_csize_map
    state.asset_type_map = new_atype_map
    state.active_symbols = selected
    state.ticker_updated_at = datetime.now(UTC).replace(second=0, microsecond=0)

    return selected


# =========================
# WEBSOCKET SHARD POOL & 5M OHLCV WATCHER
# =========================
class WsShardPool:
    def __init__(self) -> None:
        self.clients: list[ccxtpro.mexc] = []
        self.counts: list[int] = []
        self.locks: list[asyncio.Lock] = []

    def assign(self) -> int:
        for idx, count in enumerate(self.counts):
            if count < WS_SHARD_SIZE:
                self.counts[idx] += 1
                return idx
        self.clients.append(_create_mexc_client())
        self.counts.append(1)
        self.locks.append(asyncio.Lock())
        return len(self.clients) - 1

    def release(self, idx: int) -> None:
        if 0 <= idx < len(self.counts):
            self.counts[idx] = max(0, self.counts[idx] - 1)

    def get(self, idx: int) -> ccxtpro.mexc:
        return self.clients[idx]

    async def reset(self, idx: int, failed_client: ccxtpro.mexc) -> None:
        """Shard-szintű zárás és új kliens létrehozása (30 pár közül egyszerre csak 1 futtatja)."""
        async with self.locks[idx]:
            if self.clients[idx] is not failed_client:
                return
            log.warning(f"[WS SHARD {idx}] Resetting dead WebSocket client...")
            try:
                await failed_client.close()
            except Exception:
                pass
            self.clients[idx] = _create_mexc_client()
            await asyncio.sleep(1.5)

    async def close_all(self) -> None:
        await asyncio.gather(*(c.close() for c in self.clients), return_exceptions=True)


async def watch_ohlcv_symbol(shard_pool: WsShardPool, shard_idx: int, symbol: str, start_delay: float = 0.0) -> None:
    if start_delay > 0:
        await asyncio.sleep(start_delay)

    ws_symbol = to_linear(symbol)
    while True:
        exchange = shard_pool.get(shard_idx)
        try:
            ohlcv = await exchange.watch_ohlcv(ws_symbol, timeframe=TIMEFRAME, limit=2)
            if ohlcv:
                sym_bars = state.ohlcv.setdefault(symbol, {})
                for bar in ohlcv[-2:]:
                    sym_bars[bar[0]] = bar
                if len(sym_bars) > 2:
                    for old_ts in sorted(sym_bars.keys())[:-2]:
                        del sym_bars[old_ts]
        except asyncio.CancelledError:
            try:
                if hasattr(exchange, "un_watch_ohlcv"):
                    await asyncio.wait_for(exchange.un_watch_ohlcv(ws_symbol, timeframe=TIMEFRAME), timeout=3.0)
            except BaseException:
                pass
            break
        except Exception as e:
            err_txt = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
            log.warning(f"[WS] {symbol} error ({err_txt}) — reconnecting")
            await shard_pool.reset(shard_idx, exchange)
            await asyncio.sleep(random.uniform(0.3, 2.5))


# =========================
# UNIVERSE & TICKER LOOP
# =========================
async def ticker_and_universe_loop(ex_rest: ccxtpro.mexc) -> None:
    shard_pool = WsShardPool()
    watcher_tasks: dict[str, tuple[asyncio.Task, int]] = {}
    last_market_reload = time.time()

    try:
        while True:
            now = time.time()
            need_reload = (now - last_market_reload) >= UNIVERSE_INTERVAL
            try:
                selected = await refresh_tickers_and_universe(ex_rest, reload_markets=need_reload)
                if need_reload:
                    last_market_reload = now

                selected_set = set(selected)
                current_set = set(watcher_tasks.keys())

                removed = current_set - selected_set
                removed_tasks = []
                for sym in removed:
                    task, shard_idx = watcher_tasks.pop(sym)
                    task.cancel()
                    shard_pool.release(shard_idx)
                    state.ohlcv.pop(sym, None)
                    state.flushed_bars.pop(sym, None)
                    removed_tasks.append(task)

                if removed_tasks:
                    await asyncio.gather(*removed_tasks, return_exceptions=True)

                added = [s for s in selected if s not in watcher_tasks]
                for i, sym in enumerate(added):
                    shard_idx = shard_pool.assign()
                    delay = i * 0.05
                    t = asyncio.create_task(
                        watch_ohlcv_symbol(shard_pool, shard_idx, sym, start_delay=delay),
                        name=f"ws-mexc-{sym}",
                    )
                    watcher_tasks[sym] = (t, shard_idx)

                crypto_cnt = sum(1 for s in selected if state.asset_type_map.get(s) == "crypto")
                tradfi_cnt = len(selected) - crypto_cnt
                log.info("")
                log.info(
                    f"[TICKER/UNIVERSE] Active: {len(watcher_tasks)} pairs (crypto: {crypto_cnt}, tradfi: {tradfi_cnt}) | "
                    f"+{len(added)} / -{len(removed)} | WS shards: {len(shard_pool.clients)}"
                )
            except Exception as e:
                log.warning(f"[TICKER/UNIVERSE] refresh failed: {type(e).__name__}: {e}")

            await asyncio.sleep(TICKER_INTERVAL)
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
# DB WRITER & CLEANUP LOOP
# =========================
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
                    # Skip unchanged closed candles; always upsert the active (latest) candle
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
                    await asyncio.to_thread(pipeline.run, records, table_name="mexc_candles", write_disposition="merge", primary_key=["symbol", "timestamp"])
                for sym, ts_ms, bar_sig in pending_marks:
                    f_map = state.flushed_bars.setdefault(sym, {})
                    f_map[ts_ms] = bar_sig
                    if len(f_map) > 4:
                        for old_ts in sorted(f_map.keys())[:-4]:
                            del f_map[old_ts]

                #log.info(f"[DB] Upserted {len(records)} 5m rows ({len(state.active_symbols)} symbols)")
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

                    snapshots.append({"symbol": sym, "timestamp": snap_ts, "open_interest": hold,
                        "open_interest_usdt": (hold * csize * ref_px) if (hold is not None and ref_px is not None) else None,
                        "funding": _safe_float(info.get("fundingRate"), default=None), "last_price": last, "mark_price": mark})

                if snapshots:
                    async with state.pipeline_lock:
                        await asyncio.to_thread(pipeline.run, snapshots, table_name="mexc_snapshots", write_disposition="merge", primary_key=["symbol", "timestamp"])
                    state.last_snapshot_ts = snap_ts
                    log.info(f"[DB] Upserted {len(snapshots)} snapshot rows")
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
                            client.execute_sql(f"DELETE FROM {t_candles} WHERE timestamp < %s", (threshold,))
                            t_snaps = client.make_qualified_table_name("mexc_snapshots")
                            client.execute_sql(f"CREATE INDEX IF NOT EXISTS idx_mexc_snapshots_ts ON {t_snaps} (timestamp)")
                            client.execute_sql(f"DELETE FROM {t_snaps} WHERE timestamp < %s", (threshold,))
                            
                    await asyncio.to_thread(_cleanup)
                log.info(f"[CLEANUP] Removed mexc_candles older than {CLEANUP_HOURS}h")
            except Exception as e:
                log.error(f"[CLEANUP] Failed: {type(e).__name__}: {e}")
            state.last_cleanup = now


# =========================
# MAIN
# =========================
async def main() -> None:
    ex_rest = _create_mexc_client()

    pipeline = dlt.pipeline(pipeline_name="crypto_candles_mexc", destination=dlt.destinations.postgres(credentials=DB_URL), dataset_name="bronze")
    pipeline.abort_packages()

    tasks = [
        asyncio.create_task(ticker_and_universe_loop(ex_rest), name="mexc-universe-ticker"),
        asyncio.create_task(db_writer_loop(pipeline), name="mexc-db-writer"),
    ]

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        log.info("Shutdown signal received.")
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(ex_rest.close(), return_exceptions=True)
        log.info("All MEXC connections closed. Bye.")


if __name__ == "__main__":
    asyncio.run(main())
