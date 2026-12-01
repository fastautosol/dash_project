# 2026.11.30 — Crypto-only WebSocket Candles Bot (limit=2 lezárt gyertya védelemmel)
import asyncio
import ccxt.pro as ccxtpro
import dlt
from datetime import datetime, UTC, timedelta
import time
import logging
import os

os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
log = logging.getLogger(__name__)

# =========================
# CONFIGURATION
# =========================
DB_URL = "postgresql://sql_admin:sql_pass@postgresql:5432/n8n"

CRYPTO_SYMBOLS = [
    "BTC/USDT", "ETH/USDT", "SOL/USDT", "BNB/USDT", "XRP/USDT", "SUI/USDT", "HYPE/USDT", "ARB/USDT", "ETC/USDT", "COMP/USDT",
    "AVAX/USDT", "AXS/USDT", "LINK/USDT", "BCH/USDT", "TIA/USDT", "ZEN/USDT", "NEAR/USDT", "AAVE/USDT", "LTC/USDT", "ICP/USDT"]

POLL_INTERVAL = 90      # Seconds between DB upserts
TICKER_INTERVAL = 180   # Seconds between ticker cache refreshes (funding/OI/turnover)
CLEANUP_HOURS = 60      # Hours of data to retain


def to_linear(symbol: str) -> str:
    return f"{symbol}:USDT"


# =========================
# SHARED STATE
# =========================
class MarketState:
    def __init__(self) -> None:
        self.ohlcv: dict[str, dict[int, list]] = {}  # symbol -> {ts_ms: bar} (utolsó 2 gyertya)
        self.ticker_cache: dict[str, dict] = {}
        self.last_ticker_fetch: float = 0.0
        self.last_cleanup: float = 0.0
        self.pipeline_lock = asyncio.Lock()

state = MarketState()

# =========================
# WEBSOCKET — OHLCV WATCHER
# =========================
async def watch_ohlcv_symbol(exchange: ccxtpro.bybit, symbol: str) -> None:
    ws_symbol = to_linear(symbol)
    while True:
        try:
            ohlcv = await exchange.watch_ohlcv(ws_symbol, timeframe="3m", limit=2)
            if ohlcv:
                sym_bars = state.ohlcv.setdefault(symbol, {})
                for bar in ohlcv[-2:]:
                    sym_bars[bar[0]] = bar
                if len(sym_bars) > 2:
                    for old_ts in sorted(sym_bars.keys())[:-2]:
                        del sym_bars[old_ts]
        except Exception as e:
            log.warning(f"[WS] {symbol} error: {e} — reconnecting in 3s")
            await asyncio.sleep(3)


# =========================
# TICKER CACHE REFRESH (funding / OI / turnover / 24h change)
# =========================
async def refresh_ticker_cache(ex_linear: ccxtpro.bybit) -> None:
    while True:
        try:
            linear_symbols = [to_linear(s) for s in CRYPTO_SYMBOLS]
            linear_tickers_raw = await ex_linear.fetch_tickers(symbols=linear_symbols)
            state.ticker_cache = {sym: linear_tickers_raw[to_linear(sym)] for sym in CRYPTO_SYMBOLS if to_linear(sym) in linear_tickers_raw}
            state.last_ticker_fetch = time.time()
            log.info(f"[TICKER] Updated {len(state.ticker_cache)} CRYPTO SYMBOLS")
        except Exception as e:
            log.warning(f"[TICKER] refresh failed: {e}")
        await asyncio.sleep(TICKER_INTERVAL)


# =========================
# DB WRITER & CLEANUP LOOP
# =========================
def _safe_float(value, default=0.0) -> float:
    try:
        if value is None:
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


async def db_writer_loop(pipeline) -> None:
    while True:
        await asyncio.sleep(POLL_INTERVAL)
        now = time.time()
        now_utc = datetime.now(UTC)
        records = []

        # 1. Build records (utolsó 2 gyertya / pár -> a lezárt előző gyertya végső értéke is mentésre kerül)
        for sym in CRYPTO_SYMBOLS:
            bars_map = state.ohlcv.get(sym)
            if not bars_map:
                continue

            ticker = state.ticker_cache.get(sym, {})
            info = ticker.get("info", {}) if ticker else {}

            for bar in list(bars_map.values()):
                records.append({
                    "symbol":       sym,
                    "timestamp":    datetime.fromtimestamp(bar[0] / 1000, tz=UTC),
                    "open":         _safe_float(bar[1]),
                    "high":         _safe_float(bar[2]),
                    "low":          _safe_float(bar[3]),
                    "close":        _safe_float(bar[4]),
                    "volume":       _safe_float(bar[5]),
                     "bid":         _safe_float(info.get("bid1Price")),
                    "ask":          _safe_float(info.get("ask1Price")),
                    "bid1_size":    _safe_float(info.get("bid1Size")),
                    "ask1_size":    _safe_float(info.get("ask1Size")),
                    "vwap":         _safe_float(ticker.get("vwap")) if ticker else None,
                    "turnover24h":  _safe_float(info.get("turnover24h")),
                    "prev_price_1h":  _safe_float(info.get("prevPrice1h")),
                    "price24hpcnt": _safe_float(info.get("price24hPcnt")),
                    "funding":      _safe_float(info.get("fundingRate") or info.get("lastFundingRate")),
                    "oi":           _safe_float(info.get("openInterest")),
                    "oi_value":     _safe_float(info.get("openInterestValue")),

                })

        # 2. Upsert to database
        if records:
            try:
                async with state.pipeline_lock:
                    await asyncio.to_thread(pipeline.run, records, table_name="bybit_candles", write_disposition="merge", primary_key=["symbol", "timestamp"])
            except Exception as e:
                log.error(f"[DB] Upsert failed: {e}")

        # 3. Hourly Cleanup
        if now - state.last_cleanup >= 3600:
            threshold = now_utc - timedelta(hours=CLEANUP_HOURS)
            try:
                async with state.pipeline_lock:
                    def _cleanup():
                        with pipeline.sql_client() as client:
                            tname = client.make_qualified_table_name("bybit_candles")
                            client.execute_sql(f"DELETE FROM {tname} WHERE timestamp < %s", (threshold,))

                    await asyncio.to_thread(_cleanup)
                log.info(f"[CLEANUP] Removed data older than {CLEANUP_HOURS}h")
            except Exception as e:
                log.error(f"[CLEANUP] Failed: {e}")
            state.last_cleanup = now


# =========================
# MAIN
# =========================
async def main() -> None:
    ex_linear = ccxtpro.bybit({"enableRateLimit": True, "options": {"defaultType": "linear"}})

    pipeline = dlt.pipeline(
        pipeline_name="crypto_candles_bybit",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name="bybit_data")
    pipeline.abort_packages()

    tasks = [asyncio.create_task(watch_ohlcv_symbol(ex_linear, sym), name=f"ws-linear-{sym}") for sym in CRYPTO_SYMBOLS]
    tasks.append(asyncio.create_task(refresh_ticker_cache(ex_linear), name="ticker-cache"))
    tasks.append(asyncio.create_task(db_writer_loop(pipeline), name="db-writer"))

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        log.info("Shutdown signal received.")
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(ex_linear.close(), return_exceptions=True)
        log.info("All connections closed. Bye.")


if __name__ == "__main__":
    asyncio.run(main())
