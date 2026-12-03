# 2026.12.03 18.00 — MEXC Linear (USDT-M Swap) WebSocket Candles Bot
# 2026.12.03 — MEXC Linear (USDT-M Swap) WebSocket Candles Bot (5m + asset_type)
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
DB_URL = os.getenv("DB_URL", "postgresql://sql_admin:sql_pass@postgresql:5432/n8n")

TIMEFRAME         = "5m"      # Natív MEXC Futures 5m WS idősík
POLL_INTERVAL     = 75        # 60-90 sec közötti DB upsert
TICKER_INTERVAL   = 150        # Ticker cache frissítés (1 REST hívás / ciklus)
UNIVERSE_INTERVAL = 900       # Szimbólum lista újraszűrése (15 perc)
CLEANUP_HOURS     = 60        # Megtartott adatok hossza (óra)

MIN_LEVERAGE      = 20        # Minimum tőkeáttét (20x)
MIN_TURNOVER_24H  = 500_000   # Minimum 24h forgalom ($500,000)
MAX_SYMBOLS       = 150       # Biztonsági felső korlát
WS_SHARD_SIZE     = 30        # Max csatorna / WebSocket kapcsolat

TRADFI_BASES = {
    "NVIDIA", "NVDA", "TSLA", "AAPL", "MSFT", "AMZN", "GOOGL", "META", "AMD", "INTC",
    "NFLX", "PLTR", "MSTR", "COIN", "ORCL", "AVGO", "CRM", "UBER", "SHOP", "PYPL",
    "EWY", "SOXS", "SOXL", "KORU", "QQQ", "SPY", "IWM", "TLT",
    "XAUT", "PAXG", "XAU", "XAG", "USOIL", "UKOIL", "NATGAS", "COPPER", "ALUMINUM",
}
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
        self.ohlcv: dict[str, dict[int, list]] = {}   # symbol -> {ts_ms: bar} (utolsó 2 db 5m gyertya)
        self.ticker_cache: dict[str, dict] = {}
        self.leverage_map: dict[str, int] = {}
        self.contract_size_map: dict[str, float] = {}
        self.asset_type_map: dict[str, str] = {}
        self.active_symbols: list[str] = []
        self.last_cleanup: float = time.time()
        self.pipeline_lock = asyncio.Lock()


state = MarketState()


def _create_mexc_client() -> ccxtpro.mexc:
    return ccxtpro.mexc({
        "enableRateLimit": True,
        "options": {"defaultType": "swap"},
    })


# =========================
# UNIVERSE & TICKER DISCOVERY (1 REST CALL)
# =========================
async def refresh_tickers_and_universe(ex_rest: ccxtpro.mexc, reload_markets: bool = False) -> list[str]:
    if reload_markets or not ex_rest.markets:
        await ex_rest.load_markets(reload=reload_markets)

    raw_tickers = await ex_rest.fetch_tickers()

    qualifying: list[tuple[str, float]] = []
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
        qualifying.append((clean_sym, turnover_24h))
        new_ticker_cache[clean_sym] = ticker
        new_lev_map[clean_sym] = max_lev
        new_csize_map[clean_sym] = _safe_float(market.get("contractSize"), default=1.0) or 1.0
        new_atype_map[clean_sym] = classify_asset_type(clean_sym, market)

    qualifying.sort(key=lambda x: x[1], reverse=True)
    selected = [sym for sym, _ in qualifying[:MAX_SYMBOLS]]

    state.ticker_cache = new_ticker_cache
    state.leverage_map = new_lev_map
    state.contract_size_map = new_csize_map
    state.asset_type_map = new_atype_map
    state.active_symbols = selected

    return selected


# =========================
# WEBSOCKET — 5M OHLCV WATCHER
# =========================
async def watch_ohlcv_symbol(exchange: ccxtpro.mexc, symbol: str, start_delay: float = 0.0) -> None:
    if start_delay > 0:
        await asyncio.sleep(start_delay)

    ws_symbol = to_linear(symbol)
    while True:
        try:
            ohlcv = await asyncio.wait_for(
                exchange.watch_ohlcv(ws_symbol, timeframe=TIMEFRAME, limit=2),
                timeout=240.0,
            )
            if ohlcv:
                sym_bars = state.ohlcv.setdefault(symbol, {})
                for bar in ohlcv[-2:]:
                    sym_bars[bar[0]] = bar
                if len(sym_bars) > 2:
                    for old_ts in sorted(sym_bars.keys())[:-2]:
                        del sym_bars[old_ts]
        except asyncio.CancelledError:
            break
        except Exception as e:
            err_txt = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
            log.warning(f"[WS] {symbol} error ({err_txt}) — reconnecting in 3s")
            await asyncio.sleep(3)


# =========================
# UNIVERSE & TICKER LOOP
# =========================
async def ticker_and_universe_loop(ex_rest: ccxtpro.mexc) -> None:
    ws_clients: list[ccxtpro.mexc] = []
    ws_client_counts: list[int] = []
    watcher_tasks: dict[str, tuple[asyncio.Task, int]] = {}
    last_market_reload = time.time()

    def _assign_ws_client() -> tuple[ccxtpro.mexc, int]:
        for idx, count in enumerate(ws_client_counts):
            if count < WS_SHARD_SIZE:
                ws_client_counts[idx] += 1
                return ws_clients[idx], idx
        client = _create_mexc_client()
        ws_clients.append(client)
        ws_client_counts.append(1)
        return client, len(ws_clients) - 1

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

                for sym in current_set - selected_set:
                    task, shard_idx = watcher_tasks.pop(sym)
                    task.cancel()
                    ws_client_counts[shard_idx] = max(0, ws_client_counts[shard_idx] - 1)
                    state.ohlcv.pop(sym, None)

                added = [s for s in selected if s not in watcher_tasks]
                for i, sym in enumerate(added):
                    client, shard_idx = _assign_ws_client()
                    delay = (i % WS_SHARD_SIZE) * 0.12
                    t = asyncio.create_task(watch_ohlcv_symbol(client, sym, start_delay=delay), name=f"ws-mexc-{sym}")
                    watcher_tasks[sym] = (t, shard_idx)

                crypto_cnt = sum(1 for s in selected if state.asset_type_map.get(s) == "crypto")
                tradfi_cnt = len(selected) - crypto_cnt
                log.info(
                    f"[TICKER/UNIVERSE] Aktív: {len(watcher_tasks)} pár (crypto: {crypto_cnt}, tradfi: {tradfi_cnt}) | "
                    f"+{len(added)} / -{len(current_set - selected_set)} | WS: {len(ws_clients)}"
                )
            except Exception as e:
                log.warning(f"[TICKER/UNIVERSE] refresh failed: {type(e).__name__}: {e}")

            await asyncio.sleep(TICKER_INTERVAL)
    finally:
        for task, _ in watcher_tasks.values():
            task.cancel()
        await asyncio.gather(*(c.close() for c in ws_clients), return_exceptions=True)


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
            for sym in list(state.active_symbols):
                bars_map = state.ohlcv.get(sym)
                if not bars_map:
                    continue

                ticker = state.ticker_cache.get(sym) or {}
                info = ticker.get("info") or {}
                last_px = _safe_float(ticker.get("last") or info.get("lastPrice"), default=0.0) or 0.0
                oi_contracts = _safe_float(info.get("holdVol"), default=0.0) or 0.0
                c_size = state.contract_size_map.get(sym, 1.0)
                oi_val = oi_contracts * c_size * last_px if (oi_contracts > 0 and last_px > 0) else 0.0
                a_type = state.asset_type_map.get(sym, "crypto")

                for bar in list(bars_map.values()):
                    records.append({
                        "symbol":        sym,
                        "asset_type":    a_type,
                        "timestamp":     datetime.fromtimestamp(bar[0] / 1000, tz=UTC),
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
                        "prev_price_1h": None,
                        "price24hpcnt":  _safe_float(info.get("riseFallRate")),
                        "funding":       _safe_float(info.get("fundingRate")),
                        "oi":            oi_contracts,
                        "oi_value":      oi_val,
                        "max_leverage":  state.leverage_map.get(sym),
                    })

            if records:
                async with state.pipeline_lock:
                    await asyncio.to_thread(
                        pipeline.run,
                        records,
                        table_name="mexc_candles",
                        write_disposition="merge",
                        primary_key=["symbol", "timestamp"],
                    )
                log.info(f"[DB] Upserted {len(records)} 5m rows ({len(state.active_symbols)} symbols)")
        except Exception as e:
            log.error(f"[DB] Upsert failed: {type(e).__name__}: {e}")

        if now - state.last_cleanup >= 3600:
            threshold = now_utc - timedelta(hours=CLEANUP_HOURS)
            try:
                async with state.pipeline_lock:
                    def _cleanup():
                        with pipeline.sql_client() as client:
                            tname = client.make_qualified_table_name("mexc_candles")
                            client.execute_sql(f"DELETE FROM {tname} WHERE timestamp < %s", (threshold,))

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

    pipeline = dlt.pipeline(
        pipeline_name="crypto_candles_mexc",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name="bronze",
    )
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
