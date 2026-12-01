# 2026.12.01 —  Bybit adatgyűjtő (5m Tickers via dlt + 5m REST OHLCV psycopg3 COPY Upsert)
import asyncio
import math
import time
import logging
import os
from datetime import datetime, UTC, timedelta
import ccxt.async_support as ccxt
import dlt
from sqlalchemy import create_engine, text
from bybit_silver import run_bybit_silver_transformation

os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
log = logging.getLogger("bybit_bot")

# =========================================================
# 1. CONFIG & DB ENGINES
# =========================================================
PG_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
PG_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
PG_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
PG_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))

DB_URL    = f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"
DB_CONFIG = f"postgresql+psycopg://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"
sql_engine = create_engine(DB_CONFIG, pool_size=5, max_overflow=5, pool_pre_ping=True)

MIN_LEVERAGE          = 25.0
MIN_TURNOVER          = 1_000_000   # USDT / 24h (linear párokra)
TICKER_INTERVAL       = 300         # 5 perc (screener + silver)
CANDLE_INTERVAL       = 150         # 2.5 perc (5m gyertyákhoz optimális, nem terheli túl az API-t)
CANDLE_OFFSET_SEC     = 20          # Biztonságos eltolás az 5 perces ticker+silver ciklushoz képest
MARKET_REFRESH_SEC    = 3600        # 1 óra (piaci univerzum frissítése)
CLEANUP_HOURS_TICKERS = 120         # 5 nap ticker történet
CLEANUP_HOURS_CANDLES = 48          # 48 óra (576 db 5m gyertya)

BACKFILL_LIMIT        = 300         # 25 óra (300 db 5m gyertya)
MIN_VALID_BACKFILL    = 280         # Ennyi gyertya alatt a DB ellenőrzés újratölti a párt
INCREMENTAL_LIMIT     = 6           # 30 perc átfedés, hogy egy hibázott kör után se maradjon lyuk
OHLCV_CONCURRENCY     = 5           # Burst elkerülése Bybit 10006 rate limit ellen

T_TICKER              = "bybit_tickers"
T_CANDLE              = "bronze.bybit_candles"

SPOT_XSTOCK_SYMBOLS = ["AAPLX/USDT", "TSLAX/USDT", "NVDAX/USDT", "AMZNX/USDT", "COINX/USDT", "CRCLX/USDT", "METAX/USDT", "HOODX/USDT", "GOOGLX/USDT"]

def _f(value, default=None):
    try:
        if value is None:
            return default
        x = float(value)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def _dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


def _classify_asset_type(info: dict) -> str:
    sym_type = str(info.get("symbolType") or "").strip().lower()
    market_region = str(info.get("marketRegion") or "").strip()
    underlying = str(info.get("underlyingTicker") or "").strip()
    if sym_type in {"stock", "etf", "commodity", "forex", "tradfi"} or market_region or underlying:
        return "tradfi"
    return "crypto"


# =========================================================
# 2. SHARED RUNTIME STATE
# =========================================================
class BotState:
    def __init__(self) -> None:
        self.eligible_markets: dict[str, dict] = {}
        self.active_markets: dict[str, dict] = {}
        self.backfilled_symbols: set[str] = set()
        self.last_candle_sig: dict[tuple[str, int], tuple[float, float]] = {}
        self.db_lock = asyncio.Lock()
        self.ready_event = asyncio.Event()


state = BotState()


# =========================================================
# 3. DB SCHEMA, BACKFILL ELLENŐRZÉS & PSYCOPG3 COPY UPSERT
# =========================================================
def ensure_candle_table() -> None:
    with sql_engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS bronze;"))
        conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS {T_CANDLE} (
                symbol      VARCHAR NOT NULL,
                timestamp   TIMESTAMPTZ NOT NULL,
                asset_type  VARCHAR NOT NULL,
                market_type VARCHAR NOT NULL,
                open        DOUBLE PRECISION NOT NULL,
                high        DOUBLE PRECISION NOT NULL,
                low         DOUBLE PRECISION NOT NULL,
                close       DOUBLE PRECISION NOT NULL,
                volume      DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (symbol, timestamp)
            );
        """))
        conn.execute(text(f"CREATE INDEX IF NOT EXISTS idx_bronze_candles_ts ON {T_CANDLE} (timestamp);"))


def load_backfilled_from_db() -> set[str]:
    with sql_engine.begin() as conn:
        res = conn.execute(
            text(f"""
                SELECT symbol
                FROM {T_CANDLE}
                WHERE timestamp >= NOW() - INTERVAL '26 hours'
                GROUP BY symbol
                HAVING COUNT(*) >= :min_cnt
            """),
            {"min_cnt": MIN_VALID_BACKFILL},
        )
        return {row[0] for row in res}


def upsert_candles_sync(rows: list[tuple]) -> None:
    if not rows:
        return

    with sql_engine.begin() as conn:
        raw_cur = conn.connection.driver_connection.cursor()
        raw_cur.execute(f"""
            CREATE TEMP TABLE tmp_candles (
                LIKE {T_CANDLE} INCLUDING DEFAULTS
            ) ON COMMIT DROP;
        """)

        with raw_cur.copy(
            "COPY tmp_candles (symbol, timestamp, asset_type, market_type, open, high, low, close, volume) FROM STDIN"
        ) as copy:
            for row in rows:
                copy.write_row(row)

        raw_cur.execute(f"""
            INSERT INTO {T_CANDLE}
                (symbol, timestamp, asset_type, market_type, open, high, low, close, volume)
            SELECT DISTINCT ON (symbol, timestamp)
                symbol, timestamp, asset_type, market_type, open, high, low, close, volume
            FROM tmp_candles
            ON CONFLICT (symbol, timestamp) DO UPDATE SET
                asset_type  = EXCLUDED.asset_type,
                market_type = EXCLUDED.market_type,
                open        = EXCLUDED.open,
                high        = EXCLUDED.high,
                low         = EXCLUDED.low,
                close       = EXCLUDED.close,
                volume      = EXCLUDED.volume;
        """)


# =========================================================
# 4. PIACI UNIVERZUM SZŰRÉSE (LINEAR >= 20x + SPOT XSTOCKS)
# =========================================================
async def fetch_eligible_markets(ex_linear, ex_spot) -> dict[str, dict]:
    linear_markets, spot_markets = await asyncio.gather(
        ex_linear.load_markets(reload=True),
        ex_spot.load_markets(reload=True),
    )

    eligible: dict[str, dict] = {}

    for ccxt_sym, m in linear_markets.items():
        if (
            not m
            or not m.get("swap")
            or m.get("quote") != "USDT"
            or m.get("settle") != "USDT"
            or m.get("active") is False
        ):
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

    for spot_sym in SPOT_XSTOCK_SYMBOLS:
        if spot_sym in eligible:
            continue
        m = spot_markets.get(spot_sym)
        if m and m.get("active") is not False:
            eligible[spot_sym] = {
                "symbol": spot_sym,
                "ccxt_symbol": spot_sym,
                "asset_type": "tradfi",
                "market_type": "spot",
                "max_leverage": 1.0,
            }

    return eligible


# =========================================================
# 5. TICKER & SILVER CIKLUS (5 PERCENKÉNT)
# =========================================================
async def run_ticker_cycle(ex_linear, ex_spot, pipeline) -> int:
    step_ms = TICKER_INTERVAL * 1000
    target_ms = (int(time.time() * 1000) // step_ms) * step_ms
    ts = _dt(target_ms)

    spot_ccxt_syms = [
        m["ccxt_symbol"] for m in state.eligible_markets.values() if m["market_type"] == "spot"
    ]

    if spot_ccxt_syms:
        linear_tickers, spot_tickers = await asyncio.gather(
            ex_linear.fetch_tickers(params={"category": "linear"}),
            ex_spot.fetch_tickers(symbols=spot_ccxt_syms),
        )
    else:
        linear_tickers = await ex_linear.fetch_tickers(params={"category": "linear"})
        spot_tickers = {}

    recs = []
    new_active: dict[str, dict] = {}

    for norm_sym, meta in state.eligible_markets.items():
        is_spot = meta["market_type"] == "spot"
        tk = (spot_tickers if is_spot else linear_tickers).get(meta["ccxt_symbol"])
        if not tk:
            continue

        info = tk.get("info") or {}
        turnover = _f(info.get("turnover24h"), 0.0)

        if not is_spot and turnover < MIN_TURNOVER:
            continue

        new_active[norm_sym] = meta

        funding = _f(info.get("fundingRate"))
        if funding is None:
            funding = _f(info.get("lastFundingRate"))

        recs.append({
            "symbol": norm_sym,
            "timestamp": ts,
            "asset_type": meta["asset_type"],
            "market_type": meta["market_type"],
            "max_leverage": meta["max_leverage"],
            "close": _f(tk.get("last")),
            "mark_price": _f(info.get("markPrice")),
            "index_price": _f(info.get("indexPrice")),
            "high_24h": _f(info.get("highPrice24h")),
            "low_24h": _f(info.get("lowPrice24h")),
            "bid": _f(info.get("bid1Price") or tk.get("bid")),
            "ask": _f(info.get("ask1Price") or tk.get("ask")),
            "bid1_size": _f(info.get("bid1Size") or tk.get("bidVolume")),
            "ask1_size": _f(info.get("ask1Size") or tk.get("askVolume")),
            "vwap": _f(tk.get("vwap")),
            "turnover24h": turnover,
            "prev_price_1h": _f(info.get("prevPrice1h")),
            "price_24h_pcnt": _f(info.get("price24hPcnt")),
            "funding": funding,
            "oi": _f(info.get("openInterest")),
            "oi_value": _f(info.get("openInterestValue")),
        })

    dropped = set(state.active_markets.keys()) - set(new_active.keys())
    state.backfilled_symbols -= dropped
    state.active_markets = new_active

    if recs:
        async with state.db_lock:
            await asyncio.to_thread(
                pipeline.run,
                recs,
                table_name=T_TICKER,
                write_disposition="merge",
                primary_key=["symbol", "timestamp"],
            )
            await asyncio.to_thread(run_bybit_silver_transformation)

    return len(recs)


# =========================================================
# 6. GYERTYA CIKLUS (REST OHLCV + PSYCOPG3 COPY)
# =========================================================
async def _fetch_one_ohlcv(
    sem: asyncio.Semaphore,
    exchange,
    meta: dict,
    limit: int,
) -> tuple[str, dict, list, bool]:
    norm_sym = meta["symbol"]
    backoff_delays = [2.0, 5.0, 10.0]

    async with sem:
        for attempt in range(len(backoff_delays) + 1):
            try:
                bars = await exchange.fetch_ohlcv(meta["ccxt_symbol"], timeframe="5m", limit=limit)
                return norm_sym, meta, bars or [], True
            except Exception as e:
                is_rate_limit = isinstance(e, ccxt.RateLimitExceeded) or "10006" in str(e)
                if is_rate_limit and attempt < len(backoff_delays):
                    await asyncio.sleep(backoff_delays[attempt])
                    continue
                log.warning("[OHLCV] %s (%s) hiba: %s", norm_sym, meta["market_type"], e)
                return norm_sym, meta, [], False
    return norm_sym, meta, [], False


async def run_candle_cycle(ex_linear, ex_spot) -> tuple[int, int]:
    active_snapshot = list(state.active_markets.values())
    if not active_snapshot:
        return 0, 0

    sem = asyncio.Semaphore(OHLCV_CONCURRENCY)
    tasks = []
    backfill_count = 0

    for meta in active_snapshot:
        is_backfill = meta["symbol"] not in state.backfilled_symbols
        limit = BACKFILL_LIMIT if is_backfill else INCREMENTAL_LIMIT
        if is_backfill:
            backfill_count += 1
        ex = ex_spot if meta["market_type"] == "spot" else ex_linear
        tasks.append(_fetch_one_ohlcv(sem, ex, meta, limit))

    results = await asyncio.gather(*tasks)

    rows_to_upsert: list[tuple] = []
    for norm_sym, meta, bars, ok in results:
        if not ok or not bars:
            continue

        is_backfill = norm_sym not in state.backfilled_symbols

        for b in bars:
            ts_ms = int(b[0])
            o = _f(b[1])
            h = _f(b[2])
            l = _f(b[3])
            c = _f(b[4])
            v = _f(b[5], 0.0)
            if o is None or h is None or l is None or c is None:
                continue

            sig = (c, v)
            # Backfill során mindenképp írjuk be a sorokat, ne szűrje ki a memória cache
            if not is_backfill and state.last_candle_sig.get((norm_sym, ts_ms)) == sig:
                continue

            state.last_candle_sig[(norm_sym, ts_ms)] = sig
            rows_to_upsert.append((
                norm_sym,
                _dt(ts_ms),
                meta["asset_type"],
                meta["market_type"],
                o, h, l, c, v,
            ))

        state.backfilled_symbols.add(norm_sym)

    if rows_to_upsert:
        async with state.db_lock:
            await asyncio.to_thread(upsert_candles_sync, rows_to_upsert)

    cutoff_ms = int((time.time() - 7200) * 1000)
    state.last_candle_sig = {
        k: v for k, v in state.last_candle_sig.items() if k[1] >= cutoff_ms
    }

    return len(rows_to_upsert), backfill_count


# =========================================================
# 7. CLEANUP LOOP (ÓRÁNKÉNT)
# =========================================================
async def cleanup_all(pipeline) -> None:
    t_thresh = datetime.now(UTC) - timedelta(hours=CLEANUP_HOURS_TICKERS)
    c_thresh = datetime.now(UTC) - timedelta(hours=CLEANUP_HOURS_CANDLES)
    with pipeline.sql_client() as client:
        tname = client.make_qualified_table_name(T_TICKER)

    def _c():
        with sql_engine.begin() as conn:
            conn.execute(text(f"CREATE INDEX IF NOT EXISTS idx_bronze_tickers_ts ON {tname} (timestamp);"))
            conn.execute(text(f"DELETE FROM {tname} WHERE timestamp < :t_thresh"), {"t_thresh": t_thresh})
            conn.execute(text(f"DELETE FROM {T_CANDLE} WHERE timestamp < :c_thresh"), {"c_thresh": c_thresh})

    try:
        async with state.db_lock:
            await asyncio.to_thread(_c)
        # Frissítjük a DB-ben ténylegesen meglevő visszatöltött szimbólumok listáját
        state.backfilled_symbols = await asyncio.to_thread(load_backfilled_from_db)
        log.info(
            "[CLEANUP] Régi adatok törölve (tickers >%dh, candles >%dh) | DB backfill kész=%d",
            CLEANUP_HOURS_TICKERS, CLEANUP_HOURS_CANDLES, len(state.backfilled_symbols),
        )
    except Exception:
        log.exception("[CLEANUP] failed")


# =========================================================
# 8. WORKERS & MAIN
# =========================================================
async def ticker_worker(ex_linear, ex_spot, pipeline) -> None:
    last_market_refresh = 0.0
    last_cleanup = 0.0

    while True:
        try:
            log.info("=" * 48)
            if not state.eligible_markets or (time.time() - last_market_refresh >= MARKET_REFRESH_SEC):
                try:
                    state.eligible_markets = await fetch_eligible_markets(ex_linear, ex_spot)
                    last_market_refresh = time.time()
                    crypto_cnt = sum(1 for v in state.eligible_markets.values() if v["asset_type"] == "crypto")
                    tradfi_cnt = len(state.eligible_markets) - crypto_cnt
                    log.info(
                        "[MARKETS] Eligible: %d (crypto=%d, tradfi=%d)",
                        len(state.eligible_markets), crypto_cnt, tradfi_cnt,
                    )
                except Exception:
                    if not state.eligible_markets:
                        raise
                    log.exception("[MARKETS] Frissítés sikertelen, előző lista marad aktív")

            t0 = time.perf_counter()
            n = await run_ticker_cycle(ex_linear, ex_spot, pipeline)
            log.info("[TICKER+SILVER] %d aktív pár mentve (%.2fs)", n, time.perf_counter() - t0)
            state.ready_event.set()

            if time.time() - last_cleanup >= 3600:
                await cleanup_all(pipeline)
                last_cleanup = time.time()

        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("[TICKER_WORKER] Hiba a ciklusban")

        delay = TICKER_INTERVAL - (time.time() % TICKER_INTERVAL)
        await asyncio.sleep(delay)


async def candle_worker(ex_linear, ex_spot) -> None:
    await state.ready_event.wait()

    while True:
        try:
            t0 = time.perf_counter()
            upserted, bf = await run_candle_cycle(ex_linear, ex_spot)
            log.info(
                "[CANDLES] %d gyertya upsertelve | aktív=%d | backfill=%d (%.2fs)",
                upserted, len(state.active_markets), bf, time.perf_counter() - t0,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("[CANDLE_WORKER] Hiba a ciklusban")

        delay = CANDLE_INTERVAL - ((time.time() - CANDLE_OFFSET_SEC) % CANDLE_INTERVAL)
        await asyncio.sleep(delay)


async def main() -> None:
    ex_linear = ccxt.bybit({"enableRateLimit": True, "rateLimit": 80, "options": {"defaultType": "linear"}})
    ex_spot   = ccxt.bybit({"enableRateLimit": True, "rateLimit": 80, "options": {"defaultType": "spot"}})

    pipeline = dlt.pipeline(
        pipeline_name="crypto_candles_bybit",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name="bronze",
    )
    pipeline.abort_packages()
    await asyncio.to_thread(ensure_candle_table)
    state.backfilled_symbols = await asyncio.to_thread(load_backfilled_from_db)
    log.info("[INIT] DB-ben már visszatöltött párok (>= %d gyertya): %d", MIN_VALID_BACKFILL, len(state.backfilled_symbols))

    tasks = [
        asyncio.create_task(ticker_worker(ex_linear, ex_spot, pipeline), name="ticker-worker"),
        asyncio.create_task(candle_worker(ex_linear, ex_spot), name="candle-worker"),
    ]

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        log.info("Shutdown signal received.")
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(ex_linear.close(), ex_spot.close(), return_exceptions=True)
        sql_engine.dispose()
        log.info("All connections closed.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("[STOP] Bot stopped by user.")
