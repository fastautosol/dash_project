# 2026.12.02 — Historikus Bybit Linear OHLCV Backfill (ccxt REST + dlt merge)
import asyncio
import logging
import math
import os
from datetime import UTC, datetime

import ccxt.async_support as ccxt
import dlt

os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
log = logging.getLogger("bybit_candles_hist")

PG_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
PG_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
PG_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
PG_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))
DB_URL  = f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

TIMEFRAME          = "5m"
MIN_LEVERAGE       = 25.0
MIN_TURNOVER       = 1_000_000
BACKFILL_LIMIT     = 300   # 25 óra (300 db 5m gyertya)
MIN_VALID_BACKFILL = 280   # Ennyi gyertya alatt visszatölti a párt
OHLCV_CONCURRENCY  = 5     # Bybit 10006 rate limit ellen

DATASET_NAME       = "bronze"
TABLE_NAME         = "bybit_candles"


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


def _get_pipeline():
    return dlt.pipeline(
        pipeline_name="crypto_candles_bybit_hist",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name=DATASET_NAME,
    )


def _get_backfilled_symbols(pipeline) -> set[str]:
    try:
        with pipeline.sql_client() as client:
            tname = client.make_qualified_table_name(TABLE_NAME)
            rows = client.execute_sql(
                f"""
                SELECT symbol
                FROM {tname}
                WHERE timestamp >= NOW() - INTERVAL '26 hours'
                GROUP BY symbol
                HAVING COUNT(*) >= %s
                """,
                (MIN_VALID_BACKFILL,),
            )
            return {r[0] for r in rows}
    except Exception:
        return set()


async def _discover_active_markets(ex: ccxt.bybit) -> list[dict]:
    markets, tickers = await asyncio.gather(
        ex.load_markets(reload=True),
        ex.fetch_tickers(params={"category": "linear"}),
    )
    active: list[dict] = []
    for ccxt_sym, m in markets.items():
        if (
            not m
            or not m.get("swap")
            or not m.get("linear")
            or m.get("quote") != "USDT"
            or m.get("settle") != "USDT"
            or m.get("active") is False
        ):
            continue

        info = m.get("info") or {}
        lev = _f((info.get("leverageFilter") or {}).get("maxLeverage"), 0.0)
        if lev < MIN_LEVERAGE:
            continue

        tk = tickers.get(ccxt_sym) or {}
        turnover = _f((tk.get("info") or {}).get("turnover24h"), 0.0)
        if turnover < MIN_TURNOVER:
            continue

        norm_sym = f"{m['base']}/{m['quote']}"
        active.append({
            "symbol": norm_sym,
            "ccxt_symbol": ccxt_sym,
            "asset_type": _classify_asset_type(info),
            "market_type": "linear",
            "max_leverage": lev,
        })
    return active


async def _fetch_ohlcv(sem: asyncio.Semaphore, ex: ccxt.bybit, meta: dict) -> tuple[dict, list]:
    delays = [2.0, 5.0, 10.0]
    async with sem:
        for attempt in range(len(delays) + 1):
            try:
                bars = await ex.fetch_ohlcv(meta["ccxt_symbol"], timeframe=TIMEFRAME, limit=BACKFILL_LIMIT)
                return meta, bars or []
            except Exception as e:
                is_rl = isinstance(e, ccxt.RateLimitExceeded) or "10006" in str(e)
                if is_rl and attempt < len(delays):
                    await asyncio.sleep(delays[attempt])
                    continue
                log.warning("[BACKFILL] %s hiba: %s", meta["symbol"], e)
                return meta, []
    return meta, []


async def _async_backfill(markets: list[dict] | None = None) -> int:
    pipeline = _get_pipeline()
    already_ok = _get_backfilled_symbols(pipeline)

    ex = ccxt.bybit({"enableRateLimit": True, "rateLimit": 80, "options": {"defaultType": "linear"}})
    try:
        target_markets = markets if markets is not None else await _discover_active_markets(ex)
        missing = [m for m in target_markets if m["symbol"] not in already_ok]
        if not missing:
            return 0

        log.info("[BACKFILL] Hiányzó párok visszatöltése: %d db", len(missing))
        sem = asyncio.Semaphore(OHLCV_CONCURRENCY)
        results = await asyncio.gather(*[_fetch_ohlcv(sem, ex, m) for m in missing])

        records = []
        for meta, bars in results:
            # Az utolsó 2 élő gyertyát kihagyjuk, hogy ne írjuk felül a ticker mezőket NULL-lal
            for bar in bars[:-2]:
                o, h, l, c = _f(bar[1]), _f(bar[2]), _f(bar[3]), _f(bar[4])
                if o is None or h is None or l is None or c is None:
                    continue
                records.append({
                    "symbol":       meta["symbol"],
                    "timestamp":    datetime.fromtimestamp(int(bar[0]) / 1000, tz=UTC),
                    "asset_type":   meta.get("asset_type", "crypto"),
                    "market_type":  meta.get("market_type", "linear"),
                    "max_leverage": meta.get("max_leverage"),
                    "open":         o,
                    "high":         h,
                    "low":          l,
                    "close":        c,
                    "volume":       _f(bar[5], 0.0),
                })

        if records:
            pipeline.run(
                records,
                table_name=TABLE_NAME,
                write_disposition="merge",
                primary_key=["symbol", "timestamp"],
            )
            log.info("[BACKFILL] %d historikus gyertya mentve (%d pár)", len(records), len(missing))

        return len(records)
    finally:
        await ex.close()


def run_bybit_candles_backfill(markets: list[dict] | None = None) -> int:
    """Szinkron belépési pont (a bybit-bot.py-ból és önállóan is hívható)."""
    return asyncio.run(_async_backfill(markets))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
    run_bybit_candles_backfill()
