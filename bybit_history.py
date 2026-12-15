# 2026.12.15 19.00 — Historikus Bybit Linear OHLCV Backfill (ccxt REST + dlt merge)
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
from datetime import UTC, datetime
import ccxt.async_support as ccxt
import dlt

try:
    from dlt.common.storages.exceptions import LoadPackageAlreadyCompleted
except ImportError:
    LoadPackageAlreadyCompleted = ()

log = logging.getLogger("bybit_candles_hist")

PG_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
PG_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
PG_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
PG_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))
DB_URL  = f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

TIMEFRAME           = "3m"
MIN_LEVERAGE        = 20.0
MIN_TURNOVER        = 500_000
BACKFILL_LIMIT      = 300   # 15 óra (300 db 3m gyertya)
MIN_VALID_BACKFILL  = 280   # Ennyi gyertya alatt visszatölti a párt
OHLCV_CONCURRENCY   = 5     # Bybit 10006 rate limit ellen
BACKFILL_BATCH_SIZE = 25    # Ennyi páronként mentünk (alacsony RAM-csúcs)
UPSERT_CHUNK_SIZE   = 500   # 500 * 12 = 6 000 paraméter (< 65 535 PG limit)
ATTEMPT_COOLDOWN    = 3600  # mp: ugyanazt a párt max. óránként próbáljuk visszatölteni

DATASET_NAME = "bronze"
TABLE_NAME   = "bybit_candles"

HIST_COLS = (
    "symbol", "timestamp", "asset_type", "market_type", "max_leverage",
    "open", "high", "low", "close", "volume", "_dlt_load_id", "_dlt_id",
)
# Csak az OHLCV + meta mezőket frissítjük, hogy meglévő ticker mezőket ne írjunk felül NULL-lal
HIST_UPDATE_COLS = tuple(c for c in HIST_COLS if c not in ("symbol", "timestamp"))

_PIPELINE = None
_SCHEMA_READY = False
_ATTEMPTED: dict[str, float] = {}


def _trim_memory() -> None:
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


def _get_pipeline():
    global _PIPELINE
    if _PIPELINE is None:
        _PIPELINE = dlt.pipeline(
            pipeline_name="crypto_candles_bybit_hist",
            destination=dlt.destinations.postgres(credentials=DB_URL),
            dataset_name=DATASET_NAME,
        )
    return _PIPELINE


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


def _run_dlt_safe(pipeline, records: list[dict]) -> None:
    kwargs = {"table_name": TABLE_NAME, "write_disposition": "merge", "primary_key": ["symbol", "timestamp"]}
    try:
        pipeline.run(records, **kwargs)
    except Exception as exc:
        if _is_already_completed_error(exc):
            log.warning("[BACKFILL] Stale dlt package — aborting and retrying...")
            _drop_stale_packages(pipeline)
            pipeline.run(records, **kwargs)
            return
        raise


def _ensure_unique_index(pipeline) -> None:
    with pipeline.sql_client() as client:
        qualified = client.make_qualified_table_name(TABLE_NAME)
        client.execute_sql(
            f"DELETE FROM {qualified} a USING {qualified} b "
            f"WHERE a.ctid < b.ctid AND a.symbol = b.symbol AND a.timestamp = b.timestamp"
        )
        client.execute_sql(
            f"CREATE UNIQUE INDEX IF NOT EXISTS uq_bybit_candles_sym_ts ON {qualified} (symbol, timestamp)"
        )


def _fast_sql_upsert_hist(pipeline, rows: list[dict]) -> None:
    load_id = f"hist_{int(time.time())}"
    row_ph = "(" + ", ".join(["%s"] * len(HIST_COLS)) + ")"
    cols_sql = ", ".join(HIST_COLS)
    update_sql = ", ".join(f"{c} = EXCLUDED.{c}" for c in HIST_UPDATE_COLS)

    with pipeline.sql_client() as client:
        qualified = client.make_qualified_table_name(TABLE_NAME)
        for i in range(0, len(rows), UPSERT_CHUNK_SIZE):
            chunk = rows[i : i + UPSERT_CHUNK_SIZE]
            values_sql = ", ".join([row_ph] * len(chunk))
            params: list = []
            for r in chunk:
                for c in HIST_COLS:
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


def _get_backfilled_symbols(pipeline) -> set[str]:
    try:
        with pipeline.sql_client() as client:
            tname = client.make_qualified_table_name(TABLE_NAME)
            rows = client.execute_sql(
                f"SELECT symbol FROM {tname} WHERE timestamp >= NOW() - INTERVAL '16 hours' GROUP BY symbol HAVING COUNT(*) >= %s",
                MIN_VALID_BACKFILL,
            )
            return {r[0] for r in rows}
    except Exception:
        return set()


async def _discover_active_markets(ex: ccxt.bybit) -> list[dict]:
    markets, tickers = ex.markets, await ex.fetch_tickers(params={"category": "linear"})
    active: list[dict] = []
    for ccxt_sym, m in markets.items():
        if (not m or not m.get("swap") or not m.get("linear") or m.get("quote") != "USDT" or m.get("settle") != "USDT" or m.get("active") is False):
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


async def async_bybit_candles_backfill(
    markets: list[dict] | None = None,
    raw_markets: dict | None = None,
    schema_already_ready: bool = False,
) -> int:
    """Natív async belépési pont a bybit-bot.py számára (nincs új event loop / duplikált market cache)."""
    global _SCHEMA_READY
    if schema_already_ready:
        _SCHEMA_READY = True

    pipeline = _get_pipeline()
    already_ok = await asyncio.to_thread(_get_backfilled_symbols, pipeline)

    now = time.time()
    # Lejárt cooldown bejegyzések takarítása
    for sym in [s for s, ts in _ATTEMPTED.items() if now - ts >= ATTEMPT_COOLDOWN * 2]:
        del _ATTEMPTED[sym]

    ex = ccxt.bybit({"enableRateLimit": True, "rateLimit": 80, "options": {"defaultType": "linear"}})
    total_saved = 0
    try:
        if raw_markets:
            ex.set_markets(raw_markets)
        else:
            await ex.load_markets(reload=True)

        target_markets = markets if markets is not None else await _discover_active_markets(ex)
        missing = [
            m for m in target_markets
            if m["symbol"] not in already_ok
            and now - _ATTEMPTED.get(m["symbol"], 0.0) >= ATTEMPT_COOLDOWN
        ]
        if not missing:
            return 0

        for m in missing:
            _ATTEMPTED[m["symbol"]] = now

        log.info("[BACKFILL] Hiányzó párok visszatöltése: %d db", len(missing))
        sem = asyncio.Semaphore(OHLCV_CONCURRENCY)

        for start in range(0, len(missing), BACKFILL_BATCH_SIZE):
            batch = missing[start : start + BACKFILL_BATCH_SIZE]
            results = await asyncio.gather(*[_fetch_ohlcv(sem, ex, m) for m in batch])

            records: list[dict] = []
            for meta, bars in results:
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
                if not _SCHEMA_READY:
                    await asyncio.to_thread(_run_dlt_safe, pipeline, records)
                    await asyncio.to_thread(_ensure_unique_index, pipeline)
                    _SCHEMA_READY = True
                else:
                    try:
                        await asyncio.to_thread(_fast_sql_upsert_hist, pipeline, records)
                    except Exception:
                        _SCHEMA_READY = False
                        raise
                total_saved += len(records)

            del results, records

        if total_saved:
            log.info("[BACKFILL] %d historikus gyertya mentve (%d pár)", total_saved, len(missing))
        return total_saved
    finally:
        await ex.close()
        _trim_memory()


def run_bybit_candles_backfill(markets: list[dict] | None = None) -> int:
    """Szinkron belépési pont önálló CLI futtatáshoz."""
    return asyncio.run(async_bybit_candles_backfill(markets))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
    run_bybit_candles_backfill()
