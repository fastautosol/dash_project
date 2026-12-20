# 2026.12.20 — Historikus Bybit Linear OHLCV Backfill (aiohttp v5 REST + psycopg v3)
import os
os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
os.environ.setdefault("MALLOC_ARENA_MAX", "2")

import asyncio
import ctypes
import gc
import logging
import math
import threading
import time
import uuid
from datetime import UTC, datetime

import aiohttp
import psycopg
from psycopg import errors as pg_errors

log = logging.getLogger("bybit_candles_hist")

PG_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
PG_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
PG_DB   = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
PG_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
PG_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))
DB_URL  = os.getenv("DB_URL") or f"postgresql://{PG_USER}:{PG_PASS}@{PG_HOST}:{PG_PORT}/{PG_DB}"

BYBIT_KLINE_URL     = "https://api.bybit.com/v5/market/kline"
_INTERVAL_MAP       = {"1m": "1", "3m": "3", "5m": "5", "15m": "15", "30m": "30", "1h": "60"}

TIMEFRAME           = "3m"
MIN_LEVERAGE        = 20.0
MIN_TURNOVER        = 500_000
BACKFILL_LIMIT      = 300   # 15 óra (300 db 3m gyertya)
MIN_VALID_BACKFILL  = 280
OHLCV_CONCURRENCY   = 5     # Bybit 10006 rate limit ellen
BACKFILL_BATCH_SIZE = 25
UPSERT_CHUNK_SIZE   = 500   # 500 * 12 = 6 000 paraméter (< 65 535 PG limit)
ATTEMPT_COOLDOWN    = 3600  # mp

DATASET_NAME        = "bronze"
TABLE_NAME          = "bybit_candles"
QUALIFIED_TABLE     = f"{DATASET_NAME}.{TABLE_NAME}"
UQ_INDEX_NAME       = "uq_bybit_candles_sym_ts"
TS_INDEX_NAME       = "idx_bronze_candles_ts"

HIST_COLS = (
    "symbol", "timestamp", "asset_type", "market_type", "max_leverage",
    "open", "high", "low", "close", "volume", "_dlt_load_id", "_dlt_id",
)
HIST_UPDATE_COLS = tuple(c for c in HIST_COLS if c not in ("symbol", "timestamp"))

_SCHEMA_READY = False
_ATTEMPTED: dict[str, float] = {}
_STANDALONE_DB: "PersistentDB | None" = None


def _trim_memory() -> None:
    gc.collect()
    try:
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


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


# =========================
# PERSISTENT PSYCOPG v3 CLIENT
# =========================
class PersistentDB:
    def __init__(self, db_url: str) -> None:
        self.db_url = db_url
        self._conn: psycopg.Connection | None = None
        self._lock = threading.Lock()

    def _ensure_conn(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed or self._conn.broken:
            self._close_unlocked()
            self._conn = psycopg.connect(self.db_url, autocommit=True, connect_timeout=10)
        return self._conn

    def _close_unlocked(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def close(self) -> None:
        with self._lock:
            self._close_unlocked()

    def execute(self, sql: str, params: tuple | list | None = None) -> None:
        with self._lock:
            for attempt in range(2):
                try:
                    conn = self._ensure_conn()
                    with conn.cursor() as cur:
                        cur.execute(sql, params) if params is not None else cur.execute(sql)
                    return
                except (psycopg.OperationalError, psycopg.InterfaceError):
                    self._close_unlocked()
                    if attempt == 1:
                        raise

    def fetchall(self, sql: str, params: tuple | list | None = None) -> list[tuple]:
        with self._lock:
            for attempt in range(2):
                try:
                    conn = self._ensure_conn()
                    with conn.cursor() as cur:
                        cur.execute(sql, params) if params is not None else cur.execute(sql)
                        return cur.fetchall()
                except (psycopg.OperationalError, psycopg.InterfaceError):
                    self._close_unlocked()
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

        with self._lock:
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
                        conn = self._ensure_conn()
                        with conn.cursor() as cur:
                            cur.execute(sql, params)
                        break
                    except (psycopg.OperationalError, psycopg.InterfaceError):
                        self._close_unlocked()
                        if attempt == 1:
                            raise


def _get_standalone_db() -> PersistentDB:
    global _STANDALONE_DB
    if _STANDALONE_DB is None:
        _STANDALONE_DB = PersistentDB(DB_URL)
    return _STANDALONE_DB


# =========================
# LAZY DLT BOOTSTRAP (CSAK HA HIÁNYZIK A TÁBLA)
# =========================
def bootstrap_table_with_dlt(
    db: PersistentDB,
    dataset_name: str,
    table_name: str,
    uq_index: str,
    ts_index: str,
    records: list[dict],
    pipeline_name: str = "bybit_bot",
) -> bool:
    """Visszatérés: True, ha a dlt már beszúrta a rekordokat; False, ha a tábla már létezett."""
    qualified = f"{dataset_name}.{table_name}"
    if db.table_exists(qualified):
        db.ensure_indexes(dataset_name, table_name, uq_index, ts_index)
        return False

    import dlt
    try:
        from dlt.common.storages.exceptions import LoadPackageAlreadyCompleted
    except ImportError:
        LoadPackageAlreadyCompleted = ()

    logging.getLogger("dlt").setLevel(logging.WARNING)
    pipeline = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination=dlt.destinations.postgres(credentials=db.db_url),
        dataset_name=dataset_name,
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

    db.ensure_indexes(dataset_name, table_name, uq_index, ts_index)
    _trim_memory()
    return True


def _get_backfilled_symbols(db: PersistentDB) -> set[str]:
    try:
        rows = db.fetchall(
            f"SELECT symbol FROM {QUALIFIED_TABLE} "
            f"WHERE timestamp >= NOW() - INTERVAL '16 hours' "
            f"GROUP BY symbol HAVING COUNT(*) >= %s",
            (MIN_VALID_BACKFILL,),
        )
        return {r[0] for r in rows}
    except Exception:
        return set()


async def _discover_active_markets_standalone() -> list[dict]:
    """Csak CLI futtatáshoz (lusta ccxt import, azonnal bezárva)."""
    import ccxt.async_support as ccxt

    ex = ccxt.bybit({"enableRateLimit": True, "rateLimit": 80, "options": {"defaultType": "linear"}})
    try:
        markets = await ex.load_markets(reload=True)
        tickers = await ex.fetch_tickers(params={"category": "linear"})
        active: list[dict] = []
        for ccxt_sym, m in markets.items():
            if not m or not m.get("swap") or not m.get("linear") or m.get("quote") != "USDT" or m.get("settle") != "USDT" or m.get("active") is False:
                continue
            info = m.get("info") or {}
            lev = _f((info.get("leverageFilter") or {}).get("maxLeverage"), 0.0)
            if lev < MIN_LEVERAGE:
                continue
            turnover = _f(((tickers.get(ccxt_sym) or {}).get("info") or {}).get("turnover24h"), 0.0)
            if turnover < MIN_TURNOVER:
                continue
            active.append({
                "symbol": f"{m['base']}/{m['quote']}",
                "ccxt_symbol": ccxt_sym,
                "bybit_id": m["id"],
                "asset_type": _classify_asset_type(info),
                "market_type": "linear",
                "max_leverage": lev,
            })
        return active
    finally:
        await ex.close()


async def _fetch_ohlcv_v5(
    sem: asyncio.Semaphore,
    session: aiohttp.ClientSession,
    meta: dict,
) -> tuple[dict, list]:
    bybit_id = meta.get("bybit_id") or meta["symbol"].split(":")[0].replace("/", "")
    params = {
        "category": "linear",
        "symbol": bybit_id,
        "interval": _INTERVAL_MAP.get(TIMEFRAME, "3"),
        "limit": str(BACKFILL_LIMIT),
    }
    delays = (2.0, 5.0, 10.0)

    async with sem:
        for attempt in range(len(delays) + 1):
            try:
                async with session.get(BYBIT_KLINE_URL, params=params) as resp:
                    if resp.status == 429:
                        if attempt < len(delays):
                            await asyncio.sleep(delays[attempt])
                            continue
                        log.warning("[BACKFILL] %s HTTP 429", meta["symbol"])
                        return meta, []
                    if resp.status != 200:
                        log.warning("[BACKFILL] %s HTTP %d", meta["symbol"], resp.status)
                        return meta, []
                    payload = await resp.json()

                ret_code = payload.get("retCode")
                if ret_code == 10006 and attempt < len(delays):
                    await asyncio.sleep(delays[attempt])
                    continue
                if ret_code != 0:
                    log.warning("[BACKFILL] %s retCode=%s msg=%s", meta["symbol"], ret_code, payload.get("retMsg"))
                    return meta, []

                bars = (payload.get("result") or {}).get("list") or []
                # Bybit v5 legfrissebb -> legrégebbi sorrendben adja vissza -> növekvőre rendezzük!
                bars.sort(key=lambda b: int(b[0]))
                return meta, bars
            except Exception as e:
                if attempt < len(delays):
                    await asyncio.sleep(delays[attempt])
                    continue
                log.warning("[BACKFILL] %s hiba: %s", meta["symbol"], e)
                return meta, []
    return meta, []


async def async_bybit_candles_backfill(
    markets: list[dict] | None = None,
    raw_markets: dict | None = None,  # visszafelé kompatibilitás miatt megtartva
    schema_already_ready: bool = False,
    db: PersistentDB | None = None,
) -> int:
    global _SCHEMA_READY
    if schema_already_ready:
        _SCHEMA_READY = True

    active_db = db or _get_standalone_db()
    already_ok = await asyncio.to_thread(_get_backfilled_symbols, active_db)

    now = time.time()
    for sym in [s for s, ts in _ATTEMPTED.items() if now - ts >= ATTEMPT_COOLDOWN * 2]:
        del _ATTEMPTED[sym]

    # Korai kilépés: nincs HTTP session / ccxt példányosítás, ha nincs hiányzó pár!
    if markets is not None:
        missing = [
            m for m in markets
            if m["symbol"] not in already_ok
            and now - _ATTEMPTED.get(m["symbol"], 0.0) >= ATTEMPT_COOLDOWN
        ]
        if not missing:
            return 0
    else:
        target_markets = await _discover_active_markets_standalone()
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
    total_saved = 0

    timeout = aiohttp.ClientTimeout(total=15)
    connector = aiohttp.TCPConnector(limit=OHLCV_CONCURRENCY)
    try:
        async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
            for start in range(0, len(missing), BACKFILL_BATCH_SIZE):
                batch = missing[start : start + BACKFILL_BATCH_SIZE]
                results = await asyncio.gather(*[_fetch_ohlcv_v5(sem, session, m) for m in batch])

                records: list[dict] = []
                for meta, bars in results:
                    for bar in bars[:-2]:
                        try:
                            ts_ms = int(bar[0])
                            o, h, l, c = _f(bar[1]), _f(bar[2]), _f(bar[3]), _f(bar[4])
                        except (TypeError, ValueError, IndexError):
                            continue
                        if o is None or h is None or l is None or c is None:
                            continue
                        records.append({
                            "symbol":       meta["symbol"],
                            "timestamp":    datetime.fromtimestamp(ts_ms / 1000, tz=UTC),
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
                        inserted_by_dlt = await asyncio.to_thread(
                            bootstrap_table_with_dlt,
                            active_db,
                            DATASET_NAME,
                            TABLE_NAME,
                            UQ_INDEX_NAME,
                            TS_INDEX_NAME,
                            records,
                            "crypto_candles_bybit_hist",
                        )
                        _SCHEMA_READY = True
                        if not inserted_by_dlt:
                            await asyncio.to_thread(
                                active_db.upsert_rows,
                                QUALIFIED_TABLE,
                                records,
                                HIST_COLS,
                                HIST_UPDATE_COLS,
                                UPSERT_CHUNK_SIZE,
                                "hist",
                            )
                    else:
                        try:
                            await asyncio.to_thread(
                                active_db.upsert_rows,
                                QUALIFIED_TABLE,
                                records,
                                HIST_COLS,
                                HIST_UPDATE_COLS,
                                UPSERT_CHUNK_SIZE,
                                "hist",
                            )
                        except pg_errors.UndefinedTable:
                            _SCHEMA_READY = False
                            raise
                    total_saved += len(records)

                del results, records

        if total_saved:
            log.info("[BACKFILL] %d historikus gyertya mentve (%d pár)", total_saved, len(missing))
        return total_saved
    finally:
        _trim_memory()


def run_bybit_candles_backfill(markets: list[dict] | None = None) -> int:
    try:
        return asyncio.run(async_bybit_candles_backfill(markets))
    finally:
        if _STANDALONE_DB is not None:
            _STANDALONE_DB.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
    run_bybit_candles_backfill()
