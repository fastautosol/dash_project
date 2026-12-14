# 2026.12.14 — OKX Web3 DEX (Onchain OS v6) 3m Candles Bot (httpx + websockets + dlt)
# WS (ha van Market API előfizetés) + REST polling fallback
import asyncio
import base64
import hashlib
import hmac
import json
import logging
import os
import random
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode

import dlt
import httpx
import websockets

os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
log = logging.getLogger("okx_dex_bot")

# =========================
# CONFIGURATION
# =========================
# FIGYELEM: titkok csak környezeti változóból jönnek (nincs beégetett alapérték).
DB_URL          = os.getenv("DB_URL", "")
ALERT_EVAL_URL  = os.getenv("ALERT_EVAL_URL", "https://crypto.fastautosol.com/api/alerts/evaluate")

OKX_API_KEY     = os.getenv("OKX_API_KEY", "")
OKX_SECRET_KEY  = os.getenv("OKX_SECRET_KEY", "")
OKX_PASSPHRASE  = os.getenv("OKX_PASSPHRASE", "")
OKX_PROJECT_ID  = os.getenv("OKX_PROJECT_ID", "")

OKX_REST_BASE   = "https://web3.okx.com"
OKX_WS_URL      = "wss://wsdex.okx.com/ws/v6/dex"

DATASET_NAME    = "bronze"
TABLE_NAME      = "okx_dex_candles"

TIMEFRAME               = "3m"
TF_SECONDS              = 180
POLL_INTERVAL           = 15      # DB upsert ciklus (mp)
UNIVERSE_INTERVAL       = 1800    # 30 perc (kíméli a havi ingyenes REST kvótát)
UNIVERSE_RETRY_INTERVAL = 120     # Sikertelen discovery utáni újrapróbálás (mp)
CLEANUP_HOURS           = 60      # Megőrzött adatok hossza (óra)

MIN_MIGRATED_HOURS      = 24.0    # Legalább 24 órája DEX-en élő tokenek
MAX_TOP10_PCT           = 40.0    # Max Top 10 holder arány (%)
MAX_BUNDLERS_PCT        = 20.0    # Max bundler arány (%)

WS_SHARD_SIZE           = 30      # Max token / WS kapcsolat (= 60 csatorna / socket)
WS_PING_INTERVAL        = 20      # Heartbeat "ping" (mp, OKX timeout: 30s)
WS_MAX_BACKOFF          = 20
KEEP_BARS               = 20      # Memóriában tartott 3m gyertyák (1 óra)
REST_RETRIES            = 3
REST_RETRY_BASE         = 1.5

USE_WS               = os.getenv("OKX_USE_WS", "1") == "1"                # 0 = csak REST polling
REST_POLL_INTERVAL   = int(os.getenv("OKX_REST_POLL_INTERVAL", "180"))    # mp, WS nélküli mód
REST_MIN_INTERVAL    = float(os.getenv("OKX_REST_MIN_INTERVAL", "1.1"))   # mp két REST hívás között
BACKFILL_CONCURRENCY = 1

# Lánc-specifikus küszöbök (Solana Base58 case-sensitive; EVM címek lowercase)
CHAINS: dict[str, dict] = {
    "501":  {"name": "solana",    "is_evm": False, "min_liq": 150_000.0, "min_vol24h": 500_000.0, "max_tokens": 60, "min_age_h": 2.0},
    "8453": {"name": "base",      "is_evm": True,  "min_liq": 30_000.0,  "min_vol24h": 50_000.0,  "max_tokens": 40},
    "56":   {"name": "bsc",       "is_evm": True,  "min_liq": 10_000.0,  "min_vol24h": 15_000.0,  "max_tokens": 40, "min_age_h": 6.0},
    "4663": {"name": "robinhood", "is_evm": True,  "min_liq": 10_000.0,  "min_vol24h": 15_000.0,  "max_tokens": 30},
}


# =========================
# HELPERS & OKX AUTH
# =========================
def _safe_float(value, default: float | None = 0.0) -> float | None:
    try:
        if value is None or value == "":
            return default
        x = float(value)
        return x if x == x and abs(x) != float("inf") else default
    except (TypeError, ValueError):
        return default


def _safe_int(value, default: int | None = None) -> int | None:
    f = _safe_float(value, default=None)
    return int(f) if f is not None else default


def normalize_address(chain_index: str, address: str) -> str:
    addr = str(address or "").strip()
    cfg = CHAINS.get(chain_index)
    return addr.lower() if (cfg and cfg["is_evm"]) else addr


def make_token_key(chain_index: str, norm_address: str) -> str:
    return f"{chain_index}:{norm_address}"


def _okx_rest_headers(method: str, request_path: str, body: str = "") -> dict[str, str]:
    ts = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    prehash = f"{ts}{method.upper()}{request_path}{body}"
    sig = base64.b64encode(
        hmac.new(OKX_SECRET_KEY.encode("utf-8"), prehash.encode("utf-8"), hashlib.sha256).digest()
    ).decode("utf-8")
    headers = {
        "OK-ACCESS-KEY": OKX_API_KEY,
        "OK-ACCESS-SIGN": sig,
        "OK-ACCESS-TIMESTAMP": ts,
        "OK-ACCESS-PASSPHRASE": OKX_PASSPHRASE,
        "Content-Type": "application/json",
    }
    if OKX_PROJECT_ID:
        headers["OK-ACCESS-PROJECT"] = OKX_PROJECT_ID
    return headers


def _okx_ws_login_payload() -> dict:
    ts = str(int(time.time()))
    prehash = f"{ts}GET/users/self/verify"
    sig = base64.b64encode(
        hmac.new(OKX_SECRET_KEY.encode("utf-8"), prehash.encode("utf-8"), hashlib.sha256).digest()
    ).decode("utf-8")
    return {
        "op": "login",
        "args": [{
            "apiKey": OKX_API_KEY,
            "passphrase": OKX_PASSPHRASE,
            "timestamp": ts,
            "sign": sig,
        }],
    }


# Globális REST rate limiter (minden hívás között legalább REST_MIN_INTERVAL mp)
_rest_lock = asyncio.Lock()
_rest_last = 0.0


async def _rest_throttle() -> None:
    global _rest_last
    async with _rest_lock:
        wait = REST_MIN_INTERVAL - (time.monotonic() - _rest_last)
        if wait > 0:
            await asyncio.sleep(wait)
        _rest_last = time.monotonic()


async def okx_get(client: httpx.AsyncClient, path: str, params: dict[str, str]) -> dict:
    query = urlencode(sorted(params.items()))
    request_path = f"{path}?{query}" if query else path
    url = f"{OKX_REST_BASE}{request_path}"

    for attempt in range(REST_RETRIES):
        try:
            await _rest_throttle()  # az aláírás időbélyege előtt
            headers = _okx_rest_headers("GET", request_path)
            resp = await client.get(url, headers=headers)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise httpx.HTTPStatusError(f"HTTP {resp.status_code}", request=resp.request, response=resp)
            resp.raise_for_status()
            payload = resp.json()
            code = str(payload.get("code", "0"))
            if code != "0":
                raise RuntimeError(f"OKX API error code={code}: {payload.get('msg')}")
            return payload
        except Exception as e:
            if attempt == REST_RETRIES - 1:
                raise
            wait = REST_RETRY_BASE * (2 ** attempt) + random.uniform(0, 0.8)
            log.warning(f"[REST] {path} failed ({type(e).__name__}: {e}) — retry {attempt + 1}/{REST_RETRIES - 1} in {wait:.1f}s")
            await asyncio.sleep(wait)
    return {}


# =========================
# SHARED STATE
# =========================
class MarketState:
    def __init__(self) -> None:
        self.ohlcv: dict[str, dict[int, list]] = {}          # token_key -> {ts_ms: bar}
        self.flushed_bars: dict[str, dict[int, tuple]] = {}  # token_key -> {ts_ms: bar_sig}
        self.token_meta: dict[str, dict] = {}                # token_key -> static/discovery meta
        self.price_cache: dict[str, dict] = {}               # token_key -> live WS price-info
        self.active_tokens: list[str] = []                   # active token_keys
        self.last_cleanup: float = time.time()
        self.pipeline_lock = asyncio.Lock()
        self.ws_denied: bool = not USE_WS                    # True = REST polling mód

state = MarketState()
backfill_sem = asyncio.Semaphore(BACKFILL_CONCURRENCY)


def _merge_bars(token_key: str, bars: list) -> None:
    sym_bars = state.ohlcv.setdefault(token_key, {})
    for bar in bars:
        ts_ms = _safe_int(bar[0])
        if ts_ms is None:
            continue
        sym_bars[ts_ms] = [
            ts_ms,
            _safe_float(bar[1], 0.0),
            _safe_float(bar[2], 0.0),
            _safe_float(bar[3], 0.0),
            _safe_float(bar[4], 0.0),
            _safe_float(bar[5], 0.0),
            _safe_float(bar[6], 0.0) if len(bar) > 6 else 0.0,
        ]
    if len(sym_bars) > KEEP_BARS:
        for old_ts in sorted(sym_bars.keys())[:-KEEP_BARS]:
            del sym_bars[old_ts]


async def backfill_token(client: httpx.AsyncClient, token_key: str, limit: int = KEEP_BARS) -> bool:
    meta = state.token_meta.get(token_key)
    if not meta:
        return False
    try:
        async with backfill_sem:
            payload = await okx_get(
                client,
                "/api/v6/dex/market/candles",
                {
                    "chainIndex": meta["chain_index"],
                    "tokenContractAddress": meta["token_address"],
                    "bar": TIMEFRAME,
                    "limit": str(limit),
                },
            )
        raw_bars = payload.get("data") or []
        if raw_bars:
            raw_bars.sort(key=lambda b: _safe_int(b[0], 0) or 0)
            _merge_bars(token_key, raw_bars[-limit:])
        return True
    except Exception as e:
        log.warning(f"[BACKFILL] {meta.get('symbol')} ({token_key}) failed: {type(e).__name__}: {e}")
        return False


# =========================
# CEX CROSS-CHECK & UNIVERSE DISCOVERY
# =========================
def _fetch_cex_base_symbols_sync(pipeline) -> set[str]:
    """Kinyeri a már Bybiten vagy MEXC-n listázott alap-tickereket a bronze táblákból."""
    cex_bases: set[str] = set()
    with pipeline.sql_client() as client:
        for tbl in ("bronze.bybit_candles", "bronze.mexc_candles"):
            exists_rows = client.execute_sql(f"SELECT to_regclass('{tbl}')")
            if exists_rows and exists_rows[0][0]:
                rows = client.execute_sql(f"SELECT DISTINCT UPPER(split_part(symbol, '/', 1)) FROM {tbl}")
                for r in rows:
                    if r and r[0]:
                        cex_bases.add(str(r[0]).strip().upper())
    return cex_bases


def _pick_float(sources: tuple[dict, ...], keys: tuple[str, ...], default: float | None = None) -> float | None:
    for src in sources:
        if not isinstance(src, dict):
            continue
        for k in keys:
            if k in src and src[k] not in (None, ""):
                val = _safe_float(src[k], default=None)
                if val is not None:
                    return val
    return default


def _pick_int(sources: tuple[dict, ...], keys: tuple[str, ...], default: int | None = None) -> int | None:
    val = _pick_float(sources, keys, default=None)
    return int(val) if val is not None else default


async def refresh_universe(client: httpx.AsyncClient, pipeline) -> list[str]:
    cex_bases = await asyncio.to_thread(_fetch_cex_base_symbols_sync, pipeline)
    now_ms = int(time.time() * 1000)

    new_meta: dict[str, dict] = {}
    new_price_cache: dict[str, dict] = {}
    selected_keys: list[str] = []
    excluded_cex = 0

    for chain_index, cfg in CHAINS.items():
        # Láncra szabott minimális kor (a tokenList csak a legfrissebb ~30 tokent adja vissza)
        min_age_ms = int(cfg.get("min_age_h", MIN_MIGRATED_HOURS) * 3600 * 1000)
        try:
            payload = await okx_get(
                client,
                "/api/v6/dex/market/memepump/tokenList",
                {
                    "chainIndex": chain_index,
                    "stage": "MIGRATED",
                    "minLiquidity": str(int(cfg["min_liq"])),
                    "minVolume": str(int(cfg["min_vol24h"])),
                    "maxTop10HoldingsPercent": str(int(MAX_TOP10_PCT)),
                    "maxBundlersPercent": str(int(MAX_BUNDLERS_PCT)),
                },
            )
        except Exception as e:
            log.warning(f"[DISCOVERY] chain={cfg['name']} ({chain_index}) error: {e}")
            continue

        items = payload.get("data") or []
        qualifying: list[tuple[float, str, dict, dict]] = []
        drop_age = 0
        drop_liq_vol = 0
        ages_h: list[float] = []

        for item in items:
            raw_addr = item.get("tokenAddress") or item.get("tokenContractAddress")
            if not raw_addr:
                continue
            norm_addr = normalize_address(chain_index, raw_addr)
            symbol = str(item.get("symbol") or "").strip()
            if not symbol:
                continue

            if symbol.upper() in cex_bases:
                excluded_cex += 1
                continue

            market = item.get("market") if isinstance(item.get("market"), dict) else {}
            tags = item.get("tags") if isinstance(item.get("tags"), dict) else {}
            sources = (market, tags, item)

            # A memepump lista nem mindig ad liquidity/24h volume mezőt -> None = ismeretlen,
            # ilyenkor a szerver oldali minLiquidity/minVolume szűrésre hagyatkozunk.
            liq   = _pick_float(sources, ("liquidityUsd", "liquidity", "liq"), None)
            vol24 = _pick_float(sources, ("volumeUsd24h", "volume24h", "vol24h"), None)
            vol1h = _pick_float(sources, ("volumeUsd1h", "volume1H", "volume1h"), None)

            if (liq is not None and liq < cfg["min_liq"]) or \
               (vol24 is not None and vol24 < cfg["min_vol24h"]):
                drop_liq_vol += 1
                continue

            top10 = _pick_float(sources, ("top10HoldingsPercent", "top10HolderPercent", "top10Percent"), 0.0) or 0.0
            bundlers = _pick_float(sources, ("bundlersPercent", "bundlerPercent"), 0.0) or 0.0
            if top10 > MAX_TOP10_PCT or bundlers > MAX_BUNDLERS_PCT:
                continue

            migrated_ms = _pick_int(
                (item, market),
                ("migratedEndTimestamp", "migratedBeginTimestamp", "migratedTime", "migrateTimestamp", "createdTimestamp"),
            )
            if migrated_ms and migrated_ms < 10_000_000_000:
                migrated_ms *= 1000
            if migrated_ms and min_age_ms > 0 and (now_ms - migrated_ms) < min_age_ms:
                drop_age += 1
                ages_h.append((now_ms - migrated_ms) / 3_600_000)
                continue

            t_key = make_token_key(chain_index, norm_addr)
            meta = {
                "token_key":     t_key,
                "chain_index":   chain_index,
                "chain_name":    cfg["name"],
                "token_address": norm_addr,
                "symbol":        symbol,
                "name":          str(item.get("name") or symbol).strip(),
                "top10_pct":     top10,
                "bundlers_pct":  bundlers,
                "dev_pct":       _pick_float(sources, ("devHoldingsPercent", "devHoldingPercent", "devPercent")),
                "migrated_at":   datetime.fromtimestamp(migrated_ms / 1000, tz=UTC) if migrated_ms else None,
            }
            seed_price = {
                "market_cap":       _pick_float(sources, ("marketCapUsd", "marketCap")),
                "liquidity":        liq,
                "holders":          _pick_int(sources, ("totalHolders", "holders", "holderCount")),
                "txs_5m":           _pick_int(sources, ("txs5M", "txs5m")),
                "txs_1h":           _pick_int(sources, ("txCount1h", "txs1H", "txs1h")),
                "txs_24h":          _pick_int(sources, ("txs24H", "txs24h", "txs")),
                "vol_5m":           _pick_float(sources, ("volumeUsd5m", "volume5M", "volume5m")),
                "vol_1h":           vol1h,
                "turnover24h":      vol24,
                "price_change_1h":  _pick_float(sources, ("priceChange1H", "priceChange1h")),
                "price_change_24h": _pick_float(sources, ("priceChange24H", "priceChange24h")),
            }
            qualifying.append(((vol24 or vol1h or 0.0), t_key, meta, seed_price))

        log.info(
            f"[DISCOVERY:{cfg['name']}] raw={len(items)} | kept={len(qualifying)} | "
            f"drop_age={drop_age} | drop_liq_vol={drop_liq_vol}"
        )
        if ages_h:
            log.info(f"[DISCOVERY:{cfg['name']}] dropped age(h): min={min(ages_h):.1f} max={max(ages_h):.1f}")
        if items and not qualifying:
            m_sample = items[0].get("market")
            t_sample = items[0].get("tags")
            log.info(
                f"[DISCOVERY:{cfg['name']}] market_keys={list(m_sample.keys()) if isinstance(m_sample, dict) else m_sample} | "
                f"tags={t_sample}"
            )

        qualifying.sort(key=lambda x: x[0], reverse=True)
        for _, t_key, meta, seed_price in qualifying[: cfg["max_tokens"]]:
            new_meta[t_key] = meta
            old = state.price_cache.get(t_key) or {}
            fresh = {k: v for k, v in seed_price.items() if v is not None}
            # WS nélkül a seed frissíti a cache-t; WS mellett a WS által töltött érték marad
            new_price_cache[t_key] = {**old, **fresh} if state.ws_denied else (old or seed_price)
            selected_keys.append(t_key)

    state.token_meta = new_meta
    state.price_cache = new_price_cache
    state.active_tokens = selected_keys
    log.info(
        f"[DISCOVERY] Selected {len(selected_keys)} DEX tokens | "
        f"CEX bases loaded: {len(cex_bases)} | Excluded CEX matches: {excluded_cex}"
    )
    return selected_keys


# =========================
# MULTIPLEXED WEBSOCKET SHARD POOL
# =========================
class WsDenied(Exception):
    """A WS hozzáférés nincs engedélyezve (60036: nincs aktív Market API előfizetés)."""


class DexWsShard:
    def __init__(self, shard_idx: int, http_client: httpx.AsyncClient) -> None:
        self.shard_idx = shard_idx
        self.http_client = http_client
        self.tokens: set[str] = set()
        self.ws = None
        self.send_lock = asyncio.Lock()
        self.runner_task = asyncio.create_task(self._run(), name=f"okx-ws-shard-{shard_idx}")

    def _build_args(self, token_keys: set[str]) -> list[dict]:
        args = []
        for t_key in token_keys:
            meta = state.token_meta.get(t_key)
            if not meta:
                continue
            for ch in ("dex-token-candle3m", "price-info"):
                args.append({
                    "channel": ch,
                    "chainIndex": meta["chain_index"],
                    "tokenContractAddress": meta["token_address"],
                })
        return args

    async def subscribe_tokens(self, new_keys: set[str]) -> None:
        if not new_keys:
            return
        self.tokens.update(new_keys)
        args = self._build_args(new_keys)
        if self.ws and args:
            async with self.send_lock:
                try:
                    await self.ws.send(json.dumps({"op": "subscribe", "args": args}))
                except Exception:
                    pass
        for t_key in new_keys:
            asyncio.create_task(backfill_token(self.http_client, t_key))

    async def unsubscribe_tokens(self, old_keys: set[str]) -> None:
        if not old_keys:
            return
        args = self._build_args(old_keys)
        self.tokens.difference_update(old_keys)
        if self.ws and args:
            async with self.send_lock:
                try:
                    await self.ws.send(json.dumps({"op": "unsubscribe", "args": args}))
                except Exception:
                    pass

    async def _ping_loop(self, ws) -> None:
        while True:
            await asyncio.sleep(WS_PING_INTERVAL)
            async with self.send_lock:
                await ws.send("ping")

    def _handle_message(self, raw: str) -> None:
        if raw == "pong":
            return
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            return

        if "event" in msg:
            if msg.get("event") == "error":
                if str(msg.get("code")) == "60036":
                    raise WsDenied(msg.get("msg"))
                log.warning(f"[WS SHARD {self.shard_idx}] Event error: {msg}")
            return

        arg = msg.get("arg") or {}
        data = msg.get("data") or []
        channel = arg.get("channel")
        chain_index = str(arg.get("chainIndex") or "")
        raw_addr = arg.get("tokenContractAddress") or arg.get("tokenAddress") or ""
        if not (channel and chain_index and raw_addr and data):
            return

        norm_addr = normalize_address(chain_index, raw_addr)
        t_key = make_token_key(chain_index, norm_addr)
        if t_key not in state.token_meta:
            return

        if channel == "dex-token-candle3m":
            _merge_bars(t_key, data)
        elif channel == "price-info":
            latest = data[-1] if isinstance(data, list) else data
            if isinstance(latest, dict):
                cur = state.price_cache.setdefault(t_key, {})
                cur.update({
                    "market_cap":       _safe_float(latest.get("marketCap"), cur.get("market_cap")),
                    "liquidity":        _safe_float(latest.get("liquidity"), cur.get("liquidity")),
                    "holders":          _safe_int(latest.get("holders"), cur.get("holders")),
                    "txs_5m":           _safe_int(latest.get("txs5M"), cur.get("txs_5m")),
                    "txs_1h":           _safe_int(latest.get("txs1H"), cur.get("txs_1h")),
                    "txs_24h":          _safe_int(latest.get("txs24H"), cur.get("txs_24h")),
                    "vol_5m":           _safe_float(latest.get("volume5M"), cur.get("vol_5m")),
                    "vol_1h":           _safe_float(latest.get("volume1H"), cur.get("vol_1h")),
                    "turnover24h":      _safe_float(latest.get("volume24H"), cur.get("turnover24h")),
                    "price_change_1h":  _safe_float(latest.get("priceChange1H"), cur.get("price_change_1h")),
                    "price_change_24h": _safe_float(latest.get("priceChange24H"), cur.get("price_change_24h")),
                })

    async def _run(self) -> None:
        fails = 0
        while True:
            if state.ws_denied:
                return
            if not self.tokens:
                await asyncio.sleep(1.0)
                continue
            ping_task = None
            try:
                async with websockets.connect(OKX_WS_URL, ping_interval=None, close_timeout=5) as ws:
                    self.ws = ws
                    await ws.send(json.dumps(_okx_ws_login_payload()))
                    login_raw = await asyncio.wait_for(ws.recv(), timeout=10)
                    login_res = json.loads(login_raw)
                    if str(login_res.get("code", "0")) != "0":
                        raise RuntimeError(f"WS login failed: {login_res}")

                    args = self._build_args(set(self.tokens))
                    if args:
                        await ws.send(json.dumps({"op": "subscribe", "args": args}))

                    # Reconnect után kiesett gyertyák pótlása
                    if fails > 0:
                        for t_key in list(self.tokens):
                            asyncio.create_task(backfill_token(self.http_client, t_key))

                    fails = 0
                    log.info(f"[WS SHARD {self.shard_idx}] Connected & subscribed ({len(self.tokens)} tokens)")
                    ping_task = asyncio.create_task(self._ping_loop(ws))

                    async for raw_msg in ws:
                        self._handle_message(raw_msg)
            except asyncio.CancelledError:
                break
            except WsDenied as e:
                if not state.ws_denied:
                    log.error(f"[WS] {e} — WebSocket letiltva, REST polling fallback aktív ({REST_POLL_INTERVAL}s)")
                state.ws_denied = True
                return
            except Exception as e:
                fails += 1
                delay = min(2 ** fails, WS_MAX_BACKOFF) + random.uniform(0, 1)
                log.warning(f"[WS SHARD {self.shard_idx}] Error #{fails} ({type(e).__name__}: {e}) — reconnect in {delay:.1f}s")
                await asyncio.sleep(delay)
            finally:
                self.ws = None
                if ping_task:
                    ping_task.cancel()

    async def close(self) -> None:
        self.runner_task.cancel()
        await asyncio.gather(self.runner_task, return_exceptions=True)


class DexWsShardPool:
    def __init__(self, http_client: httpx.AsyncClient) -> None:
        self.http_client = http_client
        self.shards: list[DexWsShard] = []
        self.token_to_shard: dict[str, int] = {}

    async def sync(self, desired_tokens: list[str]) -> None:
        desired_set = set(desired_tokens)
        current_set = set(self.token_to_shard.keys())

        # Eltávolított tokenek leiratkoztatása
        removed = current_set - desired_set
        by_shard_remove: dict[int, set[str]] = {}
        for t_key in removed:
            s_idx = self.token_to_shard.pop(t_key)
            by_shard_remove.setdefault(s_idx, set()).add(t_key)
            state.ohlcv.pop(t_key, None)
            state.flushed_bars.pop(t_key, None)

        for s_idx, keys in by_shard_remove.items():
            await self.shards[s_idx].unsubscribe_tokens(keys)

        # Új tokenek szétosztása a shardok között
        added = [t for t in desired_tokens if t not in self.token_to_shard]
        by_shard_add: dict[int, set[str]] = {}
        for t_key in added:
            assigned = None
            for idx, shard in enumerate(self.shards):
                if len(shard.tokens) + len(by_shard_add.get(idx, ())) < WS_SHARD_SIZE:
                    assigned = idx
                    break
            if assigned is None:
                assigned = len(self.shards)
                self.shards.append(DexWsShard(assigned, self.http_client))
            self.token_to_shard[t_key] = assigned
            by_shard_add.setdefault(assigned, set()).add(t_key)

        for s_idx, keys in by_shard_add.items():
            await self.shards[s_idx].subscribe_tokens(keys)

        log.info(
            f"[WS POOL] Active: {len(self.token_to_shard)} tokens | "
            f"+{len(added)} / -{len(removed)} | Shards: {len(self.shards)}"
        )

    async def close_all(self) -> None:
        await asyncio.gather(*(s.close() for s in self.shards), return_exceptions=True)


# =========================
# DISCOVERY & UNIVERSE LOOP
# =========================
async def universe_loop(http_client: httpx.AsyncClient, pipeline) -> None:
    shard_pool = DexWsShardPool(http_client)
    try:
        while True:
            sleep_for = UNIVERSE_INTERVAL
            try:
                selected = await refresh_universe(http_client, pipeline)
                await shard_pool.sync(selected)
            except Exception as e:
                sleep_for = UNIVERSE_RETRY_INTERVAL
                log.warning(f"[UNIVERSE] Refresh failed ({type(e).__name__}: {e}) — retry in {sleep_for}s")
            await asyncio.sleep(sleep_for)
    finally:
        await shard_pool.close_all()
        log.info("[WS] All OKX DEX shards closed.")


# =========================
# REST POLLING FALLBACK (WS nélkül)
# =========================
async def rest_poll_loop(http_client: httpx.AsyncClient) -> None:
    """WS nélkül: az aktív tokenek 3m gyertyáit REST-ről frissíti."""
    while True:
        if not state.ws_denied:
            await asyncio.sleep(5)
            continue
        started = time.time()
        limit = min(KEEP_BARS, REST_POLL_INTERVAL // TF_SECONDS + 2)
        for t_key in list(state.active_tokens):
            await backfill_token(http_client, t_key, limit=limit)
        await asyncio.sleep(max(5.0, REST_POLL_INTERVAL - (time.time() - started)))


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
        req = urllib.request.Request(
            ALERT_EVAL_URL,
            data=json.dumps({}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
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

            for t_key in list(state.active_tokens):
                bars_map = state.ohlcv.get(t_key)
                meta = state.token_meta.get(t_key)
                if not bars_map or not meta:
                    continue

                p_info = state.price_cache.get(t_key) or {}
                sorted_ts = sorted(bars_map.keys())
                latest_ts = sorted_ts[-1]
                sym_flushed = state.flushed_bars.setdefault(t_key, {})

                for ts_ms in sorted_ts:
                    bar = bars_map[ts_ms]
                    bar_sig = (bar[1], bar[2], bar[3], bar[4], bar[5], bar[6])
                    if ts_ms != latest_ts and sym_flushed.get(ts_ms) == bar_sig:
                        continue

                    pending_marks.append((t_key, ts_ms, bar_sig))
                    records.append({
                        "chain_index":      meta["chain_index"],
                        "chain_name":       meta["chain_name"],
                        "token_address":    meta["token_address"],
                        "symbol":           meta["symbol"],
                        "name":             meta["name"],
                        "timestamp":        datetime.fromtimestamp(ts_ms / 1000, tz=UTC),
                        "open":             bar[1],
                        "high":             bar[2],
                        "low":              bar[3],
                        "close":            bar[4],
                        "volume":           bar[5],
                        "volume_usd":       bar[6],
                        "market_cap":       p_info.get("market_cap"),
                        "liquidity":        p_info.get("liquidity"),
                        "holders":          p_info.get("holders"),
                        "txs_5m":           p_info.get("txs_5m"),
                        "txs_1h":           p_info.get("txs_1h"),
                        "txs_24h":          p_info.get("txs_24h"),
                        "vol_5m":           p_info.get("vol_5m"),
                        "vol_1h":           p_info.get("vol_1h"),
                        "turnover24h":      p_info.get("turnover24h"),
                        "price_change_1h":  p_info.get("price_change_1h"),
                        "price_change_24h": p_info.get("price_change_24h"),
                        "top10_pct":        meta["top10_pct"],
                        "bundlers_pct":     meta["bundlers_pct"],
                        "dev_pct":          meta["dev_pct"],
                        "migrated_at":      meta["migrated_at"],
                    })

            if records:
                async with state.pipeline_lock:
                    await asyncio.to_thread(
                        pipeline.run,
                        records,
                        table_name=TABLE_NAME,
                        write_disposition="merge",
                        primary_key=["chain_index", "token_address", "timestamp"],
                    )
                for t_key, ts_ms, bar_sig in pending_marks:
                    f_map = state.flushed_bars.setdefault(t_key, {})
                    f_map[ts_ms] = bar_sig
                    if len(f_map) > KEEP_BARS + 2:
                        for old_ts in sorted(f_map.keys())[:-(KEEP_BARS + 2)]:
                            del f_map[old_ts]

                asyncio.create_task(asyncio.to_thread(_push_alert_evaluation))

        except Exception as e:
            log.error(f"[DB] Upsert failed: {type(e).__name__}: {e}")

        if now - state.last_cleanup >= 3600:
            threshold = now_utc - timedelta(hours=CLEANUP_HOURS)
            try:
                async with state.pipeline_lock:
                    def _cleanup():
                        with pipeline.sql_client() as client:
                            t_candles = client.make_qualified_table_name(TABLE_NAME)
                            client.execute_sql(f"CREATE INDEX IF NOT EXISTS idx_okx_dex_candles_ts ON {t_candles} (timestamp)")
                            client.execute_sql(f"DELETE FROM {t_candles} WHERE timestamp < %s", (threshold,))

                    await asyncio.to_thread(_cleanup)
                log.info(f"[CLEANUP] Removed {TABLE_NAME} older than {CLEANUP_HOURS}h")
            except Exception as e:
                log.error(f"[CLEANUP] Failed: {type(e).__name__}: {e}")
            state.last_cleanup = now


# =========================
# MAIN + SUPERVISOR
# =========================
async def main() -> None:
    if not (OKX_API_KEY and OKX_SECRET_KEY and OKX_PASSPHRASE):
        raise RuntimeError("Missing OKX_API_KEY, OKX_SECRET_KEY, or OKX_PASSPHRASE environment variables.")
    if not DB_URL:
        raise RuntimeError("Missing DB_URL environment variable.")

    pipeline = dlt.pipeline(
        pipeline_name="crypto_candles_okx_dex",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name=DATASET_NAME,
    )
    pipeline.abort_packages()

    async with httpx.AsyncClient(timeout=httpx.Timeout(20.0)) as http_client:
        tasks = [
            asyncio.create_task(universe_loop(http_client, pipeline), name="okx-dex-universe"),
            asyncio.create_task(rest_poll_loop(http_client), name="okx-dex-rest-poll"),
            asyncio.create_task(db_writer_loop(pipeline), name="okx-dex-db-writer"),
        ]
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            log.info("Shutdown signal received.")
            raise
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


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
            log.error(f"[SUPERVISOR] main() crashed: {type(e).__name__}: {e} — restart in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 120)
            state.ohlcv.clear()
            state.flushed_bars.clear()


if __name__ == "__main__":
    try:
        asyncio.run(run_forever())
    except KeyboardInterrupt:
        log.info("Bye.")
