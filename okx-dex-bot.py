# 2026.12.14 14.00 — OKX Web3 DEX Hot-Token Collector (15m REST + dlt merge)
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

os.environ.setdefault("LOAD__DELETE_COMPLETED_JOBS", "true")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%Y-%m-%dT%H:%M:%S")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("okx_dex_bot")

# =========================
# CONFIGURATION
# =========================
DB_URL          = os.getenv("DB_URL", "postgresql://sql_admin:sql_pass@postgresql:5432/n8n")
ALERT_EVAL_URL  = os.getenv("ALERT_EVAL_URL", "https://crypto.fastautosol.com/api/alerts/evaluate")

OKX_API_KEY     = os.getenv("OKX_API_KEY", "")
OKX_SECRET_KEY  = os.getenv("OKX_SECRET_KEY", "")
OKX_PASSPHRASE  = os.getenv("OKX_PASSPHRASE", "")
OKX_PROJECT_ID  = os.getenv("OKX_PROJECT_ID", "")

OKX_REST_BASE   = "https://web3.okx.com"
ENDPOINT_PATH   = "/api/v6/dex/market/token/hot-token"

DATASET_NAME    = "bronze"
TABLE_NAME      = "okx_dex_tokens"

POLL_INTERVAL   = 900       # 15 perc (mp)
CLEANUP_HOURS   = 168       # 7 napos megőrzési ablak (óra)
REST_RETRIES    = 3

CHAINS: dict[str, dict] = {
    "501":  {"name": "solana",    "is_evm": False},
    "8453": {"name": "base",      "is_evm": True},
    "56":   {"name": "bsc",       "is_evm": True},
    "4663": {"name": "robinhood", "is_evm": True},
}

HOT_TOKEN_PARAMS: dict[str, str] = {
    "rankingType":          "4",       # Trending
    "rankBy":               "2",       # Price change % (vagy "5" a volumen szerinti rendezéshez)
    "rankingTimeFrame":     "4",       # 24h
    "marketCapMin":         "50000",   # $50k
    "marketCapMax":         "1000000", # $1M
    "liquidityMin":         "15000",   # Min. $15k likviditás (kiszűri a vékony $50k-s zajt)
    "top10HoldPercentMax":  "40",      # Hivatalos kulcsnév: max 40% Top 10 holder arány
    "bundleHoldPercentMax": "20",      # Max 20% bundler arány
    "devHoldPercentMax":    "10",      # Max 10% dev arány
    "limit":                "100",
}


# =========================
# HELPERS & OKX AUTH
# =========================
def _safe_float(value, default: float | None = None) -> float | None:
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


def _parse_ts(value) -> datetime | None:
    if value is None or value == "":
        return None
    num = _safe_float(value, default=None)
    if num is not None and num > 0:
        ms = int(num * 1000) if num < 10_000_000_000 else int(num)
        return datetime.fromtimestamp(ms / 1000, tz=UTC)
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def normalize_address(chain_index: str, address: str) -> str:
    addr = str(address or "").strip()
    cfg = CHAINS.get(chain_index)
    return addr.lower() if (cfg and cfg["is_evm"]) else addr


def _okx_headers(method: str, request_path: str, body: str = "") -> dict[str, str]:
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


def okx_get(client: httpx.Client, path: str, params: dict[str, str]) -> list[dict]:
    query = urlencode(sorted(params.items()))
    request_path = f"{path}?{query}" if query else path
    url = f"{OKX_REST_BASE}{request_path}"

    for attempt in range(REST_RETRIES):
        try:
            resp = client.get(url, headers=_okx_headers("GET", request_path))
            if resp.status_code == 429 or resp.status_code >= 500:
                raise httpx.HTTPStatusError(f"HTTP {resp.status_code}", request=resp.request, response=resp)
            resp.raise_for_status()
            payload = resp.json()
            if str(payload.get("code", "0")) != "0":
                raise RuntimeError(f"OKX API error code={payload.get('code')}: {payload.get('msg')}")
            return payload.get("data") or []
        except Exception as e:
            if attempt == REST_RETRIES - 1:
                raise
            wait = 1.5 * (2 ** attempt) + random.uniform(0, 0.8)
            log.warning(f"[REST] {path} retry {attempt + 1}/{REST_RETRIES - 1} in {wait:.1f}s ({e})")
            time.sleep(wait)
    return []


# =========================
# CEX FILTER & FETCH
# =========================
def fetch_cex_base_symbols(pipeline) -> set[str]:
    cex_bases: set[str] = set()
    with pipeline.sql_client() as client:
        for tbl in ("bronze.bybit_candles", "bronze.mexc_candles"):
            exists = client.execute_sql(f"SELECT to_regclass('{tbl}')")
            if exists and exists[0][0]:
                rows = client.execute_sql(f"SELECT DISTINCT UPPER(split_part(symbol, '/', 1)) FROM {tbl}")
                for r in rows:
                    if r and r[0]:
                        cex_bases.add(str(r[0]).strip().upper())
    return cex_bases


def collect_all_chains(client: httpx.Client, cex_bases: set[str], snap_ts: datetime) -> list[dict]:
    records: list[dict] = []
    excluded_cex = 0

    for chain_index, cfg in CHAINS.items():
        params = {**HOT_TOKEN_PARAMS, "chainIndex": chain_index}
        try:
            items = okx_get(client, ENDPOINT_PATH, params)
        except Exception as e:
            log.warning(f"[FETCH:{cfg['name']}] failed: {e}")
            continue

        kept = 0
        for item in items:
            raw_addr = item.get("tokenContractAddress") or item.get("tokenAddress")
            symbol = str(item.get("tokenSymbol") or item.get("symbol") or "").strip()
            if not raw_addr or not symbol:
                continue

            if symbol.upper() in cex_bases:
                excluded_cex += 1
                continue

            norm_addr = normalize_address(chain_index, raw_addr)
            records.append({
                "chain_index":        chain_index,
                "chain_name":         cfg["name"],
                "token_address":      norm_addr,
                "timestamp":          snap_ts,
                "symbol":             symbol,
                "name":               str(item.get("tokenName") or item.get("name") or symbol).strip(),
                "price":              _safe_float(item.get("price")),
                "market_cap":         _safe_float(item.get("marketCap")),
                "liquidity":          _safe_float(item.get("liquidity")),
                "volume":             _safe_float(item.get("volume")),
                "holders":            _safe_int(item.get("holders")),
                "change":             _safe_float(item.get("change")),
                "top10_hold_percent": _safe_float(item.get("top10HoldPercent")),
                "txs":                _safe_int(item.get("txs")),
                "first_trade_time":   _parse_ts(item.get("firstTradeTime")),
            })
            kept += 1

        log.info(f"[FETCH:{cfg['name']}] raw={len(items)} | kept={kept}")
        time.sleep(0.4)

    log.info(f"[CYCLE] Total kept={len(records)} | Excluded CEX matches={excluded_cex}")
    return records


def _push_alert_evaluation() -> None:
    if not ALERT_EVAL_URL:
        return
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
                log.info(f"[ALERT] Triggered {res['triggered']} signal(s)")
    except Exception as e:
        log.warning(f"[ALERT] Evaluation push failed: {e}")


# =========================
# MAIN LOOP
# =========================
def main() -> None:
    if not (OKX_API_KEY and OKX_SECRET_KEY and OKX_PASSPHRASE):
        raise RuntimeError("Missing OKX_API_KEY, OKX_SECRET_KEY, or OKX_PASSPHRASE.")

    pipeline = dlt.pipeline(
        pipeline_name="crypto_okx_dex_hot",
        destination=dlt.destinations.postgres(credentials=DB_URL),
        dataset_name=DATASET_NAME,
    )
    pipeline.abort_packages()
    last_cleanup = 0.0

    with httpx.Client(timeout=httpx.Timeout(20.0)) as client:
        while True:
            t0 = time.perf_counter()
            snap_ts = datetime.now(UTC).replace(second=0, microsecond=0)

            try:
                cex_bases = fetch_cex_base_symbols(pipeline)
                records = collect_all_chains(client, cex_bases, snap_ts)

                if records:
                    pipeline.run(
                        records,
                        table_name=TABLE_NAME,
                        write_disposition="merge",
                        primary_key=["chain_index", "token_address", "timestamp"],
                    )
                    log.info(f"[DB] Upserted {len(records)} rows into {DATASET_NAME}.{TABLE_NAME} ({time.perf_counter() - t0:.2f}s)")
                    _push_alert_evaluation()
            except Exception as e:
                log.error(f"[CYCLE] Error: {type(e).__name__}: {e}")

            now = time.time()
            if now - last_cleanup >= 3600:
                threshold = datetime.now(UTC) - timedelta(hours=CLEANUP_HOURS)
                try:
                    with pipeline.sql_client() as sql_client:
                        t_name = sql_client.make_qualified_table_name(TABLE_NAME)
                        sql_client.execute_sql(f"CREATE INDEX IF NOT EXISTS idx_okx_dex_hot_ts ON {t_name} (timestamp)")
                        sql_client.execute_sql(f"DELETE FROM {t_name} WHERE timestamp < %s", (threshold,))
                    last_cleanup = now
                except Exception as e:
                    log.error(f"[CLEANUP] Failed: {e}")

            # Várakozás a következő 15 perces óraütésig (:00, :15, :30, :45)
            delay = POLL_INTERVAL - (time.time() % POLL_INTERVAL)
            if delay < 5.0:
                delay += POLL_INTERVAL
            log.info(f"[WAIT] Next run in {delay:.0f}s")
            time.sleep(delay)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("Bye.")
