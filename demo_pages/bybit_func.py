# 2026.12.04 18.00 — Bybit V5 Linear & Bronze Data Engine (Polars + DuckDB/Postgres + ccxt)
import logging
import os
import re
import time
import ccxt
import duckdb
import polars as pl

log = logging.getLogger("bybit_func")

# =========================================================
# 1. CONFIGURATION & DB CONNECTION (DUCKDB -> POSTGRES)
# =========================================================
DB_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
DB_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
DB_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
DB_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))

API_KEY    = os.getenv("BYBIT_API_KEY", "")
API_SECRET = os.getenv("BYBIT_API_SECRET", "")

MAX_CANDLES    = 150      # Number of 5m candles displayed per chart
WARMUP_CANDLES = 250      # Warmup bars for SMA/BB/DC50, EMA50, and RSI14
CANDLE_MINUTES = 5        # bronze.bybit_candles timeframe (5m)
FETCH_HOURS    = max(1, -(-((MAX_CANDLES + WARMUP_CANDLES) * CANDLE_MINUTES) // 60))

_IND_COLS = ["sma50", "ema50", "bb_upper", "bb_middle", "bb_lower", "dc_upper", "dc_middle", "dc_lower", "vwap"]

_SYMBOL_RE = re.compile(r"^[A-Za-z0-9_.:/\-]+$")

duck_conn = duckdb.connect()
duck_conn.execute("INSTALL postgres; LOAD postgres;")
duck_conn.execute(f"ATTACH 'dbname={DB_NAME} user={DB_USER} password={DB_PASS} host={DB_HOST} port={DB_PORT}' AS pg (TYPE POSTGRES);")

_exchange: ccxt.bybit | None = None
_markets_loaded: bool = False


def _sql_lit(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"

def is_valid_symbol(symbol: str | None) -> bool:
    return bool(symbol and _SYMBOL_RE.match(symbol))

def _safe_symbols(symbols) -> list[str]:
    return [s for s in dict.fromkeys(symbols or []) if is_valid_symbol(s)]

def _pg_pl(sql: str) -> pl.DataFrame:
    with duck_conn.cursor() as local_conn:
        return local_conn.sql(f"SELECT * FROM postgres_query('pg', {_sql_lit(sql)})").pl()


# =========================================================
# 2. POLARS INDICATOR, SCREENER & OI/FUNDING DATA FUNCTIONS
# =========================================================
def process_symbol_candles_polars(df_symbol_pl: pl.DataFrame) -> dict:
    if df_symbol_pl.height == 0:
        return {"candles": [], "indicators": [], "oi": []}

    ts_utc = pl.col("timestamp")
    if df_symbol_pl.schema["timestamp"].time_zone is None:
        ts_utc = ts_utc.dt.replace_time_zone("UTC")
    else:
        ts_utc = ts_utc.dt.convert_time_zone("UTC")

    has_oi = "oi_value" in df_symbol_pl.columns and "funding" in df_symbol_pl.columns
    cast_cols = ["open", "high", "low", "close", "volume"]
    if has_oi:
        cast_cols.extend(["oi", "oi_value", "funding"])

    base = (
        df_symbol_pl.with_columns( ts_utc.dt.epoch("s").alias("time"), ts_utc.dt.date().alias("day"), *[pl.col(c).cast(pl.Float64) for c in cast_cols])
        .sort("time").unique(subset=["time"], keep="last", maintain_order=True))

    typical_x_vol = ((pl.col("high") + pl.col("low") + pl.col("close")) / 3.0) * pl.col("volume")
    cum_vol_day = pl.col("volume").cum_sum().over("day")

    processed = (
        base.with_columns(
            pl.col("close").rolling_mean(window_size=50).alias("sma50"),
            pl.col("close").ewm_mean(span=50, adjust=False).alias("ema50"),
            pl.col("close").rolling_std(window_size=50, ddof=0).alias("bb_std"),
            pl.col("high").rolling_max(window_size=50).alias("dc_upper"),
            pl.col("low").rolling_min(window_size=50).alias("dc_lower"),
            pl.when(cum_vol_day > 0).then(typical_x_vol.cum_sum().over("day") / cum_vol_day).otherwise(None).alias("vwap"))
        .with_columns(
            pl.col("sma50").alias("bb_middle"),
            (pl.col("sma50") + 2 * pl.col("bb_std")).alias("bb_upper"),
            (pl.col("sma50") - 2 * pl.col("bb_std")).alias("bb_lower"),
            ((pl.col("dc_upper") + pl.col("dc_lower")) / 2.0).alias("dc_middle"))
        .with_columns(pl.col(_IND_COLS).fill_nan(None)).tail(MAX_CANDLES))

    candles = (processed.drop_nulls(subset=["time", "open", "high", "low", "close"]).select(["time", "open", "high", "low", "close"]).to_dicts())
    indicators = processed.select(["time", *_IND_COLS]).to_dicts()
    oi_series = (processed.select(["time", "oi", "oi_value", "funding"]).to_dicts() if has_oi else [])

    return {"candles": candles, "indicators": indicators, "oi": oi_series}


def fetch_candles(symbols) -> dict[str, dict]:
    """Fetch 5m candles, technical indicators, and OI/funding series from bronze.bybit_candles."""
    syms = _safe_symbols(symbols)
    if not syms:
        return {}

    in_list = ", ".join(_sql_lit(s) for s in syms)
    candles_pl = _pg_pl(f"""
        SELECT symbol, timestamp, open, high, low, close, volume, oi, oi_value, funding
        FROM bronze.bybit_candles
        WHERE symbol IN ({in_list})
          AND timestamp >= LEAST((date_trunc('day', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'), NOW() - INTERVAL '{FETCH_HOURS} hours')
        ORDER BY symbol, timestamp""")

    parts = candles_pl.partition_by("symbol", as_dict=True) if candles_pl.height > 0 else {}
    out = {}
    for sym in syms:
        df_c = parts.get((sym,))
        out[sym] = (process_symbol_candles_polars(df_c) if df_c is not None else {"candles": [], "indicators": [], "oi": []})
    return out


def fetch_screener_df(asset_type: str | None = "crypto") -> pl.DataFrame:
    """Compute screener returns, volume ratio, orderbook, funding, and OI metrics from bronze.bybit_candles."""
    asset_filter = f"AND asset_type = {_sql_lit(asset_type)}" if asset_type else ""
    return _pg_pl(f"""
        WITH base AS (
            SELECT symbol, asset_type, timestamp, close, volume, bid, ask, bid1_size, ask1_size, turnover24h, price_24h_pcnt, funding, max_leverage,
                COALESCE(oi_value, oi * COALESCE(mark_price, close)) AS oi_usdt
            FROM bronze.bybit_candles
            WHERE timestamp >= NOW() - INTERVAL '90 minutes'
              {asset_filter}
        ),
        recent AS (
            SELECT *,
                LAG(close, 3)    OVER (PARTITION BY symbol ORDER BY timestamp) AS close_15m,
                LAG(close, 6)    OVER (PARTITION BY symbol ORDER BY timestamp) AS close_30m,
                LAG(close, 12)   OVER (PARTITION BY symbol ORDER BY timestamp) AS close_1h,
                LAG(oi_usdt, 3)  OVER (PARTITION BY symbol ORDER BY timestamp) AS oi_15m,
                LAG(oi_usdt, 12) OVER (PARTITION BY symbol ORDER BY timestamp) AS oi_1h,          
                volume / NULLIF(AVG(volume) OVER (PARTITION BY symbol ORDER BY timestamp ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING), 0) AS vol_ratio
            FROM base
        )
        SELECT DISTINCT ON (symbol)
            symbol, timestamp, asset_type, max_leverage, close,
            CASE WHEN close_15m > 0 THEN ((close - close_15m) / close_15m) * 100.0 ELSE NULL END AS r15,
            CASE WHEN close_30m > 0 THEN ((close - close_30m) / close_30m) * 100.0 ELSE NULL END AS r30,
            CASE WHEN close_1h  > 0 THEN ((close - close_1h)  / close_1h)  * 100.0 ELSE NULL END AS r1h,
            (price_24h_pcnt * 100.0) AS r24h, vol_ratio,
            CASE WHEN (ask + bid) > 0 THEN ((ask - bid) / ((ask + bid) / 2.0)) * 10000.0 ELSE NULL END AS spread_bps,
            CASE WHEN (bid1_size + ask1_size) > 0 THEN (bid1_size - ask1_size) / (bid1_size + ask1_size) ELSE NULL END AS obi_l1,
            funding, turnover24h, oi_usdt,
            CASE WHEN oi_15m > 0 THEN ((oi_usdt - oi_15m) / oi_15m) * 100.0 ELSE NULL END AS oi_chg_15m,
            CASE WHEN oi_1h  > 0 THEN ((oi_usdt - oi_1h)  / oi_1h)  * 100.0 ELSE NULL END AS oi_chg_1h
        FROM recent
        WHERE timestamp >= NOW() - INTERVAL '30 minutes'
        ORDER BY symbol, timestamp DESC
    """)


# =========================================================
# 3. BYBIT V5 LINEAR TRADING & ACCOUNT FUNCTIONS
# =========================================================
def get_bybit_linear(reload_markets: bool = False) -> ccxt.bybit:
    global _exchange, _markets_loaded
    if _exchange is None:
        if not API_KEY or not API_SECRET:
            raise RuntimeError("Hiányzó BYBIT_API_KEY vagy BYBIT_API_SECRET környezeti változó!")
        _exchange = ccxt.bybit({"apiKey": API_KEY, "secret": API_SECRET, "enableRateLimit": True, "options": {"defaultType": "linear"}})

    if not _markets_loaded or reload_markets:
        _exchange.load_markets(reload=reload_markets)
        _markets_loaded = True

    return _exchange


def to_linear_symbol(symbol: str) -> str:
    return symbol if ":USDT" in symbol else f"{symbol}:USDT"


def set_symbol_leverage(ex: ccxt.bybit, symbol: str, leverage: int, margin_mode: str = "cross") -> None:
    ccxt_sym = to_linear_symbol(symbol)

    try:
        ex.set_margin_mode(margin_mode, ccxt_sym, params={"leverage": int(leverage)})
    except Exception as e:
        if "110026" not in str(e) and "not modified" not in str(e).lower():
            raise

    try:
        ex.set_leverage(int(leverage), ccxt_sym)
    except Exception as e:
        if "110043" not in str(e) and "not modified" not in str(e).lower():
            raise


def _resolve_order_fill(ex: ccxt.bybit, ccxt_sym: str, symbol: str, order_id: str, filled: float, avg_px: float) -> tuple[float, float]:
    """Bybit V5 esetén lekéri a tényleges teljesülési mennyiséget és átlagárat."""
    if (filled <= 0 or avg_px <= 0) and order_id:
        for _ in range(4):
            time.sleep(0.25)
            try:
                closed_orders = ex.fetch_closed_orders(ccxt_sym, limit=10)
                matched = next((o for o in closed_orders if str(o.get("id") or "") == order_id), None)
                if matched:
                    info = matched.get("info") or {}
                    filled = float(matched.get("filled") or info.get("cumExecQty") or filled or 0.0)
                    avg_px = float(matched.get("average") or info.get("avgPrice") or avg_px or 0.0)
                    st = str(matched.get("status") or "").lower()
                    if filled > 0 or st in {"closed", "canceled", "cancelled", "expired", "rejected"}:
                        break
            except Exception as hist_err:
                log.warning("[FETCH CLOSED ORDERS WARN] %s (%s): %s", symbol, order_id, hist_err)

    if (filled <= 0 or avg_px <= 0) and order_id:
        try:
            trades = ex.fetch_my_trades(ccxt_sym, limit=10)
            matching_trades = [t for t in trades if str(t.get("order") or (t.get("info") or {}).get("orderId") or "") == order_id]
            if matching_trades:
                filled = sum(float(t.get("amount") or 0.0) for t in matching_trades)
                notional_sum = sum(float(t.get("amount") or 0.0) * float(t.get("price") or 0.0) for t in matching_trades)
                if filled > 0 and notional_sum > 0:
                    avg_px = notional_sum / filled
        except Exception as trade_err:
            log.warning("[FETCH TRADES WARN] %s (%s): %s", symbol, order_id, trade_err)

    return filled, avg_px


def send_ioc_limit_order(symbol: str, side: str, qty: float, leverage: int = 50, sl_pct: float = 0.01, tp_pct: float = 0.01, max_slippage: float = 0.0005, margin_mode: str = "cross") -> dict:
    side_clean = side.lower().strip()
    if side_clean not in {"buy", "sell"}:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side, "message": f"Érvénytelen irány: {side}"}

    if qty is None or float(qty) <= 0:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": "A pozícióméretnek 0-nál nagyobbnak kell lennie."}

    try:
        ex = get_bybit_linear()
        ccxt_sym = to_linear_symbol(symbol)

        if ccxt_sym not in ex.markets:
            ex = get_bybit_linear(reload_markets=True)
            if ccxt_sym not in ex.markets:
                return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"Nem kereskedhető linear pár: {ccxt_sym}"}

        set_symbol_leverage(ex, ccxt_sym, int(leverage), margin_mode=margin_mode)

        ob = ex.fetch_order_book(ccxt_sym, limit=1)
        best_bid = float(ob["bids"][0][0])
        best_ask = float(ob["asks"][0][0])

        if side_clean == "buy":
            ref_price = best_ask
            raw_limit = best_ask * (1.0 + max_slippage)
            raw_tp    = ref_price * (1.0 + tp_pct)
            raw_sl    = ref_price * (1.0 - sl_pct)
        else:
            ref_price = best_bid
            raw_limit = best_bid * (1.0 - max_slippage)
            raw_tp    = ref_price * (1.0 - tp_pct)
            raw_sl    = ref_price * (1.0 + sl_pct)

        norm_qty    = float(ex.amount_to_precision(ccxt_sym, float(qty)))
        limit_price = float(ex.price_to_precision(ccxt_sym, raw_limit))
        tp_price    = float(ex.price_to_precision(ccxt_sym, raw_tp))
        sl_price    = float(ex.price_to_precision(ccxt_sym, raw_sl))

        order = ex.create_order(symbol=ccxt_sym, type="limit", side=side_clean, amount=norm_qty, price=limit_price,  params={"timeInForce": "IOC", "takeProfit": tp_price, "stopLoss": sl_price})

        order_id = str(order.get("id") or "")
        filled = float(order.get("filled") or 0.0)
        avg_px = float(order.get("average") or 0.0)
        filled, avg_px = _resolve_order_fill(ex, ccxt_sym, symbol, order_id, filled, avg_px)

        if filled <= 0:
            return {"ok": False, "status": "slippage", "symbol": symbol, "side": side_clean, "leverage": int(leverage),
                "message": f"{symbol}: Nem teljesült (az ár túllépte a {max_slippage * 100:.2f}% slippage határt)."}

        entry_px = avg_px if avg_px > 0 else ref_price
        direction_lbl = "LONG" if side_clean == "buy" else "SHORT"
        msg = f"{symbol} {direction_lbl} {filled:g} @ {entry_px} ({int(leverage)}x) | TP: {tp_price} | SL: {sl_price}"
        log.info("[ORDER OK] %s", msg)

        return {
            "ok": True,
            "status": "filled",
            "symbol": symbol,
            "ccxt_symbol": ccxt_sym,
            "side": side_clean,
            "leverage": int(leverage),
            "filled": filled,
            "entry_price": entry_px,
            "tp_price": tp_price,
            "sl_price": sl_price,
            "order_id": order_id,
            "message": msg,
        }

    except Exception as e:
        log.exception("[ORDER ERROR] %s", symbol)
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol} hiba: {e}"}


def send_market_order(
    symbol: str,
    side: str,
    qty: float,
    leverage: int = 25,
    sl_pct: float = 0.01,
    tp_pct: float = 0.01,
    margin_mode: str = "cross",
) -> dict:
    """Piaci (Market) linear megbízás TP/SL paraméterekkel."""
    side_clean = side.lower().strip()
    if side_clean not in {"buy", "sell"}:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side, "message": f"Érvénytelen irány: {side}"}

    if qty is None or float(qty) <= 0:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": "A pozícióméretnek 0-nál nagyobbnak kell lennie."}

    try:
        ex = get_bybit_linear()
        ccxt_sym = to_linear_symbol(symbol)

        if ccxt_sym not in ex.markets:
            ex = get_bybit_linear(reload_markets=True)
            if ccxt_sym not in ex.markets:
                return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"Nem kereskedhető linear pár: {ccxt_sym}"}

        set_symbol_leverage(ex, ccxt_sym, int(leverage), margin_mode=margin_mode)

        ob = ex.fetch_order_book(ccxt_sym, limit=1)
        best_bid = float(ob["bids"][0][0])
        best_ask = float(ob["asks"][0][0])

        if side_clean == "buy":
            ref_price = best_ask
            raw_tp    = ref_price * (1.0 + tp_pct)
            raw_sl    = ref_price * (1.0 - sl_pct)
        else:
            ref_price = best_bid
            raw_tp    = ref_price * (1.0 - tp_pct)
            raw_sl    = ref_price * (1.0 + sl_pct)

        norm_qty = float(ex.amount_to_precision(ccxt_sym, float(qty)))
        if norm_qty <= 0:
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: A kerekített mennyiség 0 lett."}

        tp_price = float(ex.price_to_precision(ccxt_sym, raw_tp))
        sl_price = float(ex.price_to_precision(ccxt_sym, raw_sl))

        order = ex.create_order(
            symbol=ccxt_sym,
            type="market",
            side=side_clean,
            amount=norm_qty,
            params={"takeProfit": tp_price, "stopLoss": sl_price},
        )

        order_id = str(order.get("id") or "")
        filled = float(order.get("filled") or 0.0)
        avg_px = float(order.get("average") or 0.0)
        filled, avg_px = _resolve_order_fill(ex, ccxt_sym, symbol, order_id, filled, avg_px)

        filled_qty = filled if filled > 0 else norm_qty
        entry_px = avg_px if avg_px > 0 else ref_price
        direction_lbl = "LONG" if side_clean == "buy" else "SHORT"
        msg = f"{symbol} {direction_lbl} {filled_qty:g} @ {entry_px} ({int(leverage)}x) | TP: {tp_price} | SL: {sl_price}"
        log.info("[MARKET ORDER OK] %s", msg)

        return {
            "ok": True,
            "status": "filled",
            "symbol": symbol,
            "ccxt_symbol": ccxt_sym,
            "side": side_clean,
            "leverage": int(leverage),
            "filled": filled_qty,
            "entry_price": entry_px,
            "tp_price": tp_price,
            "sl_price": sl_price,
            "order_id": order_id,
            "message": msg,
        }

    except Exception as e:
        log.exception("[MARKET ORDER ERROR] %s", symbol)
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol} hiba: {e}"}


def close_linear_position(symbol: str) -> dict:
    """Az adott szimbólum teljes nyitott linear pozícióját zárja piaci (Market + reduceOnly) megbízással."""
    try:
        ex = get_bybit_linear()
        ccxt_sym = to_linear_symbol(symbol)

        if ccxt_sym not in ex.markets:
            ex = get_bybit_linear(reload_markets=True)
            if ccxt_sym not in ex.markets:
                return {"ok": False, "status": "error", "symbol": symbol, "side": "CLOSE", "message": f"Ismeretlen pár: {ccxt_sym}"}

        raw_positions = ex.fetch_positions(symbols=[ccxt_sym], params={"category": "linear"})
        closed_legs = []

        for p in raw_positions:
            info = p.get("info") or {}
            contracts = abs(float(p.get("contracts") or info.get("size") or 0.0))
            if contracts <= 0:
                continue

            raw_side = str(p.get("side") or info.get("side") or "").lower()
            is_long = raw_side in {"buy", "long"}
            close_side = "sell" if is_long else "buy"
            pos_lbl = "LONG" if is_long else "SHORT"

            norm_qty = float(ex.amount_to_precision(ccxt_sym, contracts))
            order_params = {"reduceOnly": True}
            pos_idx = info.get("positionIdx")
            if pos_idx not in (None, "", 0, "0"):
                order_params["positionIdx"] = int(pos_idx)

            order = ex.create_order(symbol=ccxt_sym, type="market", side=close_side, amount=norm_qty, params=order_params)

            avg_px = order.get("average") or order.get("price") or p.get("markPrice") or info.get("markPrice")
            px_txt = f" @ {avg_px}" if avg_px else ""
            closed_legs.append(f"{pos_lbl} {norm_qty:g}{px_txt}")

        if not closed_legs:
            return {"ok": False, "status": "error", "symbol": symbol, "side": "CLOSE", "message": f"{symbol}: Nincs nyitott pozíció a lezáráshoz."}

        msg = f"{symbol} pozíció lezárva ({', '.join(closed_legs)})"
        log.info("[CLOSE OK] %s", msg)
        return {"ok": True, "status": "filled", "symbol": symbol, "side": "CLOSE", "message": msg}

    except Exception as e:
        log.exception("[CLOSE ERROR] %s", symbol)
        return {"ok": False, "status": "error", "symbol": symbol, "side": "CLOSE", "message": f"{symbol} zárási hiba: {e}"}


def fetch_live_trading_state() -> dict:
    """Lekéri a Bybit USDT egyenleget és az aktív linear pozíciókat."""
    try:
        ex = get_bybit_linear()
        bal = ex.fetch_balance()
        usdt = bal.get("USDT", {})

        free_usdt = float(usdt.get("free") or 0.0)
        total_usdt = float(usdt.get("total") or 0.0)
        used_usdt = float(usdt.get("used") or 0.0)

        acc_list = bal.get("info", {}).get("result", {}).get("list") or []
        if acc_list:
            acc = acc_list[0]
            if acc.get("totalAvailableBalance") not in (None, ""):
                free_usdt = float(acc["totalAvailableBalance"])
            if acc.get("totalEquity") not in (None, ""):
                total_usdt = float(acc["totalEquity"])
            if acc.get("totalInitialMargin") not in (None, ""):
                used_usdt = float(acc["totalInitialMargin"])

        raw_positions = ex.fetch_positions(params={"category": "linear", "settleCoin": "USDT"})
        positions = []
        total_notional = 0.0
        total_upnl = 0.0

        for p in raw_positions:
            info = p.get("info") or {}
            contracts = abs(float(p.get("contracts") or info.get("size") or 0.0))
            if contracts <= 0:
                continue

            raw_side = str(p.get("side") or info.get("side") or "").lower()
            side_lbl = "LONG" if raw_side in {"buy", "long"} else "SHORT"
            sym_clean = str(p.get("symbol") or "").replace(":USDT", "")
            entry_px = float(p.get("entryPrice") or info.get("avgPrice") or 0.0)
            mark_px = float(p.get("markPrice") or info.get("markPrice") or 0.0)
            lev = p.get("leverage") or info.get("leverage") or ""
            tp_raw = p.get("takeProfitPrice") or info.get("takeProfit") or ""
            sl_raw = p.get("stopLossPrice") or info.get("stopLoss") or ""
            upnl = float(p.get("unrealizedPnl") or info.get("unrealisedPnl") or 0.0)
            notional = abs(float(p.get("notional") or info.get("positionValue") or (contracts * mark_px)))

            total_notional += notional
            total_upnl += upnl

            positions.append({
                "symbol": sym_clean,
                "side": side_lbl,
                "contracts": contracts,
                "leverage": int(float(lev)) if lev not in (None, "") else None,
                "entry_price": entry_px,
                "mark_price": mark_px,
                "tp_price": float(tp_raw) if tp_raw not in (None, "", "0", 0) else None,
                "sl_price": float(sl_raw) if sl_raw not in (None, "", "0", 0) else None,
                "notional": notional,
                "upnl": upnl,
            })

        return {
            "ok": True,
            "summary": {
                "free_usdt": free_usdt,
                "total_usdt": total_usdt,
                "used_usdt": used_usdt,
                "total_notional": total_notional,
                "total_upnl": total_upnl,
                "open_count": len(positions),
            },
            "positions": positions,
        }

    except Exception as e:
        log.warning("[LIVE STATE WARN] %s", e)
        return {
            "ok": False,
            "error": str(e),
            "summary": {
                "free_usdt": 0.0,
                "total_usdt": 0.0,
                "used_usdt": 0.0,
                "total_notional": 0.0,
                "total_upnl": 0.0,
                "open_count": 0,
            },
            "positions": [],
        }

def update_linear_tpsl(
    symbol: str,
    sl_pct: float | None = None,
    tp_pct: float | None = None,
) -> dict:
    """Módosítja egy meglévő Bybit V5 linear pozíció Stop Loss és/vagy Take Profit szintjét."""
    state = fetch_live_trading_state()
    if not state.get("ok"):
        return {"ok": False, "status": "error", "message": f"{symbol}: {state.get('error', 'Bybit API error')}"}

    pos = next((p for p in state.get("positions", []) if p.get("symbol") == symbol), None)
    if not pos:
        return {"ok": False, "status": "error", "message": f"{symbol}: No open position."}

    entry = float(pos.get("entry_price") or 0.0)
    side = str(pos.get("side") or "").upper()
    if entry <= 0 or side not in {"LONG", "SHORT"}:
        return {"ok": False, "status": "error", "message": f"{symbol}: Invalid entry price or side."}

    is_long = side == "LONG"
    ex = _get_exchange()  # ha más a belső ccxt kliens függvényed neve, írd át arra
    ex.load_markets()
    market = ex.market(symbol)

    params = {
        "category": "linear",
        "symbol": market["id"],
        "tpslMode": "Full",
        "positionIdx": 0,
    }

    new_sl = pos.get("sl_price")
    new_tp = pos.get("tp_price")
    changed_parts = []

    if sl_pct is not None:
        if sl_pct > 0:
            raw_sl = entry * (1.0 - sl_pct) if is_long else entry * (1.0 + sl_pct)
            sl_str = ex.price_to_precision(symbol, raw_sl)
            params["stopLoss"] = str(sl_str)
            new_sl = float(sl_str)
            changed_parts.append(f"SL={sl_str} ({sl_pct * 100:.2f}%)")
        else:
            params["stopLoss"] = "0"
            new_sl = None
            changed_parts.append("SL=OFF")

    if tp_pct is not None:
        if tp_pct > 0:
            raw_tp = entry * (1.0 + tp_pct) if is_long else entry * (1.0 - tp_pct)
            tp_str = ex.price_to_precision(symbol, raw_tp)
            params["takeProfit"] = str(tp_str)
            new_tp = float(tp_str)
            changed_parts.append(f"TP={tp_str} ({tp_pct * 100:.2f}%)")
        else:
            params["takeProfit"] = "0"
            new_tp = None
            changed_parts.append("TP=OFF")

    try:
        try:
            ex.private_post_v5_position_trading_stop(params)
        except Exception as err:
            # Hedge mode fallback (1 = Buy/Long, 2 = Sell/Short)
            if "10001" in str(err):
                params["positionIdx"] = 1 if is_long else 2
                ex.private_post_v5_position_trading_stop(params)
            else:
                raise

        return {
            "ok": True,
            "status": "filled",
            "side": side,
            "entry_price": entry,
            "tp_price": new_tp,
            "sl_price": new_sl,
            "message": f"{symbol} ({side}) updated: {', '.join(changed_parts)}",
        }
    except Exception as exc:
        return {
            "ok": False,
            "status": "error",
            "message": f"{symbol} TP/SL update failed: {exc}",
        }
