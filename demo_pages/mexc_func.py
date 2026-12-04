# 2026.12.04  14.00 — MEXC USDT-M Swap & Bronze Data Engine (Polars + DuckDB/Postgres + ccxt)
import logging
import os
import re
import time
import ccxt
import duckdb
import polars as pl

log = logging.getLogger("mexc_func")

# =========================================================
# 1. CONFIGURATION & DB CONNECTION (DUCKDB -> POSTGRES)
# =========================================================
DB_HOST = os.getenv("DB_HOST", "postgresql")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "n8n")
DB_USER = os.getenv("DB_USER", "sql_admin")
DB_PASS = os.getenv("DB_PASSWORD", "sql_pass")

API_KEY    = os.getenv("MEXC_API_KEY", "")
API_SECRET = os.getenv("MEXC_API_SECRET", "")

MAX_CANDLES    = 150      # Number of 5m candles displayed per chart
WARMUP_CANDLES = 250      # Warmup bars for SMA/BB/DC50, EMA50, and RSI14
CANDLE_MINUTES = 5        # bronze.mexc_candles timeframe (5m)
FETCH_HOURS    = max(1, -(-((MAX_CANDLES + WARMUP_CANDLES) * CANDLE_MINUTES) // 60))

_IND_COLS = [
    "sma50",
    "ema50",
    "bb_upper",
    "bb_middle",
    "bb_lower",
    "dc_upper",
    "dc_middle",
    "dc_lower",
    "vwap",
    "rsi14",
]

_SYMBOL_RE = re.compile(r"^[A-Za-z0-9_.:/\-]+$")

duck_conn = duckdb.connect()
duck_conn.execute("INSTALL postgres; LOAD postgres;")
duck_conn.execute(
    f"ATTACH 'dbname={DB_NAME} user={DB_USER} password={DB_PASS} host={DB_HOST} port={DB_PORT}' AS pg (TYPE POSTGRES);"
)

_exchange: ccxt.mexc | None = None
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
# 2. POLARS INDICATOR & SCREENER DATA FUNCTIONS
# =========================================================
def process_symbol_candles_polars(df_symbol_pl: pl.DataFrame) -> dict:
    if df_symbol_pl.height == 0:
        return {"candles": [], "indicators": []}

    ts_utc = pl.col("timestamp")
    if df_symbol_pl.schema["timestamp"].time_zone is None:
        ts_utc = ts_utc.dt.replace_time_zone("UTC")
    else:
        ts_utc = ts_utc.dt.convert_time_zone("UTC")

    base = (
        df_symbol_pl.with_columns(
            ts_utc.dt.epoch("s").alias("time"),
            ts_utc.dt.date().alias("day"),
            *[pl.col(c).cast(pl.Float64) for c in ("open", "high", "low", "close", "volume")],
        )
        .sort("time")
        .unique(subset=["time"], keep="last", maintain_order=True)
    )

    typical_x_vol = ((pl.col("high") + pl.col("low") + pl.col("close")) / 3.0) * pl.col("volume")
    cum_vol_day = pl.col("volume").cum_sum().over("day")
    delta = pl.col("close").diff()
    gain = pl.when(delta > 0).then(delta).otherwise(0.0)
    loss = pl.when(delta < 0).then(-delta).otherwise(0.0)

    processed = (
        base.with_columns(
            pl.col("close").rolling_mean(window_size=50).alias("sma50"),
            pl.col("close").ewm_mean(span=50, adjust=False).alias("ema50"),
            pl.col("close").rolling_std(window_size=50, ddof=0).alias("bb_std"),
            pl.col("high").rolling_max(window_size=50).alias("dc_upper"),
            pl.col("low").rolling_min(window_size=50).alias("dc_lower"),
            pl.when(cum_vol_day > 0)
            .then(typical_x_vol.cum_sum().over("day") / cum_vol_day)
            .otherwise(None)
            .alias("vwap"),
            gain.ewm_mean(alpha=1 / 14, adjust=False).alias("avg_gain"),
            loss.ewm_mean(alpha=1 / 14, adjust=False).alias("avg_loss"),
        )
        .with_columns(
            pl.col("sma50").alias("bb_middle"),
            (pl.col("sma50") + 2 * pl.col("bb_std")).alias("bb_upper"),
            (pl.col("sma50") - 2 * pl.col("bb_std")).alias("bb_lower"),
            ((pl.col("dc_upper") + pl.col("dc_lower")) / 2.0).alias("dc_middle"),
            pl.when(pl.col("avg_loss") == 0)
            .then(100.0)
            .otherwise(100.0 - (100.0 / (1.0 + pl.col("avg_gain") / pl.col("avg_loss"))))
            .alias("rsi14"),
        )
        .with_columns(pl.col(_IND_COLS).fill_nan(None))
        .tail(MAX_CANDLES)
    )

    candles = (
        processed.drop_nulls(subset=["time", "open", "high", "low", "close"])
        .select(["time", "open", "high", "low", "close"])
        .to_dicts()
    )
    indicators = processed.select(["time", *_IND_COLS]).to_dicts()

    return {"candles": candles, "indicators": indicators}


def fetch_candles(symbols) -> dict[str, dict]:
    """Fetch 5m candles and compute technical indicators for the given symbols."""
    syms = _safe_symbols(symbols)
    if not syms:
        return {}

    in_list = ", ".join(_sql_lit(s) for s in syms)
    candles_pl = _pg_pl(f"""
        SELECT symbol, timestamp, open, high, low, close, volume
        FROM bronze.mexc_candles
        WHERE symbol IN ({in_list})
          AND timestamp >= LEAST(
                (date_trunc('day', NOW() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'),
                NOW() - INTERVAL '{FETCH_HOURS} hours'
              )
        ORDER BY symbol, timestamp
    """)

    parts = candles_pl.partition_by("symbol", as_dict=True) if candles_pl.height > 0 else {}
    out = {}
    for sym in syms:
        df_c = parts.get((sym,))
        out[sym] = process_symbol_candles_polars(df_c) if df_c is not None else {"candles": [], "indicators": []}
    return out


def fetch_screener_df() -> pl.DataFrame:
    """Compute screener returns, volume ratio, orderbook and OI metrics."""
    return _pg_pl("""
        WITH recent AS (
            SELECT
                symbol,
                asset_type,
                timestamp,
                close,
                volume,
                bid,
                ask,
                bid1_size,
                ask1_size,
                turnover24h,
                price24hpcnt,
                funding,
                max_leverage,
                LAG(close, 3)  OVER (PARTITION BY symbol ORDER BY timestamp) AS close_15m,
                LAG(close, 12) OVER (PARTITION BY symbol ORDER BY timestamp) AS close_1h,
                volume / NULLIF(
                    AVG(volume) OVER (
                        PARTITION BY symbol ORDER BY timestamp
                        ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING
                    ), 0
                ) AS vol_ratio
            FROM bronze.mexc_candles
            WHERE asset_type = 'crypto'
              AND timestamp >= NOW() - INTERVAL '90 minutes'
        ),
        candles_latest AS (
            SELECT DISTINCT ON (symbol)
                symbol,
                timestamp,
                asset_type,
                max_leverage,
                close,
                CASE WHEN close_15m > 0 THEN ((close - close_15m) / close_15m) * 100.0 ELSE NULL END AS r15,
                CASE WHEN close_1h  > 0 THEN ((close - close_1h)  / close_1h)  * 100.0 ELSE NULL END AS r1h,
                (price24hpcnt * 100.0) AS r24h,
                vol_ratio,
                CASE WHEN (ask + bid) > 0 THEN ((ask - bid) / ((ask + bid) / 2.0)) * 10000.0 ELSE NULL END AS spread_bps,
                CASE WHEN (bid1_size + ask1_size) > 0 THEN (bid1_size - ask1_size) / (bid1_size + ask1_size) ELSE NULL END AS obi_l1,
                funding,
                turnover24h
            FROM recent
            WHERE timestamp >= NOW() - INTERVAL '30 minutes'
            ORDER BY symbol, timestamp DESC
        ),
        oi_recent AS (
            SELECT
                symbol,
                timestamp,
                open_interest_usdt AS oi_usdt,
                LAG(open_interest_usdt, 6)  OVER (PARTITION BY symbol ORDER BY timestamp) AS oi_15m,
                LAG(open_interest_usdt, 24) OVER (PARTITION BY symbol ORDER BY timestamp) AS oi_1h
            FROM bronze.mexc_snapshots
            WHERE timestamp >= NOW() - INTERVAL '90 minutes'
        ),
        oi_latest AS (
            SELECT DISTINCT ON (symbol)
                symbol,
                oi_usdt,
                CASE WHEN oi_15m > 0 THEN ((oi_usdt - oi_15m) / oi_15m) * 100.0 ELSE NULL END AS oi_chg_15m,
                CASE WHEN oi_1h  > 0 THEN ((oi_usdt - oi_1h)  / oi_1h)  * 100.0 ELSE NULL END AS oi_chg_1h
            FROM oi_recent
            WHERE timestamp >= NOW() - INTERVAL '30 minutes'
            ORDER BY symbol, timestamp DESC
        )
        SELECT
            c.*,
            o.oi_usdt,
            o.oi_chg_15m,
            o.oi_chg_1h
        FROM candles_latest c
        LEFT JOIN oi_latest o USING (symbol)
    """)


# =========================================================
# 3. MEXC USDT-M SWAP TRADING & ACCOUNT FUNCTIONS
# =========================================================
def get_mexc_swap(reload_markets: bool = False) -> ccxt.mexc:
    global _exchange, _markets_loaded
    if _exchange is None:
        if not API_KEY or not API_SECRET:
            raise RuntimeError("Missing MEXC_API_KEY or MEXC_API_SECRET environment variables!")
        _exchange = ccxt.mexc({
            "apiKey": API_KEY,
            "secret": API_SECRET,
            "enableRateLimit": True,
            "options": {"defaultType": "swap"},
        })

    if not _markets_loaded or reload_markets:
        _exchange.load_markets(reload=reload_markets)
        _markets_loaded = True

    return _exchange


def to_linear_symbol(symbol: str) -> str:
    return symbol if ":USDT" in symbol else f"{symbol}:USDT"


def set_symbol_leverage(ex: ccxt.mexc, symbol: str, leverage: int, margin_mode: str = "cross") -> None:
    ccxt_sym = to_linear_symbol(symbol)
    open_type = 2 if margin_mode.lower() == "cross" else 1

    try:
        ex.set_margin_mode(margin_mode, ccxt_sym)
    except Exception as e:
        if "not modified" not in str(e).lower() and "same" not in str(e).lower():
            log.debug("[MARGIN MODE INFO] %s: %s", ccxt_sym, e)

    for pos_type in (1, 2):
        try:
            ex.set_leverage(int(leverage), ccxt_sym, params={"openType": open_type, "positionType": pos_type})
        except Exception as e:
            if "not modified" not in str(e).lower() and "same" not in str(e).lower():
                log.debug("[LEVERAGE INFO] %s (posType=%s): %s", ccxt_sym, pos_type, e)


def _resolve_order_fill(
    ex: ccxt.mexc, ccxt_sym: str, symbol: str, order_id: str, filled: float, avg_px: float
) -> tuple[float, float]:
    """Fetch actual executed quantity and average fill price on MEXC Swap."""
    if (filled <= 0 or avg_px <= 0) and order_id:
        for _ in range(4):
            time.sleep(0.25)
            try:
                order_info = ex.fetch_order(order_id, ccxt_sym)
                if order_info:
                    info = order_info.get("info") or {}
                    filled = float(order_info.get("filled") or info.get("dealVol") or filled or 0.0)
                    avg_px = float(order_info.get("average") or info.get("dealAvgPrice") or avg_px or 0.0)
                    st = str(order_info.get("status") or "").lower()
                    if filled > 0 or st in {"closed", "canceled", "cancelled", "expired", "rejected"}:
                        break
            except Exception as ord_err:
                log.warning("[FETCH ORDER WARN] %s (%s): %s", symbol, order_id, ord_err)

    if (filled <= 0 or avg_px <= 0) and order_id:
        try:
            trades = ex.fetch_my_trades(ccxt_sym, limit=10)
            matching_trades = [
                t for t in trades if str(t.get("order") or (t.get("info") or {}).get("orderId") or "") == order_id
            ]
            if matching_trades:
                filled = sum(float(t.get("amount") or 0.0) for t in matching_trades)
                notional_sum = sum(
                    float(t.get("amount") or 0.0) * float(t.get("price") or 0.0) for t in matching_trades
                )
                if filled > 0 and notional_sum > 0:
                    avg_px = notional_sum / filled
        except Exception as trade_err:
            log.warning("[FETCH TRADES WARN] %s (%s): %s", symbol, order_id, trade_err)

    return filled, avg_px


def send_ioc_limit_order(
    symbol: str,
    side: str,
    qty: float,
    leverage: int = 20,
    sl_pct: float = 0.01,
    tp_pct: float = 0.01,
    max_slippage: float = 0.0005,
    margin_mode: str = "cross",
) -> dict:
    side_clean = side.lower().strip()
    if side_clean not in {"buy", "sell"}:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side, "message": f"Invalid side: {side}"}

    if qty is None or float(qty) <= 0:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": "Quantity must be greater than 0."}

    try:
        ex = get_mexc_swap()
        ccxt_sym = to_linear_symbol(symbol)

        if ccxt_sym not in ex.markets:
            ex = get_mexc_swap(reload_markets=True)
            if ccxt_sym not in ex.markets:
                return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"Unsupported swap pair: {ccxt_sym}"}

        set_symbol_leverage(ex, ccxt_sym, int(leverage), margin_mode=margin_mode)

        ob = ex.fetch_order_book(ccxt_sym, limit=5)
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

        order = ex.create_order(
            symbol=ccxt_sym,
            type="limit",
            side=side_clean,
            amount=norm_qty,
            price=limit_price,
            params={"timeInForce": "IOC", "takeProfit": tp_price, "stopLoss": sl_price},
        )

        order_id = str(order.get("id") or "")
        filled = float(order.get("filled") or 0.0)
        avg_px = float(order.get("average") or 0.0)
        filled, avg_px = _resolve_order_fill(ex, ccxt_sym, symbol, order_id, filled, avg_px)

        if filled <= 0:
            return {
                "ok": False,
                "status": "slippage",
                "symbol": symbol,
                "side": side_clean,
                "leverage": int(leverage),
                "message": f"{symbol}: Unfilled (price exceeded {max_slippage * 100:.2f}% slippage limit).",
            }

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
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol} error: {e}"}


def send_market_order(
    symbol: str,
    side: str,
    qty: float,
    leverage: int = 20,
    sl_pct: float = 0.01,
    tp_pct: float = 0.01,
    margin_mode: str = "cross",
) -> dict:
    """Place a MEXC USDT-M Swap market order with TP/SL levels."""
    side_clean = side.lower().strip()
    if side_clean not in {"buy", "sell"}:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side, "message": f"Invalid side: {side}"}

    if qty is None or float(qty) <= 0:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": "Quantity must be greater than 0."}

    try:
        ex = get_mexc_swap()
        ccxt_sym = to_linear_symbol(symbol)

        if ccxt_sym not in ex.markets:
            ex = get_mexc_swap(reload_markets=True)
            if ccxt_sym not in ex.markets:
                return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"Unsupported swap pair: {ccxt_sym}"}

        set_symbol_leverage(ex, ccxt_sym, int(leverage), margin_mode=margin_mode)

        ob = ex.fetch_order_book(ccxt_sym, limit=5)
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
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Rounded quantity is 0."}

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
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol} error: {e}"}


def close_linear_position(symbol: str) -> dict:
    """Close the full open swap position for the symbol using a reduceOnly market order."""
    try:
        ex = get_mexc_swap()
        ccxt_sym = to_linear_symbol(symbol)

        if ccxt_sym not in ex.markets:
            ex = get_mexc_swap(reload_markets=True)
            if ccxt_sym not in ex.markets:
                return {"ok": False, "status": "error", "symbol": symbol, "side": "CLOSE", "message": f"Unknown pair: {ccxt_sym}"}

        raw_positions = ex.fetch_positions(symbols=[ccxt_sym])
        closed_legs = []

        for p in raw_positions:
            info = p.get("info") or {}
            contracts = abs(float(p.get("contracts") or info.get("holdVol") or 0.0))
            if contracts <= 0:
                continue

            raw_side = str(p.get("side") or "").lower()
            is_long = raw_side in {"buy", "long"} or str(info.get("positionType")) == "1"
            close_side = "sell" if is_long else "buy"
            pos_lbl = "LONG" if is_long else "SHORT"

            norm_qty = float(ex.amount_to_precision(ccxt_sym, contracts))
            order = ex.create_order(
                symbol=ccxt_sym,
                type="market",
                side=close_side,
                amount=norm_qty,
                params={"reduceOnly": True},
            )

            avg_px = order.get("average") or order.get("price") or p.get("markPrice") or info.get("fairPrice")
            px_txt = f" @ {avg_px}" if avg_px else ""
            closed_legs.append(f"{pos_lbl} {norm_qty:g}{px_txt}")

        if not closed_legs:
            return {"ok": False, "status": "error", "symbol": symbol, "side": "CLOSE", "message": f"{symbol}: No open position to close."}

        msg = f"{symbol} position closed ({', '.join(closed_legs)})"
        log.info("[CLOSE OK] %s", msg)
        return {"ok": True, "status": "filled", "symbol": symbol, "side": "CLOSE", "message": msg}

    except Exception as e:
        log.exception("[CLOSE ERROR] %s", symbol)
        return {"ok": False, "status": "error", "symbol": symbol, "side": "CLOSE", "message": f"{symbol} close error: {e}"}


def fetch_live_trading_state() -> dict:
    """Fetch MEXC USDT swap balance and active positions."""
    try:
        ex = get_mexc_swap()
        bal = ex.fetch_balance()
        usdt = bal.get("USDT", {})

        free_usdt = float(usdt.get("free") or 0.0)
        total_usdt = float(usdt.get("total") or 0.0)
        used_usdt = float(usdt.get("used") or 0.0)

        raw_info = bal.get("info") or {}
        raw_data = raw_info.get("data") if isinstance(raw_info.get("data"), dict) else {}
        if raw_data:
            if raw_data.get("availableBalance") not in (None, ""):
                free_usdt = float(raw_data["availableBalance"])
            if raw_data.get("equity") not in (None, ""):
                total_usdt = float(raw_data["equity"])
            if raw_data.get("positionMargin") not in (None, ""):
                used_usdt = float(raw_data["positionMargin"])

        raw_positions = ex.fetch_positions()
        positions = []
        total_notional = 0.0
        total_upnl = 0.0

        for p in raw_positions:
            info = p.get("info") or {}
            contracts = abs(float(p.get("contracts") or info.get("holdVol") or 0.0))
            if contracts <= 0:
                continue

            raw_side = str(p.get("side") or "").lower()
            is_long = raw_side in {"buy", "long"} or str(info.get("positionType")) == "1"
            side_lbl = "LONG" if is_long else "SHORT"
            sym_clean = str(p.get("symbol") or "").replace(":USDT", "")
            entry_px = float(p.get("entryPrice") or info.get("openAvgPrice") or 0.0)
            mark_px = float(p.get("markPrice") or info.get("fairPrice") or 0.0)
            lev = p.get("leverage") or info.get("leverage") or ""
            tp_raw = p.get("takeProfitPrice") or info.get("takeProfitPrice") or ""
            sl_raw = p.get("stopLossPrice") or info.get("stopLossPrice") or ""
            upnl = float(p.get("unrealizedPnl") or info.get("unrealisedPnl") or 0.0)
            c_size = float(p.get("contractSize") or 1.0)
            notional = abs(float(p.get("notional") or info.get("positionValue") or (contracts * c_size * mark_px)))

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
