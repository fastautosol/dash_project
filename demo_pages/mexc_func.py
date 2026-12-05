# 2026.12.05  18.00 — MEXC USDT-M Swap & Bronze Data Engine (Polars + DuckDB/Postgres + ccxt)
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
DB_HOST = os.getenv("DB_HOST", os.getenv("POSTGRES_HOST", "postgresql"))
DB_PORT = os.getenv("DB_PORT", os.getenv("POSTGRES_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "n8n"))
DB_USER = os.getenv("DB_USER", os.getenv("POSTGRES_USER", "sql_admin"))
DB_PASS = os.getenv("DB_PASSWORD", os.getenv("POSTGRES_PASSWORD", "sql_pass"))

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


def fetch_screener_df(asset_type: str | None = "crypto") -> pl.DataFrame:
    """Compute screener returns, volume ratio, orderbook and OI metrics."""
    asset_filter = f"AND asset_type = {_sql_lit(asset_type)}" if asset_type else ""
    return _pg_pl(f"""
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
                LAG(close, 6)  OVER (PARTITION BY symbol ORDER BY timestamp) AS close_30m,
                LAG(close, 12) OVER (PARTITION BY symbol ORDER BY timestamp) AS close_1h,
                volume / NULLIF(
                    AVG(volume) OVER (
                        PARTITION BY symbol ORDER BY timestamp
                        ROWS BETWEEN 12 PRECEDING AND 1 PRECEDING
                    ), 0
                ) AS vol_ratio
            FROM bronze.mexc_candles
            WHERE timestamp >= NOW() - INTERVAL '90 minutes'
              {asset_filter}
        ),
        candles_latest AS (
            SELECT DISTINCT ON (symbol)
                symbol,
                timestamp,
                asset_type,
                max_leverage,
                close,
                CASE WHEN close_15m > 0 THEN ((close - close_15m) / close_15m) * 100.0 ELSE NULL END AS r15,
                CASE WHEN close_30m > 0 THEN ((close - close_30m) / close_30m) * 100.0 ELSE NULL END AS r30,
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


def _coin_to_contracts(ex: ccxt.mexc, ccxt_sym: str, coin_qty: float) -> tuple[float, float]:
    """Convert base-coin quantity to MEXC swap contract count."""
    market = ex.markets.get(ccxt_sym) or {}
    contract_size = float(market.get("contractSize") or 1.0)
    if contract_size <= 0:
        contract_size = 1.0

    raw_contracts = float(coin_qty) / contract_size
    norm_contracts = float(ex.amount_to_precision(ccxt_sym, raw_contracts))
    return norm_contracts, contract_size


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
    """Fetch actual executed contract quantity and average fill price on MEXC Swap."""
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

        is_buy = side_clean == "buy"
        ref_price = best_ask if is_buy else best_bid
        raw_limit = best_ask * (1.0 + max_slippage) if is_buy else best_bid * (1.0 - max_slippage)

        norm_contracts, contract_size = _coin_to_contracts(ex, ccxt_sym, float(qty))
        if norm_contracts <= 0:
            return {
                "ok": False,
                "status": "error",
                "symbol": symbol,
                "side": side_clean,
                "message": f"{symbol}: Rounded contract size is 0 (1 contract = {contract_size:g} coins).",
            }

        limit_price = float(ex.price_to_precision(ccxt_sym, raw_limit))
        order_params: dict = {"timeInForce": "IOC"}

        tp_price: float | None = None
        if tp_pct is not None and float(tp_pct) > 0:
            raw_tp = ref_price * (1.0 + float(tp_pct)) if is_buy else ref_price * (1.0 - float(tp_pct))
            tp_price = float(ex.price_to_precision(ccxt_sym, raw_tp))
            order_params["takeProfitPrice"] = tp_price

        sl_price: float | None = None
        if sl_pct is not None and float(sl_pct) > 0:
            raw_sl = ref_price * (1.0 - float(sl_pct)) if is_buy else ref_price * (1.0 + float(sl_pct))
            sl_price = float(ex.price_to_precision(ccxt_sym, raw_sl))
            order_params["stopLossPrice"] = sl_price

        order = ex.create_order(
            symbol=ccxt_sym,
            type="limit",
            side=side_clean,
            amount=norm_contracts,
            price=limit_price,
            params=order_params,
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

        filled_coins = filled * contract_size
        entry_px = avg_px if avg_px > 0 else ref_price
        direction_lbl = "LONG" if is_buy else "SHORT"
        tp_txt = f"{tp_price}" if tp_price is not None else "OFF"
        sl_txt = f"{sl_price}" if sl_price is not None else "OFF"
        msg = f"{symbol} {direction_lbl} {filled_coins:g} ({filled:g} ct) @ {entry_px} ({int(leverage)}x) | TP: {tp_txt} | SL: {sl_txt}"
        log.info("[ORDER OK] %s", msg)

        return {
            "ok": True,
            "status": "filled",
            "symbol": symbol,
            "ccxt_symbol": ccxt_sym,
            "side": side_clean,
            "leverage": int(leverage),
            "filled": filled_coins,
            "filled_contracts": filled,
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
    """Place a MEXC USDT-M Swap market order with TP/SL levels (qty in base coins)."""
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

        is_buy = side_clean == "buy"
        ref_price = best_ask if is_buy else best_bid

        norm_contracts, contract_size = _coin_to_contracts(ex, ccxt_sym, float(qty))
        if norm_contracts <= 0:
            return {
                "ok": False,
                "status": "error",
                "symbol": symbol,
                "side": side_clean,
                "message": f"{symbol}: Rounded contract size is 0 (1 contract = {contract_size:g} coins).",
            }

        order_params: dict = {}

        tp_price: float | None = None
        if tp_pct is not None and float(tp_pct) > 0:
            raw_tp = ref_price * (1.0 + float(tp_pct)) if is_buy else ref_price * (1.0 - float(tp_pct))
            tp_price = float(ex.price_to_precision(ccxt_sym, raw_tp))
            order_params["takeProfitPrice"] = tp_price

        sl_price: float | None = None
        if sl_pct is not None and float(sl_pct) > 0:
            raw_sl = ref_price * (1.0 - float(sl_pct)) if is_buy else ref_price * (1.0 + float(sl_pct))
            sl_price = float(ex.price_to_precision(ccxt_sym, raw_sl))
            order_params["stopLossPrice"] = sl_price

        order = ex.create_order(
            symbol=ccxt_sym,
            type="market",
            side=side_clean,
            amount=norm_contracts,
            params=order_params,
        )

        order_id = str(order.get("id") or "")
        filled = float(order.get("filled") or 0.0)
        avg_px = float(order.get("average") or 0.0)
        filled, avg_px = _resolve_order_fill(ex, ccxt_sym, symbol, order_id, filled, avg_px)

        filled_contracts = filled if filled > 0 else norm_contracts
        filled_coins = filled_contracts * contract_size
        entry_px = avg_px if avg_px > 0 else ref_price
        direction_lbl = "LONG" if is_buy else "SHORT"
        tp_txt = f"{tp_price}" if tp_price is not None else "OFF"
        sl_txt = f"{sl_price}" if sl_price is not None else "OFF"
        msg = f"{symbol} {direction_lbl} {filled_coins:g} ({filled_contracts:g} ct) @ {entry_px} ({int(leverage)}x) | TP: {tp_txt} | SL: {sl_txt}"
        log.info("[MARKET ORDER OK] %s", msg)

        return {
            "ok": True,
            "status": "filled",
            "symbol": symbol,
            "ccxt_symbol": ccxt_sym,
            "side": side_clean,
            "leverage": int(leverage),
            "filled": filled_coins,
            "filled_contracts": filled_contracts,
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

            c_size = float(p.get("contractSize") or (ex.markets.get(ccxt_sym) or {}).get("contractSize") or 1.0)
            norm_contracts = float(ex.amount_to_precision(ccxt_sym, contracts))
            order = ex.create_order(
                symbol=ccxt_sym,
                type="market",
                side=close_side,
                amount=norm_contracts,
                params={"reduceOnly": True},
            )

            avg_px = order.get("average") or order.get("price") or p.get("markPrice") or info.get("fairPrice")
            px_txt = f" @ {avg_px}" if avg_px else ""
            coins_closed = norm_contracts * c_size
            closed_legs.append(f"{pos_lbl} {coins_closed:g} ({norm_contracts:g} ct){px_txt}")

        if not closed_legs:
            return {"ok": False, "status": "error", "symbol": symbol, "side": "CLOSE", "message": f"{symbol}: No open position to close."}

        # Clean up any leftover stop/plan orders for the closed symbol
        try:
            stop_orders = ex.fetch_open_orders(ccxt_sym, params={"stop": True})
            for so in stop_orders:
                if so.get("id"):
                    ex.cancel_order(so["id"], ccxt_sym, params={"stop": True})
        except Exception as cleanup_err:
            log.debug("[CLOSE STOP CLEANUP WARN] %s: %s", ccxt_sym, cleanup_err)

        msg = f"{symbol} position closed ({', '.join(closed_legs)})"
        log.info("[CLOSE OK] %s", msg)
        return {"ok": True, "status": "filled", "symbol": symbol, "side": "CLOSE", "message": msg}

    except Exception as e:
        log.exception("[CLOSE ERROR] %s", symbol)
        return {"ok": False, "status": "error", "symbol": symbol, "side": "CLOSE", "message": f"{symbol} close error: {e}"}


def _fetch_position_tp_sl(
    ex: ccxt.mexc, ccxt_sym: str, side_lbl: str, entry_px: float
) -> tuple[float | None, float | None]:
    """Read active TP and SL prices from MEXC open stop/plan orders."""
    tp_px: float | None = None
    sl_px: float | None = None
    try:
        stop_orders = ex.fetch_open_orders(ccxt_sym, params={"stop": True})
        for o in stop_orders:
            info = o.get("info") or {}
            raw_tp = o.get("takeProfitPrice") or info.get("takeProfitPrice")
            raw_sl = o.get("stopLossPrice") or info.get("stopLossPrice")
            if raw_tp not in (None, "", "0", 0):
                tp_px = float(raw_tp)
            if raw_sl not in (None, "", "0", 0):
                sl_px = float(raw_sl)

            trig = o.get("triggerPrice") or o.get("stopPrice") or info.get("triggerPrice")
            if trig not in (None, "", "0", 0) and entry_px > 0:
                trig_f = float(trig)
                is_tp = (trig_f > entry_px) if side_lbl == "LONG" else (trig_f < entry_px)
                if is_tp and tp_px is None:
                    tp_px = trig_f
                elif not is_tp and sl_px is None:
                    sl_px = trig_f
    except Exception as e:
        log.debug("[STOP ORDERS WARN] %s: %s", ccxt_sym, e)

    return tp_px, sl_px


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
        active_raw = [
            p for p in raw_positions
            if abs(float(p.get("contracts") or (p.get("info") or {}).get("holdVol") or 0.0)) > 0
        ]

        tickers_map: dict[str, dict] = {}
        if active_raw:
            open_syms = list({str(p.get("symbol") or "") for p in active_raw if p.get("symbol")})
            try:
                tickers_map = ex.fetch_tickers(open_syms)
            except Exception as t_err:
                log.debug("[POS TICKERS WARN] %s", t_err)

        positions = []
        total_notional = 0.0
        total_upnl = 0.0

        for p in active_raw:
            info = p.get("info") or {}
            contracts = abs(float(p.get("contracts") or info.get("holdVol") or 0.0))

            raw_side = str(p.get("side") or "").lower()
            is_long = raw_side in {"buy", "long"} or str(info.get("positionType")) == "1"
            side_lbl = "LONG" if is_long else "SHORT"

            ccxt_sym = str(p.get("symbol") or "")
            sym_clean = ccxt_sym.replace(":USDT", "")
            entry_px = float(p.get("entryPrice") or info.get("openAvgPrice") or 0.0)

            ticker = tickers_map.get(ccxt_sym) or {}
            t_info = ticker.get("info") or {}
            mark_px = float(
                p.get("markPrice")
                or info.get("fairPrice")
                or t_info.get("fairPrice")
                or ticker.get("last")
                or t_info.get("lastPrice")
                or 0.0
            )

            lev = p.get("leverage") or info.get("leverage") or ""
            upnl = float(p.get("unrealizedPnl") or info.get("unrealisedPnl") or 0.0)
            c_size = float(p.get("contractSize") or (ex.markets.get(ccxt_sym) or {}).get("contractSize") or 1.0)
            coins = contracts * c_size
            notional = abs(float(p.get("notional") or info.get("positionValue") or (coins * mark_px)))

            tp_raw = p.get("takeProfitPrice") or info.get("takeProfitPrice")
            sl_raw = p.get("stopLossPrice") or info.get("stopLossPrice")
            tp_px = float(tp_raw) if tp_raw not in (None, "", "0", 0) else None
            sl_px = float(sl_raw) if sl_raw not in (None, "", "0", 0) else None
            if tp_px is None or sl_px is None:
                ord_tp, ord_sl = _fetch_position_tp_sl(ex, ccxt_sym, side_lbl, entry_px)
                tp_px = tp_px if tp_px is not None else ord_tp
                sl_px = sl_px if sl_px is not None else ord_sl

            total_notional += notional
            total_upnl += upnl

            positions.append({
                "symbol": sym_clean,
                "position_id": info.get("positionId"),
                "side": side_lbl,
                "contracts": contracts,
                "contract_size": c_size,
                "coins": coins,
                "leverage": int(float(lev)) if lev not in (None, "") else None,
                "entry_price": entry_px,
                "mark_price": mark_px,
                "tp_price": tp_px,
                "sl_price": sl_px,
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


def update_linear_tpsl(symbol: str, sl_pct: float | None = None, tp_pct: float | None = None) -> dict:
    """Update Stop Loss and/or Take Profit levels on an existing MEXC USDT-M Swap position."""
    state = fetch_live_trading_state()
    if not state.get("ok"):
        return {"ok": False, "status": "error", "message": f"{symbol}: {state.get('error', 'MEXC API error')}"}

    clean_sym = symbol.replace(":USDT", "")
    pos = next((p for p in state.get("positions", []) if p.get("symbol") == clean_sym), None)
    if not pos:
        return {"ok": False, "status": "error", "message": f"{clean_sym}: No open position."}

    entry = float(pos.get("entry_price") or 0.0)
    side = str(pos.get("side") or "").upper()
    contracts = float(pos.get("contracts") or 0.0)
    if entry <= 0 or contracts <= 0 or side not in {"LONG", "SHORT"}:
        return {"ok": False, "status": "error", "message": f"{clean_sym}: Invalid position state."}

    is_long = side == "LONG"
    ex = get_mexc_swap()
    ccxt_sym = to_linear_symbol(clean_sym)
    norm_contracts = float(ex.amount_to_precision(ccxt_sym, contracts))

    new_sl = pos.get("sl_price")
    new_tp = pos.get("tp_price")
    changed_parts = []

    if sl_pct is not None:
        if sl_pct > 0:
            raw_sl = entry * (1.0 - sl_pct) if is_long else entry * (1.0 + sl_pct)
            sl_str = ex.price_to_precision(ccxt_sym, raw_sl)
            new_sl = float(sl_str)
            changed_parts.append(f"SL={sl_str} ({sl_pct * 100:.2f}%)")
        else:
            new_sl = None
            changed_parts.append("SL=OFF")

    if tp_pct is not None:
        if tp_pct > 0:
            raw_tp = entry * (1.0 + tp_pct) if is_long else entry * (1.0 - tp_pct)
            tp_str = ex.price_to_precision(ccxt_sym, raw_tp)
            new_tp = float(tp_str)
            changed_parts.append(f"TP={tp_str} ({tp_pct * 100:.2f}%)")
        else:
            new_tp = None
            changed_parts.append("TP=OFF")

    try:
        # 1. Cancel existing stop/plan orders for this symbol
        try:
            existing_stops = ex.fetch_open_orders(ccxt_sym, params={"stop": True})
            for so in existing_stops:
                if so.get("id"):
                    ex.cancel_order(so["id"], ccxt_sym, params={"stop": True})
        except Exception as cancel_err:
            log.debug("[TPSL CANCEL WARN] %s: %s", ccxt_sym, cancel_err)

        # 2. Place updated TP/SL stop orders if active
        if new_tp is not None or new_sl is not None:
            pos_id = pos.get("position_id")
            placed_native = False

            if pos_id and hasattr(ex, "private_post_stoporder_place"):
                try:
                    stop_payload: dict = {
                        "positionId": int(pos_id),
                        "vol": norm_contracts,
                        "profitTrend": "latest",
                        "lossTrend": "latest",
                    }
                    if new_tp is not None:
                        stop_payload["takeProfitPrice"] = new_tp
                    if new_sl is not None:
                        stop_payload["stopLossPrice"] = new_sl
                    ex.private_post_stoporder_place(stop_payload)
                    placed_native = True
                except Exception as native_err:
                    log.debug("[TPSL NATIVE FALLBACK] %s: %s", ccxt_sym, native_err)

            if not placed_native:
                close_side = "sell" if is_long else "buy"
                if new_tp is not None:
                    ex.create_order(
                        symbol=ccxt_sym,
                        type="market",
                        side=close_side,
                        amount=norm_contracts,
                        params={"triggerPrice": new_tp, "reduceOnly": True},
                    )
                if new_sl is not None:
                    ex.create_order(
                        symbol=ccxt_sym,
                        type="market",
                        side=close_side,
                        amount=norm_contracts,
                        params={"triggerPrice": new_sl, "reduceOnly": True},
                    )

        return {
            "ok": True,
            "status": "filled",
            "side": side,
            "entry_price": entry,
            "tp_price": new_tp,
            "sl_price": new_sl,
            "message": f"{clean_sym} ({side}) updated: {', '.join(changed_parts)}",
        }
    except Exception as exc:
        log.exception("[TPSL UPDATE ERROR] %s", clean_sym)
        return {
            "ok": False,
            "status": "error",
            "message": f"{clean_sym} TP/SL update failed: {exc}",
        }
