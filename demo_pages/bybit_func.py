# 2026.12.02 18.00 — Bybit V5 Linear modul (ccxt)
import logging
import os
import ccxt

log = logging.getLogger("bybit_func")
API_KEY    = os.getenv("BYBIT_API_KEY", "")
API_SECRET = os.getenv("BYBIT_API_SECRET", "")
_exchange: ccxt.bybit | None = None
_markets_loaded: bool = False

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


def send_ioc_limit_order(symbol: str, side: str, qty: float, leverage: int = 50, sl_pct: float = 0.01, tp_pct: float = 0.01,      
    max_slippage: float = 0.0005, margin_mode: str = "cross") -> dict:
    side_clean = side.lower().strip()
    if side_clean not in {"buy", "sell"}:
        return {"ok": False, "message": f"Érvénytelen irány: {side}"}

    if qty is None or float(qty) <= 0:
        return {"ok": False, "message": "A pozícióméretnek 0-nál nagyobbnak kell lennie."}

    try:
        ex = get_bybit_linear()
        ccxt_sym = to_linear_symbol(symbol)

        if ccxt_sym not in ex.markets:
            ex = get_bybit_linear(reload_markets=True)
            if ccxt_sym not in ex.markets:
                return {"ok": False, "message": f"Nem kereskedhető linear pár: {ccxt_sym}"}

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

        order = ex.create_order(symbol=ccxt_sym, type="limit", side=side_clean, amount=norm_qty, price=limit_price,
            params={"timeInForce": "IOC", "takeProfit": tp_price, "stopLoss": sl_price})

        filled = float(order.get("filled") or 0.0)
        if filled <= 0:
            return {
                "ok": False,
                "symbol": symbol,
                "message": f"{symbol}: Nem teljesült (az ár túllépte a {max_slippage * 100:.2f}% slippage határt).",
            }

        entry_px = float(order.get("average") or ref_price)
        direction_lbl = "LONG" if side_clean == "buy" else "SHORT"
        msg = (f"{symbol} {direction_lbl} {filled} @ {entry_px} ({int(leverage)}x) | TP: {tp_price} (+1%) | SL: {sl_price} (-1%)")
        log.info("[ORDER OK] %s", msg)

        return {"ok": True, "symbol": symbol, "ccxt_symbol": ccxt_sym, "side": side_clean, "leverage": int(leverage), "filled": filled,
            "entry_price": entry_px, "tp_price": tp_price, "sl_price": sl_price, "order_id": order.get("id"), "message": msg}

    except Exception as e:
        log.exception("[ORDER ERROR] %s", symbol)
        return {"ok": False, "symbol": symbol, "message": f"{symbol} hiba: {e}"}
