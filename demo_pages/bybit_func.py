# 2026.12.02 18.00  — Bybit V5 Linear modul (ccxt)
# 2026.12.02 — Bybit V5 Linear végrehajtási modul (ccxt)
import logging
import os
import time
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


def send_ioc_limit_order(symbol: str, side: str, qty: float, leverage: int = 50, 
    sl_pct: float = 0.01, tp_pct: float = 0.01, max_slippage: float = 0.0005, margin_mode: str = "cross") -> dict:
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

        order_id = order.get("id")
        filled = float(order.get("filled") or 0.0)
        entry_px = float(order.get("average") or 0.0)

        # Bybit V5 create_order aszinkron: lekérjük a tényleges végrehajtási státuszt
        if filled <= 0 and order_id:
            for _ in range(4):
                time.sleep(0.15)
                try:
                    fetched = ex.fetch_order(order_id, ccxt_sym)
                except Exception:
                    continue
                filled = float(fetched.get("filled") or 0.0)
                entry_px = float(fetched.get("average") or 0.0)
                status = (fetched.get("status") or "").lower()
                if filled > 0 or status in {"closed", "canceled", "rejected", "expired"}:
                    order = fetched
                    break

        if filled <= 0:
            return {"ok": False, "symbol": symbol, "message": f"{symbol}: Not filled ({max_slippage * 100:.2f}% slippage limit)."}

        if entry_px <= 0:
            info = order.get("info") or {}
            cum_val = float(info.get("cumExecValue") or 0.0)
            entry_px = (cum_val / filled) if cum_val > 0 else ref_price

        direction_lbl = "LONG" if side_clean == "buy" else "SHORT"
        msg = (f"{symbol} {direction_lbl} {filled} @ {entry_px:.4f} ({int(leverage)}x) | TP: {tp_price} (+{tp_pct * 100:.1f}%) | SL: {sl_price} (-{sl_pct * 100:.1f}%)")
        log.info("[ORDER OK] %s", msg)

        return {"ok": True, "symbol": symbol, "ccxt_symbol": ccxt_sym, "side": side_clean, "leverage": int(leverage), "filled": filled,
            "entry_price": entry_px, "tp_price": tp_price, "sl_price": sl_price, "order_id": order_id, "message": msg}

    except Exception as e:
        log.exception("[ORDER ERROR] %s", symbol)
        return {"ok": False, "symbol": symbol, "message": f"{symbol} hiba: {e}"}
