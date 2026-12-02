# 2026.12.02 18.00 — Bybit V5 Linear modul (ccxt + Live State + Close Position)
import logging
import os
import ccxt
import time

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
        _exchange = ccxt.bybit({
            "apiKey": API_KEY,
            "secret": API_SECRET,
            "enableRateLimit": True,
            "options": {"defaultType": "linear"},
        })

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

def send_ioc_limit_order(
    symbol: str,
    side: str,
    qty: float,
    leverage: int = 50,
    sl_pct: float = 0.01,
    tp_pct: float = 0.01,
    max_slippage: float = 0.0005,
    margin_mode: str = "cross",
) -> dict:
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

        order = ex.create_order(
            symbol=ccxt_sym,
            type="limit",
            side=side_clean,
            amount=norm_qty,
            price=limit_price,
            params={"timeInForce": "IOC", "takeProfit": tp_price, "stopLoss": sl_price},
        )

        order_id = order.get("id")
        filled = float(order.get("filled") or 0.0)
        avg_px = float(order.get("average") or 0.0)

        # A Bybit V5 create_order aszinkron: lekérjük a tényleges IOC teljesülést
        if filled <= 0 and order_id:
            for _ in range(4):
                time.sleep(0.15)
                try:
                    fetched = ex.fetch_order(order_id, ccxt_sym)
                    filled = float(fetched.get("filled") or 0.0)
                    avg_px = float(fetched.get("average") or avg_px or 0.0)
                    st = str(fetched.get("status") or "").lower()
                    if filled > 0 or st in {"closed", "canceled", "cancelled", "expired", "rejected"}:
                        break
                except Exception as fetch_err:
                    log.debug("[FETCH ORDER RETRY] %s (%s): %s", symbol, order_id, fetch_err)

        if filled <= 0:
            return {
                "ok": False,
                "status": "slippage",
                "symbol": symbol,
                "side": side_clean,
                "leverage": int(leverage),
                "message": f"{symbol}: Nem teljesült (az ár túllépte a {max_slippage * 100:.2f}% slippage határt).",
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
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol} hiba: {e}"}


def send_ioc_limit_order000(
    symbol: str,
    side: str,
    qty: float,
    leverage: int = 50,
    sl_pct: float = 0.01,
    tp_pct: float = 0.01,
    max_slippage: float = 0.0005,
    margin_mode: str = "cross",
) -> dict:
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

        order = ex.create_order(
            symbol=ccxt_sym,
            type="limit",
            side=side_clean,
            amount=norm_qty,
            price=limit_price,
            params={"timeInForce": "IOC", "takeProfit": tp_price, "stopLoss": sl_price},
        )

        filled = float(order.get("filled") or 0.0)
        if filled <= 0:
            return {
                "ok": False,
                "status": "slippage",
                "symbol": symbol,
                "side": side_clean,
                "leverage": int(leverage),
                "message": f"{symbol}: Nem teljesült (az ár túllépte a {max_slippage * 100:.2f}% slippage határt).",
            }

        entry_px = float(order.get("average") or ref_price)
        direction_lbl = "LONG" if side_clean == "buy" else "SHORT"
        msg = f"{symbol} {direction_lbl} {filled} @ {entry_px} ({int(leverage)}x) | TP: {tp_price} | SL: {sl_price}"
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
            "order_id": order.get("id"),
            "message": msg,
        }

    except Exception as e:
        log.exception("[ORDER ERROR] %s", symbol)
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

            order = ex.create_order(
                symbol=ccxt_sym,
                type="market",
                side=close_side,
                amount=norm_qty,
                params=order_params,
            )

            avg_px = order.get("average") or order.get("price") or p.get("markPrice") or info.get("markPrice")
            px_txt = f" @ {avg_px}" if avg_px else ""
            closed_legs.append(f"{pos_lbl} {norm_qty:g}{px_txt}")

        if not closed_legs:
            return {
                "ok": False,
                "status": "error",
                "symbol": symbol,
                "side": "CLOSE",
                "message": f"{symbol}: Nincs nyitott pozíció a lezáráshoz.",
            }

        msg = f"{symbol} pozíció lezárva ({', '.join(closed_legs)})"
        log.info("[CLOSE OK] %s", msg)
        return {
            "ok": True,
            "status": "filled",
            "symbol": symbol,
            "side": "CLOSE",
            "message": msg,
        }

    except Exception as e:
        log.exception("[CLOSE ERROR] %s", symbol)
        return {
            "ok": False,
            "status": "error",
            "symbol": symbol,
            "side": "CLOSE",
            "message": f"{symbol} zárási hiba: {e}",
        }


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
            "summary": {"free_usdt": 0.0, "total_usdt": 0.0, "used_usdt": 0.0, "total_notional": 0.0, "total_upnl": 0.0, "open_count": 0},
            "positions": [],
        }
