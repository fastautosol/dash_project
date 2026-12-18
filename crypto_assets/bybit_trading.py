# 2026.12.18 19.00 — Bybit V5 Linear Trading & Account Engine
import logging
import math
import os
import threading
import time
import ccxt

log = logging.getLogger("bybit_trading")

API_KEY        = os.getenv("BYBIT_API_KEY", "")
API_SECRET     = os.getenv("BYBIT_API_SECRET", "")
TAKER_FEE_RATE = float(os.getenv("BYBIT_TAKER_FEE", "0.00055"))  # Bybit VIP0 linear taker (0.055%)

STATE_TTL_SEC  = float(os.getenv("BYBIT_STATE_TTL", "4.0"))      # < 5s (bybit_crypto); 15s refreshnél állítható 10.0-ra
SL_REF_BUFFER  = 0.001   
# 0.10% biztonsági puffer a referenciaárhoz képest
_STATE_CACHE: dict = {"ts": 0.0, "val": None}
_STATE_LOCK = threading.Lock()
_EX_LOCK = threading.Lock()

CLOSED_TTL_SEC = float(os.getenv("BYBIT_CLOSED_TTL", "12.0"))  # < 15s pos-timer
_CLOSED_CACHE: dict = {"ts": 0.0, "val": None, "limit": 0}
_CLOSED_LOCK = threading.Lock()

_exchange: ccxt.bybit | None = None
_markets_loaded: bool = False

def invalidate_trading_state() -> None:
    """Azonnali cache-ürítés pozíciónyitás, zárás vagy TP/SL módosítás után."""
    with _STATE_LOCK:
        _STATE_CACHE["ts"] = 0.0
    with _CLOSED_LOCK:
        _CLOSED_CACHE["ts"] = 0.0

def get_bybit_linear(reload_markets: bool = False) -> ccxt.bybit:
    global _exchange, _markets_loaded
    with _EX_LOCK:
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


def _opt_pos_float(val) -> float | None:
    if val in (None, "", "0", 0):
        return None
    try:
        x = float(val)
        return x if math.isfinite(x) and x > 0 else None
    except (TypeError, ValueError):
        return None


def _extract_order_fee(obj: dict) -> float:
    """Kinyeri a megbízás vagy trade jutalékát (pozitív = fizetett díj, negatív = maker rebate)."""
    if not isinstance(obj, dict):
        return 0.0
    fee_obj = obj.get("fee")
    if isinstance(fee_obj, dict) and fee_obj.get("cost") is not None:
        try:
            return float(fee_obj["cost"])
        except (TypeError, ValueError):
            pass
    fees_list = obj.get("fees")
    if isinstance(fees_list, list) and fees_list:
        total = 0.0
        found = False
        for f in fees_list:
            if isinstance(f, dict) and f.get("cost") is not None:
                try:
                    total += float(f["cost"])
                    found = True
                except (TypeError, ValueError):
                    pass
        if found:
            return total
    info = obj.get("info") or {}
    for k in ("cumExecFee", "execFee"):
        if info.get(k) not in (None, ""):
            try:
                return float(info[k])
            except (TypeError, ValueError):
                pass
    return 0.0


def _fmt_exec_fee(fee_cost: float) -> str:
    if not fee_cost or abs(fee_cost) < 1e-8:
        return ""
    fee_pnl = -float(fee_cost)
    sign = "+" if fee_pnl > 0 else ""
    decimals = 4 if abs(fee_pnl) < 0.01 else 3
    return f" | Fee: {sign}{fee_pnl:.{decimals}f} USDT"


# ==============================================================================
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


# ==============================================================================
def _resolve_order_fill(
    ex: ccxt.bybit,
    ccxt_sym: str,
    symbol: str,
    order_id: str,
    filled: float,
    avg_px: float,
    fee_cost: float = 0.0,
) -> tuple[float, float, float]:
    """Bybit V5 esetén lekéri a tényleges teljesülési mennyiséget, átlagárat és jutalékot."""
    if (filled <= 0 or avg_px <= 0 or fee_cost == 0.0) and order_id:
        for attempt in range(4):
            time.sleep(0.25)
            try:
                closed_orders = ex.fetch_closed_orders(ccxt_sym, limit=10)
                matched = next((o for o in closed_orders if str(o.get("id") or "") == order_id), None)
                if matched:
                    info = matched.get("info") or {}
                    filled = float(matched.get("filled") or info.get("cumExecQty") or filled or 0.0)
                    avg_px = float(matched.get("average") or info.get("avgPrice") or avg_px or 0.0)
                    extracted_fee = _extract_order_fee(matched)
                    if extracted_fee != 0.0:
                        fee_cost = extracted_fee
                    st = str(matched.get("status") or "").lower()
                    if (filled > 0 and avg_px > 0 and (fee_cost != 0.0 or attempt >= 1)) or st in {"canceled", "cancelled", "expired", "rejected"}:
                        break
            except Exception as hist_err:
                log.warning("[FETCH CLOSED ORDERS WARN] %s (%s): %s", symbol, order_id, hist_err)

    if (filled <= 0 or avg_px <= 0 or fee_cost == 0.0) and order_id:
        try:
            trades = ex.fetch_my_trades(ccxt_sym, limit=10)
            matching_trades = [
                t for t in trades if str(t.get("order") or (t.get("info") or {}).get("orderId") or "") == order_id
            ]
            if matching_trades:
                if filled <= 0 or avg_px <= 0:
                    filled = sum(float(t.get("amount") or 0.0) for t in matching_trades)
                    notional_sum = sum(
                        float(t.get("amount") or 0.0) * float(t.get("price") or 0.0) for t in matching_trades
                    )
                    if filled > 0 and notional_sum > 0:
                        avg_px = notional_sum / filled
                if fee_cost == 0.0:
                    fee_cost = sum(_extract_order_fee(t) for t in matching_trades)
        except Exception as trade_err:
            log.warning("[FETCH TRADES WARN] %s (%s): %s", symbol, order_id, trade_err)

    return filled, avg_px, fee_cost


# ==============================================================================
def _get_sl_ref_price(ex: ccxt.bybit, ccxt_sym: str, is_long: bool, mark_px: float) -> float:
    candidates = [mark_px] if mark_px > 0 else []
    try:
        ob = ex.fetch_order_book(ccxt_sym, limit=1)
        book_side = ob.get("bids") if is_long else ob.get("asks")
        if book_side and float(book_side[0][0]) > 0:
            candidates.append(float(book_side[0][0]))
    except Exception as ob_err:
        log.debug("[SL REF OB WARN] %s: %s", ccxt_sym, ob_err)
    if not candidates:
        return 0.0
    return min(candidates) if is_long else max(candidates)


# ==============================================================================
def invalidate_trading_state() -> None:
    """Azonnali cache-ürítés pozíciónyitás, zárás vagy TP/SL módosítás után."""
    with _STATE_LOCK:
        _STATE_CACHE["ts"] = 0.0


def get_trading_state(force: bool = False) -> dict:
    """Szerveroldalon cache-elt Bybit számla- és pozícióállapot."""
    with _STATE_LOCK:
        now = time.monotonic()
        if force or _STATE_CACHE["val"] is None or (now - _STATE_CACHE["ts"]) > STATE_TTL_SEC:
            _STATE_CACHE["val"] = fetch_live_trading_state()
            _STATE_CACHE["ts"] = now
        return _STATE_CACHE["val"]


# ==============================================================================
def send_market_order(
    symbol: str,
    side: str,
    qty: float,
    leverage: int = 20,
    sl_pct: float = 0.01,
    tp_pct: float = 0.01,
    margin_mode: str = "cross",
) -> dict:
    """Piaci (Market) linear megbízás kötelező TP/SL paraméterekkel (nyitáskor mindkettő > 0)."""
    side_clean = side.lower().strip()
    if side_clean not in {"buy", "sell"}:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side, "message": f"Érvénytelen irány: {side}"}

    try:
        qty_f = float(qty)
    except (TypeError, ValueError):
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": "A pozícióméretnek érvényes számnak kell lennie."}

    if not math.isfinite(qty_f) or qty_f <= 0:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": "A pozícióméretnek 0-nál nagyobbnak kell lennie."}

    try:
        sl_pct_f = float(sl_pct)
        tp_pct_f = float(tp_pct)
    except (TypeError, ValueError):
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Érvénytelen TP/SL% érték."}

    if not math.isfinite(sl_pct_f) or sl_pct_f <= 0:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Nyitáskor az SL%-nak 0-nál nagyobbnak kell lennie (kapott: {sl_pct_f * 100:g}%)."}
    if not math.isfinite(tp_pct_f) or tp_pct_f <= 0:
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Nyitáskor a TP%-nak 0-nál nagyobbnak kell lennie (kapott: {tp_pct_f * 100:g}%)."}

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

        is_buy = side_clean == "buy"
        ref_price = best_ask if is_buy else best_bid

        norm_qty = float(ex.amount_to_precision(ccxt_sym, qty_f))
        if norm_qty <= 0:
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: A kerekített mennyiség 0 lett."}

        raw_tp = ref_price * (1.0 + tp_pct_f) if is_buy else ref_price * (1.0 - tp_pct_f)
        raw_sl = ref_price * (1.0 - sl_pct_f) if is_buy else ref_price * (1.0 + sl_pct_f)
        if raw_tp <= 0 or raw_sl <= 0:
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Érvénytelen TP/SL ár."}

        tp_price = float(ex.price_to_precision(ccxt_sym, raw_tp))
        sl_price = float(ex.price_to_precision(ccxt_sym, raw_sl))
        if tp_price <= 0 or sl_price <= 0:
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Kerekítés után érvénytelen TP/SL ár."}

        order_params = {"takeProfit": tp_price, "stopLoss": sl_price}
        order = ex.create_order(symbol=ccxt_sym, type="market", side=side_clean, amount=norm_qty, params=order_params)
        order_id = str(order.get("id") or "")
        filled = float(order.get("filled") or 0.0)
        avg_px = float(order.get("average") or 0.0)
        init_fee = _extract_order_fee(order)
        filled, avg_px, fee_cost = _resolve_order_fill(ex, ccxt_sym, symbol, order_id, filled, avg_px, init_fee)

        invalidate_trading_state()
        filled_qty = filled if filled > 0 else norm_qty
        entry_px = avg_px if avg_px > 0 else ref_price
        direction_lbl = "LONG" if is_buy else "SHORT"
        msg = f"{symbol} {direction_lbl} {filled_qty:g} @ {entry_px} ({int(leverage)}x) | TP: {tp_price} | SL: {sl_price}{_fmt_exec_fee(fee_cost)}"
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
            "fee": fee_cost,
            "order_id": order_id,
            "message": msg,
        }

    except Exception as e:
        log.exception("[MARKET ORDER ERROR] %s", symbol)
        return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol} hiba: {e}"}


# ==============================================================================
def close_linear_position(symbol: str, fraction: float = 1.0) -> dict:
    """Teljes (fraction=1.0) vagy részleges (pl. fraction=0.5) nyitott linear pozíció zárása reduceOnly market megbízással."""
    frac = max(0.01, min(1.0, float(fraction)))
    is_partial = frac < 0.9999
    action_lbl = "CLOSE 50%" if abs(frac - 0.5) < 1e-6 else ("CLOSE PART" if is_partial else "CLOSE")

    try:
        ex = get_bybit_linear()
        ccxt_sym = to_linear_symbol(symbol)

        if ccxt_sym not in ex.markets:
            ex = get_bybit_linear(reload_markets=True)
            if ccxt_sym not in ex.markets:
                return {"ok": False, "status": "error", "symbol": symbol, "side": action_lbl, "message": f"Ismeretlen pár: {ccxt_sym}"}

        raw_positions = ex.fetch_positions(symbols=[ccxt_sym], params={"category": "linear"})
        closed_legs = []
        any_remaining = False
        total_close_fee = 0.0

        for p in raw_positions:
            info = p.get("info") or {}
            contracts = abs(float(p.get("contracts") or info.get("size") or 0.0))
            if contracts <= 0:
                continue

            raw_side = str(p.get("side") or info.get("side") or "").lower()
            is_long = raw_side in {"buy", "long"}
            close_side = "sell" if is_long else "buy"
            pos_lbl = "LONG" if is_long else "SHORT"

            target_qty = contracts * frac if is_partial else contracts
            norm_qty = float(ex.amount_to_precision(ccxt_sym, target_qty))
            if norm_qty <= 0:
                return {
                    "ok": False,
                    "status": "error",
                    "symbol": symbol,
                    "side": action_lbl,
                    "message": f"{symbol}: A pozíció túl kicsi a felezéshez ({contracts:g}). Használd a Close gombot.",
                }

            order_params = {"reduceOnly": True}
            pos_idx = info.get("positionIdx")
            if pos_idx not in (None, "", 0, "0"):
                order_params["positionIdx"] = int(pos_idx)

            order = ex.create_order(symbol=ccxt_sym, type="market", side=close_side, amount=norm_qty, params=order_params)
            order_id = str(order.get("id") or "")
            filled = float(order.get("filled") or 0.0)
            avg_px = float(order.get("average") or 0.0)
            init_fee = _extract_order_fee(order)
            _, resolved_px, leg_fee = _resolve_order_fill(ex, ccxt_sym, symbol, order_id, filled, avg_px, init_fee)

            total_close_fee += leg_fee

            if (contracts - norm_qty) > 1e-9:
                any_remaining = True

            final_px = resolved_px if resolved_px > 0 else (order.get("price") or p.get("markPrice") or info.get("markPrice"))
            px_txt = f" @ {final_px}" if final_px else ""
            closed_legs.append(f"{pos_lbl} {norm_qty:g}{px_txt}")

        if not closed_legs:
            return {"ok": False, "status": "error", "symbol": symbol, "side": action_lbl, "message": f"{symbol}: Nincs nyitott pozíció a lezáráshoz."}

        invalidate_trading_state()
        verb = "50% lezárva" if abs(frac - 0.5) < 1e-6 else ("részlegesen lezárva" if is_partial else "pozíció lezárva")
        msg = f"{symbol} {verb} ({', '.join(closed_legs)}){_fmt_exec_fee(total_close_fee)}"
        log.info("[CLOSE OK] %s", msg)
        return {
            "ok": True,
            "status": "filled",
            "symbol": symbol,
            "side": action_lbl,
            "closed_full": not any_remaining,
            "fee": total_close_fee,
            "message": msg,
        }

    except Exception as e:
        log.exception("[CLOSE ERROR] %s", symbol)
        return {"ok": False, "status": "error", "symbol": symbol, "side": action_lbl, "message": f"{symbol} zárási hiba: {e}"}


# ==============================================================================
def fetch_live_trading_state() -> dict:
    """Lekéri a Bybit USDT egyenleget és az aktív linear pozíciókat (tiszta becsült díj + ciklus realizált PnL)."""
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
            tp_px = _opt_pos_float(p.get("takeProfitPrice") or info.get("takeProfit"))
            sl_px = _opt_pos_float(p.get("stopLossPrice") or info.get("stopLoss"))
            upnl = float(p.get("unrealizedPnl") or info.get("unrealisedPnl") or 0.0)
            notional = abs(float(p.get("notional") or info.get("positionValue") or (contracts * mark_px)))
            entry_notional = contracts * entry_px if entry_px > 0 else notional
            upnl_pct = (upnl / notional * 100.0) if notional > 0 else None
            init_margin = float(p.get("initialMargin") or info.get("positionIM") or 0.0)

            est_open_fee = entry_notional * TAKER_FEE_RATE
            est_close_fee = notional * TAKER_FEE_RATE
            est_fee_pnl = -(est_open_fee + est_close_fee)  # Tiszta becsült nyitó + záró taker díj

            cur_realised_raw = info.get("curRealisedPnl")
            cur_realised_pnl = float(cur_realised_raw) if cur_realised_raw not in (None, "") else -est_open_fee
            # Teljes ciklus kumulált realizált eredménye (részleges zárások PnL + funding + díjak - becsült záró díj)
            total_fee_pnl = cur_realised_pnl - est_close_fee

            total_notional += notional
            total_upnl += upnl

            positions.append({
                "symbol": sym_clean,
                "side": side_lbl,
                "contracts": contracts,
                "coins": contracts,
                "leverage": int(float(lev)) if lev not in (None, "") else None,
                "entry_price": entry_px,
                "mark_price": mark_px,
                "tp_price": tp_px,
                "sl_price": sl_px,
                "notional": notional,
                "initial_margin": init_margin if init_margin > 0 else None,
                "upnl": upnl,
                "upnl_pct": upnl_pct,
                "est_open_fee": est_open_fee,
                "est_close_fee": est_close_fee,
                "est_fee_pnl": est_fee_pnl,
                "cur_realised_pnl": cur_realised_pnl,
                "total_fee_pnl": total_fee_pnl,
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


# ======================================================================================================
def _raw_id_to_clean_symbol(ex: ccxt.bybit, raw_id: str) -> str:
    """Bybit nyers market ID (pl. BTCUSDT) -> egységes név (pl. BTC/USDT)."""
    m_entry = ex.markets_by_id.get(raw_id)
    markets = m_entry if isinstance(m_entry, list) else ([m_entry] if isinstance(m_entry, dict) else [])
    for m in markets:
        if m.get("linear") or m.get("type") == "swap":
            sym = str(m.get("symbol") or "")
            if sym:
                return sym.replace(":USDT", "")
    if raw_id.endswith("USDT") and "/" not in raw_id:
        return f"{raw_id[:-4]}/USDT"
    return raw_id


def fetch_closed_positions(limit: int = 50) -> dict:
    """Lekéri a Bybit V5 utóbbi (alapértelmezetten 7 nap) lezárt linear pozícióit (closed-pnl)."""
    lim = max(1, min(100, int(limit)))
    try:
        ex = get_bybit_linear()
        resp = ex.private_get_v5_position_closed_pnl({"category": "linear", "limit": lim})
        if str((resp or {}).get("retCode", 0)) != "0":
            raise RuntimeError((resp or {}).get("retMsg") or "Bybit closed-pnl API hiba")

        raw_list = ((resp or {}).get("result") or {}).get("list") or []
        positions = []

        for item in raw_list:
            raw_sym = str(item.get("symbol") or "")
            if not raw_sym:
                continue
            sym_clean = _raw_id_to_clean_symbol(ex, raw_sym)

            # Bybit V5 closed-pnl 'side' a ZÁRÓ megbízás iránya (Sell = LONG zárás, Buy = SHORT zárás)
            close_order_side = str(item.get("side") or "").lower()
            if close_order_side == "sell":
                side_lbl = "LONG"
            elif close_order_side == "buy":
                side_lbl = "SHORT"
            else:
                side_lbl = "—"

            closed_size = float(item.get("closedSize") or item.get("qty") or 0.0)
            avg_entry = float(item.get("avgEntryPrice") or 0.0)
            avg_exit = float(item.get("avgExitPrice") or 0.0)
            entry_value = float(item.get("cumEntryValue") or 0.0) or (closed_size * avg_entry)
            closed_pnl = float(item.get("closedPnl") or 0.0)
            open_fee = float(item.get("openFee") or 0.0)
            close_fee = float(item.get("closeFee") or 0.0)
            total_fee_pnl = -(open_fee + close_fee)
            pnl_pct = (closed_pnl / entry_value * 100.0) if entry_value > 0 else None

            lev_raw = item.get("leverage")
            leverage = int(float(lev_raw)) if lev_raw not in (None, "", "0", 0) else None

            updated_raw = item.get("updatedTime") or item.get("createdTime") or 0
            try:
                updated_ms = int(float(updated_raw))
            except (TypeError, ValueError):
                updated_ms = 0

            positions.append({
                "symbol": sym_clean,
                "side": side_lbl,
                "size": closed_size,
                "leverage": leverage,
                "entry_price": avg_entry,
                "exit_price": avg_exit,
                "entry_value": entry_value,
                "total_fee_pnl": total_fee_pnl,
                "closed_pnl": closed_pnl,
                "pnl_pct": pnl_pct,
                "updated_ms": updated_ms,
            })

        positions.sort(key=lambda x: x["updated_ms"], reverse=True)
        return {"ok": True, "positions": positions}

    except Exception as e:
        log.warning("[CLOSED POSITIONS WARN] %s", e)
        return {"ok": False, "error": str(e), "positions": []}


def get_closed_positions(limit: int = 50, force: bool = False) -> dict:
    """Szerveroldalon cache-elt Bybit lezárt linear pozíciók."""
    lim = max(1, min(100, int(limit)))
    with _CLOSED_LOCK:
        now = time.monotonic()
        if (
            force
            or _CLOSED_CACHE["val"] is None
            or _CLOSED_CACHE["limit"] != lim
            or (now - _CLOSED_CACHE["ts"]) > CLOSED_TTL_SEC
        ):
            _CLOSED_CACHE["val"] = fetch_closed_positions(limit=lim)
            _CLOSED_CACHE["limit"] = lim
            _CLOSED_CACHE["ts"] = now
        return _CLOSED_CACHE["val"]

# ======================================================================================================
def update_linear_tpsl(
    symbol: str,
    sl_pct: float | None = None,
    tp_pct: float | None = None,
    fallback_sl: float | None = None,
    fallback_tp: float | None = None,
) -> dict:
    """Módosítja a Bybit V5 linear pozíció SL/TP szintjét (SL: + risk, 0.0 = entry, - profit lock; kikapcsolás nincs)."""
    if sl_pct is None and tp_pct is None:
        return {"ok": False, "status": "error", "message": f"{symbol}: No TP/SL parameter provided."}

    state = fetch_live_trading_state()
    if not state.get("ok"):
        return {"ok": False, "status": "error", "message": f"{symbol}: {state.get('error', 'Bybit API error')}"}

    clean_sym = symbol.replace(":USDT", "")
    pos = next((p for p in state.get("positions", []) if p.get("symbol") == clean_sym), None)
    if not pos:
        return {"ok": False, "status": "error", "message": f"{clean_sym}: No open position."}

    entry = float(pos.get("entry_price") or 0.0)
    side = str(pos.get("side") or "").upper()
    if entry <= 0 or side not in {"LONG", "SHORT"}:
        return {"ok": False, "status": "error", "message": f"{clean_sym}: Invalid entry price or side."}

    is_long = side == "LONG"
    ex = get_bybit_linear()
    ccxt_sym = to_linear_symbol(clean_sym)
    if ccxt_sym not in ex.markets:
        ex = get_bybit_linear(reload_markets=True)
        if ccxt_sym not in ex.markets:
            return {"ok": False, "status": "error", "message": f"{clean_sym}: Unsupported linear pair ({ccxt_sym})."}
    market = ex.market(ccxt_sym)

    params: dict = {"category": "linear", "symbol": market["id"], "tpslMode": "Full", "positionIdx": 0}

    new_sl = pos.get("sl_price") if pos.get("sl_price") is not None else _opt_pos_float(fallback_sl)
    new_tp = pos.get("tp_price") if pos.get("tp_price") is not None else _opt_pos_float(fallback_tp)
    changed_parts = []

    if sl_pct is not None:
        try:
            sl_pct_f = float(sl_pct)
        except (TypeError, ValueError):
            return {"ok": False, "status": "error", "message": f"{clean_sym}: Invalid SL% value."}
        if not math.isfinite(sl_pct_f):
            return {"ok": False, "status": "error", "message": f"{clean_sym}: Non-finite SL% value."}
        if abs(sl_pct_f) < 1e-12:
            sl_pct_f = 0.0

        raw_sl = entry if sl_pct_f == 0.0 else (entry * (1.0 - sl_pct_f) if is_long else entry * (1.0 + sl_pct_f))
        if raw_sl <= 0:
            return {"ok": False, "status": "error", "message": f"{clean_sym}: Invalid SL price for {sl_pct_f * 100:.2f}%."}

        sl_str = ex.price_to_precision(ccxt_sym, raw_sl)
        sl_price = float(sl_str)
        if sl_price <= 0:
            return {"ok": False, "status": "error", "message": f"{clean_sym}: Rounded SL price is <= 0."}

        ref_px = _get_sl_ref_price(ex, ccxt_sym, is_long, float(pos.get("mark_price") or 0.0))
        if ref_px <= 0:
            return {"ok": False, "status": "error", "message": f"{clean_sym}: Current price unavailable for SL validation."}
        ref_str = ex.price_to_precision(ccxt_sym, ref_px)

        if is_long and sl_price >= ref_px * (1.0 - SL_REF_BUFFER):
            return {
                "ok": False,
                "status": "error",
                "message": f"{clean_sym}: No room for SL {sl_pct_f * 100:.2f}% (target {sl_str} >= ref {ref_str} - {SL_REF_BUFFER * 100:.2f}%).",
            }
        if not is_long and sl_price <= ref_px * (1.0 + SL_REF_BUFFER):
            return {
                "ok": False,
                "status": "error",
                "message": f"{clean_sym}: No room for SL {sl_pct_f * 100:.2f}% (target {sl_str} <= ref {ref_str} + {SL_REF_BUFFER * 100:.2f}%).",
            }

        params["stopLoss"] = str(sl_str)
        new_sl = sl_price
        tag = " | BE" if sl_pct_f == 0.0 else (" | lock" if sl_pct_f < 0 else "")
        changed_parts.append(f"SL={sl_str} ({sl_pct_f * 100:.2f}%{tag})")

    if tp_pct is not None:
        try:
            tp_pct_f = float(tp_pct)
        except (TypeError, ValueError):
            return {"ok": False, "status": "error", "message": f"{clean_sym}: Invalid TP% value."}
        if not math.isfinite(tp_pct_f) or tp_pct_f <= 0:
            return {"ok": False, "status": "error", "message": f"{clean_sym}: TP% must be > 0."}

        raw_tp = entry * (1.0 + tp_pct_f) if is_long else entry * (1.0 - tp_pct_f)
        if raw_tp <= 0:
            return {"ok": False, "status": "error", "message": f"{clean_sym}: Invalid TP price for {tp_pct_f * 100:.2f}%."}

        tp_str = ex.price_to_precision(ccxt_sym, raw_tp)
        tp_price = float(tp_str)
        if tp_price <= 0:
            return {"ok": False, "status": "error", "message": f"{clean_sym}: Rounded TP price is <= 0."}

        params["takeProfit"] = str(tp_str)
        new_tp = tp_price
        changed_parts.append(f"TP={tp_str} ({tp_pct_f * 100:.2f}%)")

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

        invalidate_trading_state()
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
