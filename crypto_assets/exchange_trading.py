# 2026.12.22  00.00 - Egységes kereskedési és számlamotor (Bybit V5 Linear + MEXC USDT-M Swap)
from __future__ import annotations

from abc import ABC, abstractmethod
import logging
import math
import os
import threading
import time
import ccxt

STATE_TTL_SEC   = float(os.getenv("TRADING_STATE_TTL", "10.0"))
CLOSED_TTL_SEC  = float(os.getenv("TRADING_CLOSED_TTL", "12.0"))
SL_REF_BUFFER   = 0.001
ORDERBOOK_DEPTH = 1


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


def _parse_leverage(raw_lev) -> int | None:
    if raw_lev in (None, "", "0", 0):
        return None
    try:
        return int(float(raw_lev))
    except (TypeError, ValueError):
        return None


def _to_ms(raw_ts) -> int:
    try:
        val = float(raw_ts or 0)
    except (TypeError, ValueError):
        return 0
    if val <= 0:
        return 0
    return int(val * 1000) if val < 1e12 else int(val)


def _extract_order_fee(obj: dict) -> float:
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
        total, found = 0.0, False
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


def _fmt_exec_fee(fee_cost: float, estimated: bool = False) -> str:
    if not fee_cost or abs(fee_cost) < 1e-8:
        return ""
    fee_pnl = -float(fee_cost)
    sign = "+" if fee_pnl > 0 else ""
    decimals = 4 if abs(fee_pnl) < 0.01 else 3
    prefix = "~Fee" if estimated else "Fee"
    return f" | {prefix}: {sign}{fee_pnl:.{decimals}f} $"


def _calc_init_margin(raw_margin, notional: float, leverage: int | None) -> float | None:
    try:
        val = float(raw_margin or 0.0)
    except (TypeError, ValueError):
        val = 0.0
    if val > 0:
        return val
    if notional > 0 and leverage and leverage > 0:
        return notional / float(leverage)
    return None


def _calc_pos_fees(
    coins: float,
    entry_px: float,
    notional: float,
    taker_fee_rate: float,
    cur_realised_raw,
) -> dict[str, float]:
    entry_notional = coins * entry_px if entry_px > 0 else notional
    est_open_fee = entry_notional * taker_fee_rate
    est_close_fee = notional * taker_fee_rate
    est_fee_pnl = -(est_open_fee + est_close_fee)
    cur_realised_pnl = float(cur_realised_raw) if cur_realised_raw not in (None, "") else -est_open_fee
    return {
        "est_open_fee": est_open_fee,
        "est_close_fee": est_close_fee,
        "est_fee_pnl": est_fee_pnl,
        "cur_realised_pnl": cur_realised_pnl,
        "total_fee_pnl": cur_realised_pnl - est_close_fee,
    }


def _empty_state(err: str) -> dict:
    return {
        "ok": False,
        "error": err,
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


def _raw_id_to_clean_symbol(ex, raw_id: str) -> str:
    m_entry = ex.markets_by_id.get(raw_id)
    markets = m_entry if isinstance(m_entry, list) else ([m_entry] if isinstance(m_entry, dict) else [])
    for m in markets:
        if m.get("linear") or m.get("swap") or m.get("type") == "swap":
            sym = str(m.get("symbol") or "")
            if sym:
                return sym.replace(":USDT", "")
    if "_" in raw_id and raw_id.endswith("_USDT"):
        return f"{raw_id[:-5]}/USDT"
    if raw_id.endswith("USDT") and "/" not in raw_id:
        return f"{raw_id[:-4]}/USDT"
    return raw_id


class ExchangeAdapter(ABC):
    name: str
    ccxt_cls: type
    default_type: str
    api_key_env: str
    api_secret_env: str
    taker_fee_rate: float
    estimate_fee_if_missing: bool = False

    def __init__(self, taker_fee_rate: float):
        self.taker_fee_rate = taker_fee_rate
        self.log = logging.getLogger(f"{self.name}_trading")

    def build_client(self):
        api_key = os.getenv(self.api_key_env, "")
        api_secret = os.getenv(self.api_secret_env, "")
        if not api_key or not api_secret:
            raise RuntimeError(f"Hiányzó {self.api_key_env} vagy {self.api_secret_env} környezeti változó!")
        return self.ccxt_cls({
            "apiKey": api_key,
            "secret": api_secret,
            "enableRateLimit": True,
            "options": {"defaultType": self.default_type},
        })

    @abstractmethod
    def set_symbol_leverage(self, ex, ccxt_sym: str, leverage: int, margin_mode: str = "cross") -> None: ...

    @abstractmethod
    def prepare_order_qty(self, ex, ccxt_sym: str, symbol: str, coin_qty: float) -> tuple[float, float, str | None]: ...

    @abstractmethod
    def order_tpsl_params(self, tp_price: float, sl_price: float) -> dict: ...

    @abstractmethod
    def resolve_order_fill(
        self, ex, ccxt_sym: str, symbol: str, order_id: str, filled: float, avg_px: float, fee_cost: float
    ) -> tuple[float, float, float]: ...

    @abstractmethod
    def fetch_close_positions(self, ex, ccxt_sym: str) -> list[dict]: ...

    @abstractmethod
    def parse_position_for_close(self, ex, market: dict, p: dict) -> tuple[float, float, bool, float, dict]: ...

    def close_order_params(self, info: dict) -> dict:
        return {"reduceOnly": True}

    def after_close_cleanup(self, ex, market: dict, ccxt_sym: str, closed_pos_ids: list, any_remaining: bool) -> None:
        return None

    def format_qty_label(self, coins: float, ex_qty: float, c_size: float) -> str:
        return f"{coins:g}" if abs(c_size - 1.0) < 1e-12 else f"{coins:g} ({ex_qty:g} ct)"

    @abstractmethod
    def fetch_live_state(self, ex) -> dict: ...

    @abstractmethod
    def fetch_closed_positions(self, ex, limit: int) -> dict: ...

    @abstractmethod
    def apply_tpsl(
        self, ex, market: dict, ccxt_sym: str, pos: dict, norm_qty: float,
        new_sl: float | None, new_tp: float | None, is_long: bool,
    ) -> None: ...


class BybitAdapter(ExchangeAdapter):
    name = "bybit"
    ccxt_cls = ccxt.bybit
    default_type = "linear"
    api_key_env = "BYBIT_API_KEY"
    api_secret_env = "BYBIT_API_SECRET"
    estimate_fee_if_missing = False

    def set_symbol_leverage(self, ex, ccxt_sym: str, leverage: int, margin_mode: str = "cross") -> None:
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

    def prepare_order_qty(self, ex, ccxt_sym: str, symbol: str, coin_qty: float) -> tuple[float, float, str | None]:
        norm_qty = float(ex.amount_to_precision(ccxt_sym, coin_qty))
        if norm_qty <= 0:
            return 0.0, 1.0, f"{symbol}: A kerekített mennyiség 0 lett."
        return norm_qty, 1.0, None

    def order_tpsl_params(self, tp_price: float, sl_price: float) -> dict:
        return {"takeProfit": tp_price, "stopLoss": sl_price}

    def resolve_order_fill(
        self, ex, ccxt_sym: str, symbol: str, order_id: str, filled: float, avg_px: float, fee_cost: float
    ) -> tuple[float, float, float]:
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
                        if (
                            (filled > 0 and avg_px > 0 and (fee_cost != 0.0 or attempt >= 1))
                            or st in {"canceled", "cancelled", "expired", "rejected"}
                        ):
                            break
                except Exception as err:
                    self.log.warning("[FETCH CLOSED ORDERS WARN] %s (%s): %s", symbol, order_id, err)

        if (filled <= 0 or avg_px <= 0 or fee_cost == 0.0) and order_id:
            try:
                trades = ex.fetch_my_trades(ccxt_sym, limit=10)
                matching = [
                    t for t in trades
                    if str(t.get("order") or (t.get("info") or {}).get("orderId") or "") == order_id
                ]
                if matching:
                    if filled <= 0 or avg_px <= 0:
                        filled = sum(float(t.get("amount") or 0.0) for t in matching)
                        notional_sum = sum(float(t.get("amount") or 0.0) * float(t.get("price") or 0.0) for t in matching)
                        if filled > 0 and notional_sum > 0:
                            avg_px = notional_sum / filled
                    if fee_cost == 0.0:
                        fee_cost = sum(_extract_order_fee(t) for t in matching)
            except Exception as err:
                self.log.warning("[FETCH TRADES WARN] %s (%s): %s", symbol, order_id, err)

        return filled, avg_px, fee_cost

    def fetch_close_positions(self, ex, ccxt_sym: str) -> list[dict]:
        return ex.fetch_positions(symbols=[ccxt_sym], params={"category": "linear"})

    def parse_position_for_close(self, ex, market: dict, p: dict) -> tuple[float, float, bool, float, dict]:
        info = p.get("info") or {}
        contracts = abs(float(p.get("contracts") or info.get("size") or 0.0))
        is_long = str(p.get("side") or info.get("side") or "").lower() in {"buy", "long"}
        mark_px = float(p.get("markPrice") or info.get("markPrice") or 0.0)
        return contracts, 1.0, is_long, mark_px, info

    def close_order_params(self, info: dict) -> dict:
        params: dict = {"reduceOnly": True}
        pos_idx = info.get("positionIdx")
        if pos_idx not in (None, "", 0, "0"):
            params["positionIdx"] = int(pos_idx)
        return params

    def fetch_live_state(self, ex) -> dict:
        bal = ex.fetch_balance()
        usdt = bal.get("USDT", {})
        free_usdt = float(usdt.get("free") or 0.0)
        total_usdt = float(usdt.get("total") or 0.0)
        used_usdt = float(usdt.get("used") or 0.0)

        acc_list = (bal.get("info") or {}).get("result", {}).get("list") or []
        if acc_list:
            acc = acc_list[0]
            if acc.get("totalAvailableBalance") not in (None, ""):
                free_usdt = float(acc["totalAvailableBalance"])
            if acc.get("totalEquity") not in (None, ""):
                total_usdt = float(acc["totalEquity"])
            if acc.get("totalInitialMargin") not in (None, ""):
                used_usdt = float(acc["totalInitialMargin"])

        raw_positions = ex.fetch_positions(params={"category": "linear", "settleCoin": "USDT"})
        positions, total_notional, total_upnl = [], 0.0, 0.0

        for p in raw_positions:
            info = p.get("info") or {}
            contracts = abs(float(p.get("contracts") or info.get("size") or 0.0))
            if contracts <= 0:
                continue

            side_lbl = "LONG" if str(p.get("side") or info.get("side") or "").lower() in {"buy", "long"} else "SHORT"
            sym_clean = str(p.get("symbol") or "").replace(":USDT", "")
            entry_px = float(p.get("entryPrice") or info.get("avgPrice") or 0.0)
            mark_px = float(p.get("markPrice") or info.get("markPrice") or 0.0)
            leverage = _parse_leverage(p.get("leverage") or info.get("leverage"))
            tp_px = _opt_pos_float(p.get("takeProfitPrice") or info.get("takeProfit"))
            sl_px = _opt_pos_float(p.get("stopLossPrice") or info.get("stopLoss"))
            upnl = float(p.get("unrealizedPnl") or info.get("unrealisedPnl") or 0.0)
            notional = abs(float(p.get("notional") or info.get("positionValue") or (contracts * mark_px)))
            upnl_pct = (upnl / notional * 100.0) if notional > 0 else None
            init_margin = _calc_init_margin(p.get("initialMargin") or info.get("positionIM"), notional, leverage)
            fees = _calc_pos_fees(contracts, entry_px, notional, self.taker_fee_rate, info.get("curRealisedPnl"))

            total_notional += notional
            total_upnl += upnl

            positions.append({
                "symbol": sym_clean,
                "position_id": None,
                "stop_order_id": None,
                "side": side_lbl,
                "contracts": contracts,
                "contract_size": 1.0,
                "coins": contracts,
                "leverage": leverage,
                "entry_price": entry_px,
                "mark_price": mark_px,
                "tp_price": tp_px,
                "sl_price": sl_px,
                "notional": notional,
                "initial_margin": init_margin,
                "upnl": upnl,
                "upnl_pct": upnl_pct,
                **fees,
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

    def fetch_closed_positions(self, ex, limit: int) -> dict:
        resp = ex.private_get_v5_position_closed_pnl({"category": "linear", "limit": limit})
        if str((resp or {}).get("retCode", 0)) != "0":
            raise RuntimeError((resp or {}).get("retMsg") or "Bybit closed-pnl API hiba")

        raw_list = ((resp or {}).get("result") or {}).get("list") or []
        positions = []

        for item in raw_list:
            raw_sym = str(item.get("symbol") or "")
            if not raw_sym:
                continue
            close_order_side = str(item.get("side") or "").lower()
            side_lbl = "LONG" if close_order_side == "sell" else ("SHORT" if close_order_side == "buy" else "—")
            closed_size = float(item.get("closedSize") or item.get("qty") or 0.0)
            avg_entry = float(item.get("avgEntryPrice") or 0.0)
            avg_exit = float(item.get("avgExitPrice") or 0.0)
            entry_value = float(item.get("cumEntryValue") or 0.0) or (closed_size * avg_entry)
            closed_pnl = float(item.get("closedPnl") or 0.0)
            total_fee_pnl = -(float(item.get("openFee") or 0.0) + float(item.get("closeFee") or 0.0))

            positions.append({
                "symbol": _raw_id_to_clean_symbol(ex, raw_sym),
                "side": side_lbl,
                "size": closed_size,
                "leverage": _parse_leverage(item.get("leverage")),
                "entry_price": avg_entry,
                "exit_price": avg_exit,
                "entry_value": entry_value,
                "total_fee_pnl": total_fee_pnl,
                "closed_pnl": closed_pnl,
                "pnl_pct": (closed_pnl / entry_value * 100.0) if entry_value > 0 else None,
                "updated_ms": _to_ms(item.get("updatedTime") or item.get("createdTime")),
            })

        positions.sort(key=lambda x: x["updated_ms"], reverse=True)
        return {"ok": True, "positions": positions}

    def apply_tpsl(
        self, ex, market: dict, ccxt_sym: str, pos: dict, norm_qty: float,
        new_sl: float | None, new_tp: float | None, is_long: bool,
    ) -> None:
        params: dict = {"category": "linear", "symbol": market["id"], "tpslMode": "Full", "positionIdx": 0}
        if new_sl is not None:
            params["stopLoss"] = ex.price_to_precision(ccxt_sym, new_sl)
        if new_tp is not None:
            params["takeProfit"] = ex.price_to_precision(ccxt_sym, new_tp)
        try:
            ex.private_post_v5_position_trading_stop(params)
        except Exception as err:
            err_l = str(err).lower()
            if "10001" in err_l and ("position idx" in err_l or "positionidx" in err_l):
                params["positionIdx"] = 1 if is_long else 2
                ex.private_post_v5_position_trading_stop(params)
            else:
                raise


class MexcAdapter(ExchangeAdapter):
    name = "mexc"
    ccxt_cls = ccxt.mexc
    default_type = "swap"
    api_key_env = "MEXC_API_KEY"
    api_secret_env = "MEXC_API_SECRET"
    estimate_fee_if_missing = True

    def set_symbol_leverage(self, ex, ccxt_sym: str, leverage: int, margin_mode: str = "cross") -> None:
        open_type = 2 if margin_mode.lower() == "cross" else 1
        try:
            ex.set_margin_mode(margin_mode, ccxt_sym)
        except Exception as e:
            if "not modified" not in str(e).lower() and "same" not in str(e).lower():
                self.log.warning("[MARGIN MODE WARN] %s: %s", ccxt_sym, e)

        for pos_type in (1, 2):
            try:
                ex.set_leverage(int(leverage), ccxt_sym, params={"openType": open_type, "positionType": pos_type})
            except Exception as e:
                if "not modified" not in str(e).lower() and "same" not in str(e).lower():
                    self.log.warning("[LEVERAGE WARN] %s (posType=%s): %s", ccxt_sym, pos_type, e)

    def prepare_order_qty(self, ex, ccxt_sym: str, symbol: str, coin_qty: float) -> tuple[float, float, str | None]:
        market = ex.markets.get(ccxt_sym) or {}
        contract_size = float(market.get("contractSize") or 1.0)
        if contract_size <= 0:
            contract_size = 1.0
        norm_contracts = float(ex.amount_to_precision(ccxt_sym, float(coin_qty) / contract_size))
        if norm_contracts <= 0:
            return 0.0, contract_size, f"{symbol}: A kerekített kontraktszám 0 (1 ct = {contract_size:g} coin)."
        return norm_contracts, contract_size, None

    def order_tpsl_params(self, tp_price: float, sl_price: float) -> dict:
        return {"takeProfitPrice": tp_price, "stopLossPrice": sl_price}

    def resolve_order_fill(
        self, ex, ccxt_sym: str, symbol: str, order_id: str, filled: float, avg_px: float, fee_cost: float
    ) -> tuple[float, float, float]:
        if (filled <= 0 or avg_px <= 0) and order_id:
            for _ in range(4):
                time.sleep(0.25)
                try:
                    order_info = ex.fetch_order(order_id, ccxt_sym)
                    if order_info:
                        info = order_info.get("info") or {}
                        filled = float(order_info.get("filled") or info.get("dealVol") or filled or 0.0)
                        avg_px = float(order_info.get("average") or info.get("dealAvgPrice") or avg_px or 0.0)
                        extracted_fee = _extract_order_fee(order_info)
                        if extracted_fee != 0.0:
                            fee_cost = extracted_fee
                        st = str(order_info.get("status") or "").lower()
                        if (filled > 0 and avg_px > 0) or st in {"closed", "canceled", "cancelled", "expired", "rejected"}:
                            break
                except Exception as err:
                    self.log.warning("[FETCH ORDER WARN] %s (%s): %s", symbol, order_id, err)

        if (filled <= 0 or avg_px <= 0 or fee_cost == 0.0) and order_id:
            try:
                trades = ex.fetch_my_trades(ccxt_sym, limit=10)
                matching = [
                    t for t in trades
                    if str(t.get("order") or (t.get("info") or {}).get("orderId") or "") == order_id
                ]
                if matching:
                    if filled <= 0 or avg_px <= 0:
                        filled = sum(float(t.get("amount") or 0.0) for t in matching)
                        notional_sum = sum(float(t.get("amount") or 0.0) * float(t.get("price") or 0.0) for t in matching)
                        if filled > 0 and notional_sum > 0:
                            avg_px = notional_sum / filled
                    if fee_cost == 0.0:
                        fee_cost = sum(_extract_order_fee(t) for t in matching)
            except Exception as err:
                self.log.warning("[FETCH TRADES WARN] %s (%s): %s", symbol, order_id, err)

        return filled, avg_px, fee_cost

    def _fetch_position_stop_order(
        self, ex, market_id: str, position_id: str | int | None = None
    ) -> tuple[str | None, float | None, float | None]:
        try:
            resp = ex.contractPrivateGetStoporderListOrders({
                "symbol": market_id,
                "is_finished": 0,
                "page_num": 1,
                "page_size": 50,
            })
            for item in (resp or {}).get("data") or []:
                if str(item.get("state") or "1") != "1":
                    continue
                if position_id and item.get("positionId") and str(item["positionId"]) != str(position_id):
                    continue
                so_id = str(item["id"]) if item.get("id") not in (None, "") else None
                return so_id, _opt_pos_float(item.get("takeProfitPrice")), _opt_pos_float(item.get("stopLossPrice"))
        except Exception as e:
            self.log.debug("[STOPORDER LIST WARN] %s: %s", market_id, e)
        return None, None, None

    def fetch_close_positions(self, ex, ccxt_sym: str) -> list[dict]:
        return ex.fetch_positions(symbols=[ccxt_sym])

    def parse_position_for_close(self, ex, market: dict, p: dict) -> tuple[float, float, bool, float, dict]:
        info = p.get("info") or {}
        contracts = abs(float(p.get("contracts") or info.get("holdVol") or 0.0))
        is_long = str(p.get("side") or "").lower() in {"buy", "long"} or str(info.get("positionType")) == "1"
        c_size = float(p.get("contractSize") or market.get("contractSize") or 1.0)
        mark_px = float(p.get("markPrice") or info.get("fairPrice") or 0.0)
        return contracts, c_size, is_long, mark_px, info

    def after_close_cleanup(self, ex, market: dict, ccxt_sym: str, closed_pos_ids: list, any_remaining: bool) -> None:
        if any_remaining:
            return
        canceled_ids: set[str] = set()
        for pid in (closed_pos_ids or [None]):
            try:
                so_id, _, _ = self._fetch_position_stop_order(ex, market["id"], pid)
                if so_id and so_id not in canceled_ids:
                    ex.contractPrivatePostStoporderCancel([{"stopPlanOrderId": int(so_id)}])
                    canceled_ids.add(so_id)
            except Exception as err:
                self.log.warning("[CLOSE STOP CLEANUP WARN] %s (posId=%s): %s", ccxt_sym, pid, err)

    def fetch_live_state(self, ex) -> dict:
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

        active_raw = [
            p for p in ex.fetch_positions()
            if abs(float(p.get("contracts") or (p.get("info") or {}).get("holdVol") or 0.0)) > 0
        ]
        tickers_map: dict[str, dict] = {}
        if active_raw:
            open_syms = list({str(p.get("symbol") or "") for p in active_raw if p.get("symbol")})
            try:
                tickers_map = ex.fetch_tickers(open_syms)
            except Exception as t_err:
                self.log.debug("[POS TICKERS WARN] %s", t_err)

        positions, total_notional, total_upnl = [], 0.0, 0.0

        for p in active_raw:
            info = p.get("info") or {}
            contracts = abs(float(p.get("contracts") or info.get("holdVol") or 0.0))
            is_long = str(p.get("side") or "").lower() in {"buy", "long"} or str(info.get("positionType")) == "1"
            ccxt_sym = str(p.get("symbol") or "")
            sym_clean = ccxt_sym.replace(":USDT", "")
            market = ex.markets.get(ccxt_sym) or {}
            market_id = market.get("id") or sym_clean.replace("/", "_")
            pos_id = info.get("positionId")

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
            leverage = _parse_leverage(p.get("leverage") or info.get("leverage"))
            upnl = float(p.get("unrealizedPnl") or info.get("unrealisedPnl") or 0.0)
            c_size = float(p.get("contractSize") or market.get("contractSize") or 1.0)
            coins = contracts * c_size
            notional = abs(float(p.get("notional") or info.get("positionValue") or (coins * mark_px)))
            upnl_pct = (upnl / notional * 100.0) if notional > 0 else None
            init_margin = _calc_init_margin(
                p.get("initialMargin") or info.get("im") or info.get("oim"), notional, leverage
            )
            fees = _calc_pos_fees(coins, entry_px, notional, self.taker_fee_rate, info.get("realised"))

            so_id, ord_tp, ord_sl = self._fetch_position_stop_order(ex, market_id, pos_id)
            tp_px = _opt_pos_float(p.get("takeProfitPrice") or info.get("takeProfitPrice")) or ord_tp
            sl_px = _opt_pos_float(p.get("stopLossPrice") or info.get("stopLossPrice")) or ord_sl

            total_notional += notional
            total_upnl += upnl

            positions.append({
                "symbol": sym_clean,
                "position_id": pos_id,
                "stop_order_id": so_id,
                "side": "LONG" if is_long else "SHORT",
                "contracts": contracts,
                "contract_size": c_size,
                "coins": coins,
                "leverage": leverage,
                "entry_price": entry_px,
                "mark_price": mark_px,
                "tp_price": tp_px,
                "sl_price": sl_px,
                "notional": notional,
                "initial_margin": init_margin,
                "upnl": upnl,
                "upnl_pct": upnl_pct,
                **fees,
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

    def fetch_closed_positions(self, ex, limit: int) -> dict:
        resp = ex.contractPrivateGetPositionListHistoryPositions({"page_num": 1, "page_size": limit})
        if isinstance(resp, dict) and (resp.get("success") is False or str(resp.get("code", 0)) != "0"):
            raise RuntimeError(resp.get("message") or "MEXC history_positions API hiba")

        raw_data = (resp or {}).get("data") or []
        if isinstance(raw_data, dict):
            raw_list = raw_data.get("resultList") or raw_data.get("list") or []
        else:
            raw_list = raw_data

        positions = []
        for item in raw_list:
            raw_sym = str(item.get("symbol") or "")
            if not raw_sym:
                continue
            sym_clean = _raw_id_to_clean_symbol(ex, raw_sym)
            market = ex.markets.get(to_linear_symbol(sym_clean)) or {}
            c_size = float(market.get("contractSize") or 1.0)
            if c_size <= 0:
                c_size = 1.0

            pos_type = str(item.get("positionType") or "")
            side_lbl = "LONG" if pos_type == "1" else ("SHORT" if pos_type == "2" else "—")
            close_vol = float(item.get("closeVol") or item.get("holdVol") or 0.0)
            closed_size = close_vol * c_size
            avg_entry = float(item.get("openAvgPrice") or 0.0)
            avg_exit = float(item.get("closeAvgPrice") or 0.0)
            entry_value = closed_size * avg_entry
            closed_pnl = float(
                item["realised"] if item.get("realised") not in (None, "") else (item.get("closeProfitLoss") or 0.0)
            )
            raw_fee = item.get("totalFee")
            if raw_fee not in (None, ""):
                total_fee_pnl = -abs(float(raw_fee))
            else:
                total_fee_pnl = -(entry_value + closed_size * avg_exit) * self.taker_fee_rate

            positions.append({
                "symbol": sym_clean,
                "side": side_lbl,
                "size": closed_size,
                "leverage": _parse_leverage(item.get("leverage")),
                "entry_price": avg_entry,
                "exit_price": avg_exit,
                "entry_value": entry_value,
                "total_fee_pnl": total_fee_pnl,
                "closed_pnl": closed_pnl,
                "pnl_pct": (closed_pnl / entry_value * 100.0) if entry_value > 0 else None,
                "updated_ms": _to_ms(item.get("updateTime") or item.get("createTime")),
            })

        positions.sort(key=lambda x: x["updated_ms"], reverse=True)
        return {"ok": True, "positions": positions}

    def apply_tpsl(
        self, ex, market: dict, ccxt_sym: str, pos: dict, norm_qty: float,
        new_sl: float | None, new_tp: float | None, is_long: bool,
    ) -> None:
        so_id = pos.get("stop_order_id")
        pos_id = pos.get("position_id")

        def _place_new() -> None:
            if not pos_id:
                raise RuntimeError(f"{pos.get('symbol')}: Hiányzó MEXC positionId.")
            payload: dict = {
                "symbol": market["id"],
                "positionId": int(pos_id),
                "vol": norm_qty,
                "lossTrend": 1,
                "profitTrend": 1,
            }
            if new_sl is not None:
                payload["stopLossPrice"] = new_sl
            if new_tp is not None:
                payload["takeProfitPrice"] = new_tp
            ex.contractPrivatePostStoporderPlace(payload)

        if not so_id:
            _place_new()
            return

        # Prefer change_plan_price for position stop-plan orders; fallback to change_price -> cancel + place
        change_payload: dict = {"stopPlanOrderId": int(so_id)}
        if new_sl is not None:
            change_payload["stopLossPrice"] = new_sl
        if new_tp is not None:
            change_payload["takeProfitPrice"] = new_tp

        modify_fn = (
            getattr(ex, "contractPrivatePostStoporderChangePlanPrice", None)
            or ex.contractPrivatePostStoporderChangePrice
        )
        try:
            modify_fn(change_payload)
        except Exception as chg_err:
            if not pos_id:
                raise
            self.log.warning("[TPSL MODIFY FALLBACK] %s (so_id=%s): %s", pos.get("symbol"), so_id, chg_err)
            cancel_resp = ex.contractPrivatePostStoporderCancel([{"stopPlanOrderId": int(so_id)}])
            self.log.info("[TPSL CANCEL RESP] %s (so_id=%s): %s", pos.get("symbol"), so_id, cancel_resp)
            if isinstance(cancel_resp, dict) and (
                cancel_resp.get("success") is False or str(cancel_resp.get("code", 0)) != "0"
            ):
                raise RuntimeError(f"{pos.get('symbol')}: Stop order cancel failed: {cancel_resp}")
            try:
                _place_new()
            except Exception as place_err:
                self.log.critical("[TPSL NO PROTECTION] %s: cancel succeeded, place failed: %s", pos.get("symbol"), place_err)
                raise RuntimeError(
                    f"WARNING: {pos.get('symbol')} stop order canceled, re-place failed (NO ACTIVE TP/SL!): {place_err}"
                ) from place_err


class TradingEngine:
    def __init__(
        self,
        adapter: ExchangeAdapter,
        state_ttl_sec: float = STATE_TTL_SEC,
        closed_ttl_sec: float = CLOSED_TTL_SEC,
        orderbook_depth: int = ORDERBOOK_DEPTH,
    ):
        self.adapter = adapter
        self.log = adapter.log
        self.state_ttl_sec = state_ttl_sec
        self.closed_ttl_sec = closed_ttl_sec
        self.orderbook_depth = orderbook_depth

        self._ex_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._closed_lock = threading.Lock()
        self._exchange = None
        self._markets_loaded = False
        self._state_cache: dict = {"ts": 0.0, "val": None}
        self._closed_cache: dict = {"ts": 0.0, "val": None, "limit": 0}

    def get_exchange(self, reload_markets: bool = False):
        with self._ex_lock:
            if self._exchange is None:
                self._exchange = self.adapter.build_client()
            if not self._markets_loaded or reload_markets:
                self._exchange.load_markets(reload=reload_markets)
                self._markets_loaded = True
            return self._exchange

    def set_symbol_leverage(self, ex, symbol: str, leverage: int, margin_mode: str = "cross") -> None:
        self.adapter.set_symbol_leverage(ex, to_linear_symbol(symbol), int(leverage), margin_mode=margin_mode)

    def invalidate_trading_state(self) -> None:
        with self._state_lock:
            self._state_cache["ts"] = 0.0
        with self._closed_lock:
            self._closed_cache["ts"] = 0.0

    def _get_sl_ref_price(self, ex, ccxt_sym: str, is_long: bool, mark_px: float) -> float:
        candidates = [mark_px] if mark_px > 0 else []
        try:
            ob = ex.fetch_order_book(ccxt_sym, limit=self.orderbook_depth)
            book_side = ob.get("bids") if is_long else ob.get("asks")
            if book_side and float(book_side[0][0]) > 0:
                candidates.append(float(book_side[0][0]))
        except Exception as err:
            self.log.debug("[SL REF OB WARN] %s: %s", ccxt_sym, err)
        if not candidates:
            return 0.0
        return min(candidates) if is_long else max(candidates)

    def fetch_live_trading_state(self) -> dict:
        try:
            return self.adapter.fetch_live_state(self.get_exchange())
        except Exception as e:
            self.log.warning("[LIVE STATE WARN] %s", e)
            return _empty_state(str(e))

    def get_trading_state(self, force: bool = False) -> dict:
        with self._state_lock:
            now = time.monotonic()
            if force or self._state_cache["val"] is None or (now - self._state_cache["ts"]) > self.state_ttl_sec:
                self._state_cache["val"] = self.fetch_live_trading_state()
                self._state_cache["ts"] = now
            return self._state_cache["val"]

    def fetch_closed_positions(self, limit: int = 50) -> dict:
        lim = max(1, min(100, int(limit)))
        try:
            return self.adapter.fetch_closed_positions(self.get_exchange(), lim)
        except Exception as e:
            self.log.warning("[CLOSED POSITIONS WARN] %s", e)
            return {"ok": False, "error": str(e), "positions": []}

    def get_closed_positions(self, limit: int = 50, force: bool = False) -> dict:
        lim = max(1, min(100, int(limit)))
        with self._closed_lock:
            now = time.monotonic()
            if (
                force
                or self._closed_cache["val"] is None
                or self._closed_cache["limit"] != lim
                or (now - self._closed_cache["ts"]) > self.closed_ttl_sec
            ):
                self._closed_cache["val"] = self.fetch_closed_positions(limit=lim)
                self._closed_cache["limit"] = lim
                self._closed_cache["ts"] = now
            return self._closed_cache["val"]

    def send_market_order(
        self,
        symbol: str,
        side: str,
        qty: float,
        leverage: int = 20,
        sl_pct: float = 0.01,
        tp_pct: float = 0.01,
        margin_mode: str = "cross",
    ) -> dict:
        side_clean = side.lower().strip()
        if side_clean not in {"buy", "sell"}:
            return {"ok": False, "status": "error", "symbol": symbol, "side": side, "message": f"Érvénytelen irány: {side}"}

        try:
            qty_f = float(qty)
            sl_pct_f = float(sl_pct)
            tp_pct_f = float(tp_pct)
        except (TypeError, ValueError):
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Érvénytelen számparaméter."}

        if not math.isfinite(qty_f) or qty_f <= 0:
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": "A pozícióméretnek 0-nál nagyobbnak kell lennie."}
        if not math.isfinite(sl_pct_f) or sl_pct_f <= 0:
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Nyitáskor az SL%-nak 0-nál nagyobbnak kell lennie (kapott: {sl_pct_f * 100:g}%)."}
        if not math.isfinite(tp_pct_f) or tp_pct_f <= 0:
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Nyitáskor a TP%-nak 0-nál nagyobbnak kell lennie (kapott: {tp_pct_f * 100:g}%)."}

        try:
            ex = self.get_exchange()
            ccxt_sym = to_linear_symbol(symbol)
            if ccxt_sym not in ex.markets:
                ex = self.get_exchange(reload_markets=True)
                if ccxt_sym not in ex.markets:
                    return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"Nem kereskedhető pár: {ccxt_sym}"}

            self.adapter.set_symbol_leverage(ex, ccxt_sym, int(leverage), margin_mode=margin_mode)

            ob = ex.fetch_order_book(ccxt_sym, limit=self.orderbook_depth)
            is_buy = side_clean == "buy"
            ref_price = float(ob["asks"][0][0]) if is_buy else float(ob["bids"][0][0])

            ex_qty, c_size, qty_err = self.adapter.prepare_order_qty(ex, ccxt_sym, symbol, qty_f)
            if qty_err:
                return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": qty_err}

            raw_tp = ref_price * (1.0 + tp_pct_f) if is_buy else ref_price * (1.0 - tp_pct_f)
            raw_sl = ref_price * (1.0 - sl_pct_f) if is_buy else ref_price * (1.0 + sl_pct_f)
            if raw_tp <= 0 or raw_sl <= 0:
                return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Érvénytelen TP/SL ár."}

            tp_price = float(ex.price_to_precision(ccxt_sym, raw_tp))
            sl_price = float(ex.price_to_precision(ccxt_sym, raw_sl))
            if tp_price <= 0 or sl_price <= 0:
                return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol}: Kerekítés után érvénytelen TP/SL ár."}

            order = ex.create_order(
                symbol=ccxt_sym,
                type="market",
                side=side_clean,
                amount=ex_qty,
                params=self.adapter.order_tpsl_params(tp_price, sl_price),
            )
            order_id = str(order.get("id") or "")
            filled = float(order.get("filled") or 0.0)
            avg_px = float(order.get("average") or 0.0)
            filled, avg_px, fee_cost = self.adapter.resolve_order_fill(
                ex, ccxt_sym, symbol, order_id, filled, avg_px, _extract_order_fee(order)
            )

            filled_ex_qty = filled if filled > 0 else ex_qty
            filled_coins = filled_ex_qty * c_size
            entry_px = avg_px if avg_px > 0 else ref_price
            fee_estimated = False
            if fee_cost == 0.0 and self.adapter.estimate_fee_if_missing:
                fee_cost = filled_coins * entry_px * self.adapter.taker_fee_rate
                fee_estimated = True

            self.invalidate_trading_state()
            direction_lbl = "LONG" if is_buy else "SHORT"
            qty_lbl = self.adapter.format_qty_label(filled_coins, filled_ex_qty, c_size)
            msg = (
                f"{symbol} {direction_lbl} {qty_lbl} @ {entry_px} ({int(leverage)}x)"
                f" | TP: {tp_price} | SL: {sl_price}{_fmt_exec_fee(fee_cost, fee_estimated)}"
            )
            self.log.info("[MARKET ORDER OK] %s", msg)
            return {
                "ok": True,
                "status": "filled",
                "symbol": symbol,
                "ccxt_symbol": ccxt_sym,
                "side": side_clean,
                "leverage": int(leverage),
                "filled": filled_coins,
                "filled_contracts": filled_ex_qty,
                "entry_price": entry_px,
                "tp_price": tp_price,
                "sl_price": sl_price,
                "fee": fee_cost,
                "order_id": order_id,
                "message": msg,
            }
        except Exception as e:
            self.log.exception("[MARKET ORDER ERROR] %s", symbol)
            return {"ok": False, "status": "error", "symbol": symbol, "side": side_clean, "message": f"{symbol} hiba: {e}"}

    def close_linear_position(self, symbol: str, fraction: float = 1.0) -> dict:
        frac = max(0.01, min(1.0, float(fraction)))
        is_partial = frac < 0.9999
        action_lbl = "CLOSE 50%" if abs(frac - 0.5) < 1e-6 else ("CLOSE PART" if is_partial else "CLOSE")

        try:
            ex = self.get_exchange()
            ccxt_sym = to_linear_symbol(symbol)
            if ccxt_sym not in ex.markets:
                ex = self.get_exchange(reload_markets=True)
                if ccxt_sym not in ex.markets:
                    return {"ok": False, "status": "error", "symbol": symbol, "side": action_lbl, "message": f"Ismeretlen pár: {ccxt_sym}"}

            market = ex.market(ccxt_sym)
            raw_positions = self.adapter.fetch_close_positions(ex, ccxt_sym)
            closed_legs, closed_pos_ids = [], []
            any_remaining = False
            total_close_fee = 0.0
            any_fee_estimated = False

            for p in raw_positions:
                contracts, c_size, is_long, mark_px, info = self.adapter.parse_position_for_close(ex, market, p)
                if contracts <= 0:
                    continue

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

                order = ex.create_order(
                    symbol=ccxt_sym,
                    type="market",
                    side=close_side,
                    amount=norm_qty,
                    params=self.adapter.close_order_params(info),
                )
                order_id = str(order.get("id") or "")
                filled = float(order.get("filled") or 0.0)
                avg_px = float(order.get("average") or 0.0)
                _, resolved_px, leg_fee = self.adapter.resolve_order_fill(
                    ex, ccxt_sym, symbol, order_id, filled, avg_px, _extract_order_fee(order)
                )

                final_px = resolved_px if resolved_px > 0 else float(order.get("price") or mark_px or 0.0)
                coins_closed = norm_qty * c_size
                if leg_fee == 0.0 and self.adapter.estimate_fee_if_missing and final_px > 0:
                    leg_fee = coins_closed * final_px * self.adapter.taker_fee_rate
                    any_fee_estimated = True
                total_close_fee += leg_fee

                pid = info.get("positionId")
                if pid not in closed_pos_ids:
                    closed_pos_ids.append(pid)
                if (contracts - norm_qty) > 1e-9:
                    any_remaining = True

                px_txt = f" @ {final_px}" if final_px > 0 else ""
                closed_legs.append(f"{pos_lbl} {self.adapter.format_qty_label(coins_closed, norm_qty, c_size)}{px_txt}")

            if not closed_legs:
                return {"ok": False, "status": "error", "symbol": symbol, "side": action_lbl, "message": f"{symbol}: Nincs nyitott pozíció a lezáráshoz."}

            self.adapter.after_close_cleanup(ex, market, ccxt_sym, closed_pos_ids, any_remaining)
            self.invalidate_trading_state()
            verb = "50% lezárva" if abs(frac - 0.5) < 1e-6 else ("részlegesen lezárva" if is_partial else "pozíció lezárva")
            msg = f"{symbol} {verb} ({', '.join(closed_legs)}){_fmt_exec_fee(total_close_fee, any_fee_estimated)}"
            self.log.info("[CLOSE OK] %s", msg)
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
            self.log.exception("[CLOSE ERROR] %s", symbol)
            return {"ok": False, "status": "error", "symbol": symbol, "side": action_lbl, "message": f"{symbol} zárási hiba: {e}"}

    def update_linear_tpsl(
        self,
        symbol: str,
        sl_pct: float | None = None,
        tp_pct: float | None = None,
        fallback_sl: float | None = None,
        fallback_tp: float | None = None,
    ) -> dict:
        if sl_pct is None and tp_pct is None:
            return {"ok": False, "status": "error", "message": f"{symbol}: No TP/SL parameter provided."}

        state = self.fetch_live_trading_state()
        if not state.get("ok"):
            return {"ok": False, "status": "error", "message": f"{symbol}: {state.get('error', 'API error')}"}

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
        ex = self.get_exchange()
        ccxt_sym = to_linear_symbol(clean_sym)
        if ccxt_sym not in ex.markets:
            ex = self.get_exchange(reload_markets=True)
            if ccxt_sym not in ex.markets:
                return {"ok": False, "status": "error", "message": f"{clean_sym}: Unsupported pair ({ccxt_sym})."}

        market = ex.market(ccxt_sym)
        norm_qty = float(ex.amount_to_precision(ccxt_sym, contracts))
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

            ref_px = self._get_sl_ref_price(ex, ccxt_sym, is_long, float(pos.get("mark_price") or 0.0))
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

            new_tp = tp_price
            changed_parts.append(f"TP={tp_str} ({tp_pct_f * 100:.2f}%)")

        try:
            self.adapter.apply_tpsl(ex, market, ccxt_sym, pos, norm_qty, new_sl, new_tp, is_long)
            self.invalidate_trading_state()
            msg = f"{clean_sym} ({side}) updated: {', '.join(changed_parts)}"
            self.log.info("[TPSL OK] %s", msg)
            return {
                "ok": True,
                "status": "filled",
                "side": side,
                "entry_price": entry,
                "tp_price": new_tp,
                "sl_price": new_sl,
                "message": msg,
            }
        except Exception as exc:
            self.log.exception("[TPSL UPDATE ERROR] %s", clean_sym)
            return {"ok": False, "status": "error", "message": f"{clean_sym} TP/SL update failed: {exc}"}


BYBIT_TRADING = TradingEngine(BybitAdapter(taker_fee_rate=float(os.getenv("BYBIT_TAKER_FEE", "0.00055"))))
MEXC_TRADING = TradingEngine(MexcAdapter(taker_fee_rate=float(os.getenv("MEXC_TAKER_FEE", "0.00055"))))
