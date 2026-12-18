# 2026.12.18 — Bybit Exchange Config & Thin CCXT V5 Trading Adapter
from __future__ import annotations

import logging
import os
import re
import time
from typing import Any

import ccxt

from ..core.alert_engine import AlertEngine
from ..core.config import AlertConfig, ExchangeConfig
from ..core.data_engine import ExchangeDataEngine
from ..core.formatting import is_valid_num
from ..core.trading_base import BaseTradingEngine

log = logging.getLogger(__name__)

_QUOTES = ("USDT", "USDC", "USD")


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val in (None, "") or not is_valid_num(val):
        return default
    return float(val)


def _opt_pos_float(val: Any) -> float | None:
    if val in (None, "", "0", 0) or not is_valid_num(val):
        return None
    f = float(val)
    return f if f > 0 else None


BYBIT_CONFIG = ExchangeConfig(
    exchange_id="bybit",
    display_name="Bybit",
    env_prefix="BYBIT",
    api_label="Bybit V5 Linear",
    closed_pnl_label="Bybit Closed PnL",
    candles_table=os.getenv("BYBIT_CANDLES_TABLE", "bronze.bybit_candles"),
    alerts_table=os.getenv("BYBIT_ALERTS_TABLE", "bronze.bybit_alerts"),
    candle_minutes=int(os.getenv("BYBIT_CANDLE_MINUTES", "3")),
    price_24h_col="price_24h_pcnt",
    oi_mode="inline",
    has_funding_col=True,
    has_mark_price_col=True,
    market_type_col="market_type",
    tradfi_symbol_suffix="X",
    max_candles=150,
    warmup_candles=150,
    max_spread_bps=10.0,
    taker_fee_rate=float(os.getenv("BYBIT_TAKER_FEE_RATE", "0.00055")),
    state_ttl_sec=4.0,
    closed_ttl_sec=12.0,
    sl_ref_buffer=0.001,
    unit="$",
    alerts=AlertConfig.from_env("BYBIT", legacy_unprefixed=True),
)


class BybitTradingAdapter(BaseTradingEngine):
    def _init_exchange(self) -> ccxt.bybit:
        p = self.cfg.env_prefix.upper()
        api_key = os.getenv(f"{p}_API_KEY", "").strip()
        api_secret = os.getenv(f"{p}_API_SECRET", "").strip()
        recv_window = int(os.getenv(f"{p}_RECV_WINDOW", "10000"))
        testnet = os.getenv(f"{p}_TESTNET", "0").strip().lower() in {"1", "true", "yes"}
        demo = os.getenv(f"{p}_DEMO", "0").strip().lower() in {"1", "true", "yes"}

        ex = ccxt.bybit(
            {
                "apiKey": api_key,
                "secret": api_secret,
                "enableRateLimit": True,
                "options": {
                    "defaultType": "linear",
                    "recvWindow": recv_window,
                    "adjustForTimeDifference": True,
                },
            }
        )
        if demo and hasattr(ex, "enable_demo_trading"):
            ex.enable_demo_trading(True)
        elif testnet:
            ex.set_sandbox_mode(True)
        return ex

    def _raw_id_to_ui_symbol(self, ex: Any, raw_id: str) -> str:
        markets_by_id = getattr(ex, "markets_by_id", None) or {}
        if raw_id in markets_by_id:
            entry = markets_by_id[raw_id]
            market = entry[0] if isinstance(entry, list) and entry else entry
            sym = market.get("symbol") if isinstance(market, dict) else None
            if sym:
                return self._normalize_ui_symbol(sym)
        for q in _QUOTES:
            if raw_id.endswith(q) and len(raw_id) > len(q):
                return f"{raw_id[:-len(q)]}/{q}"
        return raw_id

    def _market_id(self, ex: Any, ccxt_sym: str) -> str:
        market = (getattr(ex, "markets", None) or {}).get(ccxt_sym) or {}
        if market.get("id"):
            return str(market["id"])
        return self._normalize_ui_symbol(ccxt_sym).replace("/", "")

    def _resolve_order_fill(self, ex: Any, ccxt_sym: str, order: dict) -> tuple[float | None, float | None]:
        order_id = str(order.get("id") or "")
        info = order.get("info") or {}

        fill_price = _opt_pos_float(order.get("average")) or _opt_pos_float(info.get("avgPrice"))
        fee_cost: float | None = None

        raw_fee = info.get("cumExecFee")
        if raw_fee not in (None, "") and is_valid_num(raw_fee):
            fee_cost = float(raw_fee)
        elif isinstance(order.get("fee"), dict) and is_valid_num(order["fee"].get("cost")):
            fee_cost = float(order["fee"]["cost"])

        if order_id and (fill_price is None or fee_cost is None):
            try:
                closed = ex.fetch_closed_orders(ccxt_sym, limit=5) or []
                for co in reversed(closed):
                    if str(co.get("id") or "") == order_id:
                        co_info = co.get("info") or {}
                        fill_price = fill_price or _opt_pos_float(co.get("average")) or _opt_pos_float(co_info.get("avgPrice"))
                        if fee_cost is None:
                            cf = co_info.get("cumExecFee")
                            if cf not in (None, "") and is_valid_num(cf):
                                fee_cost = float(cf)
                            elif isinstance(co.get("fee"), dict) and is_valid_num(co["fee"].get("cost")):
                                fee_cost = float(co["fee"]["cost"])
                        break
            except Exception as exc:
                log.debug("[bybit] fetch_closed_orders fallback hiba (%s): %s", ccxt_sym, exc)

        return fill_price, fee_cost

    def _fetch_balance_and_positions(self, ex: Any) -> tuple[dict, list[dict]]:
        bal_raw = ex.fetch_balance() or {}
        total_map = bal_raw.get("total") or {}
        free_map = bal_raw.get("free") or {}
        used_map = bal_raw.get("used") or {}

        total = _safe_float(total_map.get("USDT"))
        free = _safe_float(free_map.get("USDT"))
        used = _safe_float(used_map.get("USDT"))

        info_list = (((bal_raw.get("info") or {}).get("result") or {}).get("list")) or []
        if info_list and isinstance(info_list[0], dict):
            uta = info_list[0]
            if total <= 0:
                total = _safe_float(uta.get("totalEquity"))
            if free <= 0:
                free = _safe_float(uta.get("totalAvailableBalance"))
            if used <= 0:
                used = _safe_float(uta.get("totalInitialMargin"))

        raw_positions = ex.fetch_positions(params={"category": "linear", "settleCoin": "USDT"}) or []
        positions: list[dict] = []
        total_upnl = 0.0
        total_est_fee = 0.0

        for p in raw_positions:
            info = p.get("info") or {}
            qty = abs(_safe_float(p.get("contracts") or info.get("size")))
            if qty <= 0:
                continue

            raw_side = str(p.get("side") or info.get("side") or "").lower()
            side = "LONG" if raw_side in {"long", "buy"} else "SHORT"
            ccxt_sym = str(p.get("symbol") or "")
            ui_sym = self._normalize_ui_symbol(ccxt_sym)

            entry = _safe_float(p.get("entryPrice") or info.get("avgPrice"))
            mark = _safe_float(p.get("markPrice") or info.get("markPrice") or entry)
            notional = abs(_safe_float(p.get("notional") or info.get("positionValue"))) or (qty * mark)
            lev = _safe_float(p.get("leverage") or info.get("leverage"), 1.0)
            init_margin = _safe_float(p.get("initialMargin") or info.get("positionIM")) or (
                notional / lev if lev > 0 else 0.0
            )
            upnl = _safe_float(p.get("unrealizedPnl") or info.get("unrealisedPnl"))
            # Konzervatív becsült open+close taker díj (negatív előjel = költség)
            est_fee = -notional * self.cfg.taker_fee_rate * 2.0

            tp = _opt_pos_float(p.get("takeProfitPrice")) or _opt_pos_float(info.get("takeProfit"))
            sl = _opt_pos_float(p.get("stopLossPrice")) or _opt_pos_float(info.get("stopLoss"))
            liq = _opt_pos_float(p.get("liquidationPrice") or info.get("liqPrice"))
            pos_idx = int(_safe_float(info.get("positionIdx"), 0.0))

            total_upnl += upnl
            total_est_fee += est_fee

            positions.append(
                {
                    "symbol": ui_sym,
                    "ccxt_symbol": ccxt_sym,
                    "raw_symbol": str(info.get("symbol") or self._market_id(ex, ccxt_sym)),
                    "side": side,
                    "qty": qty,
                    "leverage": lev,
                    "entry": entry,
                    "mark": mark,
                    "notional": notional,
                    "initial_margin": init_margin,
                    "unrealized_pnl": upnl,
                    "est_fee": est_fee,
                    "tp": tp,
                    "sl": sl,
                    "liq_price": liq,
                    "position_idx": pos_idx,
                }
            )

        positions.sort(key=lambda x: x["notional"], reverse=True)
        balance = {
            "total": total,
            "free": free,
            "used": used,
            "unrealized_pnl": total_upnl,
            "est_fee": total_est_fee,
            "net_upnl": total_upnl + total_est_fee,
        }
        return balance, positions

    def _fetch_closed_positions_raw(self, ex: Any, limit: int) -> list[dict]:
        resp = ex.private_get_v5_position_closed_pnl(
            {"category": "linear", "limit": min(max(int(limit), 1), 100)}
        ) or {}
        items = ((resp.get("result") or {}).get("list")) or []
        rows: list[dict] = []

        for item in items:
            raw_sym = str(item.get("symbol") or "")
            ui_sym = self._raw_id_to_ui_symbol(ex, raw_sym)

            # Bybit v5 closed-pnl: `side` a záró megbízás iránya (Sell -> LONG zárva, Buy -> SHORT zárva)
            close_order_side = str(item.get("side") or "").lower()
            pos_side = "LONG" if close_order_side == "sell" else "SHORT"

            qty = _safe_float(item.get("closedSize") or item.get("qty"))
            entry = _safe_float(item.get("avgEntryPrice"))
            exit_px = _safe_float(item.get("avgExitPrice"))
            net_pnl = _safe_float(item.get("closedPnl"))
            gross_pnl = ((exit_px - entry) * qty) if pos_side == "LONG" else ((entry - exit_px) * qty)

            raw_open_fee = item.get("openFee")
            raw_close_fee = item.get("closeFee")
            if raw_open_fee not in (None, "") or raw_close_fee not in (None, ""):
                fee = -(_safe_float(raw_open_fee) + _safe_float(raw_close_fee))
            else:
                fee = net_pnl - gross_pnl

            ts_ms = _safe_float(item.get("updatedTime") or item.get("createdTime"))
            closed_at = ts_ms / 1000.0 if ts_ms > 1e11 else (ts_ms or time.time())
            close_type = str(item.get("createType") or item.get("execType") or item.get("orderType") or "Trade")
            close_type = re.sub(r"^CreateBy", "", close_type)

            rows.append(
                {
                    "symbol": ui_sym,
                    "side": pos_side,
                    "qty": qty,
                    "leverage": _safe_float(item.get("leverage"), 1.0),
                    "entry": entry,
                    "exit": exit_px,
                    "gross_pnl": gross_pnl,
                    "fee": fee,
                    "net_pnl": net_pnl,
                    "close_type": close_type,
                    "closed_at": closed_at,
                }
            )

        rows.sort(key=lambda r: r["closed_at"], reverse=True)
        return rows[:limit]

    def _prepare_leverage(self, ex: Any, ccxt_sym: str, leverage: int, side: str) -> None:
        try:
            ex.set_margin_mode("isolated", ccxt_sym, params={"leverage": leverage})
        except Exception as exc:
            msg = str(exc)
            if not any(code in msg for code in ("110026", "100028", "not modified", "Unified")):
                log.debug("[bybit] set_margin_mode kihagyva (%s): %s", ccxt_sym, msg)

        try:
            ex.set_leverage(
                leverage,
                ccxt_sym,
                params={"buyLeverage": str(leverage), "sellLeverage": str(leverage)},
            )
        except Exception as exc:
            msg = str(exc)
            if "110043" not in msg and "not modified" not in msg.lower():
                raise

    def _place_market_order(
        self,
        ex: Any,
        ccxt_sym: str,
        side: str,
        qty: float,
        leverage: int,
        tp_price: float | None,
        sl_price: float | None,
    ) -> dict:
        order_side = "buy" if side.upper() == "LONG" else "sell"
        rounded_qty = self.round_amount(ex, ccxt_sym, qty)
        if rounded_qty <= 0:
            raise ValueError(f"A kerekített mennyiség 0 ({ccxt_sym}, qty={qty}).")

        params: dict[str, Any] = {"category": "linear"}
        if tp_price is not None:
            params["takeProfit"] = str(tp_price)
            params["tpTriggerBy"] = "MarkPrice"
        if sl_price is not None:
            params["stopLoss"] = str(sl_price)
            params["slTriggerBy"] = "MarkPrice"

        order = ex.create_order(ccxt_sym, "market", order_side, rounded_qty, None, params)
        fill_price, fee_cost = self._resolve_order_fill(ex, ccxt_sym, order or {})
        return {
            "order_id": str((order or {}).get("id") or ""),
            "fill_price": fill_price,
            "fee": fee_cost,
        }

    def _execute_close_position(
        self,
        ex: Any,
        ccxt_sym: str,
        pos: dict,
        close_qty: float,
    ) -> dict:
        pos_side = str(pos.get("side") or "").upper()
        close_side = "sell" if pos_side == "LONG" else "buy"
        rounded_qty = self.round_amount(ex, ccxt_sym, close_qty)
        if rounded_qty <= 0:
            raise ValueError(f"A zárási kerekített mennyiség 0 ({ccxt_sym}, qty={close_qty}).")

        params: dict[str, Any] = {"category": "linear", "reduceOnly": True}
        pos_idx = int(pos.get("position_idx") or 0)
        if pos_idx in (1, 2):
            params["positionIdx"] = pos_idx

        order = ex.create_order(ccxt_sym, "market", close_side, rounded_qty, None, params)
        fill_price, fee_cost = self._resolve_order_fill(ex, ccxt_sym, order or {})
        return {
            "order_id": str((order or {}).get("id") or ""),
            "fill_price": fill_price,
            "fee": fee_cost,
        }

    def _apply_position_tpsl(
        self,
        ex: Any,
        ccxt_sym: str,
        pos: dict,
        tp_price: float | None,
        sl_price: float | None,
    ) -> dict:
        market_id = str(pos.get("raw_symbol") or self._market_id(ex, ccxt_sym))
        pos_side = str(pos.get("side") or "").upper()
        base_idx = int(pos.get("position_idx") or 0)
        fallback_idx = (1 if pos_side == "LONG" else 2) if base_idx == 0 else 0

        payload: dict[str, Any] = {
            "category": "linear",
            "symbol": market_id,
            "tpslMode": "Full",
        }
        if tp_price is not None:
            payload["takeProfit"] = str(tp_price)
            payload["tpTriggerBy"] = "MarkPrice"
        if sl_price is not None:
            payload["stopLoss"] = str(sl_price)
            payload["slTriggerBy"] = "MarkPrice"

        last_err: Exception | None = None
        for idx in (base_idx, fallback_idx):
            try:
                req = dict(payload)
                req["positionIdx"] = idx
                ex.private_post_v5_position_trading_stop(req)
                return {"tp": tp_price, "sl": sl_price}
            except Exception as exc:
                msg = str(exc)
                if "34040" in msg or "not modified" in msg.lower():
                    return {"tp": tp_price, "sl": sl_price}
                last_err = exc
                if "10001" not in msg:
                    break

        raise last_err if last_err else RuntimeError("Bybit trading-stop hiba")


# Közös singleton engine-ek (bybit_crypto és bybit_stocks megosztják a cache-t)
bybit_data_engine = ExchangeDataEngine(BYBIT_CONFIG)
bybit_trading_engine = BybitTradingAdapter(BYBIT_CONFIG)
bybit_alert_engine = AlertEngine(BYBIT_CONFIG, bybit_data_engine)
