# 2026.12.18 — MEXC Exchange Config & Thin CCXT Swap Trading Adapter
from __future__ import annotations

import logging
import os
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
_STOCK_KEYWORDS = ("stock", "tradfi", "equity", "equities")


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val in (None, "") or not is_valid_num(val):
        return default
    return float(val)


def _opt_pos_float(val: Any) -> float | None:
    if val in (None, "", "0", 0) or not is_valid_num(val):
        return None
    f = float(val)
    return f if f > 0 else None


def _clean_vol(val: float) -> int | float:
    return int(val) if float(val).is_integer() else float(val)


def _check_mexc_resp(resp: Any, action: str) -> Any:
    if isinstance(resp, dict) and resp.get("success") is False:
        code = resp.get("code")
        msg = resp.get("message") or resp.get("msg") or "ismeretlen hiba"
        raise RuntimeError(f"MEXC {action} hiba (code={code}): {msg}")
    return resp


MEXC_CONFIG = ExchangeConfig(
    exchange_id="mexc",
    display_name="MEXC",
    env_prefix="MEXC",
    api_label="MEXC Swap",
    closed_pnl_label="MEXC Closed PnL",
    candles_table=os.getenv("MEXC_CANDLES_TABLE", "bronze.mexc_candles"),
    alerts_table=os.getenv("MEXC_ALERTS_TABLE", "bronze.mexc_alerts"),
    candle_minutes=int(os.getenv("MEXC_CANDLE_MINUTES", "3")),
    price_24h_col="price24hpcnt",
    oi_mode="snapshot",
    oi_snapshot_table=os.getenv("MEXC_SNAPSHOTS_TABLE", "bronze.mexc_snapshots"),
    oi_snapshot_col=os.getenv("MEXC_OI_SNAPSHOT_COL", "open_interest_usdt"),
    oi_lag_15m=int(os.getenv("MEXC_OI_LAG_15M", "5")),
    oi_lag_1h=int(os.getenv("MEXC_OI_LAG_1H", "20")),
    has_funding_col=True,
    has_mark_price_col=True,
    market_type_col=os.getenv("MEXC_MARKET_TYPE_COL", "").strip() or None,
    tradfi_symbol_suffix="STOCK",
    max_candles=150,
    warmup_candles=150,
    max_spread_bps=10.0,
    taker_fee_rate=float(os.getenv("MEXC_TAKER_FEE_RATE", "0.0002")),
    state_ttl_sec=4.0,
    closed_ttl_sec=12.0,
    sl_ref_buffer=0.001,
    unit="$",
    alerts=AlertConfig.from_env("MEXC", legacy_unprefixed=False),
)


class MexcTradingAdapter(BaseTradingEngine):
    def __init__(self, cfg: ExchangeConfig) -> None:
        super().__init__(cfg)
        self._default_open_type = int(os.getenv("MEXC_OPEN_TYPE", "1"))  # 1=isolated, 2=cross
        self._tpsl_trend = int(os.getenv("MEXC_TPSL_TREND", "2"))        # 1=last, 2=fair/mark, 3=index
        self._open_type_map: dict[str, int] = {}

    def _init_exchange(self) -> ccxt.mexc:
        p = self.cfg.env_prefix.upper()
        api_key = os.getenv(f"{p}_API_KEY", "").strip()
        api_secret = os.getenv(f"{p}_API_SECRET", "").strip()
        recv_window = int(os.getenv(f"{p}_RECV_WINDOW", "10000"))
        testnet = os.getenv(f"{p}_TESTNET", "0").strip().lower() in {"1", "true", "yes"}

        ex = ccxt.mexc(
            {
                "apiKey": api_key,
                "secret": api_secret,
                "enableRateLimit": True,
                "options": {
                    "defaultType": "swap",
                    "recvWindow": recv_window,
                    "adjustForTimeDifference": True,
                },
            }
        )
        if testnet:
            ex.set_sandbox_mode(True)
        return ex

    def _resolve_ccxt_symbol(self, ex: Any, symbol: str) -> str:
        norm = symbol.replace("_", "/") if ("_" in symbol and "/" not in symbol) else symbol
        return super()._resolve_ccxt_symbol(ex, norm)

    def _raw_id_to_ui_symbol(self, ex: Any, raw_id: str) -> str:
        markets_by_id = getattr(ex, "markets_by_id", None) or {}
        if raw_id in markets_by_id:
            entry = markets_by_id[raw_id]
            market = entry[0] if isinstance(entry, list) and entry else entry
            sym = market.get("symbol") if isinstance(market, dict) else None
            if sym:
                return self._normalize_ui_symbol(sym)
        if "_" in raw_id:
            return raw_id.replace("_", "/")
        for q in _QUOTES:
            if raw_id.endswith(q) and len(raw_id) > len(q):
                return f"{raw_id[:-len(q)]}/{q}"
        return raw_id

    def _market_id(self, ex: Any, ccxt_sym: str) -> str:
        market = (getattr(ex, "markets", None) or {}).get(ccxt_sym) or {}
        if market.get("id"):
            return str(market["id"])
        return self._normalize_ui_symbol(ccxt_sym).replace("/", "_")

    def _contract_size(self, ex: Any, ccxt_sym: str) -> float:
        market = (getattr(ex, "markets", None) or {}).get(ccxt_sym) or {}
        cs = _safe_float(market.get("contractSize"), 1.0)
        return cs if cs > 0 else 1.0

    def _coin_to_contracts(self, ex: Any, ccxt_sym: str, qty: float) -> int | float:
        cs = self._contract_size(ex, ccxt_sym)
        raw_contracts = float(qty) / cs
        contracts = self.round_amount(ex, ccxt_sym, raw_contracts)
        if contracts <= 0:
            raise ValueError(
                f"A mennyiség ({qty:g}) kisebb, mint a minimális kontraktus ({ccxt_sym}, contractSize={cs:g})."
            )
        market = (getattr(ex, "markets", None) or {}).get(ccxt_sym) or {}
        min_amt = _opt_pos_float(((market.get("limits") or {}).get("amount") or {}).get("min"))
        if min_amt is not None and contracts < min_amt:
            raise ValueError(
                f"A kerekített kontraktusszám ({contracts:g}) kisebb a minimumnál ({min_amt:g}, {ccxt_sym})."
            )
        return _clean_vol(contracts)

    def _extract_order_fee(self, order: dict) -> float | None:
        info = order.get("info") or {}
        if isinstance(order.get("fee"), dict) and is_valid_num(order["fee"].get("cost")):
            return float(order["fee"]["cost"])
        if info.get("takerFee") not in (None, "") or info.get("makerFee") not in (None, ""):
            return _safe_float(info.get("takerFee")) + _safe_float(info.get("makerFee"))
        raw_fee = info.get("fee")
        if raw_fee not in (None, "") and is_valid_num(raw_fee):
            return float(raw_fee)
        return None

    def _resolve_order_fill(self, ex: Any, ccxt_sym: str, order: dict) -> tuple[float | None, float | None]:
        order_id = str(order.get("id") or "")
        info = order.get("info") or {}

        fill_price = _opt_pos_float(order.get("average")) or _opt_pos_float(info.get("dealAvgPrice"))
        fee_cost = self._extract_order_fee(order)

        if order_id and (fill_price is None or fee_cost is None):
            try:
                fetched = ex.fetch_order(order_id, ccxt_sym) or {}
                f_info = fetched.get("info") or {}
                fill_price = (
                    fill_price
                    or _opt_pos_float(fetched.get("average"))
                    or _opt_pos_float(f_info.get("dealAvgPrice"))
                    or _opt_pos_float(fetched.get("price"))
                )
                if fee_cost is None:
                    fee_cost = self._extract_order_fee(fetched)
            except Exception as exc:
                log.debug("[mexc] fetch_order fallback hiba (%s, %s): %s", ccxt_sym, order_id, exc)

        return fill_price, fee_cost

    def _fetch_open_stop_orders(self, ex: Any, market_id: str | None = None) -> list[dict]:
        params: dict[str, Any] = {"is_finished": 0, "page_num": 1, "page_size": 100}
        if market_id:
            params["symbol"] = market_id
        try:
            resp = _check_mexc_resp(ex.contractPrivateGetStoporderListOrders(params), "stoporder/list")
        except Exception as exc:
            log.debug("[mexc] stoporder list hiba (%s): %s", market_id or "ALL", exc)
            return []

        items = resp.get("data") if isinstance(resp, dict) else resp
        if not isinstance(items, list):
            return []

        active: list[dict] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            state = item.get("state")
            is_fin = item.get("isFinished")
            if state not in (None, 1, "1") or is_fin not in (None, 0, "0"):
                continue
            active.append(item)
        return active

    def _fetch_balance_and_positions(self, ex: Any) -> tuple[dict, list[dict]]:
        bal_raw = ex.fetch_balance() or {}
        total = _safe_float((bal_raw.get("total") or {}).get("USDT"))
        free = _safe_float((bal_raw.get("free") or {}).get("USDT"))
        used = _safe_float((bal_raw.get("used") or {}).get("USDT"))

        assets = ((bal_raw.get("info") or {}).get("data")) or []
        if isinstance(assets, list):
            for a in assets:
                if isinstance(a, dict) and str(a.get("currency") or "").upper() == "USDT":
                    if total <= 0:
                        total = _safe_float(a.get("equity"))
                    if free <= 0:
                        free = _safe_float(a.get("availableBalance"))
                    if used <= 0:
                        used = _safe_float(a.get("positionMargin"))
                    break

        stop_orders = self._fetch_open_stop_orders(ex)
        tpsl_by_pos: dict[str, dict[str, float | None]] = {}
        tpsl_by_sym: dict[str, dict[str, float | None]] = {}
        for so in stop_orders:
            tp_v = _opt_pos_float(so.get("takeProfitPrice"))
            sl_v = _opt_pos_float(so.get("stopLossPrice"))
            pos_id = so.get("positionId")
            raw_sym = str(so.get("symbol") or "")
            if pos_id not in (None, ""):
                slot = tpsl_by_pos.setdefault(str(pos_id), {"tp": None, "sl": None})
                slot["tp"] = slot["tp"] or tp_v
                slot["sl"] = slot["sl"] or sl_v
            if raw_sym:
                slot = tpsl_by_sym.setdefault(raw_sym, {"tp": None, "sl": None})
                slot["tp"] = slot["tp"] or tp_v
                slot["sl"] = slot["sl"] or sl_v

        raw_positions = ex.fetch_positions() or []
        positions: list[dict] = []
        total_upnl = 0.0
        total_est_fee = 0.0

        for p in raw_positions:
            info = p.get("info") or {}
            contracts = abs(_safe_float(p.get("contracts") or info.get("holdVol")))
            if contracts <= 0:
                continue

            ccxt_sym = str(p.get("symbol") or "")
            ui_sym = self._normalize_ui_symbol(ccxt_sym)
            raw_sym = str(info.get("symbol") or self._market_id(ex, ccxt_sym))
            cs = _opt_pos_float(p.get("contractSize")) or self._contract_size(ex, ccxt_sym)
            qty = contracts * cs

            raw_side = str(p.get("side") or "").lower()
            pos_type = int(_safe_float(info.get("positionType"), 0.0))
            if raw_side in {"long", "buy"}:
                side = "LONG"
            elif raw_side in {"short", "sell"}:
                side = "SHORT"
            else:
                side = "LONG" if pos_type == 1 else "SHORT"
            if pos_type not in (1, 2):
                pos_type = 1 if side == "LONG" else 2

            entry = _safe_float(p.get("entryPrice") or info.get("openAvgPrice"))
            mark = _safe_float(p.get("markPrice") or info.get("fairPrice") or entry)
            notional = abs(_safe_float(p.get("notional"))) or (qty * mark)
            lev = _safe_float(p.get("leverage") or info.get("leverage"), 1.0)
            init_margin = _safe_float(p.get("initialMargin") or info.get("im")) or (
                notional / lev if lev > 0 else 0.0
            )
            upnl = _safe_float(p.get("unrealizedPnl") or info.get("unrealized"))
            est_fee = -notional * self.cfg.taker_fee_rate * 2.0

            pos_id = info.get("positionId")
            open_type = int(_safe_float(info.get("openType"), float(self._default_open_type)))
            so_tpsl = (
                tpsl_by_pos.get(str(pos_id))
                if pos_id not in (None, "")
                else None
            ) or tpsl_by_sym.get(raw_sym) or {}

            tp = _opt_pos_float(p.get("takeProfitPrice")) or _opt_pos_float(info.get("takeProfitPrice")) or so_tpsl.get("tp")
            sl = _opt_pos_float(p.get("stopLossPrice")) or _opt_pos_float(info.get("stopLossPrice")) or so_tpsl.get("sl")
            liq = _opt_pos_float(p.get("liquidationPrice") or info.get("liquidatePrice"))

            total_upnl += upnl
            total_est_fee += est_fee

            positions.append(
                {
                    "symbol": ui_sym,
                    "ccxt_symbol": ccxt_sym,
                    "raw_symbol": raw_sym,
                    "side": side,
                    "qty": qty,
                    "contracts": contracts,
                    "contract_size": cs,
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
                    "position_id": pos_id,
                    "open_type": open_type,
                    "position_type": pos_type,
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
        resp = _check_mexc_resp(
            ex.contractPrivateGetPositionListHistoryPositions(
                {"page_num": 1, "page_size": min(max(int(limit), 1), 100)}
            ),
            "position/history",
        )
        items = resp.get("data") if isinstance(resp, dict) else resp
        if not isinstance(items, list):
            return []

        rows: list[dict] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            close_vol = _safe_float(item.get("closeVol") or item.get("holdVol"))
            if close_vol <= 0:
                continue

            raw_sym = str(item.get("symbol") or "")
            ui_sym = self._raw_id_to_ui_symbol(ex, raw_sym)
            cs = self._contract_size(ex, self._resolve_ccxt_symbol(ex, ui_sym))
            qty = close_vol * cs

            pos_type = int(_safe_float(item.get("positionType"), 1.0))
            pos_side = "LONG" if pos_type == 1 else "SHORT"
            entry = _safe_float(item.get("openAvgPrice"))
            exit_px = _safe_float(item.get("closeAvgPrice"))

            raw_gross = item.get("closeProfitLoss")
            raw_net = item.get("realised")
            raw_fee = item.get("totalFee")

            if raw_gross not in (None, "") and is_valid_num(raw_gross):
                gross_pnl = float(raw_gross)
            else:
                gross_pnl = ((exit_px - entry) * qty) if pos_side == "LONG" else ((entry - exit_px) * qty)

            net_pnl = float(raw_net) if (raw_net not in (None, "") and is_valid_num(raw_net)) else gross_pnl
            if raw_fee not in (None, "") and is_valid_num(raw_fee):
                fee = float(raw_fee)
            else:
                fee = net_pnl - gross_pnl

            ts_ms = _safe_float(item.get("updateTime") or item.get("createTime"))
            closed_at = ts_ms / 1000.0 if ts_ms > 1e11 else (ts_ms or time.time())

            open_type = int(_safe_float(item.get("openType"), 0.0))
            close_type = str(item.get("closeType") or item.get("exitType") or "")
            if not close_type:
                close_type = "Iso" if open_type == 1 else ("Cross" if open_type == 2 else "Closed")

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
        preferred_ot = self._default_open_type if self._default_open_type in (1, 2) else 1
        other_ot = 2 if preferred_ot == 1 else 1
        target_pt = 1 if side.upper() == "LONG" else 2
        other_pt = 2 if target_pt == 1 else 1

        last_err: Exception | None = None
        for ot in (preferred_ot, other_ot):
            for pt in (target_pt, other_pt):
                try:
                    ex.set_leverage(leverage, ccxt_sym, params={"openType": ot, "positionType": pt})
                    with self._lock:
                        self._open_type_map[ccxt_sym] = ot
                    return
                except Exception as exc:
                    msg = str(exc).lower()
                    if "not modified" in msg or "same leverage" in msg or "2010" in msg:
                        with self._lock:
                            self._open_type_map[ccxt_sym] = ot
                        return
                    last_err = exc

        if last_err is not None:
            log.warning("[mexc] set_leverage sikertelen (%s, %sx): %s", ccxt_sym, leverage, last_err)
            raise last_err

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
        contracts = self._coin_to_contracts(ex, ccxt_sym, qty)

        with self._lock:
            open_type = self._open_type_map.get(ccxt_sym, self._default_open_type)

        params: dict[str, Any] = {"openType": open_type}
        if tp_price is not None:
            params["takeProfitPrice"] = float(tp_price)
        if sl_price is not None:
            params["stopLossPrice"] = float(sl_price)

        order = ex.create_order(ccxt_sym, "market", order_side, contracts, None, params)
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
        pos_qty = float(pos.get("qty") or 0.0)
        pos_contracts = _safe_float(pos.get("contracts"))

        if pos_contracts > 0 and pos_qty > 0 and close_qty >= pos_qty * (1.0 - 1e-9):
            contracts = _clean_vol(pos_contracts)
        else:
            contracts = self._coin_to_contracts(ex, ccxt_sym, close_qty)

        params: dict[str, Any] = {"reduceOnly": True}
        open_type = pos.get("open_type")
        if open_type in (1, 2):
            params["openType"] = int(open_type)
        if pos.get("position_id") not in (None, ""):
            params["positionId"] = pos["position_id"]

        order = ex.create_order(ccxt_sym, "market", close_side, contracts, None, params)
        fill_price, fee_cost = self._resolve_order_fill(ex, ccxt_sym, order or {})
        return {
            "order_id": str((order or {}).get("id") or ""),
            "fill_price": fill_price,
            "fee": fee_cost,
        }

    def _cancel_stop_orders(self, ex: Any, market_id: str, pos_id: Any, orders: list[dict]) -> None:
        ids = []
        for o in orders:
            oid = o.get("id") if o.get("id") not in (None, "") else o.get("stopPlanOrderId")
            if oid not in (None, ""):
                ids.append(int(oid) if str(oid).isdigit() else oid)
        if not ids:
            return
        try:
            payload = [{"stopPlanOrderId": oid} for oid in ids]
            _check_mexc_resp(ex.contractPrivatePostStoporderCancel(payload), "stoporder/cancel")
            return
        except Exception as exc:
            log.debug("[mexc] stoporder/cancel fallback (%s): %s", market_id, exc)

        cancel_all_req: dict[str, Any] = {"symbol": market_id}
        if pos_id not in (None, ""):
            cancel_all_req["positionId"] = int(pos_id) if str(pos_id).isdigit() else pos_id
        _check_mexc_resp(ex.contractPrivatePostStoporderCancelAll(cancel_all_req), "stoporder/cancel_all")

    def _apply_position_tpsl(
        self,
        ex: Any,
        ccxt_sym: str,
        pos: dict,
        tp_price: float | None,
        sl_price: float | None,
    ) -> dict:
        market_id = str(pos.get("raw_symbol") or self._market_id(ex, ccxt_sym))
        pos_id = pos.get("position_id")
        contracts = _clean_vol(_safe_float(pos.get("contracts")) or self._coin_to_contracts(ex, ccxt_sym, float(pos.get("qty") or 0.0)))

        open_orders = self._fetch_open_stop_orders(ex, market_id=market_id)
        if pos_id not in (None, ""):
            matching = [o for o in open_orders if str(o.get("positionId") or "") == str(pos_id)]
        else:
            matching = open_orders

        if len(matching) == 1:
            oid = matching[0].get("id") if matching[0].get("id") not in (None, "") else matching[0].get("stopPlanOrderId")
            if oid not in (None, ""):
                req: dict[str, Any] = {"stopPlanOrderId": int(oid) if str(oid).isdigit() else oid}
                if tp_price is not None:
                    req["takeProfitPrice"] = float(tp_price)
                if sl_price is not None:
                    req["stopLossPrice"] = float(sl_price)
                try:
                    _check_mexc_resp(ex.contractPrivatePostStoporderChangePrice(req), "stoporder/change_price")
                    return {"tp": tp_price, "sl": sl_price}
                except Exception as exc:
                    log.debug("[mexc] change_price fallback cancel+place (%s): %s", market_id, exc)

        if matching:
            self._cancel_stop_orders(ex, market_id, pos_id, matching)

        if pos_id in (None, ""):
            raise RuntimeError(f"Hiányzik a positionId a MEXC stoporder/place híváshoz ({market_id}).")

        place_req: dict[str, Any] = {
            "positionId": int(pos_id) if str(pos_id).isdigit() else pos_id,
            "vol": contracts,
            "profitTrend": self._tpsl_trend,
            "lossTrend": self._tpsl_trend,
        }
        if tp_price is not None:
            place_req["takeProfitPrice"] = float(tp_price)
        if sl_price is not None:
            place_req["stopLossPrice"] = float(sl_price)

        _check_mexc_resp(ex.contractPrivatePostStoporderPlace(place_req), "stoporder/place")
        return {"tp": tp_price, "sl": sl_price}


def _fetch_mexc_asset_types() -> dict[str, str]:
    """Swap piacok alapján crypto / tradfi (stock) besorolás API kulcs nélkül is."""
    ex = mexc_trading_engine._exchange
    if ex is None or not getattr(ex, "markets", None):
        ex = ccxt.mexc({"enableRateLimit": True, "options": {"defaultType": "swap"}})
        ex.load_markets()

    mapping: dict[str, str] = {}
    for market in (ex.markets or {}).values():
        if not isinstance(market, dict) or not market.get("swap"):
            continue
        sym = str(market.get("symbol") or "").split(":", 1)[0]
        if not sym:
            continue
        base = str(market.get("base") or sym.split("/", 1)[0]).upper()
        info = market.get("info") or {}

        plate = info.get("conceptPlate")
        plate_text = " ".join(str(x) for x in plate).lower() if isinstance(plate, list) else str(plate or "").lower()
        cat_text = f"{plate_text} {info.get('marketType') or ''} {info.get('category') or ''}".lower()

        is_tradfi = base.endswith("STOCK") or any(kw in cat_text for kw in _STOCK_KEYWORDS)
        mapping[sym] = "tradfi" if is_tradfi else "crypto"
    return mapping


# Közös singleton engine-ek (mexc_crypto és mexc_stocks megosztják a cache-t)
mexc_trading_engine = MexcTradingAdapter(MEXC_CONFIG)
mexc_data_engine = ExchangeDataEngine(MEXC_CONFIG, asset_type_provider=_fetch_mexc_asset_types)
mexc_alert_engine = AlertEngine(MEXC_CONFIG, mexc_data_engine)
