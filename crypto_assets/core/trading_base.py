# 2026.12.18 — Shared Base Trading Engine (Cache, Locks, TP/SL Validation & Adapter Hooks)
from __future__ import annotations

import logging
import math
import threading
import time
from abc import ABC, abstractmethod
from typing import Any

from .config import ExchangeConfig
from .formatting import is_valid_num

log = logging.getLogger(__name__)


class BaseTradingEngine(ABC):
    def __init__(self, cfg: ExchangeConfig) -> None:
        self.cfg = cfg
        self._lock = threading.Lock()
        self._exchange: Any = None
        self._state_cache: tuple[float, dict] | None = None
        self._closed_cache: tuple[float, list[dict]] | None = None
        self._last_action_ts: float = 0.0

    # --- Adapter hookok (exchanges/<name>.py) ---

    @abstractmethod
    def _init_exchange(self) -> Any:
        """Hitelesített ccxt exchange példány létrehozása."""

    @abstractmethod
    def _fetch_balance_and_positions(self, ex: Any) -> tuple[dict, list[dict]]:
        """Visszaadja: (balance_dict, normalized_positions_list)."""

    @abstractmethod
    def _fetch_closed_positions_raw(self, ex: Any, limit: int) -> list[dict]:
        """Normalizált lezárt pozíciók listája (legfrissebb elöl)."""

    @abstractmethod
    def _prepare_leverage(self, ex: Any, ccxt_sym: str, leverage: int, side: str) -> None:
        """Margin mód és tőkeáttétel beállítása."""

    @abstractmethod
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
        """Piaci nyitás. Visszaad: {'order_id', 'fill_price', 'fee'}."""

    @abstractmethod
    def _execute_close_position(
        self,
        ex: Any,
        ccxt_sym: str,
        pos: dict,
        close_qty: float,
    ) -> dict:
        """Pozíció zárás (teljes vagy részleges). Visszaad: {'order_id', 'fill_price', 'fee'}."""

    @abstractmethod
    def _apply_position_tpsl(
        self,
        ex: Any,
        ccxt_sym: str,
        pos: dict,
        tp_price: float | None,
        sl_price: float | None,
    ) -> dict:
        """Meglévő pozíció TP/SL beállítása/módosítása. Visszaad: {'tp', 'sl'}."""

    # --- Opcionálisan felülírható hookok ---

    def _resolve_ccxt_symbol(self, ex: Any, symbol: str) -> str:
        if symbol in getattr(ex, "markets", {}):
            return symbol
        if ":" not in symbol and symbol.endswith("/USDT"):
            perp = f"{symbol}:USDT"
            if perp in getattr(ex, "markets", {}):
                return perp
        return symbol

    def _normalize_ui_symbol(self, symbol: str) -> str:
        return symbol.split(":", 1)[0] if ":" in symbol else symbol

    def _fetch_ref_price(self, ex: Any, ccxt_sym: str, side: str) -> float:
        ticker = ex.fetch_ticker(ccxt_sym) or {}
        for key in ("markPrice", "last", "close", "bid", "ask"):
            val = ticker.get(key)
            if is_valid_num(val) and float(val) > 0:
                return float(val)
        raise ValueError(f"Nem sikerült referenciaárat lekérni: {ccxt_sym}")

    # --- Közös belső segédek ---

    def get_exchange(self) -> Any:
        if self._exchange is not None:
            return self._exchange
        with self._lock:
            if self._exchange is None:
                ex = self._init_exchange()
                if not getattr(ex, "markets", None):
                    ex.load_markets()
                self._exchange = ex
        return self._exchange

    def invalidate_trading_state(self) -> None:
        with self._lock:
            self._state_cache = None
            self._closed_cache = None

    def _bump_action_ts(self) -> float:
        ts = time.time()
        with self._lock:
            self._last_action_ts = ts
            self._state_cache = None
            self._closed_cache = None
        return ts

    def round_price(self, ex: Any, ccxt_sym: str, price: float | None) -> float | None:
        if price is None or not is_valid_num(price) or float(price) <= 0:
            return None
        try:
            return float(ex.price_to_precision(ccxt_sym, float(price)))
        except Exception:
            return round(float(price), 8)

    def round_amount(self, ex: Any, ccxt_sym: str, qty: float) -> float:
        try:
            return float(ex.amount_to_precision(ccxt_sym, float(qty)))
        except Exception:
            return float(qty)

    def calc_tp_sl_prices(
        self,
        side: str,
        ref_price: float,
        tp_pct: float | None = None,
        sl_pct: float | None = None,
    ) -> tuple[float | None, float | None]:
        """tp_pct / sl_pct decimális arány (0.05 = 5%, sl_pct == 0 = BE, sl_pct < 0 = profit lock)."""
        side_u = side.upper()
        tp_price: float | None = None
        sl_price: float | None = None

        if tp_pct is not None and math.isfinite(tp_pct) and tp_pct > 0:
            tp_price = ref_price * (1.0 + tp_pct) if side_u == "LONG" else ref_price * (1.0 - tp_pct)

        if sl_pct is not None and math.isfinite(sl_pct):
            sl_price = ref_price * (1.0 - sl_pct) if side_u == "LONG" else ref_price * (1.0 + sl_pct)

        return tp_price, sl_price

    def validate_sl_against_mark(self, side: str, sl_price: float | None, mark_price: float) -> tuple[bool, str | None]:
        if sl_price is None:
            return True, None
        buf = self.cfg.sl_ref_buffer
        side_u = side.upper()
        if side_u == "LONG" and sl_price >= mark_price * (1.0 - buf):
            return False, f"SL ({sl_price:g}) túl közel van vagy felette áll a LONG mark árnak ({mark_price:g})."
        if side_u == "SHORT" and sl_price <= mark_price * (1.0 + buf):
            return False, f"SL ({sl_price:g}) túl közel van vagy alatta áll a SHORT mark árnak ({mark_price:g})."
        return True, None

    def validate_tp_against_mark(self, side: str, tp_price: float | None, mark_price: float) -> tuple[bool, str | None]:
        if tp_price is None:
            return True, None
        buf = self.cfg.sl_ref_buffer
        side_u = side.upper()
        if side_u == "LONG" and tp_price <= mark_price * (1.0 + buf):
            return False, f"TP ({tp_price:g}) túl közel van vagy alatta áll a LONG mark árnak ({mark_price:g})."
        if side_u == "SHORT" and tp_price >= mark_price * (1.0 - buf):
            return False, f"TP ({tp_price:g}) túl közel van vagy felette áll a SHORT mark árnak ({mark_price:g})."
        return True, None

    def _find_position(self, positions: list[dict], symbol: str, side: str | None = None) -> dict | None:
        ui_sym = self._normalize_ui_symbol(symbol)
        side_u = side.upper() if side else None
        for p in positions:
            if self._normalize_ui_symbol(p.get("symbol", "")) != ui_sym:
                continue
            if side_u and str(p.get("side", "")).upper() != side_u:
                continue
            return p
        return None

    def _ok(self, action: str, symbol: str, message: str, **kwargs) -> dict:
        action_ts = self._bump_action_ts()
        return {
            "ok": True,
            "action": action,
            "symbol": self._normalize_ui_symbol(symbol),
            "side": kwargs.get("side", ""),
            "qty": float(kwargs.get("qty") or 0.0),
            "fill_price": kwargs.get("fill_price"),
            "fee": kwargs.get("fee"),
            "tp": kwargs.get("tp"),
            "sl": kwargs.get("sl"),
            "order_id": kwargs.get("order_id"),
            "message": message,
            "error": None,
            "action_ts": action_ts,
        }

    def _err(self, action: str, symbol: str, error: str, side: str = "") -> dict:
        with self._lock:
            action_ts = self._last_action_ts
        return {
            "ok": False,
            "action": action,
            "symbol": self._normalize_ui_symbol(symbol),
            "side": side,
            "qty": 0.0,
            "fill_price": None,
            "fee": None,
            "tp": None,
            "sl": None,
            "order_id": None,
            "message": "",
            "error": str(error),
            "action_ts": action_ts,
        }

    # --- Publikus API (Dash page_factory + scriptek) ---

    def get_account_state(self, force: bool = False) -> dict:
        now = time.monotonic()
        with self._lock:
            cached = self._state_cache
            action_ts = self._last_action_ts

        if not force and cached is not None and (now - cached[0]) < self.cfg.state_ttl_sec:
            return cached[1]

        try:
            ex = self.get_exchange()
            balance, positions = self._fetch_balance_and_positions(ex)
            levels = {
                self._normalize_ui_symbol(p["symbol"]): {
                    "side": p.get("side", ""),
                    "entry": p.get("entry"),
                    "tp": p.get("tp"),
                    "sl": p.get("sl"),
                }
                for p in positions
                if p.get("symbol")
            }
            payload = {
                "ok": True,
                "error": None,
                "ts": time.time(),
                "action_ts": action_ts,
                "balance": balance,
                "positions": positions,
                "levels": levels,
            }
            with self._lock:
                self._state_cache = (now, payload)
            return payload
        except Exception as exc:
            log.warning("[%s] get_account_state hiba: %s", self.cfg.exchange_id, exc)
            return {
                "ok": False,
                "error": str(exc),
                "ts": time.time(),
                "action_ts": action_ts,
                "balance": {
                    "total": 0.0, "free": 0.0, "used": 0.0,
                    "unrealized_pnl": 0.0, "net_upnl": 0.0, "est_fee": 0.0,
                },
                "positions": [],
                "levels": {},
            }

    def get_closed_positions(self, limit: int = 50, force: bool = False) -> dict:
        now = time.monotonic()
        with self._lock:
            cached = self._closed_cache

        if not force and cached is not None and (now - cached[0]) < self.cfg.closed_ttl_sec:
            return {"ok": True, "error": None, "ts": time.time(), "rows": cached[1][:limit]}

        try:
            ex = self.get_exchange()
            rows = self._fetch_closed_positions_raw(ex, limit=max(limit, 50))
            with self._lock:
                self._closed_cache = (now, rows)
            return {"ok": True, "error": None, "ts": time.time(), "rows": rows[:limit]}
        except Exception as exc:
            log.warning("[%s] get_closed_positions hiba: %s", self.cfg.exchange_id, exc)
            return {"ok": False, "error": str(exc), "ts": time.time(), "rows": []}

    def open_market_order(
        self,
        symbol: str,
        side: str,
        qty: float,
        leverage: int,
        tp_pct: float | None = None,
        sl_pct: float | None = None,
    ) -> dict:
        side_u = str(side or "").upper()
        if side_u not in {"LONG", "SHORT"}:
            return self._err("OPEN", symbol, f"Érvénytelen irány: {side!r}")
        if not is_valid_num(qty) or float(qty) <= 0:
            return self._err("OPEN", symbol, "Érvénytelen mennyiség (qty > 0).", side=side_u)

        lev = max(1, int(leverage or 1))
        try:
            ex = self.get_exchange()
            ccxt_sym = self._resolve_ccxt_symbol(ex, symbol)
            self._prepare_leverage(ex, ccxt_sym, lev, side_u)

            ref_price = self._fetch_ref_price(ex, ccxt_sym, side_u)
            raw_tp, raw_sl = self.calc_tp_sl_prices(side_u, ref_price, tp_pct=tp_pct, sl_pct=sl_pct)
            tp_price = self.round_price(ex, ccxt_sym, raw_tp)
            sl_price = self.round_price(ex, ccxt_sym, raw_sl)

            ok_sl, err_sl = self.validate_sl_against_mark(side_u, sl_price, ref_price)
            if not ok_sl:
                return self._err("OPEN", symbol, err_sl or "Érvénytelen SL.", side=side_u)
            ok_tp, err_tp = self.validate_tp_against_mark(side_u, tp_price, ref_price)
            if not ok_tp:
                return self._err("OPEN", symbol, err_tp or "Érvénytelen TP.", side=side_u)

            res = self._place_market_order(ex, ccxt_sym, side_u, float(qty), lev, tp_price, sl_price)
            fill_px = res.get("fill_price") or ref_price
            msg = f"{side_u} {symbol} nyitva ({qty:g} @ {fill_px:g}, {lev}x)"
            return self._ok(
                "OPEN",
                symbol,
                msg,
                side=side_u,
                qty=float(qty),
                fill_price=fill_px,
                fee=res.get("fee"),
                tp=tp_price,
                sl=sl_price,
                order_id=res.get("order_id"),
            )
        except Exception as exc:
            log.warning("[%s] open_market_order hiba (%s %s): %s", self.cfg.exchange_id, side_u, symbol, exc)
            return self._err("OPEN", symbol, str(exc), side=side_u)

    def close_position(self, symbol: str, side: str | None = None, qty: float | None = None) -> dict:
        side_u = side.upper() if side else ""
        try:
            state = self.get_account_state(force=True)
            if not state["ok"]:
                return self._err("CLOSE", symbol, state.get("error") or "Számlaállapot nem elérhető.", side=side_u)

            pos = self._find_position(state["positions"], symbol, side=side_u or None)
            if pos is None:
                return self._err("CLOSE", symbol, f"Nincs nyitott pozíció: {symbol}", side=side_u)

            pos_side = str(pos.get("side", "")).upper()
            pos_qty = float(pos.get("qty") or 0.0)
            close_qty = min(float(qty), pos_qty) if (qty is not None and is_valid_num(qty) and float(qty) > 0) else pos_qty
            if close_qty <= 0:
                return self._err("CLOSE", symbol, "A zárási mennyiség 0.", side=pos_side)

            ex = self.get_exchange()
            ccxt_sym = self._resolve_ccxt_symbol(ex, symbol)
            res = self._execute_close_position(ex, ccxt_sym, pos, close_qty)
            fill_px = res.get("fill_price")
            msg = f"{pos_side} {symbol} zárva ({close_qty:g})" + (f" @ {fill_px:g}" if fill_px else "")
            return self._ok(
                "CLOSE",
                symbol,
                msg,
                side=pos_side,
                qty=close_qty,
                fill_price=fill_px,
                fee=res.get("fee"),
                order_id=res.get("order_id"),
            )
        except Exception as exc:
            log.warning("[%s] close_position hiba (%s): %s", self.cfg.exchange_id, symbol, exc)
            return self._err("CLOSE", symbol, str(exc), side=side_u)

    def update_position_tpsl(
        self,
        symbol: str,
        side: str | None = None,
        tp_pct: float | None = None,
        sl_pct: float | None = None,
    ) -> dict:
        """tp_pct / sl_pct: None = változatlan, sl_pct = 0.0 -> BE, sl_pct < 0 -> profit lock."""
        side_u = side.upper() if side else ""
        if tp_pct is None and sl_pct is None:
            return self._err("TPSL", symbol, "Nincs megadva módosítandó TP vagy SL.", side=side_u)

        try:
            state = self.get_account_state(force=True)
            if not state["ok"]:
                return self._err("TPSL", symbol, state.get("error") or "Számlaállapot nem elérhető.", side=side_u)

            pos = self._find_position(state["positions"], symbol, side=side_u or None)
            if pos is None:
                return self._err("TPSL", symbol, f"Nincs nyitott pozíció: {symbol}", side=side_u)

            pos_side = str(pos.get("side", "")).upper()
            entry = float(pos.get("entry") or 0.0)
            mark = float(pos.get("mark") or entry)
            if entry <= 0:
                return self._err("TPSL", symbol, "Hiányzó entry ár a TP/SL számításhoz.", side=pos_side)

            ex = self.get_exchange()
            ccxt_sym = self._resolve_ccxt_symbol(ex, symbol)

            target_tp = pos.get("tp")
            target_sl = pos.get("sl")
            raw_tp, raw_sl = self.calc_tp_sl_prices(pos_side, entry, tp_pct=tp_pct, sl_pct=sl_pct)

            if tp_pct is not None:
                target_tp = self.round_price(ex, ccxt_sym, raw_tp)
                ok_tp, err_tp = self.validate_tp_against_mark(pos_side, target_tp, mark)
                if not ok_tp:
                    return self._err("TPSL", symbol, err_tp or "Érvénytelen TP.", side=pos_side)

            if sl_pct is not None:
                target_sl = self.round_price(ex, ccxt_sym, raw_sl)
                ok_sl, err_sl = self.validate_sl_against_mark(pos_side, target_sl, mark)
                if not ok_sl:
                    return self._err("TPSL", symbol, err_sl or "Érvénytelen SL.", side=pos_side)

            res = self._apply_position_tpsl(ex, ccxt_sym, pos, target_tp, target_sl)
            final_tp = res.get("tp", target_tp)
            final_sl = res.get("sl", target_sl)
            return self._ok(
                "TPSL",
                symbol,
                f"{pos_side} {symbol} TP/SL frissítve (TP: {final_tp or '—'}, SL: {final_sl or '—'})",
                side=pos_side,
                qty=float(pos.get("qty") or 0.0),
                tp=final_tp,
                sl=final_sl,
            )
        except Exception as exc:
            log.warning("[%s] update_position_tpsl hiba (%s): %s", self.cfg.exchange_id, symbol, exc)
            return self._err("TPSL", symbol, str(exc), side=side_u)

    def set_breakeven(self, symbol: str, side: str | None = None) -> dict:
        return self.update_position_tpsl(symbol, side=side, sl_pct=0.0)
