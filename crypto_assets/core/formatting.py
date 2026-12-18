# 2026.12.18 — Shared Formatting, Parsing & Position Math Helpers
from __future__ import annotations

import math
from zoneinfo import ZoneInfo

TZ_BUDAPEST = ZoneInfo("Europe/Budapest")
BE_TOLERANCE = 1e-4


def is_valid_num(val) -> bool:
    if val is None or isinstance(val, bool):
        return False
    try:
        return math.isfinite(float(val))
    except (TypeError, ValueError):
        return False


def fmt_price(val: float | None) -> str:
    if not is_valid_num(val):
        return "—"
    v = float(val)
    av = abs(v)
    if av == 0:
        return "0"
    if av >= 1000:
        return f"{v:,.2f}"
    if av >= 1:
        return f"{v:.4f}"
    if av >= 0.01:
        return f"{v:.6f}"
    return f"{v:.8f}".rstrip("0").rstrip(".")


def fmt_vol(val: float | None) -> str:
    if not is_valid_num(val) or float(val) <= 0:
        return "—"
    v = float(val)
    if v >= 1_000_000_000:
        return f"${v / 1_000_000_000:.2f}B"
    if v >= 1_000_000:
        return f"${v / 1_000_000:.1f}M"
    return f"${v / 1_000:.0f}K"


def fmt_usdt(val: float | None, signed: bool = False, unit: str = "$") -> str:
    if not is_valid_num(val):
        return "—"
    v = float(val)
    sign = "+" if signed and v > 0 else ""
    return f"{sign}{v:,.2f} {unit}"


def fmt_spread(val: float | None) -> str:
    if not is_valid_num(val):
        return "—"
    return f"{float(val):.1f} bps"


def fmt_pct(val: float | None) -> tuple[str, str]:
    if not is_valid_num(val):
        return "—", "text-secondary"
    v = float(val)
    sign = "+" if v > 0 else ""
    color = "text-success" if v > 0 else ("text-danger" if v < 0 else "text-secondary")
    return f"{sign}{v:.1f}%", color


def fmt_fee(val: float | None, unit: str = "$") -> str:
    if not is_valid_num(val):
        return "—"
    v = float(val)
    if abs(v) < 1e-6:
        return f"0.00 {unit}"
    sign = "+" if v > 0 else ""
    return f"{sign}{v:.3f} {unit}"


def fmt_funding(val: float | None) -> tuple[str, str]:
    if not is_valid_num(val):
        return "—", "text-secondary"
    pct = float(val) * 100.0
    sign = "+" if pct > 0 else ""
    cls = "text-warning" if abs(pct) >= 0.03 else ("text-success" if pct < 0 else "text-light")
    return f"{sign}{pct:.4f}%", cls


def fmt_exec_fee(fee_cost: float | None, unit: str = "USDT") -> str:
    if not is_valid_num(fee_cost) or abs(float(fee_cost)) < 1e-8:
        return ""
    fee_pnl = -float(fee_cost)
    sign = "+" if fee_pnl > 0 else ""
    decimals = 4 if abs(fee_pnl) < 0.01 else 3
    return f" | Fee: {sign}{fee_pnl:.{decimals}f} {unit}"


def calc_pos_margin(p: dict) -> float:
    for key in ("initial_margin", "margin", "used_margin"):
        val = p.get(key)
        if is_valid_num(val) and float(val) > 0:
            return float(val)
    notional = float(p.get("notional") or 0.0)
    leverage = float(p.get("leverage") or 0.0)
    return (notional / leverage) if (notional > 0 and leverage > 0) else 0.0


def calc_active_tpsl_pct(pos: dict | None) -> tuple[float | None, int | None]:
    """Aktív SL% (0.5 step; <= 0 = BE/profit) és TP% (1 step) visszaszámolása entry árból."""
    if not isinstance(pos, dict):
        return None, None

    entry = float(pos.get("entry") or 0.0)
    if entry <= 0:
        return None, None

    side = str(pos.get("side") or "").upper()
    if side not in {"LONG", "SHORT"}:
        return None, None

    sl = pos.get("sl")
    tp = pos.get("tp")

    sl_pct = None
    if is_valid_num(sl) and float(sl) > 0:
        sl_f = float(sl)
        raw_sl = ((entry - sl_f) / entry * 100.0) if side == "LONG" else ((sl_f - entry) / entry * 100.0)
        sl_pct = round(raw_sl * 2.0) / 2.0
        if sl_pct == 0:
            sl_pct = 0.0

    tp_pct = None
    if is_valid_num(tp) and float(tp) > 0:
        tp_f = float(tp)
        raw_tp = ((tp_f - entry) / entry * 100.0) if side == "LONG" else ((entry - tp_f) / entry * 100.0)
        if raw_tp > 0:
            tp_pct = max(1, int(round(raw_tp)))

    return sl_pct, tp_pct


def is_sl_be(sl_val, entry_px, side: str) -> bool:
    """Break-Even vagy profitba húzott SL ellenőrzése (megegyezik az lwc_charts.js logikával)."""
    if not is_valid_num(sl_val) or not is_valid_num(entry_px):
        return False
    sl_f = float(sl_val)
    entry_f = float(entry_px)
    if sl_f <= 0 or entry_f <= 0:
        return False
    side_u = str(side or "").upper()
    if side_u == "LONG":
        return sl_f >= entry_f * (1.0 - BE_TOLERANCE)
    if side_u == "SHORT":
        return sl_f <= entry_f * (1.0 + BE_TOLERANCE)
    return False


def parse_qty_input(raw_val) -> float:
    s = str(raw_val or "").replace(",", ".").strip()
    try:
        qty = float(s)
    except ValueError:
        return 0.0
    return qty if math.isfinite(qty) and qty > 0 else 0.0


def parse_pct_input(raw_val, default_pct: float = 0.01, allow_negative: bool = False) -> float:
    if raw_val in (None, ""):
        return 0.0
    try:
        val = float(str(raw_val).replace(",", ".").strip())
    except (TypeError, ValueError):
        return default_pct
    if not math.isfinite(val):
        return default_pct
    return (val if allow_negative else max(0.0, val)) / 100.0


def pick_default_leverage(
    max_lev,
    leverage_values: tuple[int, ...] = (5, 10, 15, 20, 25, 50, 75, 100),
    cap: int = 50,
    fallback: int = 20,
) -> int:
    if not is_valid_num(max_lev) or float(max_lev) <= 0:
        return fallback
    limit = min(cap, int(max_lev))
    valid = [v for v in leverage_values if v <= limit]
    return valid[-1] if valid else leverage_values[0]
