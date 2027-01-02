# 2027.01.02  12.00 — Bybit BTC/USDT 3m AutoTrade (dry_run, 3x 1/3 TP + BE, bronze.bybit_trades + n8n Telegram)
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
import json
import logging
import math
import os
import threading
import time
import urllib.request
import polars as pl

from crypto_assets.exchange_data import (BYBIT_DATA, ExchangeDataClient, TZ_BUDAPEST, _get_duck_conn, _pg_pl, _sql_lit, fmt_price, is_valid_num, normalize_ohlcv)
from crypto_assets.exchange_strategy import StrategySpec, evaluate_strategies, resolve_strategies

_UID_LOCK = threading.Lock()
_LAST_UID = 0
DEFAULT_NOTIONAL_MAX_DEV_PCT = 0.1


def _next_uid() -> int:
    global _LAST_UID
    with _UID_LOCK:
        candidate = time.time_ns() // 1_000_000
        _LAST_UID = candidate if candidate > _LAST_UID else _LAST_UID + 1
        return _LAST_UID


def _valid_pos_float(val) -> float | None:
    if not is_valid_num(val):
        return None
    f = float(val)
    return f if math.isfinite(f) and f > 0 else None


def _sql_val(val) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "TRUE" if val else "FALSE"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return repr(val) if math.isfinite(val) else "NULL"
    return _sql_lit(val)


def _round_qty(raw_qty: float, step: float, rounding=ROUND_HALF_UP) -> float:
    d_step = Decimal(str(step))
    d_val = Decimal(str(raw_qty))
    return float((d_val / d_step).to_integral_value(rounding=rounding) * d_step)


def _split_three_legs(qty_total: float, step: float) -> tuple[float, float, float]:
    d_step = Decimal(str(step))
    total_steps = int((Decimal(str(qty_total)) / d_step).to_integral_value(rounding=ROUND_DOWN))
    if total_steps < 3:
        if total_steps == 2:
            return float(d_step), float(d_step), 0.0
        return float(total_steps * d_step), 0.0, 0.0
    leg1 = total_steps // 3
    leg2 = total_steps // 3
    leg3 = total_steps - leg1 - leg2
    return float(leg1 * d_step), float(leg2 * d_step), float(leg3 * d_step)


def _calc_div3_qty(price: float, target_notional: float, qty_step: float, max_dev_pct: float = DEFAULT_NOTIONAL_MAX_DEV_PCT) -> tuple[float, float, float, float]:
    """Visszaadja: (qty_total, qty_tp1, qty_tp2, qty_tp3). Ha belefér a tűrésbe, 3 egyenlő 'szép' láb."""
    if price <= 0 or target_notional <= 0 or qty_step <= 0:
        return 0.0, 0.0, 0.0, 0.0

    d_price = Decimal(str(price))
    d_target = Decimal(str(target_notional))
    d_step = Decimal(str(qty_step))
    raw_leg = (d_target / Decimal(3)) / d_price

    # 1) Próbáljuk a legdurvább ("legszebb") nagyságrend-arányos lépésköztől a finomabb felé
    best_leg: Decimal | None = None
    best_err: float | None = None
    chosen_leg: Decimal | None = None

    if raw_leg >= d_step:
        base = Decimal(10) ** raw_leg.adjusted()
        for mult in ("1", "0.5", "0.2", "0.1"):
            unit = base * Decimal(mult)
            if unit < d_step or (unit % d_step) != 0:
                continue
            n = (raw_leg / unit).to_integral_value(rounding=ROUND_HALF_UP)
            if n <= 0:
                continue
            cand_leg = n * unit
            err = abs(float((cand_leg * 3) * d_price - d_target) / float(d_target))

            if best_err is None or err < best_err:
                best_err, best_leg = err, cand_leg
            if err <= max_dev_pct:
                chosen_leg = cand_leg
                break

    if chosen_leg is not None:
        leg_f = float(chosen_leg)
        return float(chosen_leg * 3), leg_f, leg_f, leg_f

    # 2) Fallback: tőzsdei qty_step-re illesztett 3 egyenlő láb (ha nem száll el a notional)
    if float((d_step * 3) * d_price) <= target_notional * (1.0 + max_dev_pct):
        leg_src = best_leg if (best_leg is not None and (best_err or 0.0) <= max_dev_pct * 1.5) else (
            max(1, int((raw_leg / d_step).to_integral_value(rounding=ROUND_HALF_UP))) * d_step)
        leg_f = float(leg_src)
        return float(leg_src * 3), leg_f, leg_f, leg_f

    # 3) Túl nagy a tőzsdei min/step 3 lábhoz -> marad 2 vagy 1 láb (pl. nagy árú coin élesben)
    qty_total = _round_qty(float(d_target / d_price), qty_step)
    q1, q2, q3 = _split_three_legs(qty_total, qty_step)
    return qty_total, q1, q2, q3



def _fmt_qty(val: float, decimals: int = 5) -> str:
    return f"{val:.{decimals}f}".rstrip("0").rstrip(".") or "0"


def _fmt_usd(val: float, signed: bool = False, decimals: int = 3) -> str:
    if signed:
        sign = "+" if val > 0 else ""
        return f"{sign}{val:.{decimals}f} $"
    return f"{val:.{decimals}f} $"


def _env_float(key: str, default: float) -> float:
    raw = os.getenv(key)
    return float(raw.strip()) if raw and raw.strip() else default


def _env_int(key: str, default: int) -> int:
    raw = os.getenv(key)
    return int(raw.strip()) if raw and raw.strip() else default


def _env_bool(key: str, default: bool) -> bool:
    raw = os.getenv(key)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() not in {"0", "false", "no"}


@dataclass(frozen=True)
class AutoTradeConfig:
    exchange: str = "bybit"
    exchange_label: str = "BYBIT"
    symbol: str = "BTC/USDT"
    asset_type: str = "crypto"
    strategy_id: str = "sha50_band_flip"
    pg_candles_table: str = "bronze.bybit_candles"
    pg_trades_table: str = "bronze.bybit_trades"
    idx_prefix: str = "idx_bybit_trades"
    webhook_url: str = "http://n8n:5678/webhook/bybit-alert"
    mode: str = "dry_run"
    enabled: bool = True

    target_notional_usdt: float = 75.0
    notional_max_dev_pct: float = DEFAULT_NOTIONAL_MAX_DEV_PCT   
    leverage: int = 50
    
    qty_step: float = 0.00001
    price_decimals: int = 2
    tp_pcts: tuple[float, float, float] = (0.005, 0.010, 0.015)
    sl_source: str = "sha_candle"  # "sha_candle" (sha_low/sha_high) | "sha_band" (sha_band_bull/bear)
    be_offset_pct: float = 0.0     # 0.0 = pontos entry; ~0.0011 = díjfedezett BE
    min_sl_pct: float = 0.0005
    max_sl_pct: float | None = None
    entry_fee_rate: float = 0.00055
    tp_fee_rate: float = 0.00020   # limit maker
    sl_fee_rate: float = 0.00055   # stop market taker
    max_daily_loss_usdt: float = 5.0
    max_stale_minutes: int = 15
    max_spread_bps: float | None = None  # None -> stratégia alapérték (10 bps)


class AutoTradeEngine:
    def __init__(self, cfg: AutoTradeConfig, data: ExchangeDataClient):
        self.cfg = cfg
        self.data = data
        self.log = logging.getLogger(f"{cfg.exchange}_autotrade_{cfg.symbol.replace('/', '_').lower()}")

        base_spec = resolve_strategies([cfg.strategy_id])[0]
        flt = base_spec.filters
        if cfg.max_spread_bps is not None:
            flt = replace(flt, max_spread_bps=cfg.max_spread_bps)
        if cfg.max_stale_minutes is not None:
            flt = replace(flt, max_stale_minutes=cfg.max_stale_minutes)
        self.spec: StrategySpec = replace(base_spec, filters=flt)

        self._step_lock = threading.Lock()
        self._ddl_lock = threading.Lock()
        self._table_ready = False
        self._qty_decimals = max(0, -Decimal(str(cfg.qty_step)).as_tuple().exponent)

    # --- Postgres / DuckDB ---
    def _pg_exec(self, sql: str) -> None:
        with _get_duck_conn().cursor() as local_conn:
            local_conn.execute(f"CALL postgres_execute('pg', {_sql_lit(sql)});")

    def _ensure_table_ready(self) -> bool:
        if self._table_ready:
            return True
        with self._ddl_lock:
            if self._table_ready:
                return True
            schema_name = self.cfg.pg_trades_table.split(".", 1)[0]
            tbl = self.cfg.pg_trades_table
            idx = self.cfg.idx_prefix
            ddl_stmts = [
                f"CREATE SCHEMA IF NOT EXISTS {schema_name}",
                f"""CREATE TABLE IF NOT EXISTS {tbl} (
                    trade_id           BIGINT PRIMARY KEY,
                    mode               TEXT NOT NULL,
                    status             TEXT NOT NULL,
                    exchange           TEXT NOT NULL,
                    strategy_id        TEXT NOT NULL,
                    symbol             TEXT NOT NULL,
                    side               TEXT NOT NULL,
                    timeframe          TEXT NOT NULL,
                    bar_time           BIGINT NOT NULL,
                    opened_at          TIMESTAMPTZ NOT NULL,
                    closed_at          TIMESTAMPTZ,
                    updated_at_ms      BIGINT NOT NULL,
                    leverage           INTEGER NOT NULL,
                    notional_usdt      DOUBLE PRECISION NOT NULL,
                    qty_total          DOUBLE PRECISION NOT NULL,
                    qty_tp1            DOUBLE PRECISION NOT NULL,
                    qty_tp2            DOUBLE PRECISION NOT NULL,
                    qty_tp3            DOUBLE PRECISION NOT NULL,
                    qty_remaining      DOUBLE PRECISION NOT NULL,
                    entry_price        DOUBLE PRECISION NOT NULL,
                    sl_source          TEXT NOT NULL,
                    sl_initial         DOUBLE PRECISION NOT NULL,
                    sl_current         DOUBLE PRECISION NOT NULL,
                    sl_moved_be        BOOLEAN NOT NULL DEFAULT FALSE,
                    sl_updated_bar     BIGINT NOT NULL,
                    tp1_price          DOUBLE PRECISION NOT NULL,
                    tp2_price          DOUBLE PRECISION NOT NULL,
                    tp3_price          DOUBLE PRECISION NOT NULL,
                    tp1_hit            BOOLEAN NOT NULL DEFAULT FALSE,
                    tp2_hit            BOOLEAN NOT NULL DEFAULT FALSE,
                    tp3_hit            BOOLEAN NOT NULL DEFAULT FALSE,
                    exit_reason        TEXT,
                    exit_notional_sum  DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                    qty_closed         DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                    avg_exit_price     DOUBLE PRECISION,
                    gross_pnl_usdt     DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                    fees_usdt          DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                    net_pnl_usdt       DOUBLE PRECISION NOT NULL DEFAULT 0.0,
                    last_checked_bar   BIGINT NOT NULL,
                    last_price         DOUBLE PRECISION,
                    meta               TEXT
                )""",
                f"CREATE UNIQUE INDEX IF NOT EXISTS {idx}_idem ON {tbl} (strategy_id, symbol, bar_time, mode)",
                f"CREATE UNIQUE INDEX IF NOT EXISTS {idx}_one_open ON {tbl} (symbol, mode) WHERE status = 'OPEN'",
                f"CREATE INDEX IF NOT EXISTS {idx}_status ON {tbl} (status, symbol, opened_at DESC)",
            ]
            try:
                for stmt in ddl_stmts:
                    self._pg_exec(stmt)
                self._table_ready = True
                return True
            except Exception as exc:
                self.log.warning("[TRADES DDL ERROR] %s", exc)
                return False

    def _fetch_open_trade(self) -> dict | None:
        df = _pg_pl(f"""
            SELECT *
            FROM {self.cfg.pg_trades_table}
            WHERE mode = {_sql_lit(self.cfg.mode)}
              AND symbol = {_sql_lit(self.cfg.symbol)}
              AND status = 'OPEN'
            ORDER BY trade_id DESC
            LIMIT 1
        """)
        return df.to_dicts()[0] if df.height > 0 else None

    def _fetch_daily_pnl(self) -> float:
        df = _pg_pl(f"""
            SELECT COALESCE(SUM(net_pnl_usdt), 0.0) AS daily_pnl
            FROM {self.cfg.pg_trades_table}
            WHERE mode = {_sql_lit(self.cfg.mode)}
              AND symbol = {_sql_lit(self.cfg.symbol)}
              AND status = 'CLOSED'
              AND closed_at >= (date_trunc('day', NOW() AT TIME ZONE 'Europe/Budapest') AT TIME ZONE 'Europe/Budapest')
        """)
        return float(df["daily_pnl"][0] or 0.0) if df.height > 0 else 0.0

    def _is_on_cooldown(self, side: str) -> bool:
        df = _pg_pl(f"""
            SELECT side, EXTRACT(EPOCH FROM (NOW() - opened_at)) AS age_sec
            FROM {self.cfg.pg_trades_table}
            WHERE mode = {_sql_lit(self.cfg.mode)}
              AND strategy_id = {_sql_lit(self.spec.id)}
              AND symbol = {_sql_lit(self.cfg.symbol)}
            ORDER BY opened_at DESC
            LIMIT 10
        """)
        if df.height == 0:
            return False
        rows = df.to_dicts()
        for r in rows:
            age = float(r.get("age_sec") or 0.0)
            if r["side"] == side and 0.0 <= age < self.spec.cooldown_sec:
                return True
        latest = rows[0]
        latest_age = float(latest.get("age_sec") or 0.0)
        return latest["side"] != side and 0.0 <= latest_age < self.spec.opposite_cooldown_sec

    def _fetch_candles_df(self) -> pl.DataFrame:
        cm = self.data.cfg.candle_minutes
        min_bars = self.spec.min_bars(cm)
        fetch_hours = max(self.data.cfg.fetch_hours, math.ceil((min_bars * cm) / 60.0) + 1)
        df = _pg_pl(f"""
            SELECT symbol, timestamp, open, high, low, close, volume, bid, ask, turnover24h, max_leverage
            FROM {self.cfg.pg_candles_table}
            WHERE asset_type = {_sql_lit(self.cfg.asset_type)}
              AND symbol = {_sql_lit(self.cfg.symbol)}
              AND timestamp >= NOW() - INTERVAL '{fetch_hours} hours'
            ORDER BY timestamp
        """)
        return normalize_ohlcv(df, extra_float_cols=("max_leverage",)) if df.height > 0 else df

    # --- Webhook (n8n -> Telegram) ---
    def _post_telegram(self, event: str, message: str, extra: dict | None = None) -> tuple[bool, str]:
        if not self.cfg.webhook_url:
            return False, "webhook_url not configured"
        payload = {
            "msg_type": "autotrade",
            "event": event,
            "mode": self.cfg.mode,
            "exchange": self.cfg.exchange,
            "symbol": self.cfg.symbol,
            "timeframe": self.data.cfg.timeframe,
            "message": message,
            **(extra or {}),
        }
        try:
            body = json.dumps(payload).encode("utf-8")
            headers = {"Content-Type": "application/json"}
            secret = os.getenv("ALERT_WEBHOOK_SECRET", "").strip()
            if secret:
                headers["X-Webhook-Secret"] = secret
            req = urllib.request.Request(self.cfg.webhook_url, data=body, headers=headers, method="POST")
            with urllib.request.urlopen(req, timeout=5) as resp:
                return 200 <= resp.status < 300, f"HTTP {resp.status}"
        except Exception as exc:
            self.log.warning("[AUTOTRADE WEBHOOK ERROR] %s: %s", event, exc)
            return False, str(exc)

    # --- Trade lifecycle ---
    def _resolve_sl(self, side: str, entry_px: float, meta: dict) -> tuple[float | None, str]:
        if self.cfg.sl_source == "sha_band":
            key = "sha_band_bull" if side == "LONG" else "sha_band_bear"
        else:
            key = "sha_low" if side == "LONG" else "sha_high"
        raw_sl = _valid_pos_float(meta.get(key))
        if raw_sl is None:
            return None, f"missing_{key}"

        sl_px = round(raw_sl, self.cfg.price_decimals)
        is_long = side == "LONG"
        if (is_long and sl_px >= entry_px) or (not is_long and sl_px <= entry_px):
            return None, f"invalid_sl_side ({sl_px} vs entry {entry_px})"

        sl_dist_pct = abs(entry_px - sl_px) / entry_px
        if sl_dist_pct < self.cfg.min_sl_pct:
            return None, f"sl_too_tight ({sl_dist_pct * 100:.3f}%)"
        if self.cfg.max_sl_pct is not None and sl_dist_pct > self.cfg.max_sl_pct:
            return None, f"sl_too_wide ({sl_dist_pct * 100:.2f}%)"
        return sl_px, key

    def _try_open_trade(self, df_norm: pl.DataFrame) -> dict:
        cm = self.data.cfg.candle_minutes
        if df_norm.height < self.spec.min_bars(cm):
            return {"action": "skip", "reason": "not_enough_bars"}

        signals = evaluate_strategies(df_norm, [self.spec], candle_minutes=cm, last_only=True)
        if not signals:
            return {"action": "none"}

        sig = signals[0]
        side = sig["side"]
        bar_time = int(sig["bar_time"])

        if self.cfg.max_stale_minutes is not None and ((time.time() - bar_time) / 60.0) > self.cfg.max_stale_minutes:
            return {"action": "skip", "reason": "stale_bar"}

        daily_pnl = self._fetch_daily_pnl()
        if daily_pnl <= -abs(self.cfg.max_daily_loss_usdt):
            self.log.warning("[AUTOTRADE SKIP] Daily loss limit reached: %.3f $", daily_pnl)
            return {"action": "skip", "reason": "daily_loss_limit", "daily_pnl": daily_pnl}

        if self._is_on_cooldown(side):
            return {"action": "skip", "reason": "cooldown"}

        latest = df_norm.tail(1).to_dicts()[0]
        is_long = side == "LONG"
        bid = _valid_pos_float(latest.get("bid"))
        ask = _valid_pos_float(latest.get("ask"))
        close_px = float(sig["close"])
        entry_px = (ask if is_long else bid) or close_px
        entry_px = round(entry_px, self.cfg.price_decimals)

        meta = sig.get("meta") or {}
        sl_px, sl_info = self._resolve_sl(side, entry_px, meta)
        if sl_px is None:
            self.log.info("[AUTOTRADE SKIP] %s %s invalid SL: %s", self.cfg.symbol, side, sl_info)
            return {"action": "skip", "reason": sl_info}

        qty_total, qty_tp1, qty_tp2, qty_tp3 = _calc_div3_qty(entry_px, self.cfg.target_notional_usdt, self.cfg.qty_step, self.cfg.notional_max_dev_pct)
        if qty_total <= 0:
            return {"action": "skip", "reason": "qty_zero"}

        max_lev = _valid_pos_float(latest.get("max_leverage"))
        leverage = min(self.cfg.leverage, int(max_lev)) if max_lev and max_lev >= 1 else self.cfg.leverage
        notional_usdt = qty_total * entry_px
        entry_fee = notional_usdt * self.cfg.entry_fee_rate

        tp_mult = 1.0 if is_long else -1.0
        tp1_px, tp2_px, tp3_px = (
            round(entry_px * (1.0 + tp_mult * pct), self.cfg.price_decimals)
            for pct in self.cfg.tp_pcts
        )

        trade_id = _next_uid()
        meta_json = json.dumps({**meta, "sl_key": sl_info, "spread_bps": sig.get("spread_bps"), "vol_ratio": sig.get("vol_ratio")}, ensure_ascii=False)
        cols = [
            "trade_id", "mode", "status", "exchange", "strategy_id", "symbol", "side", "timeframe",
            "bar_time", "opened_at", "updated_at_ms", "leverage", "notional_usdt",
            "qty_total", "qty_tp1", "qty_tp2", "qty_tp3", "qty_remaining",
            "entry_price", "sl_source", "sl_initial", "sl_current", "sl_moved_be", "sl_updated_bar",
            "tp1_price", "tp2_price", "tp3_price", "tp1_hit", "tp2_hit", "tp3_hit",
            "exit_notional_sum", "qty_closed", "gross_pnl_usdt", "fees_usdt", "net_pnl_usdt",
            "last_checked_bar", "last_price", "meta",
        ]
        vals = [
            trade_id, self.cfg.mode, "OPEN", self.cfg.exchange, self.spec.id, self.cfg.symbol, side, self.data.cfg.timeframe,
            bar_time, "NOW_TS", trade_id, leverage, notional_usdt,
            qty_total, qty_tp1, qty_tp2, qty_tp3, qty_total,
            entry_px, self.cfg.sl_source, sl_px, sl_px, False, bar_time,
            tp1_px, tp2_px, tp3_px, False, False, False,
            0.0, 0.0, 0.0, entry_fee, -entry_fee,
            bar_time, entry_px, meta_json,
        ]
        vals_sql = ", ".join("NOW()" if v == "NOW_TS" else _sql_val(v) for v in vals)
        self._pg_exec(
            f"INSERT INTO {self.cfg.pg_trades_table} ({', '.join(cols)}) VALUES ({vals_sql}) ON CONFLICT DO NOTHING"
        )

        # Ellenőrizzük, hogy ez a worker szúrta-e be (dupla Telegram ellen)
        chk = _pg_pl(f"SELECT trade_id FROM {self.cfg.pg_trades_table} WHERE trade_id = {trade_id}")
        if chk.height == 0:
            return {"action": "skip", "reason": "conflict_already_exists"}

        sl_pct = abs(entry_px - sl_px) / entry_px * 100.0
        now_cet = datetime.now(TZ_BUDAPEST).strftime("%Y-%m-%d %H:%M:%S")
        icon = "🟢" if is_long else "🔴"
        msg = (
            f"🤖 [DRY] {self.cfg.exchange_label} {self.data.cfg.timeframe} OPEN {icon} {side} | {self.cfg.symbol}\n"
            f"Entry: {fmt_price(entry_px)} | Size: {_fmt_qty(qty_total, self._qty_decimals)} (~${notional_usdt:.2f}, {leverage}x)\n"
            f"SL ({sl_info}): {fmt_price(sl_px)} (-{sl_pct:.2f}%)\n"
            f"TP1: {fmt_price(tp1_px)} (+{self.cfg.tp_pcts[0]*100:.1f}%) | "
            f"TP2: {fmt_price(tp2_px)} (+{self.cfg.tp_pcts[1]*100:.1f}%) | "
            f"TP3: {fmt_price(tp3_px)} (+{self.cfg.tp_pcts[2]*100:.1f}%)\n"
            f"Est. Open Fee: {_fmt_usd(-entry_fee)} | Time (CET): {now_cet}"
        )
        ok, info = self._post_telegram("AUTO_OPEN", msg, {"trade_id": trade_id, "side": side, "entry_price": entry_px, "sl": sl_px})
        self.log.info("[AUTOTRADE OPEN] %s %s @ %s qty=%s sl=%s n8n=%s", self.cfg.symbol, side, entry_px, qty_total, sl_px, info)
        return {"action": "opened", "trade_id": trade_id, "side": side, "entry_price": entry_px, "sl": sl_px, "webhook_ok": ok}

    def _manage_open_trade(self, trade: dict, df_norm: pl.DataFrame) -> dict:
        open_bar_time = int(trade["bar_time"])
        last_checked_bar = int(trade["last_checked_bar"])
        sl_updated_bar = int(trade["sl_updated_bar"])
        is_long = trade["side"] == "LONG"
        entry_px = float(trade["entry_price"])
        sl_current = float(trade["sl_current"])
        sl_moved_be = bool(trade["sl_moved_be"])
        tp_prices = [float(trade["tp1_price"]), float(trade["tp2_price"]), float(trade["tp3_price"])]
        tp_qtys = [float(trade["qty_tp1"]), float(trade["qty_tp2"]), float(trade["qty_tp3"])]
        tp_hits = [bool(trade["tp1_hit"]), bool(trade["tp2_hit"]), bool(trade["tp3_hit"])]

        qty_remaining = float(trade["qty_remaining"])
        qty_closed = float(trade["qty_closed"])
        exit_notional_sum = float(trade["exit_notional_sum"])
        gross_pnl = float(trade["gross_pnl_usdt"])
        fees_usdt = float(trade["fees_usdt"])
        status = "OPEN"
        exit_reason: str | None = None
        last_price = _valid_pos_float(trade.get("last_price"))
        events: list[tuple[str, str]] = []
        closed_now = False

        def _close_leg(req_qty: float, exit_px: float, fee_rate: float) -> tuple[float, float]:
            nonlocal qty_remaining, qty_closed, exit_notional_sum, gross_pnl, fees_usdt
            leg_qty = min(req_qty, qty_remaining)
            if leg_qty <= 0:
                return 0.0, 0.0
            leg_gross = ((exit_px - entry_px) if is_long else (entry_px - exit_px)) * leg_qty
            leg_fee = exit_px * leg_qty * fee_rate
            gross_pnl += leg_gross
            fees_usdt += leg_fee
            qty_closed = _round_qty(qty_closed + leg_qty, self.cfg.qty_step)
            exit_notional_sum += exit_px * leg_qty
            qty_remaining = _round_qty(max(0.0, qty_remaining - leg_qty), self.cfg.qty_step)
            if qty_remaining < self.cfg.qty_step:
                qty_remaining = 0.0
            return leg_gross - leg_fee, leg_fee

        def _avg_exit() -> float | None:
            return round(exit_notional_sum / qty_closed, self.cfg.price_decimals) if qty_closed > 0 else None

        def _trigger_sl(exit_px: float) -> None:
            nonlocal status, exit_reason, closed_now
            _close_leg(qty_remaining, exit_px, self.cfg.sl_fee_rate)
            status = "CLOSED"
            exit_reason = "BE" if sl_moved_be else "SL"
            closed_now = True
            icon = "⚖️" if sl_moved_be else "🛑"
            net_pnl = gross_pnl - fees_usdt
            events.append((
                f"AUTO_{exit_reason}",
                f"{icon} [DRY] {self.cfg.exchange_label} {self.data.cfg.timeframe} CLOSED ({exit_reason}) | {self.cfg.symbol} {trade['side']}\n"
                f"Exit: {fmt_price(exit_px)} | Avg Exit: {fmt_price(_avg_exit())}\n"
                f"Net PnL: {_fmt_usd(net_pnl, signed=True)} (Gross: {_fmt_usd(gross_pnl, signed=True)} | Fees: {_fmt_usd(-fees_usdt)})",
            ))

        def _trigger_tp(idx: int, bar_ts: int) -> None:
            nonlocal sl_current, sl_moved_be, sl_updated_bar, status, exit_reason, closed_now
            tp_num = idx + 1
            tp_px = tp_prices[idx]
            target_qty = qty_remaining if tp_num == 3 else tp_qtys[idx]
            leg_net, _ = _close_leg(target_qty, tp_px, self.cfg.tp_fee_rate)
            tp_hits[idx] = True

            if tp_num == 1 and qty_remaining > 0 and not sl_moved_be:
                be_mult = 1.0 + self.cfg.be_offset_pct if is_long else 1.0 - self.cfg.be_offset_pct
                sl_current = round(entry_px * be_mult, self.cfg.price_decimals)
                sl_moved_be = True
                sl_updated_bar = bar_ts

            if qty_remaining <= 0 or tp_num == 3:
                status = "CLOSED"
                exit_reason = f"TP{tp_num}"
                closed_now = True
                net_pnl = gross_pnl - fees_usdt
                events.append((
                    f"AUTO_TP{tp_num}",
                    f"✅ [DRY] {self.cfg.exchange_label} {self.data.cfg.timeframe} CLOSED ({exit_reason}) | {self.cfg.symbol} {trade['side']}\n"
                    f"Exit: {fmt_price(tp_px)} | Avg Exit: {fmt_price(_avg_exit())}\n"
                    f"Net PnL: {_fmt_usd(net_pnl, signed=True)} (Gross: {_fmt_usd(gross_pnl, signed=True)} | Fees: {_fmt_usd(-fees_usdt)})",
                ))
            else:
                be_line = f"\nSL moved -> BE: {fmt_price(sl_current)}" if tp_num == 1 else ""
                events.append((
                    f"AUTO_TP{tp_num}",
                    f"🎯 [DRY] {self.cfg.exchange_label} {self.data.cfg.timeframe} TP{tp_num} (+{self.cfg.tp_pcts[idx]*100:.1f}%) | {self.cfg.symbol} {trade['side']}\n"
                    f"Closed: {_fmt_qty(target_qty, self._qty_decimals)} @ {fmt_price(tp_px)} | Rem: {_fmt_qty(qty_remaining, self._qty_decimals)}"
                    f"{be_line}\n"
                    f"Leg PnL: {_fmt_usd(leg_net, signed=True)} | Cumul. Fees: {_fmt_usd(-fees_usdt)}",
                ))

        # 1) Belépési gyertya UTÁNI gyertyák high/low ellenőrzése időrendben
        check_from = max(open_bar_time + 1, last_checked_bar)
        after_bars = df_norm.filter(pl.col("time") >= check_from)
        for r in after_bars.to_dicts():
            if status != "OPEN":
                break
            bar_ts = int(r["time"])
            b_high = float(r["high"])
            b_low = float(r["low"])

            # Konzervatív sorrend: SL ellenőrzés TP előtt (BE után csak következő gyertyán OHLC ellen)
            can_check_sl_ohlc = (not sl_moved_be) or (bar_ts > sl_updated_bar)
            if can_check_sl_ohlc and ((is_long and b_low <= sl_current) or (not is_long and b_high >= sl_current)):
                _trigger_sl(sl_current)
                last_checked_bar = max(last_checked_bar, bar_ts)
                break

            for idx in range(3):
                if status != "OPEN" or tp_hits[idx]:
                    continue
                if idx > 0 and not tp_hits[idx - 1]:
                    break
                hit = (b_high >= tp_prices[idx]) if is_long else (b_low <= tp_prices[idx])
                if hit:
                    _trigger_tp(idx, bar_ts)
            last_checked_bar = max(last_checked_bar, bar_ts)

        # 2) Élő tick (bid LONG-hoz / ask SHORT-hoz / close fallback) — belépési gyertyán is fut
        latest = df_norm.tail(1).to_dicts()[0]
        latest_bar_ts = int(latest["time"])
        bid = _valid_pos_float(latest.get("bid"))
        ask = _valid_pos_float(latest.get("ask"))
        live_px = (bid if is_long else ask) or float(latest["close"])
        last_price = round(live_px, self.cfg.price_decimals)

        if status == "OPEN":
            if (is_long and live_px <= sl_current) or (not is_long and live_px >= sl_current):
                _trigger_sl(last_price)
            else:
                for idx in range(3):
                    if status != "OPEN" or tp_hits[idx]:
                        continue
                    if idx > 0 and not tp_hits[idx - 1]:
                        break
                    hit = (live_px >= tp_prices[idx]) if is_long else (live_px <= tp_prices[idx])
                    if hit:
                        _trigger_tp(idx, latest_bar_ts)

        prev_upd = int(trade["updated_at_ms"])
        new_upd = max(_next_uid(), prev_upd + 1)
        net_pnl = gross_pnl - fees_usdt
        closed_sql = "NOW()" if closed_now else "closed_at"

        self._pg_exec(f"""
            UPDATE {self.cfg.pg_trades_table}
            SET status = {_sql_val(status)},
                updated_at_ms = {new_upd},
                closed_at = {closed_sql},
                qty_remaining = {_sql_val(qty_remaining)},
                sl_current = {_sql_val(sl_current)},
                sl_moved_be = {_sql_val(sl_moved_be)},
                sl_updated_bar = {sl_updated_bar},
                tp1_hit = {_sql_val(tp_hits[0])},
                tp2_hit = {_sql_val(tp_hits[1])},
                tp3_hit = {_sql_val(tp_hits[2])},
                exit_reason = {_sql_val(exit_reason)},
                exit_notional_sum = {_sql_val(exit_notional_sum)},
                qty_closed = {_sql_val(qty_closed)},
                avg_exit_price = {_sql_val(_avg_exit())},
                gross_pnl_usdt = {_sql_val(gross_pnl)},
                fees_usdt = {_sql_val(fees_usdt)},
                net_pnl_usdt = {_sql_val(net_pnl)},
                last_checked_bar = {last_checked_bar},
                last_price = {_sql_val(last_price)}
            WHERE trade_id = {int(trade["trade_id"])}
              AND status = 'OPEN'
              AND updated_at_ms = {prev_upd}
        """)

        if events:
            chk = _pg_pl(f"SELECT updated_at_ms FROM {self.cfg.pg_trades_table} WHERE trade_id = {int(trade['trade_id'])}")
            if chk.height > 0 and int(chk["updated_at_ms"][0]) == new_upd:
                for ev_name, ev_msg in events:
                    self._post_telegram(ev_name, ev_msg, {"trade_id": int(trade["trade_id"]), "status": status, "net_pnl_usdt": round(net_pnl, 4)})
                    self.log.info("[AUTOTRADE %s] %s net=%.4f $", ev_name, self.cfg.symbol, net_pnl)

        return {"action": "managed", "trade_id": int(trade["trade_id"]), "status": status, "events": [e[0] for e in events]}

    def step(self) -> dict:
        if not self.cfg.enabled:
            return {"ok": True, "skipped": "disabled"}
        if self.cfg.mode != "dry_run":
            return {"ok": False, "skipped": f"unsupported_mode:{self.cfg.mode}"}
        if not self._step_lock.acquire(blocking=False):
            return {"ok": True, "skipped": "busy"}

        try:
            if not self._ensure_table_ready():
                return {"ok": False, "error": "db_not_ready"}
            df_norm = self._fetch_candles_df()
            if df_norm.height == 0:
                return {"ok": True, "skipped": "no_candles"}

            open_trade = self._fetch_open_trade()
            if open_trade is not None:
                return {"ok": True, **self._manage_open_trade(open_trade, df_norm)}
            return {"ok": True, **self._try_open_trade(df_norm)}
        except Exception as exc:
            self.log.exception("[AUTOTRADE STEP ERROR] %s", self.cfg.symbol)
            return {"ok": False, "error": str(exc)}
        finally:
            self._step_lock.release()


def _make_bybit_engine(symbol: str, tag: str, qty_step: float,  price_decimals: int = 2, default_notional: float = 75.0) -> AutoTradeEngine:
    prefix = f"BYBIT_AUTOTRADE_{tag}"
    return AutoTradeEngine(
        AutoTradeConfig(
            symbol=symbol,
            qty_step=qty_step,
            price_decimals=price_decimals,
            mode=os.getenv("BYBIT_AUTOTRADE_MODE", "dry_run").strip().lower(),
            enabled=_env_bool(f"{prefix}_ENABLED", _env_bool("BYBIT_AUTOTRADE_ENABLED", True)),
            target_notional_usdt=_env_float(f"{prefix}_NOTIONAL", _env_float("BYBIT_AUTOTRADE_NOTIONAL", default_notional)),
            notional_max_dev_pct=_env_float("BYBIT_AUTOTRADE_MAX_DEV_PCT", DEFAULT_NOTIONAL_MAX_DEV_PCT),         
            leverage=_env_int(f"{prefix}_LEVERAGE", _env_int("BYBIT_AUTOTRADE_LEVERAGE", 50)),
            sl_source=(os.getenv(f"{prefix}_SL_SOURCE", "").strip() or os.getenv("BYBIT_AUTOTRADE_SL_SOURCE", "sha_candle").strip()),
            be_offset_pct=_env_float(f"{prefix}_BE_OFFSET_PCT", _env_float("BYBIT_AUTOTRADE_BE_OFFSET_PCT", 0.0)),
            max_daily_loss_usdt=_env_float(f"{prefix}_MAX_DAILY_LOSS", _env_float("BYBIT_AUTOTRADE_MAX_DAILY_LOSS", 5.0)),
            webhook_url=os.getenv("BYBIT_AUTOTRADE_WEBHOOK_URL", os.getenv("BYBIT_CRYPTO_N8N_ALERT_WEBHOOK_URL", "http://n8n:5678/webhook/bybit-alert")),
        ), BYBIT_DATA,
    )

BYBIT_BTC_AUTOTRADE = _make_bybit_engine("BTC/USDT", "BTC", qty_step=0.00001, price_decimals=2)
BYBIT_ETH_AUTOTRADE = _make_bybit_engine("ETH/USDT", "ETH", qty_step=0.0001, price_decimals=2)
