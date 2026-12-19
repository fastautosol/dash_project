# 2026.12.19 — Unified SHA50 Breakout Alert Engine & N8N Webhook Dispatcher (Bybit & MEXC)
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import logging
import math
import os
import threading
import time
import urllib.request

import polars as pl

from crypto_assets.exchange_data import (
    BYBIT_DATA,
    ExchangeDataClient,
    MEXC_DATA,
    TZ_BUDAPEST,
    _get_duck_conn,
    _pg_pl,
    _safe_symbols,
    _sql_lit,
    add_smoothed_ha,
    duck_conn,
    fmt_price,
    fmt_vol,
)

ALERT_SCHEMA: dict[str, pl.DataType] = {
    "uid":          pl.Int64,
    "created_at":   pl.Datetime("us", "UTC"),
    "event":        pl.Utf8,
    "symbol":       pl.Utf8,
    "side":         pl.Utf8,
    "timeframe":    pl.Utf8,
    "bar_time":     pl.Int64,
    "time_cet":     pl.Utf8,
    "close":        pl.Float64,
    "sha_level":    pl.Float64,
    "buffer":       pl.Float64,
    "atr14":        pl.Float64,
    "vol_ratio":    pl.Float64,
    "spread_bps":   pl.Float64,
    "turnover24h":  pl.Float64,
    "webhook_ok":   pl.Boolean,
    "webhook_info": pl.Utf8,
    "message":      pl.Utf8,
}


def _finite(*vals) -> bool:
    return all(v is not None and math.isfinite(float(v)) for v in vals)


@dataclass(frozen=True)
class AlertConfig:
    exchange: str
    exchange_label: str
    env_prefix: str
    default_webhook_url: str
    pg_candles_table: str
    pg_alerts_table: str
    duck_dst_table: str
    idx_prefix: str


class AlertEngine:
    def __init__(self, cfg: AlertConfig, data: ExchangeDataClient):
        self.cfg = cfg
        self.data = data
        self.log = logging.getLogger(f"{cfg.exchange}_alert")

        p = cfg.env_prefix
        self.webhook_env_key = f"{p}N8N_ALERT_WEBHOOK_URL"
        self.webhook_url = os.getenv(self.webhook_env_key, cfg.default_webhook_url)

        self.min_buffer_pct = float(os.getenv(f"{p}ALERT_MIN_BUFFER_PCT", "0.0030"))
        self.atr_mult = float(os.getenv(f"{p}ALERT_ATR_MULT", "0.75"))
        self.min_vol_ratio = float(os.getenv(f"{p}ALERT_MIN_VOL_RATIO", "2.5"))
        self.min_vol_ratio_4h = float(os.getenv(f"{p}ALERT_MIN_VOL_RATIO_4H", "2.0"))
        self.max_spread_bps = float(os.getenv(f"{p}ALERT_MAX_SPREAD_BPS", "10.0"))
        self.min_turnover_24h = float(os.getenv(f"{p}ALERT_MIN_TURNOVER_24H", "1500000"))

        self.min_body_atr = float(os.getenv(f"{p}ALERT_MIN_BODY_ATR", "0.85"))
        self.min_body_ratio = float(os.getenv(f"{p}ALERT_MIN_BODY_RATIO", "0.55"))
        self.min_clv = float(os.getenv(f"{p}ALERT_MIN_CLV", "0.70"))
        self.clean_lookback = int(os.getenv(f"{p}ALERT_CLEAN_LOOKBACK", "4"))
        self.require_ema50 = os.getenv(f"{p}ALERT_REQUIRE_EMA50", "1").strip().lower() not in {"0", "false", "no"}

        self.cooldown_sec = int(os.getenv(f"{p}ALERT_COOLDOWN_SEC", "1800"))
        self.opposite_cooldown_sec = int(os.getenv(f"{p}ALERT_OPPOSITE_COOLDOWN_SEC", "900"))
        self.recent_hours = int(os.getenv(f"{p}ALERT_RECENT_HOURS", "3"))

        self._lock = threading.Lock()
        self._sent_state: dict[tuple[str, str], dict] = {}
        self._last_symbol_alert: dict[str, dict] = {}
        self._recent_alerts: list[dict] = []
        self._hydrated = False

    # --- Persistence ---
    def _hydrate_alerts_once(self) -> None:
        with self._lock:
            if self._hydrated:
                return
            self._hydrated = True

        try:
            df_hist = _pg_pl(f"""
                SELECT uid, event, symbol, side, timeframe, bar_time, time_cet, close, sha_level, buffer, atr14,
                       vol_ratio, spread_bps, turnover24h, webhook_ok, webhook_info, message,
                       EXTRACT(EPOCH FROM (NOW() - created_at)) AS age_sec
                FROM {self.cfg.pg_alerts_table}
                ORDER BY uid DESC
                LIMIT 50""")

            if df_hist.height == 0:
                return

            now_mono = time.monotonic()
            rows = df_hist.to_dicts()
            with self._lock:
                if not self._recent_alerts:
                    for r in rows:
                        self._recent_alerts.append({k: v for k, v in r.items() if k != "age_sec"})
                max_cd = max(self.cooldown_sec, self.opposite_cooldown_sec)
                for r in reversed(rows):
                    age = float(r.get("age_sec") or 0.0)
                    if 0.0 <= age < max_cd:
                        sent_mono = now_mono - age
                        if age < self.cooldown_sec:
                            key = (r["symbol"], r["side"])
                            if key not in self._sent_state:
                                self._sent_state[key] = {"bar_time": int(r["bar_time"]), "sent_mono": sent_mono}
                        self._last_symbol_alert[r["symbol"]] = {
                            "side": r["side"],
                            "bar_time": int(r["bar_time"]),
                            "sent_mono": sent_mono,
                        }
        except Exception:
            # A tábla az első riasztás mentésekor jön létre automatikusan
            pass

    def _save_alerts_to_pg(self, alerts: list[dict]) -> None:
        if not alerts:
            return

        cols = list(ALERT_SCHEMA.keys())
        cols_sql = ", ".join(cols)
        df_alerts = (
            pl.DataFrame(alerts)
            .with_columns(pl.lit(datetime.now(UTC)).cast(pl.Datetime("us", "UTC")).alias("created_at"))
            .select(cols)
            .cast(ALERT_SCHEMA)
        )

        try:
            with _get_duck_conn().cursor() as local_conn:
                local_conn.execute("CREATE SCHEMA IF NOT EXISTS pg.bronze;")
                local_conn.execute(f"CREATE TABLE IF NOT EXISTS {self.cfg.duck_dst_table} AS SELECT {cols_sql} FROM df_alerts LIMIT 0;")
                local_conn.execute(f"CREATE INDEX IF NOT EXISTS {self.cfg.idx_prefix}_created_at ON {self.cfg.duck_dst_table} (created_at DESC);")
                local_conn.execute(f"CREATE INDEX IF NOT EXISTS {self.cfg.idx_prefix}_symbol ON {self.cfg.duck_dst_table} (symbol, created_at DESC);")
                local_conn.execute(f"INSERT INTO {self.cfg.duck_dst_table} ({cols_sql}) SELECT {cols_sql} FROM df_alerts;")
                local_conn.execute(f"DELETE FROM {self.cfg.duck_dst_table} WHERE created_at < NOW() - INTERVAL '30 days';")
        except Exception as exc:
            self.log.warning("[ALERTS SAVE ERROR] %s", exc)

    # --- Webhook & UI helpers ---
    def _post_n8n_webhook(self, payload: dict) -> tuple[bool, str]:
        if not self.webhook_url:
            return False, f"{self.webhook_env_key} not configured"
        try:
            body = json.dumps(payload).encode("utf-8")
            req = urllib.request.Request(
                self.webhook_url,
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                return 200 <= resp.status < 300, f"HTTP {resp.status}"
        except Exception as exc:
            self.log.warning("[N8N WEBHOOK ERROR] %s: %s", payload.get("symbol"), exc)
            return False, str(exc)

    def get_recent_alerts(self, since_uid: int = 0) -> list[dict]:
        """Return in-memory alerts newer than since_uid for Dash UI Toast notifications."""
        self._hydrate_alerts_once()
        with self._lock:
            return [a for a in self._recent_alerts if int(a.get("uid", 0)) > int(since_uid)]

    def get_recent_alert_symbols(self, limit: int = 12, lookback_hours: int | None = None) -> list[str]:
        """Return distinct recently alerted symbols ordered by latest alert."""
        self._hydrate_alerts_once()
        lim = max(1, min(100, int(limit or 12)))
        hrs = max(1, int(lookback_hours if lookback_hours is not None else self.recent_hours))

        try:
            df = _pg_pl(
                f"SELECT symbol FROM {self.cfg.pg_alerts_table} "
                f"WHERE created_at >= NOW() - INTERVAL '{hrs} hours' "
                f"GROUP BY symbol ORDER BY MAX(uid) DESC LIMIT {lim}"
            )
            return [s for s in df["symbol"].to_list() if s] if df.height > 0 else []
        except Exception:
            with self._lock:
                seen: list[str] = []
                for a in self._recent_alerts:
                    sym = a.get("symbol")
                    if sym and sym not in seen:
                        seen.append(sym)
                        if len(seen) >= lim:
                            break
                return seen

    # --- Signal evaluation ---
    def _evaluate_symbol_impulse(self, rows: list[dict], lookback: int) -> dict | None:
        if len(rows) < 2:
            return None

        prev_row, curr_row = rows[-2], rows[-1]
        prior_rows = rows[-(lookback + 1):-1] if lookback > 0 else []

        c_open = curr_row.get("open")
        c_high = curr_row.get("high")
        c_low = curr_row.get("low")
        c_close = curr_row.get("close")
        p_close = prev_row.get("close")
        c_upper = curr_row.get("upper_band")
        p_upper = prev_row.get("upper_band")
        c_lower = curr_row.get("lower_band")
        p_lower = prev_row.get("lower_band")
        c_ema50 = curr_row.get("ema50")
        atr_val = curr_row.get("atr14")
        vol_ratio = curr_row.get("vol_ratio")
        vol_ratio4h = curr_row.get("vol_ratio_4h")
        spread_bps = curr_row.get("spread_bps")
        turnover24h = curr_row.get("turnover24h")

        if not _finite(
            c_open, c_high, c_low, c_close, p_close,
            c_upper, p_upper, c_lower, p_lower, c_ema50,
            atr_val, vol_ratio, vol_ratio4h, spread_bps, turnover24h,
        ):
            return None

        if float(turnover24h) < self.min_turnover_24h:
            return None
        if not (0.0 <= float(spread_bps) <= self.max_spread_bps):
            return None
        if float(vol_ratio) < self.min_vol_ratio or float(vol_ratio4h) < self.min_vol_ratio_4h:
            return None

        atr_f = float(atr_val)
        bar_range = float(c_high) - float(c_low)
        if atr_f <= 0.0 or bar_range <= 0.0:
            return None

        bar_body = abs(float(c_close) - float(c_open))
        body_atr = bar_body / atr_f
        body_ratio = bar_body / bar_range
        if body_atr < self.min_body_atr or body_ratio < self.min_body_ratio:
            return None

        clv = (float(c_close) - float(c_low)) / bar_range

        side: str | None = None
        sha_ref = 0.0
        if (
            float(c_close) > float(c_open)
            and clv >= self.min_clv
            and float(c_close) > float(c_upper)
            and float(p_close) <= float(p_upper)
            and (not self.require_ema50 or float(c_close) > float(c_ema50))
            and not any(
                _finite(r.get("close"), r.get("upper_band")) and float(r["close"]) > float(r["upper_band"])
                for r in prior_rows
            )
        ):
            side = "LONG"
            sha_ref = float(curr_row["sha_top"])
        elif (
            float(c_close) < float(c_open)
            and (1.0 - clv) >= self.min_clv
            and float(c_close) < float(c_lower)
            and float(p_close) >= float(p_lower)
            and (not self.require_ema50 or float(c_close) < float(c_ema50))
            and not any(
                _finite(r.get("close"), r.get("lower_band")) and float(r["close"]) < float(r["lower_band"])
                for r in prior_rows
            )
        ):
            side = "SHORT"
            sha_ref = float(curr_row["sha_bottom"])

        if not side:
            return None

        return {
            "side": side,
            "bar_time": int(curr_row["time"]),
            "close": float(c_close),
            "sha_ref": sha_ref,
            "buffer": float(curr_row["buffer"]),
            "atr14": atr_f,
            "vol_ratio": float(vol_ratio),
            "vol_ratio_4h": float(vol_ratio4h),
            "spread_bps": float(spread_bps),
            "turnover24h": float(turnover24h),
            "body_atr": body_atr,
            "body_ratio": body_ratio,
            "clv": clv,
        }

    def evaluate_sha_breakout_alerts(self, symbols: list[str] | None = None) -> dict:
        """Evaluate live-candle SHA50 impulse breakouts on the exchange's candle table."""
        self._hydrate_alerts_once()

        candle_minutes = self.data.cfg.candle_minutes
        fetch_hours = self.data.cfg.fetch_hours
        vol_window_1h = max(1, 60 // candle_minutes)
        vol_window_4h = max(1, 240 // candle_minutes)
        min_bars = max(65, vol_window_4h + 2)

        syms = _safe_symbols(symbols) if symbols else None
        sym_filter = ""
        if syms:
            in_list = ", ".join(_sql_lit(s) for s in syms)
            sym_filter = f"AND symbol IN ({in_list})"

        df_all = _pg_pl(f"""
            SELECT symbol, timestamp, open, high, low, close, volume, bid, ask, turnover24h
            FROM {self.cfg.pg_candles_table}
            WHERE asset_type = 'crypto' AND timestamp >= NOW() - INTERVAL '{fetch_hours} hours' {sym_filter}
            ORDER BY symbol, timestamp""")

        if df_all.height == 0:
            return {"ok": True, "evaluated": 0, "triggered": 0, "alerts": []}

        lookback = max(0, self.clean_lookback)
        tail_n = max(2, lookback + 1)
        parts = df_all.partition_by("symbol", as_dict=True)
        now_mono = time.monotonic()
        triggered_alerts: list[dict] = []

        for key, df_sym in parts.items():
            sym = key[0]
            ts_dtype = df_sym.schema["timestamp"]
            ts_expr = (
                pl.col("timestamp").dt.replace_time_zone("UTC")
                if getattr(ts_dtype, "time_zone", None) is None
                else pl.col("timestamp").dt.convert_time_zone("UTC")
            )

            base = (
                df_sym.with_columns(
                    ts_expr.dt.epoch("s").alias("time"),
                    *[pl.col(c).cast(pl.Float64) for c in ("open", "high", "low", "close", "volume", "bid", "ask", "turnover24h")],
                )
                .sort("time")
                .unique(subset=["time"], keep="last", maintain_order=True)
            )

            if base.height < min_bars:
                continue

            base = add_smoothed_ha(base)
            prev_close = pl.col("close").shift(1)
            tr = pl.max_horizontal(
                pl.col("high") - pl.col("low"),
                (pl.col("high") - prev_close).abs(),
                (pl.col("low") - prev_close).abs(),
            )
            avg_vol_1h = pl.col("volume").shift(1).rolling_mean(window_size=vol_window_1h)
            avg_vol_4h = pl.col("volume").shift(1).rolling_mean(window_size=vol_window_4h)

            calc = (
                base.with_columns(
                    pl.max_horizontal("sha_open", "sha_close").alias("sha_top"),
                    pl.min_horizontal("sha_open", "sha_close").alias("sha_bottom"),
                    pl.col("close").ewm_mean(span=50, adjust=False).alias("ema50"),
                    tr.ewm_mean(alpha=1.0 / 14.0, adjust=False).alias("atr14"),
                    pl.when(avg_vol_1h > 0).then(pl.col("volume") / avg_vol_1h).otherwise(None).alias("vol_ratio"),
                    pl.when(avg_vol_4h > 0).then(pl.col("volume") / avg_vol_4h).otherwise(None).alias("vol_ratio_4h"),
                    pl.when((pl.col("ask") + pl.col("bid")) > 0)
                    .then(((pl.col("ask") - pl.col("bid")) / ((pl.col("ask") + pl.col("bid")) / 2.0)) * 10000.0)
                    .otherwise(None)
                    .alias("spread_bps"),
                )
                .with_columns(pl.max_horizontal(pl.col("close") * self.min_buffer_pct, pl.col("atr14") * self.atr_mult).alias("buffer"))
                .with_columns(
                    (pl.col("sha_top") + pl.col("buffer")).alias("upper_band"),
                    (pl.col("sha_bottom") - pl.col("buffer")).alias("lower_band"),
                )
                .tail(tail_n)
            )

            sig = self._evaluate_symbol_impulse(calc.to_dicts(), lookback)
            if not sig:
                continue

            side = sig["side"]
            bar_time = sig["bar_time"]
            with self._lock:
                prev_sent = self._sent_state.get((sym, side))
                if prev_sent:
                    if prev_sent["bar_time"] == bar_time:
                        continue
                    if (now_mono - prev_sent["sent_mono"]) < self.cooldown_sec:
                        continue
                last_sym = self._last_symbol_alert.get(sym)
                if last_sym and last_sym["side"] != side and (now_mono - last_sym["sent_mono"]) < self.opposite_cooldown_sec:
                    continue
                state_entry = {"bar_time": bar_time, "sent_mono": now_mono}
                self._sent_state[(sym, side)] = state_entry
                self._last_symbol_alert[sym] = {"side": side, **state_entry}

            bar_dt_cet = datetime.fromtimestamp(bar_time, tz=TZ_BUDAPEST).strftime("%Y-%m-%d %H:%M")
            icon = "🟢" if side == "LONG" else "🔴"

            tg_msg = (
                f"{icon} {self.cfg.exchange_label} {candle_minutes}m {side} IMPULSE | {sym}\n"
                f"Price: {fmt_price(sig['close'])} (SHA50: {fmt_price(sig['sha_ref'])} | Buf: {fmt_price(sig['buffer'])})\n"
                f"Body: {sig['body_atr']:.2f}x ATR ({sig['body_ratio'] * 100:.0f}% | CLV {sig['clv'] * 100:.0f}%)\n"
                f"Vol: {sig['vol_ratio']:.2f}x (1h) / {sig['vol_ratio_4h']:.2f}x (4h) | Spread: {sig['spread_bps']:.1f} bps | 24h: {fmt_vol(sig['turnover24h'])}\n"
                f"Time (CET): {bar_dt_cet}"
            )

            uid = int(time.time() * 1000) + len(triggered_alerts)
            alert_obj = {
                "uid": uid,
                "exchange": self.cfg.exchange,
                "event": "sha50_breakout",
                "symbol": sym,
                "side": side,
                "timeframe": f"{candle_minutes}m",
                "bar_time": bar_time,
                "time_cet": bar_dt_cet,
                "close": round(sig["close"], 8),
                "sha_level": round(sig["sha_ref"], 8),
                "buffer": round(sig["buffer"], 8),
                "atr14": round(sig["atr14"], 8),
                "vol_ratio": round(sig["vol_ratio"], 2),
                "vol_ratio_4h": round(sig["vol_ratio_4h"], 2),
                "body_atr": round(sig["body_atr"], 2),
                "body_ratio": round(sig["body_ratio"], 2),
                "clv": round(sig["clv"], 2),
                "spread_bps": round(sig["spread_bps"], 2),
                "turnover24h": round(sig["turnover24h"], 2),
                "message": tg_msg,
            }

            webhook_ok, webhook_info = self._post_n8n_webhook(alert_obj)
            alert_obj["webhook_ok"] = webhook_ok
            alert_obj["webhook_info"] = webhook_info

            with self._lock:
                self._recent_alerts.insert(0, alert_obj)
                del self._recent_alerts[50:]

            triggered_alerts.append(alert_obj)
            self.log.info(
                "[ALERT %s] %s @ %s (body=%.2fx ATR, vol1h=%.2fx, vol4h=%.2fx, spread=%.1fbps, n8n=%s)",
                side, sym, sig["close"], sig["body_atr"], sig["vol_ratio"], sig["vol_ratio_4h"], sig["spread_bps"], webhook_info,
            )

        if triggered_alerts:
            self._save_alerts_to_pg(triggered_alerts)

        return {
            "ok": True,
            "evaluated": len(parts),
            "triggered": len(triggered_alerts),
            "alerts": triggered_alerts,
        }


BYBIT_ALERT = AlertEngine(
    AlertConfig(
        exchange="bybit",
        exchange_label="BYBIT",
        env_prefix="BYBIT_",
        default_webhook_url="https://n8n.fastautosol.com/webhook/bybit-alert",
        pg_candles_table="bronze.bybit_candles",
        pg_alerts_table="bronze.bybit_alerts",
        duck_dst_table="pg.bronze.bybit_alerts",
        idx_prefix="idx_bybit_alerts",
    ),
    BYBIT_DATA,
)

MEXC_ALERT = AlertEngine(
    AlertConfig(
        exchange="mexc",
        exchange_label="MEXC",
        env_prefix="",
        default_webhook_url="https://n8n.fastautosol.com/webhook/mexc-alert",
        pg_candles_table="bronze.mexc_candles",
        pg_alerts_table="bronze.mexc_alerts",
        duck_dst_table="pg.bronze.mexc_alerts",
        idx_prefix="idx_mexc_alerts",
    ),
    MEXC_DATA,
)
