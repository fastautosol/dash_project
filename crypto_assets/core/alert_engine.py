# 2026.12.18 — Unified SHA50 Breakout Alert Engine
from __future__ import annotations

import json
import logging
import math
import threading
import time
import urllib.request
from collections import deque
from datetime import datetime, timezone

import polars as pl

from .config import ExchangeConfig
from .data_engine import ExchangeDataEngine
from .db import duck_cursor, pg_pl, sql_lit
from .indicators import add_smoothed_ha, to_utc_ts_expr

log = logging.getLogger(__name__)


class AlertEngine:
    def __init__(self, cfg: ExchangeConfig, data_engine: ExchangeDataEngine) -> None:
        self.cfg = cfg
        self.data_engine = data_engine
        self._lock = threading.Lock()
        self._table_ready = False
        self._sent_state: dict[str, dict] = {}
        self._recent: deque[dict] = deque(maxlen=200)

    def ensure_table(self) -> None:
        if self._table_ready:
            return
        with self._lock:
            if self._table_ready:
                return
            tbl = self.cfg.alerts_table
            idx = f"idx_{self.cfg.alert_index_prefix}_ts"
            ddl = f"""
                CREATE TABLE IF NOT EXISTS {tbl} (
                    id BIGSERIAL PRIMARY KEY,
                    exchange TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    candle_ts TIMESTAMPTZ NOT NULL,
                    triggered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    price DOUBLE PRECISION NOT NULL,
                    level_price DOUBLE PRECISION NOT NULL,
                    ema50 DOUBLE PRECISION,
                    atr DOUBLE PRECISION,
                    vol_ratio_1h DOUBLE PRECISION,
                    vol_ratio_4h DOUBLE PRECISION,
                    body_atr DOUBLE PRECISION,
                    body_ratio DOUBLE PRECISION,
                    clv DOUBLE PRECISION,
                    spread_bps DOUBLE PRECISION,
                    turnover_24h DOUBLE PRECISION,
                    webhook_sent BOOLEAN NOT NULL DEFAULT FALSE,
                    UNIQUE (symbol, direction, candle_ts)
                );
                CREATE INDEX IF NOT EXISTS {idx} ON {tbl} (candle_ts DESC);
            """
            try:
                with duck_cursor() as con:
                    con.execute(f"CALL postgres_execute('pg', {sql_lit(ddl)});")
                self._table_ready = True
            except Exception as exc:
                log.warning("[%s] Alert tábla létrehozás hiba (%s): %s", self.cfg.exchange_id, tbl, exc)

    def _post_webhook(self, alert: dict) -> bool:
        url = (self.cfg.alerts.webhook_url or "").strip()
        if not url:
            return False
        payload = json.dumps(alert, default=str).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return 200 <= resp.status < 300
        except Exception as exc:
            log.warning("[%s] N8N webhook hiba (%s): %s", self.cfg.exchange_id, alert.get("symbol"), exc)
            return False

    def _persist_alert(self, alert: dict) -> None:
        self.ensure_table()
        if not self._table_ready:
            return

        def _num(v) -> str:
            if v is None or not math.isfinite(float(v)):
                return "NULL"
            return str(float(v))

        sql = f"""
            INSERT INTO {self.cfg.alerts_table} (
                exchange, symbol, direction, candle_ts, triggered_at,
                price, level_price, ema50, atr,
                vol_ratio_1h, vol_ratio_4h, body_atr, body_ratio, clv,
                spread_bps, turnover_24h, webhook_sent
            ) VALUES (
                {sql_lit(alert['exchange'])},
                {sql_lit(alert['symbol'])},
                {sql_lit(alert['direction'])},
                {sql_lit(alert['candle_ts'])}::TIMESTAMPTZ,
                {sql_lit(alert['triggered_at'])}::TIMESTAMPTZ,
                {_num(alert['price'])},
                {_num(alert['level_price'])},
                {_num(alert.get('ema50'))},
                {_num(alert.get('atr'))},
                {_num(alert.get('vol_ratio_1h'))},
                {_num(alert.get('vol_ratio_4h'))},
                {_num(alert.get('body_atr'))},
                {_num(alert.get('body_ratio'))},
                {_num(alert.get('clv'))},
                {_num(alert.get('spread_bps'))},
                {_num(alert.get('turnover_24h'))},
                {'TRUE' if alert.get('webhook_sent') else 'FALSE'}
            )
            ON CONFLICT (symbol, direction, candle_ts) DO NOTHING;
        """
        try:
            with duck_cursor() as con:
                con.execute(f"CALL postgres_execute('pg', {sql_lit(sql)});")
        except Exception as exc:
            log.warning("[%s] Alert mentés hiba (%s): %s", self.cfg.exchange_id, alert.get("symbol"), exc)

    def _can_emit(self, symbol: str, direction: str, candle_epoch: float, now_ts: float) -> bool:
        a = self.cfg.alerts
        with self._lock:
            prev = self._sent_state.get(symbol)
            if prev:
                if prev.get("candle_epoch") == candle_epoch and prev.get("direction") == direction:
                    return False
                elapsed = now_ts - float(prev.get("sent_at", 0.0))
                cd = a.cooldown_sec if prev.get("direction") == direction else a.opposite_cooldown_sec
                if elapsed < cd:
                    return False
            self._sent_state[symbol] = {
                "direction": direction,
                "candle_epoch": candle_epoch,
                "sent_at": now_ts,
            }
            return True

    def _evaluate_symbol(self, symbol: str, df_sym: pl.DataFrame, use_closed_bar: bool) -> dict | None:
        a = self.cfg.alerts
        min_bars = self.cfg.min_alert_bars
        if df_sym.height < min_bars:
            return None

        ts_utc = to_utc_ts_expr(df_sym)
        base = (
            df_sym.with_columns(
                ts_utc.alias("ts_utc"),
                ts_utc.dt.epoch("s").alias("epoch"),
                *[
                    pl.col(c).cast(pl.Float64)
                    for c in ("open", "high", "low", "close", "volume", "turnover_24h", "spread_bps")
                    if c in df_sym.columns
                ],
            )
            .sort("epoch")
            .unique(subset=["epoch"], keep="last", maintain_order=True)
        )
        if base.height < min_bars:
            return None

        prev_c = pl.col("close").shift(1)
        tr = pl.max_horizontal(
            pl.col("high") - pl.col("low"),
            (pl.col("high") - prev_c).abs(),
            (pl.col("low") - prev_c).abs(),
        )
        enriched = add_smoothed_ha(base).with_columns(
            pl.col("close").ewm_mean(span=50, adjust=False).alias("ema50"),
            tr.ewm_mean(alpha=1.0 / 14.0, adjust=False).alias("atr14"),
            pl.col("volume").shift(1).rolling_mean(window_size=self.cfg.vol_window_1h).alias("vol_avg_1h"),
            pl.col("volume").shift(1).rolling_mean(window_size=self.cfg.vol_window_4h).alias("vol_avg_4h"),
        )

        idx = enriched.height - 2 if use_closed_bar else enriched.height - 1
        if idx < a.clean_lookback + 2:
            return None

        row = enriched.row(idx, named=True)
        prev = enriched.row(idx - 1, named=True)

        turnover = float(row.get("turnover_24h") or 0.0)
        if turnover < a.min_turnover_24h:
            return None

        spread = row.get("spread_bps")
        if spread is not None and math.isfinite(float(spread)) and float(spread) > a.max_spread_bps:
            return None

        o = float(row["open"])
        h = float(row["high"])
        l = float(row["low"])
        c = float(row["close"])
        v = float(row["volume"] or 0.0)
        rng = h - l
        atr = float(row["atr14"] or 0.0)
        prev_atr = float(prev["atr14"] or 0.0)
        v1 = float(row["vol_avg_1h"] or 0.0)
        v4 = float(row["vol_avg_4h"] or 0.0)
        ema50 = float(row["ema50"] or 0.0)

        if rng <= 0 or atr <= 0 or prev_atr <= 0 or v1 <= 0 or v4 <= 0:
            return None

        vol_ratio_1h = v / v1
        vol_ratio_4h = v / v4
        if vol_ratio_1h < a.min_vol_ratio or vol_ratio_4h < a.min_vol_ratio_4h:
            return None

        body = abs(c - o)
        body_atr = body / atr
        body_ratio = body / rng
        if body_atr < a.min_body_atr or body_ratio < a.min_body_ratio:
            return None

        prev_sha_h = float(prev["sha_high"])
        prev_sha_l = float(prev["sha_low"])
        prev_close = float(prev["close"])

        long_buf = max(prev_sha_h * a.min_buffer_pct, prev_atr * a.atr_mult)
        short_buf = max(prev_sha_l * a.min_buffer_pct, prev_atr * a.atr_mult)
        level_long = prev_sha_h + long_buf
        level_short = prev_sha_l - short_buf

        direction = ""
        level_price = 0.0
        clv = 0.0

        if c > o and c > level_long and prev_close <= level_long:
            clv = (c - l) / rng
            if clv >= a.min_clv and (not a.require_ema50 or c > ema50):
                clean = True
                for j in range(idx - a.clean_lookback, idx):
                    rj = enriched.row(j, named=True)
                    sh_j = float(rj["sha_high"])
                    atr_j = float(rj["atr14"] or 0.0)
                    if float(rj["close"]) > sh_j + max(sh_j * a.min_buffer_pct, atr_j * a.atr_mult):
                        clean = False
                        break
                if clean:
                    direction = "LONG"
                    level_price = level_long
        elif c < o and c < level_short and prev_close >= level_short:
            clv = (h - c) / rng
            if clv >= a.min_clv and (not a.require_ema50 or c < ema50):
                clean = True
                for j in range(idx - a.clean_lookback, idx):
                    rj = enriched.row(j, named=True)
                    sl_j = float(rj["sha_low"])
                    atr_j = float(rj["atr14"] or 0.0)
                    if float(rj["close"]) < sl_j - max(sl_j * a.min_buffer_pct, atr_j * a.atr_mult):
                        clean = False
                        break
                if clean:
                    direction = "SHORT"
                    level_price = level_short

        if not direction:
            return None

        candle_epoch = float(row["epoch"])
        now_ts = time.time()
        if not self._can_emit(symbol, direction, candle_epoch, now_ts):
            return None

        candle_ts_str = row["ts_utc"].isoformat()
        triggered_str = datetime.now(timezone.utc).isoformat()
        return {
            "exchange": self.cfg.exchange_id,
            "symbol": symbol,
            "direction": direction,
            "candle_ts": candle_ts_str,
            "triggered_at": triggered_str,
            "price": round(c, 8),
            "level_price": round(level_price, 8),
            "ema50": round(ema50, 8),
            "atr": round(atr, 8),
            "vol_ratio_1h": round(vol_ratio_1h, 2),
            "vol_ratio_4h": round(vol_ratio_4h, 2),
            "body_atr": round(body_atr, 2),
            "body_ratio": round(body_ratio, 2),
            "clv": round(clv, 2),
            "spread_bps": round(float(spread), 2) if spread is not None else None,
            "turnover_24h": round(turnover, 2),
            "webhook_sent": False,
        }

    def evaluate(
        self,
        symbols: list[str] | None = None,
        asset_type: str | None = "crypto",
        use_closed_bar: bool = True,
        send_webhook: bool = True,
    ) -> dict:
        target_symbols = symbols
        if target_symbols is None and asset_type:
            df_scr = self.data_engine.fetch_screener_df(
                asset_type=asset_type,
                max_spread_bps=self.cfg.alerts.max_spread_bps,
            )
            if df_scr.height > 0:
                df_scr = df_scr.filter(pl.col("turnover24h").fill_null(0.0) >= self.cfg.alerts.min_turnover_24h)
                target_symbols = df_scr["symbol"].to_list()
            else:
                target_symbols = []

        if target_symbols is not None and len(target_symbols) == 0:
            return {"ok": True, "exchange": self.cfg.exchange_id, "checked": 0, "alerts": []}

        raw = self.data_engine.fetch_raw_candles_pl(symbols=target_symbols, hours=self.cfg.fetch_hours)
        if raw.height == 0:
            return {"ok": True, "exchange": self.cfg.exchange_id, "checked": 0, "alerts": []}

        grouped = raw.partition_by("symbol", as_dict=True, maintain_order=True)
        triggered: list[dict] = []

        for (sym,), sub in grouped.items():
            alert = self._evaluate_symbol(str(sym), sub, use_closed_bar=use_closed_bar)
            if alert is None:
                continue
            if send_webhook and self.cfg.alerts.webhook_url:
                alert["webhook_sent"] = self._post_webhook(alert)
            self._persist_alert(alert)
            with self._lock:
                self._recent.appendleft(alert)
            triggered.append(alert)

        return {
            "ok": True,
            "exchange": self.cfg.exchange_id,
            "checked": len(grouped),
            "alerts": triggered,
        }

    def get_recent_alerts(self, hours: int | None = None, limit: int = 50) -> list[dict]:
        lookback = max(1, int(hours or self.cfg.alerts.recent_hours))
        sql = (
            f"SELECT exchange, symbol, direction, candle_ts, triggered_at, "
            f"price, level_price, ema50, atr, vol_ratio_1h, vol_ratio_4h, "
            f"body_atr, body_ratio, clv, spread_bps, turnover_24h, webhook_sent "
            f"FROM {self.cfg.alerts_table} "
            f"WHERE candle_ts >= NOW() - INTERVAL '{lookback} hours' "
            f"ORDER BY candle_ts DESC "
            f"LIMIT {max(1, int(limit))}"
        )
        try:
            df = pg_pl(sql)
            rows = df.to_dicts()
            for r in rows:
                for k in ("candle_ts", "triggered_at"):
                    if isinstance(r.get(k), datetime):
                        r[k] = r[k].isoformat()
            return rows
        except Exception:
            cutoff = time.time() - lookback * 3600
            with self._lock:
                out = []
                for item in self._recent:
                    try:
                        ts = datetime.fromisoformat(str(item["candle_ts"])).timestamp()
                        if ts >= cutoff:
                            out.append(item)
                    except Exception:
                        continue
                return out[:limit]

    def get_recent_alert_symbols(self, hours: int | None = None) -> list[str]:
        rows = self.get_recent_alerts(hours=hours, limit=200)
        return list(dict.fromkeys(r["symbol"] for r in rows if r.get("symbol")))
