# 2026.12.24 — Multi-Strategy Alert Runner (intra-bar, stratégián belüli cooldown)
from dataclasses import dataclass, replace
from datetime import UTC, datetime
import json
import logging
import math
import os
import threading
import time
import urllib.request

import polars as pl

from crypto_assets.exchange_data import (BYBIT_DATA, MEXC_DATA, ExchangeDataClient, TZ_BUDAPEST, _get_duck_conn, _pg_pl, _safe_symbols, _sql_lit, fmt_price, fmt_vol)
from crypto_assets.exchange_strategy import (DEFAULT_ACTIVE_STRATEGIES, STRATEGIES, StrategySpec, evaluate_strategies, format_signal_message, normalize_ohlcv, resolve_strategies)

ALERT_SCHEMA: dict[str, pl.DataType] = {
    "uid":           pl.Int64,
    "created_at":    pl.Datetime("us", "UTC"),
    "exchange":      pl.Utf8,
    "asset_type":    pl.Utf8,
    "event":         pl.Utf8,
    "symbol":        pl.Utf8,
    "side":          pl.Utf8,
    "timeframe":     pl.Utf8,
    "bar_time":      pl.Int64,
    "time_cet":      pl.Utf8,
    "close":         pl.Float64,
    "sha_level":     pl.Float64,
    "trigger_level": pl.Float64,
    "buffer":        pl.Float64,
    "atr50":         pl.Float64,
    "vol_ratio":     pl.Float64,
    "vol_ratio_4h":  pl.Float64,
    "body_atr":      pl.Float64,
    "body_ratio":    pl.Float64,
    "clv":           pl.Float64,
    "spread_bps":    pl.Float64,
    "turnover24h":   pl.Float64,
    "webhook_ok":    pl.Boolean,
    "webhook_info":  pl.Utf8,
    "message":       pl.Utf8,
    "meta":          pl.Utf8,
}

_UID_LOCK = threading.Lock()
_LAST_UID = 0


def _next_uid() -> int:
    global _LAST_UID
    with _UID_LOCK:
        candidate = time.time_ns() // 1_000_000
        _LAST_UID = candidate if candidate > _LAST_UID else _LAST_UID + 1
        return _LAST_UID


def _round_opt(val: float | None, ndigits: int) -> float | None:
    if val is None:
        return None
    f = float(val)
    return round(f, ndigits) if math.isfinite(f) else None


def _env_int(key: str) -> int | None:
    raw = os.getenv(key)
    return int(raw.strip()) if raw is not None and raw.strip() != "" else None


def _env_float(key: str) -> float | None:
    raw = os.getenv(key)
    return float(raw.strip()) if raw is not None and raw.strip() != "" else None


def _env_bool(key: str) -> bool | None:
    raw = os.getenv(key)
    if raw is None or raw.strip() == "":
        return None
    return raw.strip().lower() not in {"0", "false", "no"}


def _apply_sha_env_overrides(spec: StrategySpec, env_prefix: str) -> StrategySpec:
    """Megőrzi a korábbi {prefix}ALERT_* env változók támogatását a sha50_band_flip-re."""
    p = env_prefix
    params = dict(spec.params)
    for env_key, param_key, caster in (
        (f"{p}ALERT_ATR_LEN", "atr_len", _env_int),
        (f"{p}ALERT_ATR_MULT", "atr_mult", _env_float),
        (f"{p}ALERT_MIN_BUFFER_PCT", "min_buffer_pct", _env_float),
    ):
        val = caster(env_key)
        if val is not None:
            params[param_key] = val

    flt_updates: dict = {}
    for env_key, field_name, caster in (
        (f"{p}ALERT_MIN_VOL_RATIO", "min_vol_ratio_1h", _env_float),
        (f"{p}ALERT_MIN_VOL_RATIO_4H", "min_vol_ratio_4h", _env_float),
        (f"{p}ALERT_MAX_SPREAD_BPS", "max_spread_bps", _env_float),
        (f"{p}ALERT_MIN_TURNOVER_24H", "min_turnover_24h", _env_float),
        (f"{p}ALERT_MAX_STALE_MINUTES", "max_stale_minutes", _env_int),
        (f"{p}ALERT_MIN_BODY_ATR", "min_body_atr", _env_float),
        (f"{p}ALERT_MIN_BODY_RATIO", "min_body_ratio", _env_float),
        (f"{p}ALERT_MIN_CLV", "min_clv", _env_float),
        (f"{p}ALERT_CLEAN_LOOKBACK", "clean_lookback", _env_int),
        (f"{p}ALERT_REQUIRE_EMA50", "require_ema50", _env_bool),
    ):
        val = caster(env_key)
        if val is not None:
            flt_updates[field_name] = val

    spec_updates: dict = {
        "params": params,
        "filters": replace(spec.filters, **flt_updates) if flt_updates else spec.filters,
    }
    cd = _env_int(f"{p}ALERT_COOLDOWN_SEC")
    opp_cd = _env_int(f"{p}ALERT_OPPOSITE_COOLDOWN_SEC")
    if cd is not None:
        spec_updates["cooldown_sec"] = cd
    if opp_cd is not None:
        spec_updates["opposite_cooldown_sec"] = opp_cd

    return replace(spec, **spec_updates)


@dataclass(frozen=True)
class AlertConfig:
    exchange: str
    exchange_label: str
    asset_type: str
    env_prefix: str
    default_webhook_url: str
    pg_candles_table: str
    pg_alerts_table: str
    duck_dst_table: str
    idx_prefix: str
    strategies: tuple[str, ...] = DEFAULT_ACTIVE_STRATEGIES


class AlertEngine:
    def __init__(self, cfg: AlertConfig, data: ExchangeDataClient):
        self.cfg = cfg
        self.data = data
        self.log = logging.getLogger(f"{cfg.exchange}_{cfg.asset_type}_alert")

        p = cfg.env_prefix
        self.webhook_env_key = f"{p}N8N_ALERT_WEBHOOK_URL"
        self.webhook_url = os.getenv(self.webhook_env_key, cfg.default_webhook_url)
        self.recent_hours = int(os.getenv(f"{p}ALERT_RECENT_HOURS", "3"))
        self.default_cooldown_sec = _env_int(f"{p}ALERT_COOLDOWN_SEC") or 1800
        self.default_opposite_cooldown_sec = _env_int(f"{p}ALERT_OPPOSITE_COOLDOWN_SEC") or 900

        raw_strats = os.getenv(f"{p}ALERT_STRATEGIES", "").strip()
        strat_ids = tuple(s.strip() for s in raw_strats.split(",") if s.strip()) if raw_strats else cfg.strategies
        self.specs: dict[str, StrategySpec] = {}
        for spec in resolve_strategies(strat_ids):
            self.specs[spec.id] = _apply_sha_env_overrides(spec, p) if spec.id == "sha50_band_flip" else spec

        self._lock = threading.Lock()
        self._ddl_lock = threading.Lock()
        self._eval_lock = threading.Lock()
        # Cooldown állapot stratégián belül:
        #   _sent_state:       (strategy_id, symbol, side) -> {bar_time, sent_mono}
        #   _last_symbol_alert: (strategy_id, symbol)      -> {side, bar_time, sent_mono}
        self._sent_state: dict[tuple[str, str, str], dict] = {}
        self._last_symbol_alert: dict[tuple[str, str], dict] = {}
        self._recent_alerts: list[dict] = []
        self._hydrated = False
        self._table_ready = False
        self._last_cleanup_mono = 0.0

    def _asset_sql_filter(self) -> str:
        lit = _sql_lit(self.cfg.asset_type)
        # Régi bronze.mexc_alerts soroknál az asset_type NULL maradhat a migráció után
        if self.cfg.asset_type == "crypto":
            return f"AND (asset_type = {lit} OR asset_type IS NULL)"
        return f"AND asset_type = {lit}"

    def _resolve_active_specs(self, strategy_ids: list[str] | tuple[str, ...] | None) -> list[StrategySpec]:
        if strategy_ids is None:
            return list(self.specs.values())
        resolved: list[StrategySpec] = []
        for sid in dict.fromkeys(strategy_ids):
            if sid in self.specs:
                resolved.append(self.specs[sid])
            elif sid in STRATEGIES:
                base = STRATEGIES[sid]
                resolved.append(_apply_sha_env_overrides(base, self.cfg.env_prefix) if sid == "sha50_band_flip" else base)
            else:
                raise ValueError(f"Unknown strategy id: {sid!r}. Available: {sorted(STRATEGIES)}")
        return resolved

    # --- Persistence ---
    def _ensure_table_ready(self) -> bool:
        if self._table_ready:
            return True
        with self._ddl_lock:
            if self._table_ready:
                return True
            schema_name = self.cfg.pg_alerts_table.split(".", 1)[0]
            tbl = self.cfg.pg_alerts_table
            idx = self.cfg.idx_prefix
            ddl_stmts = [
                f"CREATE SCHEMA IF NOT EXISTS {schema_name}",
                f"""CREATE TABLE IF NOT EXISTS {tbl} (
                    uid BIGINT,
                    created_at TIMESTAMPTZ,
                    exchange TEXT,
                    asset_type TEXT,
                    event TEXT,
                    symbol TEXT,
                    side TEXT,
                    timeframe TEXT,
                    bar_time BIGINT,
                    time_cet TEXT,
                    close DOUBLE PRECISION,
                    sha_level DOUBLE PRECISION,
                    trigger_level DOUBLE PRECISION,
                    buffer DOUBLE PRECISION,
                    atr50 DOUBLE PRECISION,
                    vol_ratio DOUBLE PRECISION,
                    vol_ratio_4h DOUBLE PRECISION,
                    body_atr DOUBLE PRECISION,
                    body_ratio DOUBLE PRECISION,
                    clv DOUBLE PRECISION,
                    spread_bps DOUBLE PRECISION,
                    turnover24h DOUBLE PRECISION,
                    webhook_ok BOOLEAN,
                    webhook_info TEXT,
                    message TEXT,
                    meta TEXT
                )""",
                f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS exchange TEXT",
                f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS asset_type TEXT",
                f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS trigger_level DOUBLE PRECISION",
                f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS atr50 DOUBLE PRECISION",
                f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS vol_ratio_4h DOUBLE PRECISION",
                f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS body_atr DOUBLE PRECISION",
                f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS body_ratio DOUBLE PRECISION",
                f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS clv DOUBLE PRECISION",
                f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS meta TEXT",
                f"CREATE INDEX IF NOT EXISTS {idx}_created_at ON {tbl} (created_at DESC)",
                f"CREATE INDEX IF NOT EXISTS {idx}_symbol ON {tbl} (symbol, created_at DESC)",
            ]
            try:
                with _get_duck_conn().cursor() as local_conn:
                    for stmt in ddl_stmts:
                        local_conn.execute(f"CALL postgres_execute('pg', {_sql_lit(stmt)});")
                self._table_ready = True
                return True
            except Exception as exc:
                self.log.warning("[ALERTS DDL ERROR] %s", exc)
                return False

    def _hydrate_alerts_once(self) -> None:
        with self._lock:
            if self._hydrated:
                return
        if not self._ensure_table_ready():
            return

        try:
            df_hist = _pg_pl(f"""
                SELECT uid, exchange, asset_type, event, symbol, side, timeframe, bar_time, time_cet,
                       close, sha_level, trigger_level, buffer, atr50, vol_ratio, vol_ratio_4h,
                       body_atr, body_ratio, clv, spread_bps, turnover24h, webhook_ok, webhook_info,
                       message, meta, EXTRACT(EPOCH FROM (NOW() - created_at)) AS age_sec
                FROM {self.cfg.pg_alerts_table}
                WHERE 1=1 {self._asset_sql_filter()}
                ORDER BY uid DESC
                LIMIT 50""")

            now_mono = time.monotonic()
            rows = df_hist.to_dicts() if df_hist.height > 0 else []
            with self._lock:
                if self._hydrated:
                    return
                self._hydrated = True
                if not self._recent_alerts:
                    for r in rows:
                        self._recent_alerts.append({k: v for k, v in r.items() if k != "age_sec"})
                # Legrégebbi -> legújabb sorrend, hogy mindig a legutóbbi riasztás állapota maradjon
                for r in reversed(rows):
                    age = float(r.get("age_sec") or 0.0)
                    sid = r.get("event") or "sha50_band_flip"
                    spec = self.specs.get(sid)
                    cd_sec = spec.cooldown_sec if spec else self.default_cooldown_sec
                    opp_cd_sec = spec.opposite_cooldown_sec if spec else self.default_opposite_cooldown_sec
                    if 0.0 <= age < max(cd_sec, opp_cd_sec):
                        sent_mono = now_mono - age
                        state_entry = {"bar_time": int(r["bar_time"]), "sent_mono": sent_mono}
                        if age < cd_sec:
                            self._sent_state[(sid, r["symbol"], r["side"])] = state_entry
                        self._last_symbol_alert[(sid, r["symbol"])] = {"side": r["side"], **state_entry}
        except Exception as exc:
            self.log.warning("[ALERTS HYDRATE ERROR] %s", exc)

    def _save_alerts_to_pg(self, alerts: list[dict]) -> None:
        if not alerts or not self._ensure_table_ready():
            return

        cols = list(ALERT_SCHEMA.keys())
        cols_sql = ", ".join(cols)
        df_alerts = (
            pl.DataFrame(alerts)
            .with_columns(pl.lit(datetime.now(UTC)).cast(pl.Datetime("us", "UTC")).alias("created_at"))
            .select(cols)
            .cast(ALERT_SCHEMA)
        )
        now_mono = time.monotonic()
        do_cleanup = (now_mono - self._last_cleanup_mono) >= 3600.0

        try:
            with _get_duck_conn().cursor() as local_conn:
                local_conn.execute(f"INSERT INTO {self.cfg.duck_dst_table} ({cols_sql}) SELECT {cols_sql} FROM df_alerts;")
                if do_cleanup:
                    del_sql = f"DELETE FROM {self.cfg.pg_alerts_table} WHERE created_at < NOW() - INTERVAL '30 days'"
                    local_conn.execute(f"CALL postgres_execute('pg', {_sql_lit(del_sql)});")
                    self._last_cleanup_mono = now_mono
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
                f"WHERE created_at >= NOW() - INTERVAL '{hrs} hours' {self._asset_sql_filter()} "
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

    # --- Pre-filter & Alert runner ---
    def _build_prefilter_bounds(self, active_specs: list[StrategySpec]) -> dict[str, float | int | None]:
        turnovers = [s.filters.min_turnover_24h for s in active_specs]
        spreads = [s.filters.max_spread_bps for s in active_specs]
        stales = [s.filters.max_stale_minutes for s in active_specs]
        vols_1h = [s.filters.min_vol_ratio_1h for s in active_specs]
        return {
            "min_turnover_24h": min(turnovers) if all(v is not None for v in turnovers) else None,
            "max_spread_bps": max(spreads) if all(v is not None for v in spreads) else None,
            "max_stale_minutes": max(stales) if all(v is not None for v in stales) else None,
            "min_vol_ratio_1h": min(vols_1h) if all(v is not None for v in vols_1h) else None,
        }

    def _fetch_candidate_symbols(
        self,
        active_specs: list[StrategySpec],
        candle_minutes: int,
        symbols: list[str] | None,
    ) -> list[str]:
        bounds = self._build_prefilter_bounds(active_specs)
        vol_window_1h = max(1, 60 // candle_minutes)
        stale_max = int(bounds["max_stale_minutes"] or 0)
        prefilter_minutes = max(120, candle_minutes * (vol_window_1h + 6), stale_max + candle_minutes * 2)

        syms = _safe_symbols(symbols) if symbols else None
        sym_filter = ""
        if syms:
            in_list = ", ".join(_sql_lit(s) for s in syms)
            sym_filter = f"AND symbol IN ({in_list})"

        select_extras = []
        where_parts = ["rn = 1"]
        if bounds["max_stale_minutes"] is not None:
            where_parts.append(f"timestamp >= NOW() - INTERVAL '{stale_max} minutes'")
        if bounds["min_turnover_24h"] is not None:
            where_parts.append(f"turnover24h >= {float(bounds['min_turnover_24h'])}")
        if bounds["max_spread_bps"] is not None:
            select_extras.append(
                "CASE WHEN (ask + bid) > 0 "
                "THEN ((ask - bid) / ((ask + bid) / 2.0)) * 10000.0 ELSE NULL END AS spread_bps"
            )
            where_parts.append(f"spread_bps BETWEEN 0.0 AND {float(bounds['max_spread_bps'])}")
        if bounds["min_vol_ratio_1h"] is not None:
            select_extras.append(
                f"volume / NULLIF(AVG(volume) OVER ("
                f"PARTITION BY symbol ORDER BY timestamp "
                f"ROWS BETWEEN {vol_window_1h} PRECEDING AND 1 PRECEDING), 0) AS vol_ratio"
            )
            where_parts.append(f"vol_ratio >= {float(bounds['min_vol_ratio_1h'])}")

        extras_sql = (",\n                        " + ",\n                        ".join(select_extras)) if select_extras else ""
        where_sql = "\n                  AND ".join(where_parts)
        asset_lit = _sql_lit(self.cfg.asset_type)

        df_cand = _pg_pl(f"""
            WITH recent AS (
                SELECT symbol, timestamp, turnover24h,
                    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY timestamp DESC) AS rn{extras_sql}
                FROM {self.cfg.pg_candles_table}
                WHERE asset_type = {asset_lit}
                  AND timestamp >= NOW() - INTERVAL '{prefilter_minutes} minutes'
                  {sym_filter}
            )
            SELECT symbol
            FROM recent
            WHERE {where_sql}
        """)
        if df_cand.height == 0:
            return []
        return _safe_symbols(df_cand["symbol"].to_list())

    def evaluate_alerts(
        self,
        symbols: list[str] | None = None,
        strategy_ids: list[str] | tuple[str, ...] | None = None,
    ) -> dict:
        """Two-step SQL pre-filter + intra-bar multi-strategy evaluation."""
        active_specs = self._resolve_active_specs(strategy_ids)
        if not active_specs:
            return {"ok": True, "strategies": [], "evaluated": 0, "candidates": 0, "triggered": 0, "alerts": []}

        if not self._eval_lock.acquire(blocking=False):
            return {
                "ok": True,
                "skipped": "busy",
                "strategies": [s.id for s in active_specs],
                "evaluated": 0,
                "candidates": 0,
                "triggered": 0,
                "alerts": [],
            }

        pending_alerts: list[dict] = []
        evaluated_count = 0
        cand_count = 0
        try:
            self._hydrate_alerts_once()
            candle_minutes = self.data.cfg.candle_minutes
            timeframe = f"{candle_minutes}m"
            min_bars_max = max(s.min_bars(candle_minutes) for s in active_specs)
            fetch_hours = max(self.data.cfg.fetch_hours, math.ceil((min_bars_max * candle_minutes) / 60.0) + 1)

            cand_syms = self._fetch_candidate_symbols(active_specs, candle_minutes, symbols)
            cand_count = len(cand_syms)
            if not cand_syms:
                return {
                    "ok": True,
                    "strategies": [s.id for s in active_specs],
                    "evaluated": 0,
                    "candidates": 0,
                    "triggered": 0,
                    "alerts": [],
                }

            cand_in = ", ".join(_sql_lit(s) for s in cand_syms)
            asset_lit = _sql_lit(self.cfg.asset_type)
            df_all = _pg_pl(f"""
                SELECT symbol, timestamp, open, high, low, close, volume, bid, ask, turnover24h
                FROM {self.cfg.pg_candles_table}
                WHERE asset_type = {asset_lit}
                  AND symbol IN ({cand_in})
                  AND timestamp >= NOW() - INTERVAL '{fetch_hours} hours'
                ORDER BY symbol, timestamp""")

            if df_all.height == 0:
                return {
                    "ok": True,
                    "strategies": [s.id for s in active_specs],
                    "evaluated": 0,
                    "candidates": cand_count,
                    "triggered": 0,
                    "alerts": [],
                }

            spec_map = {s.id: s for s in active_specs}
            parts = df_all.partition_by("symbol", as_dict=True)
            evaluated_count = len(parts)
            now_mono = time.monotonic()
            now_epoch = time.time()

            for key, df_sym in parts.items():
                sym = key[0]
                base = normalize_ohlcv(df_sym)
                if base.height == 0:
                    continue

                signals = evaluate_strategies(base, active_specs, candle_minutes=candle_minutes, last_only=True)
                for sig in signals:
                    sid = sig["strategy_id"]
                    spec = spec_map[sid]
                    side = sig["side"]
                    bar_time = sig["bar_time"]

                    if spec.filters.max_stale_minutes is not None:
                        if ((now_epoch - bar_time) / 60.0) > spec.filters.max_stale_minutes:
                            continue

                    with self._lock:
                        prev_sent = self._sent_state.get((sid, sym, side))
                        if prev_sent:
                            if prev_sent["bar_time"] == bar_time:
                                continue
                            if (now_mono - prev_sent["sent_mono"]) < spec.cooldown_sec:
                                continue
                        # opposite_cooldown_sec kizárólag az adott stratégián belül fog
                        last_sym = self._last_symbol_alert.get((sid, sym))
                        if last_sym and last_sym["side"] != side and (now_mono - last_sym["sent_mono"]) < spec.opposite_cooldown_sec:
                            continue
                        state_entry = {"bar_time": bar_time, "sent_mono": now_mono}
                        self._sent_state[(sid, sym, side)] = state_entry
                        self._last_symbol_alert[(sid, sym)] = {"side": side, **state_entry}

                    bar_dt_cet = datetime.fromtimestamp(bar_time, tz=TZ_BUDAPEST).strftime("%Y-%m-%d %H:%M")
                    meta = sig.get("meta") or {}
                    tg_msg = format_signal_message(
                        sig=sig,
                        spec=spec,
                        exchange_label=self.cfg.exchange_label,
                        symbol=sym,
                        timeframe=timeframe,
                        time_cet=bar_dt_cet,
                        price_fmt=fmt_price,
                        vol_fmt=fmt_vol,
                    )

                    pending_alerts.append({
                        "uid": _next_uid(),
                        "exchange": self.cfg.exchange,
                        "asset_type": self.cfg.asset_type,
                        "event": sid,
                        "symbol": sym,
                        "side": side,
                        "timeframe": timeframe,
                        "bar_time": bar_time,
                        "time_cet": bar_dt_cet,
                        "close": _round_opt(sig["close"], 8),
                        "sha_level": _round_opt(sig["trigger_level"], 8) if sid == "sha50_band_flip" else None,
                        "trigger_level": _round_opt(sig["trigger_level"], 8),
                        "buffer": _round_opt(meta.get("buffer"), 8),
                        "atr50": _round_opt(meta.get("atr"), 8),
                        "vol_ratio": _round_opt(sig.get("vol_ratio"), 2),
                        "vol_ratio_4h": _round_opt(sig.get("vol_ratio_4h"), 2),
                        "body_atr": _round_opt(sig.get("body_atr"), 2),
                        "body_ratio": _round_opt(sig.get("body_ratio"), 2),
                        "clv": _round_opt(sig.get("clv"), 2),
                        "spread_bps": _round_opt(sig.get("spread_bps"), 2),
                        "turnover24h": _round_opt(sig.get("turnover24h"), 2),
                        "message": tg_msg,
                        "meta": json.dumps(meta, ensure_ascii=False),
                    })
        finally:
            self._eval_lock.release()

        # Webhook + DB mentés az _eval_lock elengedése után, hogy lassú n8n ne blokkolja a következő kört
        for alert_obj in pending_alerts:
            webhook_ok, webhook_info = self._post_n8n_webhook(alert_obj)
            alert_obj["webhook_ok"] = webhook_ok
            alert_obj["webhook_info"] = webhook_info

            with self._lock:
                self._recent_alerts.insert(0, alert_obj)
                del self._recent_alerts[50:]

            self.log.info(
                "[ALERT %s/%s] %s @ %s (ref=%s, body_atr=%s, vol1h=%s, vol4h=%s, spread=%s, n8n=%s)",
                alert_obj["event"],
                alert_obj["side"],
                alert_obj["symbol"],
                alert_obj["close"],
                alert_obj["trigger_level"],
                alert_obj["body_atr"],
                alert_obj["vol_ratio"],
                alert_obj["vol_ratio_4h"],
                alert_obj["spread_bps"],
                webhook_info,
            )

        if pending_alerts:
            self._save_alerts_to_pg(pending_alerts)

        return {
            "ok": True,
            "strategies": [s.id for s in active_specs],
            "evaluated": evaluated_count,
            "candidates": cand_count,
            "triggered": len(pending_alerts),
            "alerts": pending_alerts,
        }

    def evaluate_sha_breakout_alerts(self, symbols: list[str] | None = None) -> dict:
        """Visszamenőleges alias a meglévő scheduler hívásokhoz."""
        return self.evaluate_alerts(symbols=symbols)


BYBIT_CRYPTO_ALERT = AlertEngine(
    AlertConfig(
        exchange="bybit", exchange_label="BYBIT CRYPTO",
        asset_type="crypto", env_prefix="BYBIT_CRYPTO_",
        default_webhook_url="http://n8n:5678/webhook/bybit-alert",
        pg_candles_table="bronze.bybit_candles",
        pg_alerts_table="bronze.bybit_alerts",
        duck_dst_table="pg.bronze.bybit_alerts",
        idx_prefix="idx_bybit_alerts",
    ), BYBIT_DATA)

BYBIT_TRADFI_ALERT = AlertEngine(
    AlertConfig(
        exchange="bybit", exchange_label="BYBIT STOCK",
        asset_type="tradfi", env_prefix="BYBIT_TRADFI_",
        default_webhook_url="http://n8n:5678/webhook/bybit-alert",
        pg_candles_table="bronze.bybit_candles",
        pg_alerts_table="bronze.bybit_alerts",
        duck_dst_table="pg.bronze.bybit_alerts",
        idx_prefix="idx_bybit_alerts",
    ), BYBIT_DATA)

MEXC_CRYPTO_ALERT = AlertEngine(
    AlertConfig(
        exchange="mexc", exchange_label="MEXC CRYPTO",
        asset_type="crypto", env_prefix="MEXC_CRYPTO_",
        default_webhook_url="http://n8n:5678/webhook/mexc-alert",
        pg_candles_table="bronze.mexc_candles",
        pg_alerts_table="bronze.mexc_alerts",
        duck_dst_table="pg.bronze.mexc_alerts",
        idx_prefix="idx_mexc_alerts",
    ), MEXC_DATA)

MEXC_TRADFI_ALERT = AlertEngine(
    AlertConfig(
        exchange="mexc", exchange_label="MEXC STOCK",
        asset_type="tradfi", env_prefix="MEXC_TRADFI_",
        default_webhook_url="http://n8n:5678/webhook/mexc-alert",
        pg_candles_table="bronze.mexc_candles",
        pg_alerts_table="bronze.mexc_alerts",
        duck_dst_table="pg.bronze.mexc_alerts",
        idx_prefix="idx_mexc_alerts",
    ), MEXC_DATA)
