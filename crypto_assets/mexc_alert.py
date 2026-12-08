# 2026.12.08  16.00  — MEXC SHA50 Breakout Alert Engine & N8N Webhook Dispatcher
import json
import logging
import math
import os
import threading
import time
import urllib.request
from datetime import UTC, datetime

import polars as pl

try:
    from crypto_assets.mexc_func import (
        CANDLE_MINUTES,
        FETCH_HOURS,
        TZ_BUDAPEST,
        _pg_pl,
        _safe_symbols,
        _sql_lit,
        add_smoothed_ha,
        duck_conn,
        fmt_price,
        fmt_vol,
    )
except ImportError:
    from mexc_func import (
        CANDLE_MINUTES,
        FETCH_HOURS,
        TZ_BUDAPEST,
        _pg_pl,
        _safe_symbols,
        _sql_lit,
        add_smoothed_ha,
        duck_conn,
        fmt_price,
        fmt_vol,
    )

log = logging.getLogger("mexc_alert")

# =========================================================
# 1. ALERT THRESHOLDS & N8N WEBHOOK CONFIG
# =========================================================
N8N_ALERT_WEBHOOK_URL  = os.getenv("N8N_ALERT_WEBHOOK_URL", "https://n8n.fastautosol.com/webhook/mexc-alert")

ALERT_MIN_BUFFER_PCT   = float(os.getenv("ALERT_MIN_BUFFER_PCT", "0.0015"))     # 0.15% min elszakadás
ALERT_ATR_MULT         = float(os.getenv("ALERT_ATR_MULT", "0.35"))             # 0.35 * ATR(14)
ALERT_MIN_VOL_RATIO    = float(os.getenv("ALERT_MIN_VOL_RATIO", "1.5"))         # min 1.5x 1h átlagvolumen
ALERT_MAX_SPREAD_BPS   = float(os.getenv("ALERT_MAX_SPREAD_BPS", "8.0"))        # max 8.0 bps spread
ALERT_MIN_TURNOVER_24H = float(os.getenv("ALERT_MIN_TURNOVER_24H", "5000000"))  # min $5M 24h forgalom
ALERT_COOLDOWN_SEC     = int(os.getenv("ALERT_COOLDOWN_SEC", "2700"))           # 45 perc cooldown
ALERT_RECENT_HOURS     = int(os.getenv("ALERT_RECENT_HOURS", "24"))             # UI dropdown visszatekintés (óra)

PG_ALERTS_TABLE = "bronze.mexc_alerts"       # postgres_query('pg', ...) számára
DUCK_DST_TABLE  = "pg.bronze.mexc_alerts"    # közvetlen DuckDB ATTACH-hez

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

_ALERT_LOCK = threading.Lock()
_SENT_ALERT_STATE: dict[tuple[str, str], dict] = {}
_RECENT_ALERTS: list[dict] = []
_HYDRATED = False


# =========================================================
# 2. DUCKDB -> POSTGRES PERSISTENCE
# =========================================================
def _hydrate_alerts_once() -> None:
    """Restore recent alerts & active cooldowns from Postgres if the table already exists."""
    global _HYDRATED
    if _HYDRATED:
        return
    _HYDRATED = True

    try:
        df_hist = _pg_pl(f"""
            SELECT uid, event, symbol, side, timeframe, bar_time, time_cet,
                   close, sha_level, buffer, atr14, vol_ratio, spread_bps, turnover24h,
                   webhook_ok, webhook_info, message,
                   EXTRACT(EPOCH FROM (NOW() - created_at)) AS age_sec
            FROM {PG_ALERTS_TABLE}
            ORDER BY uid DESC
            LIMIT 50
        """)
        if df_hist.height == 0:
            return

        now_mono = time.monotonic()
        rows = df_hist.to_dicts()
        with _ALERT_LOCK:
            if not _RECENT_ALERTS:
                for r in rows:
                    _RECENT_ALERTS.append({k: v for k, v in r.items() if k != "age_sec"})
            for r in reversed(rows):
                age = float(r.get("age_sec") or 0.0)
                if 0.0 <= age < ALERT_COOLDOWN_SEC:
                    key = (r["symbol"], r["side"])
                    if key not in _SENT_ALERT_STATE:
                        _SENT_ALERT_STATE[key] = {
                            "bar_time": int(r["bar_time"]),
                            "sent_mono": now_mono - age,
                        }
    except Exception:
        # A tábla az első riasztás mentésekor jön létre automatikusan
        pass


def _save_alerts_to_pg(alerts: list[dict]) -> None:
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
        with duck_conn.cursor() as local_conn:
            local_conn.execute("CREATE SCHEMA IF NOT EXISTS pg.bronze;")
            local_conn.execute(f"CREATE TABLE IF NOT EXISTS {DUCK_DST_TABLE} AS SELECT {cols_sql} FROM df_alerts LIMIT 0;")
            local_conn.execute(f"CREATE INDEX IF NOT EXISTS idx_mexc_alerts_created_at ON {DUCK_DST_TABLE} (created_at DESC);")
            local_conn.execute(f"CREATE INDEX IF NOT EXISTS idx_mexc_alerts_symbol ON {DUCK_DST_TABLE} (symbol, created_at DESC);")
            local_conn.execute(f"INSERT INTO {DUCK_DST_TABLE} ({cols_sql}) SELECT {cols_sql} FROM df_alerts;")
            local_conn.execute(f"DELETE FROM {DUCK_DST_TABLE} WHERE created_at < NOW() - INTERVAL '30 days';")
    except Exception as exc:
        log.warning("[ALERTS SAVE ERROR] %s", exc)


# =========================================================
# 3. N8N WEBHOOK & UI QUERY HELPERS
# =========================================================
def _post_n8n_webhook(payload: dict) -> tuple[bool, str]:
    if not N8N_ALERT_WEBHOOK_URL:
        return False, "N8N_ALERT_WEBHOOK_URL not configured"
    try:
        body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            N8N_ALERT_WEBHOOK_URL,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return 200 <= resp.status < 300, f"HTTP {resp.status}"
    except Exception as exc:
        log.warning("[N8N WEBHOOK ERROR] %s: %s", payload.get("symbol"), exc)
        return False, str(exc)


def get_recent_alerts(since_uid: int = 0) -> list[dict]:
    """Return in-memory alerts newer than since_uid for Dash UI Toast notifications."""
    _hydrate_alerts_once()
    with _ALERT_LOCK:
        return [a for a in _RECENT_ALERTS if int(a.get("uid", 0)) > int(since_uid)]


def get_recent_alert_symbols(limit: int = 12, lookback_hours: int = ALERT_RECENT_HOURS) -> list[str]:
    """Return distinct recently alerted symbols from bronze.mexc_alerts ordered by latest alert."""
    _hydrate_alerts_once()
    lim = max(1, min(100, int(limit or 12)))
    hrs = max(1, int(lookback_hours or ALERT_RECENT_HOURS))

    try:
        df = _pg_pl(f"""
            SELECT symbol
            FROM {PG_ALERTS_TABLE}
            WHERE created_at >= NOW() - INTERVAL '{hrs} hours'
            GROUP BY symbol
            ORDER BY MAX(uid) DESC
            LIMIT {lim}
        """)
        return [s for s in df["symbol"].to_list() if s] if df.height > 0 else []
    except Exception:
        with _ALERT_LOCK:
            seen: list[str] = []
            for a in _RECENT_ALERTS:
                sym = a.get("symbol")
                if sym and sym not in seen:
                    seen.append(sym)
                    if len(seen) >= lim:
                        break
            return seen


# =========================================================
# 4. SIGNAL EVALUATION ENGINE
# =========================================================
def evaluate_sha_breakout_alerts(symbols: list[str] | None = None) -> dict:
    """Evaluate SHA50 + Breakout Buffer/ATR + Volume/Microstructure alerts and push to N8N."""
    _hydrate_alerts_once()

    syms = _safe_symbols(symbols) if symbols else None
    sym_filter = ""
    if syms:
        in_list = ", ".join(_sql_lit(s) for s in syms)
        sym_filter = f"AND symbol IN ({in_list})"

    df_all = _pg_pl(f"""
        SELECT symbol, timestamp, open, high, low, close, volume, bid, ask, turnover24h
        FROM bronze.mexc_candles
        WHERE asset_type = 'crypto'
          AND timestamp >= NOW() - INTERVAL '{FETCH_HOURS} hours'
          {sym_filter}
        ORDER BY symbol, timestamp
    """)

    if df_all.height == 0:
        return {"ok": True, "evaluated": 0, "triggered": 0, "alerts": []}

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

        if base.height < 65:
            continue

        base = add_smoothed_ha(base)
        prev_close = pl.col("close").shift(1)
        tr = pl.max_horizontal(
            pl.col("high") - pl.col("low"),
            (pl.col("high") - prev_close).abs(),
            (pl.col("low") - prev_close).abs(),
        )
        avg_vol_1h = pl.col("volume").shift(1).rolling_mean(window_size=12)

        calc = (
            base.with_columns(
                pl.max_horizontal("sha_open", "sha_close").alias("sha_top"),
                pl.min_horizontal("sha_open", "sha_close").alias("sha_bottom"),
                tr.ewm_mean(alpha=1.0 / 14.0, adjust=False).alias("atr14"),
                pl.when(avg_vol_1h > 0)
                .then(pl.col("volume") / avg_vol_1h)
                .otherwise(None)
                .alias("vol_ratio"),
                pl.when((pl.col("ask") + pl.col("bid")) > 0)
                .then(((pl.col("ask") - pl.col("bid")) / ((pl.col("ask") + pl.col("bid")) / 2.0)) * 10000.0)
                .otherwise(None)
                .alias("spread_bps"),
            )
            .with_columns(
                pl.max_horizontal(pl.col("close") * ALERT_MIN_BUFFER_PCT, pl.col("atr14") * ALERT_ATR_MULT).alias("buffer")
            )
            .with_columns(
                (pl.col("sha_top") + pl.col("buffer")).alias("upper_band"),
                (pl.col("sha_bottom") - pl.col("buffer")).alias("lower_band"),
            )
            .tail(2)
        )

        if calc.height < 2:
            continue

        prev_row, curr_row = calc.to_dicts()
        c_close     = curr_row.get("close")
        p_close     = prev_row.get("close")
        c_upper     = curr_row.get("upper_band")
        p_upper     = prev_row.get("upper_band")
        c_lower     = curr_row.get("lower_band")
        p_lower     = prev_row.get("lower_band")
        vol_ratio   = curr_row.get("vol_ratio")
        spread_bps  = curr_row.get("spread_bps")
        turnover24h = curr_row.get("turnover24h")

        if any(
            v is None or not math.isfinite(float(v))
            for v in (c_close, p_close, c_upper, p_upper, c_lower, p_lower, vol_ratio, spread_bps, turnover24h)
        ):
            continue

        # 1. Volumen- és mikrostruktúra-szűrő
        if turnover24h < ALERT_MIN_TURNOVER_24H:
            continue
        if not (0.0 <= spread_bps <= ALERT_MAX_SPREAD_BPS):
            continue
        if vol_ratio < ALERT_MIN_VOL_RATIO:
            continue

        # 2. Sávhatár + Breakout Buffer & ATR áttörés
        side: str | None = None
        sha_ref: float = 0.0
        if c_close > c_upper and p_close <= p_upper:
            side = "LONG"
            sha_ref = float(curr_row["sha_top"])
        elif c_close < c_lower and p_close >= p_lower:
            side = "SHORT"
            sha_ref = float(curr_row["sha_bottom"])

        if not side:
            continue

        bar_time = int(curr_row["time"])
        with _ALERT_LOCK:
            prev_sent = _SENT_ALERT_STATE.get((sym, side))
            if prev_sent:
                if prev_sent["bar_time"] == bar_time:
                    continue
                if (now_mono - prev_sent["sent_mono"]) < ALERT_COOLDOWN_SEC:
                    continue
            _SENT_ALERT_STATE[(sym, side)] = {"bar_time": bar_time, "sent_mono": now_mono}

        bar_dt_cet = datetime.fromtimestamp(bar_time, tz=TZ_BUDAPEST).strftime("%Y-%m-%d %H:%M")
        icon = "🟢" if side == "LONG" else "🔴"
        buf_val = float(curr_row["buffer"])
        atr_val = float(curr_row["atr14"])

        tg_msg = (
            f"{icon} MEXC {CANDLE_MINUTES}m {side} ALERT | {sym}\n"
            f"Price: {fmt_price(c_close)} (SHA50: {fmt_price(sha_ref)} | Buf: {fmt_price(buf_val)})\n"
            f"Vol Ratio: {vol_ratio:.2f}x | Spread: {spread_bps:.1f} bps | 24h Vol: {fmt_vol(turnover24h)}\n"
            f"Time (CET): {bar_dt_cet}"
        )

        uid = int(time.time() * 1000) + len(triggered_alerts)
        alert_obj = {
            "uid": uid,
            "event": "sha50_breakout",
            "symbol": sym,
            "side": side,
            "timeframe": f"{CANDLE_MINUTES}m",
            "bar_time": bar_time,
            "time_cet": bar_dt_cet,
            "close": round(float(c_close), 8),
            "sha_level": round(sha_ref, 8),
            "buffer": round(buf_val, 8),
            "atr14": round(atr_val, 8),
            "vol_ratio": round(float(vol_ratio), 2),
            "spread_bps": round(float(spread_bps), 2),
            "turnover24h": round(float(turnover24h), 2),
            "message": tg_msg,
        }

        webhook_ok, webhook_info = _post_n8n_webhook(alert_obj)
        alert_obj["webhook_ok"] = webhook_ok
        alert_obj["webhook_info"] = webhook_info

        with _ALERT_LOCK:
            _RECENT_ALERTS.insert(0, alert_obj)
            del _RECENT_ALERTS[50:]

        triggered_alerts.append(alert_obj)
        log.info("[ALERT %s] %s @ %s (vol=%.2fx, spread=%.1fbps, n8n=%s)", side, sym, c_close, vol_ratio, spread_bps, webhook_info)

    if triggered_alerts:
        _save_alerts_to_pg(triggered_alerts)

    return {
        "ok": True,
        "evaluated": len(parts),
        "triggered": len(triggered_alerts),
        "alerts": triggered_alerts,
    }
