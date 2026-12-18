# 2026.12.18 18.00 — Bybit SHA50 Breakout Alert Engine & N8N Webhook Dispatcher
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
    from crypto_assets.bybit_func import (
        CANDLE_MINUTES, FETCH_HOURS, TZ_BUDAPEST, _pg_pl, _safe_symbols,
        _sql_lit, add_smoothed_ha, duck_conn, fmt_price, fmt_vol,
    )
except ImportError:
    from bybit_func import (
        CANDLE_MINUTES, FETCH_HOURS, TZ_BUDAPEST, _pg_pl, _safe_symbols,
        _sql_lit, add_smoothed_ha, duck_conn, fmt_price, fmt_vol,
    )

log = logging.getLogger("bybit_alert")

# =========================================================
# 1. ALERT THRESHOLDS & N8N WEBHOOK CONFIG
# =========================================================
N8N_ALERT_WEBHOOK_URL = os.getenv("BYBIT_N8N_ALERT_WEBHOOK_URL", "https://n8n.fastautosol.com/webhook/bybit-alert")

ALERT_MIN_BUFFER_PCT   = float(os.getenv("BYBIT_ALERT_MIN_BUFFER_PCT", "0.0030"))     # 0.30% min elszakadás
ALERT_ATR_MULT         = float(os.getenv("BYBIT_ALERT_ATR_MULT", "0.75"))             # 0.75 * ATR(14)
ALERT_MIN_VOL_RATIO    = float(os.getenv("BYBIT_ALERT_MIN_VOL_RATIO", "2.5"))         # min 2.5x 1h átlagvolumen
ALERT_MIN_VOL_RATIO_4H = float(os.getenv("BYBIT_ALERT_MIN_VOL_RATIO_4H", "2.0"))      # min 2.0x 4h átlagvolumen
ALERT_MAX_SPREAD_BPS   = float(os.getenv("BYBIT_ALERT_MAX_SPREAD_BPS", "10.0"))       # max 10.0 bps spread
ALERT_MIN_TURNOVER_24H = float(os.getenv("BYBIT_ALERT_MIN_TURNOVER_24H", "1500000"))  # min $1.5M 24h forgalom

ALERT_MIN_BODY_ATR     = float(os.getenv("BYBIT_ALERT_MIN_BODY_ATR", "0.85"))         # min |close - open| >= 0.85 * ATR(14)
ALERT_MIN_BODY_RATIO   = float(os.getenv("BYBIT_ALERT_MIN_BODY_RATIO", "0.55"))       # min test / teljes gyertya arány
ALERT_MIN_CLV          = float(os.getenv("BYBIT_ALERT_MIN_CLV", "0.70"))              # erős zárás a kitörés irányában
ALERT_CLEAN_LOOKBACK   = int(os.getenv("BYBIT_ALERT_CLEAN_LOOKBACK", "4"))            # előző N gyertyában ne legyen azonos irányú áttörés
ALERT_REQUIRE_EMA50    = os.getenv("BYBIT_ALERT_REQUIRE_EMA50", "1").strip().lower() not in {"0", "false", "no"}

ALERT_COOLDOWN_SEC          = int(os.getenv("BYBIT_ALERT_COOLDOWN_SEC", "1800"))          # 30 perc azonos irányú cooldown
ALERT_OPPOSITE_COOLDOWN_SEC = int(os.getenv("BYBIT_ALERT_OPPOSITE_COOLDOWN_SEC", "900"))  # 15 perc ellentétes irányú ping-pong cooldown
ALERT_RECENT_HOURS          = int(os.getenv("BYBIT_ALERT_RECENT_HOURS", "3"))             # UI dropdown visszatekintés (óra)

VOL_WINDOW_1H = max(1, 60 // CANDLE_MINUTES)    # 3m -> 20 bar
VOL_WINDOW_4H = max(1, 240 // CANDLE_MINUTES)   # 3m -> 80 bar
MIN_BARS      = max(65, VOL_WINDOW_4H + 2)      # 3m -> 82 bar

PG_ALERTS_TABLE = "bronze.bybit_alerts"         # postgres_query('pg', ...) számára
DUCK_DST_TABLE  = "pg.bronze.bybit_alerts"      # közvetlen DuckDB ATTACH-hez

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
_LAST_SYMBOL_ALERT: dict[str, dict] = {}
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
            SELECT uid, event, symbol, side, timeframe, bar_time, time_cet, close, sha_level, buffer, atr14,
                   vol_ratio, spread_bps, turnover24h, webhook_ok, webhook_info, message,
                   EXTRACT(EPOCH FROM (NOW() - created_at)) AS age_sec
            FROM {PG_ALERTS_TABLE}
            ORDER BY uid DESC
            LIMIT 50""")

        if df_hist.height == 0:
            return

        now_mono = time.monotonic()
        rows = df_hist.to_dicts()
        with _ALERT_LOCK:
            if not _RECENT_ALERTS:
                for r in rows:
                    _RECENT_ALERTS.append({k: v for k, v in r.items() if k != "age_sec"})
            max_cd = max(ALERT_COOLDOWN_SEC, ALERT_OPPOSITE_COOLDOWN_SEC)
            for r in reversed(rows):
                age = float(r.get("age_sec") or 0.0)
                if 0.0 <= age < max_cd:
                    sent_mono = now_mono - age
                    if age < ALERT_COOLDOWN_SEC:
                        key = (r["symbol"], r["side"])
                        if key not in _SENT_ALERT_STATE:
                            _SENT_ALERT_STATE[key] = {"bar_time": int(r["bar_time"]), "sent_mono": sent_mono}
                    _LAST_SYMBOL_ALERT[r["symbol"]] = {
                        "side": r["side"],
                        "bar_time": int(r["bar_time"]),
                        "sent_mono": sent_mono,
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
            local_conn.execute(f"CREATE INDEX IF NOT EXISTS idx_bybit_alerts_created_at ON {DUCK_DST_TABLE} (created_at DESC);")
            local_conn.execute(f"CREATE INDEX IF NOT EXISTS idx_bybit_alerts_symbol ON {DUCK_DST_TABLE} (symbol, created_at DESC);")
            local_conn.execute(f"INSERT INTO {DUCK_DST_TABLE} ({cols_sql}) SELECT {cols_sql} FROM df_alerts;")
            local_conn.execute(f"DELETE FROM {DUCK_DST_TABLE} WHERE created_at < NOW() - INTERVAL '30 days';")
    except Exception as exc:
        log.warning("[ALERTS SAVE ERROR] %s", exc)


# =========================================================
# 3. N8N WEBHOOK & UI QUERY HELPERS
# =========================================================
def _post_n8n_webhook(payload: dict) -> tuple[bool, str]:
    if not N8N_ALERT_WEBHOOK_URL:
        return False, "BYBIT_N8N_ALERT_WEBHOOK_URL not configured"
    try:
        body = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(N8N_ALERT_WEBHOOK_URL, data=body, headers={"Content-Type": "application/json"}, method="POST")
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
    """Return distinct recently alerted symbols from bronze.bybit_alerts ordered by latest alert."""
    _hydrate_alerts_once()
    lim = max(1, min(100, int(limit or 12)))
    hrs = max(1, int(lookback_hours or ALERT_RECENT_HOURS))

    try:
        df = _pg_pl(
            f"SELECT symbol FROM {PG_ALERTS_TABLE} "
            f"WHERE created_at >= NOW() - INTERVAL '{hrs} hours' "
            f"GROUP BY symbol ORDER BY MAX(uid) DESC LIMIT {lim}"
        )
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
def _finite(*vals) -> bool:
    return all(v is not None and math.isfinite(float(v)) for v in vals)


def _evaluate_symbol_impulse(rows: list[dict], lookback: int) -> dict | None:
    """Return breakout signal details if the live candle is a strong impulse leaving SHA50."""
    if len(rows) < 2:
        return None

    prev_row, curr_row = rows[-2], rows[-1]
    prior_rows = rows[-(lookback + 1):-1] if lookback > 0 else []

    c_open      = curr_row.get("open")
    c_high      = curr_row.get("high")
    c_low       = curr_row.get("low")
    c_close     = curr_row.get("close")
    p_close     = prev_row.get("close")
    c_upper     = curr_row.get("upper_band")
    p_upper     = prev_row.get("upper_band")
    c_lower     = curr_row.get("lower_band")
    p_lower     = prev_row.get("lower_band")
    c_ema50     = curr_row.get("ema50")
    atr_val     = curr_row.get("atr14")
    vol_ratio   = curr_row.get("vol_ratio")
    vol_ratio4h = curr_row.get("vol_ratio_4h")
    spread_bps  = curr_row.get("spread_bps")
    turnover24h = curr_row.get("turnover24h")

    if not _finite(
        c_open, c_high, c_low, c_close, p_close,
        c_upper, p_upper, c_lower, p_lower, c_ema50,
        atr_val, vol_ratio, vol_ratio4h, spread_bps, turnover24h,
    ):
        return None

    # 1. Volumen- és mikrostruktúra-szűrő
    if float(turnover24h) < ALERT_MIN_TURNOVER_24H:
        return None
    if not (0.0 <= float(spread_bps) <= ALERT_MAX_SPREAD_BPS):
        return None
    if float(vol_ratio) < ALERT_MIN_VOL_RATIO or float(vol_ratio4h) < ALERT_MIN_VOL_RATIO_4H:
        return None

    # 2. Gyertya impulzus morfológia (méret, test arány, zárás helye)
    atr_f = float(atr_val)
    bar_range = float(c_high) - float(c_low)
    if atr_f <= 0.0 or bar_range <= 0.0:
        return None

    bar_body = abs(float(c_close) - float(c_open))
    body_atr = bar_body / atr_f
    body_ratio = bar_body / bar_range
    if body_atr < ALERT_MIN_BODY_ATR or body_ratio < ALERT_MIN_BODY_RATIO:
        return None

    clv = (float(c_close) - float(c_low)) / bar_range  # 1.0 = high-on zár, 0.0 = low-on zár

    # 3. Irányított SHA50 sávhatár-elszakadás + EMA50 + anti-chop ellenőrzés
    side: str | None = None
    sha_ref: float = 0.0
    if (
        float(c_close) > float(c_open)
        and clv >= ALERT_MIN_CLV
        and float(c_close) > float(c_upper)
        and float(p_close) <= float(p_upper)
        and (not ALERT_REQUIRE_EMA50 or float(c_close) > float(c_ema50))
        and not any(
            _finite(r.get("close"), r.get("upper_band")) and float(r["close"]) > float(r["upper_band"])
            for r in prior_rows
        )
    ):
        side = "LONG"
        sha_ref = float(curr_row["sha_top"])
    elif (
        float(c_close) < float(c_open)
        and (1.0 - clv) >= ALERT_MIN_CLV
        and float(c_close) < float(c_lower)
        and float(p_close) >= float(p_lower)
        and (not ALERT_REQUIRE_EMA50 or float(c_close) < float(c_ema50))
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


def evaluate_sha_breakout_alerts(symbols: list[str] | None = None) -> dict:
    """Evaluate live-candle SHA50 impulse breakouts on bronze.bybit_candles."""
    _hydrate_alerts_once()

    syms = _safe_symbols(symbols) if symbols else None
    sym_filter = ""
    if syms:
        in_list = ", ".join(_sql_lit(s) for s in syms)
        sym_filter = f"AND symbol IN ({in_list})"

    df_all = _pg_pl(f"""
        SELECT symbol, timestamp, open, high, low, close, volume, bid, ask, turnover24h
        FROM bronze.bybit_candles
        WHERE asset_type = 'crypto' AND timestamp >= NOW() - INTERVAL '{FETCH_HOURS} hours' {sym_filter}
        ORDER BY symbol, timestamp""")

    if df_all.height == 0:
        return {"ok": True, "evaluated": 0, "triggered": 0, "alerts": []}

    lookback = max(0, ALERT_CLEAN_LOOKBACK)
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

        if base.height < MIN_BARS:
            continue

        base = add_smoothed_ha(base)
        prev_close = pl.col("close").shift(1)
        tr = pl.max_horizontal(
            pl.col("high") - pl.col("low"),
            (pl.col("high") - prev_close).abs(),
            (pl.col("low") - prev_close).abs(),
        )
        avg_vol_1h = pl.col("volume").shift(1).rolling_mean(window_size=VOL_WINDOW_1H)
        avg_vol_4h = pl.col("volume").shift(1).rolling_mean(window_size=VOL_WINDOW_4H)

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
            .with_columns(pl.max_horizontal(pl.col("close") * ALERT_MIN_BUFFER_PCT, pl.col("atr14") * ALERT_ATR_MULT).alias("buffer"))
            .with_columns(
                (pl.col("sha_top") + pl.col("buffer")).alias("upper_band"),
                (pl.col("sha_bottom") - pl.col("buffer")).alias("lower_band"),
            )
            .tail(tail_n)
        )

        sig = _evaluate_symbol_impulse(calc.to_dicts(), lookback)
        if not sig:
            continue

        side = sig["side"]
        bar_time = sig["bar_time"]
        with _ALERT_LOCK:
            prev_sent = _SENT_ALERT_STATE.get((sym, side))
            if prev_sent:
                if prev_sent["bar_time"] == bar_time:
                    continue
                if (now_mono - prev_sent["sent_mono"]) < ALERT_COOLDOWN_SEC:
                    continue
            last_sym = _LAST_SYMBOL_ALERT.get(sym)
            if last_sym and last_sym["side"] != side and (now_mono - last_sym["sent_mono"]) < ALERT_OPPOSITE_COOLDOWN_SEC:
                continue
            state_entry = {"bar_time": bar_time, "sent_mono": now_mono}
            _SENT_ALERT_STATE[(sym, side)] = state_entry
            _LAST_SYMBOL_ALERT[sym] = {"side": side, **state_entry}

        bar_dt_cet = datetime.fromtimestamp(bar_time, tz=TZ_BUDAPEST).strftime("%Y-%m-%d %H:%M")
        icon = "🟢" if side == "LONG" else "🔴"

        tg_msg = (
            f"{icon} BYBIT {CANDLE_MINUTES}m {side} IMPULSE | {sym}\n"
            f"Price: {fmt_price(sig['close'])} (SHA50: {fmt_price(sig['sha_ref'])} | Buf: {fmt_price(sig['buffer'])})\n"
            f"Body: {sig['body_atr']:.2f}x ATR ({sig['body_ratio'] * 100:.0f}% | CLV {sig['clv'] * 100:.0f}%)\n"
            f"Vol: {sig['vol_ratio']:.2f}x (1h) / {sig['vol_ratio_4h']:.2f}x (4h) | Spread: {sig['spread_bps']:.1f} bps | 24h: {fmt_vol(sig['turnover24h'])}\n"
            f"Time (CET): {bar_dt_cet}"
        )

        uid = int(time.time() * 1000) + len(triggered_alerts)
        alert_obj = {
            "uid": uid, "exchange": "bybit", "event": "sha50_breakout", "symbol": sym, "side": side,
            "timeframe": f"{CANDLE_MINUTES}m", "bar_time": bar_time, "time_cet": bar_dt_cet,
            "close": round(sig["close"], 8), "sha_level": round(sig["sha_ref"], 8),
            "buffer": round(sig["buffer"], 8), "atr14": round(sig["atr14"], 8),
            "vol_ratio": round(sig["vol_ratio"], 2), "vol_ratio_4h": round(sig["vol_ratio_4h"], 2),
            "body_atr": round(sig["body_atr"], 2), "body_ratio": round(sig["body_ratio"], 2),
            "clv": round(sig["clv"], 2),
            "spread_bps": round(sig["spread_bps"], 2), "turnover24h": round(sig["turnover24h"], 2),
            "message": tg_msg,
        }

        webhook_ok, webhook_info = _post_n8n_webhook(alert_obj)
        alert_obj["webhook_ok"] = webhook_ok
        alert_obj["webhook_info"] = webhook_info

        with _ALERT_LOCK:
            _RECENT_ALERTS.insert(0, alert_obj)
            del _RECENT_ALERTS[50:]

        triggered_alerts.append(alert_obj)
        log.info(
            "[ALERT %s] %s @ %s (body=%.2fx ATR, vol1h=%.2fx, vol4h=%.2fx, spread=%.1fbps, n8n=%s)",
            side, sym, sig["close"], sig["body_atr"], sig["vol_ratio"], sig["vol_ratio_4h"], sig["spread_bps"], webhook_info,
        )

    if triggered_alerts:
        _save_alerts_to_pg(triggered_alerts)

    return {
        "ok": True,
        "evaluated": len(parts),
        "triggered": len(triggered_alerts),
        "alerts": triggered_alerts,
    }
