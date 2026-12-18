# 2026.12.18 — Unified Exchange, Alert & Screener Page Configuration
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Literal

DEFAULT_LEVERAGE_VALUES: tuple[int, ...] = (5, 10, 15, 20, 25, 50, 75, 100)

DEFAULT_SORT_OPTIONS: tuple[dict[str, str], ...] = (
    {"label": "Recent Trading Alerts", "value": "recent_alerts"},
    {"label": "Active Trades", "value": "active_trades"},
    {"label": "24h Volume (USDT)", "value": "turnover24h:desc"},
    {"label": "15m Long (%)", "value": "r15:desc"},
    {"label": "30m Long (%)", "value": "r30:desc"},
    {"label": "1h Long (%)", "value": "r1h:desc"},
    {"label": "24h Long (%)", "value": "r24h:desc"},
    {"label": "15m Short (%)", "value": "r15:asc"},
    {"label": "30m Short (%)", "value": "r30:asc"},
    {"label": "1h Short (%)", "value": "r1h:asc"},
    {"label": "24h Short (%)", "value": "r24h:asc"},
    {"label": "OI (USDT)", "value": "oi_usdt:desc"},
    {"label": "OI 15m (%)", "value": "oi_chg_15m:desc"},
    {"label": "OI 1h (%)", "value": "oi_chg_1h:desc"},
    {"label": "Funding High (%)", "value": "funding:desc"},
    {"label": "Funding Low (%)", "value": "funding:asc"},
)

DEFAULT_INDICATOR_OPTIONS: tuple[dict[str, str], ...] = (
    {"label": " EMA50", "value": "ema50"},
    {"label": " SHA50", "value": "sha50"},
    {"label": " SMA50", "value": "sma50"},
    {"label": " BB50", "value": "bb50"},
    {"label": " DC50", "value": "dc50"},
    {"label": " VWAP", "value": "vwap"},
)


def _env_raw(env_prefix: str, key: str, default: str, legacy_unprefixed: bool = False) -> str:
    val = os.getenv(f"{env_prefix}_{key}")
    if val is not None:
        return val
    if legacy_unprefixed:
        legacy = os.getenv(key)
        if legacy is not None:
            return legacy
    return default


@dataclass(frozen=True)
class AlertConfig:
    webhook_url: str = ""
    min_buffer_pct: float = 0.0030
    atr_mult: float = 0.75
    min_vol_ratio: float = 2.5
    min_vol_ratio_4h: float = 2.0
    max_spread_bps: float = 10.0
    min_turnover_24h: float = 1_500_000.0
    min_body_atr: float = 0.85
    min_body_ratio: float = 0.55
    min_clv: float = 0.70
    clean_lookback: int = 4
    require_ema50: bool = True
    cooldown_sec: int = 1800
    opposite_cooldown_sec: int = 900
    recent_hours: int = 3

    @classmethod
    def from_env(
        cls,
        env_prefix: str,
        default_webhook_url: str = "",
        legacy_unprefixed: bool = False,
    ) -> AlertConfig:
        p = env_prefix.upper()
        leg = legacy_unprefixed
        return cls(
            webhook_url=_env_raw(p, "N8N_ALERT_WEBHOOK_URL", default_webhook_url, leg),
            min_buffer_pct=float(_env_raw(p, "ALERT_MIN_BUFFER_PCT", "0.0030", leg)),
            atr_mult=float(_env_raw(p, "ALERT_ATR_MULT", "0.75", leg)),
            min_vol_ratio=float(_env_raw(p, "ALERT_MIN_VOL_RATIO", "2.5", leg)),
            min_vol_ratio_4h=float(_env_raw(p, "ALERT_MIN_VOL_RATIO_4H", "2.0", leg)),
            max_spread_bps=float(_env_raw(p, "ALERT_MAX_SPREAD_BPS", "10.0", leg)),
            min_turnover_24h=float(_env_raw(p, "ALERT_MIN_TURNOVER_24H", "1500000", leg)),
            min_body_atr=float(_env_raw(p, "ALERT_MIN_BODY_ATR", "0.85", leg)),
            min_body_ratio=float(_env_raw(p, "ALERT_MIN_BODY_RATIO", "0.55", leg)),
            min_clv=float(_env_raw(p, "ALERT_MIN_CLV", "0.70", leg)),
            clean_lookback=int(_env_raw(p, "ALERT_CLEAN_LOOKBACK", "4", leg)),
            require_ema50=_env_raw(p, "ALERT_REQUIRE_EMA50", "1", leg).strip().lower() not in {"0", "false", "no"},
            cooldown_sec=int(_env_raw(p, "ALERT_COOLDOWN_SEC", "1800", leg)),
            opposite_cooldown_sec=int(_env_raw(p, "ALERT_OPPOSITE_COOLDOWN_SEC", "900", leg)),
            recent_hours=int(_env_raw(p, "ALERT_RECENT_HOURS", "3", leg)),
        )


@dataclass(frozen=True)
class ExchangeConfig:
    exchange_id: str
    display_name: str
    env_prefix: str
    api_label: str
    closed_pnl_label: str
    candles_table: str
    alerts_table: str
    candle_minutes: int
    # Silver SQL sémaleíró (data_engine.py egységesíti ezekből a sémát)
    price_24h_col: str = "price_24h_pcnt"
    oi_mode: Literal["inline", "snapshot", "none"] = "inline"
    oi_snapshot_table: str | None = None
    oi_snapshot_col: str = "open_interest_usdt"
    oi_lag_15m: int = 5
    oi_lag_1h: int = 20
    has_funding_col: bool = False
    has_mark_price_col: bool = True
    market_type_col: str | None = None
    tradfi_symbol_suffix: str = ""
    # Piaci / trading paraméterek
    max_candles: int = 150
    warmup_candles: int = 150
    max_spread_bps: float = 10.0
    taker_fee_rate: float = 0.00055
    state_ttl_sec: float = 4.0
    closed_ttl_sec: float = 12.0
    sl_ref_buffer: float = 0.001
    unit: str = "$"
    alerts: AlertConfig = field(default_factory=AlertConfig)

    @property
    def fetch_hours(self) -> int:
        return max(1, -(-((self.max_candles + self.warmup_candles) * self.candle_minutes) // 60))

    @property
    def lag_15m(self) -> int:
        return max(1, 15 // self.candle_minutes)

    @property
    def lag_30m(self) -> int:
        return max(1, 30 // self.candle_minutes)

    @property
    def lag_1h(self) -> int:
        return max(1, 60 // self.candle_minutes)

    @property
    def vol_window_1h(self) -> int:
        return max(1, 60 // self.candle_minutes)

    @property
    def vol_window_4h(self) -> int:
        return max(1, 240 // self.candle_minutes)

    @property
    def min_alert_bars(self) -> int:
        return max(65, self.vol_window_4h + 2)

    @property
    def duck_alerts_table(self) -> str:
        return f"pg.{self.alerts_table}"

    @property
    def alert_index_prefix(self) -> str:
        return self.alerts_table.replace(".", "_")

    def is_tradfi_symbol(self, symbol: str, tradfi_syms: set[str]) -> bool:
        if symbol in tradfi_syms:
            return True
        if self.tradfi_symbol_suffix:
            base = symbol.split("/", 1)[0].upper()
            return base.endswith(self.tradfi_symbol_suffix.upper())
        return False


@dataclass(frozen=True)
class ScreenerPageConfig:
    prefix: str                  # Rövid egyedi prefix: "by-cr", "by-st", "mx-cr", "mx-st"
    exchange_id: str
    path: str
    nav_name: str
    order: int
    title: str
    panel_prefix: str            # pl. "Crypto", "STOCKS", "MEXC", "MEXC STOCKS"
    asset_type: str              # "crypto" vagy "tradfi"
    asset_badge_label: str       # pl. "Crypto", "xStocks (>=20x)", "Stocks / TradFi"
    asset_badge_color: str = "secondary"
    chart_refresh_ms: int = 15_000
    pos_refresh_ms: int = 15_000
    max_spread_bps: float | None = 10.0
    min_leverage: int = 0
    max_rows: int | None = None
    important_bases: frozenset[str] = frozenset()
    strip_trailing_x: bool = False
    default_indicators: tuple[str, ...] = ("ema50", "sma50")
    default_sort: str = "turnover24h:desc"
    default_limit: int = 12
    limit_options: tuple[int, ...] = (6, 9, 12, 15, 18, 21)
    sort_options: tuple[dict[str, str], ...] = DEFAULT_SORT_OPTIONS
    indicator_options: tuple[dict[str, str], ...] = DEFAULT_INDICATOR_OPTIONS
    leverage_values: tuple[int, ...] = DEFAULT_LEVERAGE_VALUES
    default_qty: str = "1"
    default_sl: float = 3.0
    default_tp: float = 5.0
    sl_min: float = -15.0
    sl_max: float = 5.0
    sl_step: float = 0.5
    tp_min: float = 1.0
    tp_max: float = 25.0
    tp_step: float = 1.0
    max_log_entries: int = 15
    max_closed_positions: int = 50
    enable_alerts: bool = True
    use_session_log: bool = True
    empty_msg: str = ""
    unit: str = "$"


    def id(self, name: str) -> str:
        return f"{self.prefix}-{name}"

    def chart_dom_id(self, symbol: str) -> str:
        return f"chart-{self.prefix}-{symbol.replace('/', '-')}"
