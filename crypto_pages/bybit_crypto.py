# 2026.12.18 — Bybit Crypto Screener Page (config-only)
from __future__ import annotations

from crypto_assets.core.config import ScreenerPageConfig
from crypto_assets.core.page_factory import register_screener_page
from crypto_assets.exchanges.bybit import (
    bybit_alert_engine,
    bybit_data_engine,
    bybit_trading_engine,
)

CFG = ScreenerPageConfig(
    prefix="by-cr",
    exchange_id="bybit",
    path="/bybit",
    nav_name="Bybit Crypto",
    order=10,
    title="Bybit Crypto Screener",
    panel_prefix="Crypto",
    asset_type="crypto",
    asset_badge_label="Crypto",
    asset_badge_color="warning",
    max_spread_bps=10.0,
    default_indicators=("ema50", "sma50", "sha50"),
    default_sort="turnover24h:desc",
    default_limit=12,
    default_qty="1",
    default_sl=3.0,
    default_tp=5.0,
    enable_alerts=True,
    use_session_log=True,
)

register_screener_page(
    CFG,
    data_engine=bybit_data_engine,
    trading_engine=bybit_trading_engine,
    alert_engine=bybit_alert_engine,
    module_name=__name__,
)
