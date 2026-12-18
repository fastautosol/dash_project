# 2026.12.18 — MEXC Stocks / TradFi Screener Page (config-only)
from __future__ import annotations

from crypto_assets.core.config import ScreenerPageConfig
from crypto_assets.core.page_factory import register_screener_page
from crypto_assets.exchanges.mexc import (
    mexc_data_engine,
    mexc_trading_engine,
)

CFG = ScreenerPageConfig(
    prefix="mx-st",
    exchange_id="mexc",
    path="/mexc-stocks",
    nav_name="MEXC Stocks",
    order=21,
    title="MEXC Stocks Screener",
    panel_prefix="MEXC STOCKS",
    asset_type="tradfi",
    asset_badge_label="Stocks / TradFi",
    asset_badge_color="info",
    max_spread_bps=10.0,
    default_indicators=("ema50", "sma50"),
    default_sort="turnover24h:desc",
    default_limit=12,
    default_qty="1",
    default_sl=3.0,
    default_tp=5.0,
    enable_alerts=False,
    use_session_log=True,
    empty_msg="Nincs elérhető MEXC Stock / TradFi pár a jelenlegi szűrőkkel.",
)

register_screener_page(
    CFG,
    data_engine=mexc_data_engine,
    trading_engine=mexc_trading_engine,
    alert_engine=None,
    module_name=__name__,
)
