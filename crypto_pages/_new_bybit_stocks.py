# 2026.12.18 — Bybit xStocks / TradFi Screener Page (config-only)
from __future__ import annotations

from crypto_assets.core.config import ScreenerPageConfig
from crypto_assets.core.page_factory import register_screener_page
from crypto_assets.exchanges.bybit import (
    bybit_data_engine,
    bybit_trading_engine,
)

CFG = ScreenerPageConfig(
    prefix="by-st",
    exchange_id="bybit",
    path="/bybit-stocks",
    nav_name="Bybit Stocks",
    order=11,
    title="Bybit xStocks Screener",
    panel_prefix="STOCKS",
    asset_type="tradfi",
    asset_badge_label="xStocks (>=20x)",
    asset_badge_color="info",
    max_spread_bps=10.0,
    min_leverage=20,
    strip_trailing_x=True,
    # Opcionális kiemelt tickerek: important_bases=frozenset({"NVDA", "TSLA", "AAPL"}),
    default_indicators=("ema50", "sma50"),
    default_sort="turnover24h:desc",
    default_limit=12,
    default_qty="1",
    default_sl=3.0,
    default_tp=5.0,
    enable_alerts=False,
    use_session_log=True,
    empty_msg="Nincs elérhető Bybit xStocks / TradFi pár a jelenlegi szűrőkkel.",
)

register_screener_page(
    CFG,
    data_engine=bybit_data_engine,
    trading_engine=bybit_trading_engine,
    alert_engine=None,
    module_name=__name__,
)
